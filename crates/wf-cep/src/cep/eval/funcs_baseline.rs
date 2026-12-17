//! 近端 B 判定族（eval/funcs.rs 拆分）——
//! `baseline_dev(entity, metric, value[, event_time])`。
//!
//! judge 侧读取跨规则共享的 [`crate::baseline::BaselineStore`]（producer 收盘
//! 写入 / 启动 warm 载入）：返回 `value` 相对该 `(entity, metric)` 近期窗口
//! 基线的 z-score。无基线 / 参数非法 → None（where 求值即 false，不误报）。
//! 语义：见 baseline-online-design.md §11.2 S2-3/S2-4（合并函数唯一、判定热路径
//! 读内存）。
//!
//! 相位同窗事件时间解析顺序（issue #33）：
//! 1. 显式第 4 参 `event_time`（可由调用方传 `occur_time` 等非默认时间字段）；
//! 2. 当前 CEP 窗口 schema 声明的 time 字段（状态机提取后经求值作用域注入）；
//! 3. 兼容回退：事件上的 `event_time` 字段；仍无 → None（全桶并集）。

use super::super::key::value_to_string;
use super::super::types::{EngineHashMap, FieldSource, RollingStats, Value, WindowLookup};
use super::{current_eval_event_time_nanos, eval_expr_ext};
use wf_lang::ast::Expr;

/// 解析相位折桶用事件时间（epoch 纳秒）。
/// 外层 `None` = 显式第 4 参非法（整函数应返回 None）；内层 `None` = 无时间来源。
fn resolve_event_time_nanos(
    args: &[Expr],
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Option<i64>> {
    if args.len() == 4 {
        let ts = match eval_expr_ext(&args[3], event, windows, baselines)? {
            Value::Float(n) if n.is_finite() => n as i64,
            Value::Int(i) => i,
            _ => return None,
        };
        return Some(Some(ts));
    }
    if let Some(ts) = current_eval_event_time_nanos() {
        return Some(Some(ts));
    }
    // 兼容回退：旧行为读事件上的 `event_time` 字段（直接 eval_expr / 未注入
    // 窗口时间的路径）。缺失时相位开启退化为全桶并集（保守）。
    let legacy = match event.field_value("event_time") {
        Some(Value::Float(n)) if n.is_finite() => Some(n as i64),
        Some(Value::Int(i)) => Some(i),
        _ => None,
    };
    Some(legacy)
}

fn baseline_dev_with_store(
    store: &crate::baseline::BaselineStore,
    args: &[Expr],
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<f64> {
    if !(3..=4).contains(&args.len()) {
        return None;
    }
    let entity = value_to_string(&eval_expr_ext(&args[0], event, windows, baselines)?);
    let metric = value_to_string(&eval_expr_ext(&args[1], event, windows, baselines)?);
    // 数值内置函数是 f64 域：`Value::Int` 经 `i as f64` 归一，走与 `Float` 相同路径。
    let value = match eval_expr_ext(&args[2], event, windows, baselines)? {
        Value::Float(n) => n,
        Value::Int(i) => i as f64,
        _ => return None,
    };
    let at = resolve_event_time_nanos(args, event, windows, baselines)?;
    store.deviation_at(&entity, &metric, value, at)
}

pub(super) fn eval_func_baseline_dev(
    args: &[Expr],
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    baseline_dev_with_store(crate::baseline::store(), args, event, windows, baselines)
        .map(Value::Float)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cep::types::Event;
    use smol_str::SmolStr;
    use wf_lang::ast::FieldRef;

    fn field(name: &str) -> Expr {
        Expr::Field(FieldRef::Simple(name.into()))
    }

    fn event_with_time(name: &str, ts: i64) -> Event {
        let mut e = Event {
            fields: EngineHashMap::default(),
        };
        e.fields.insert(SmolStr::new(name), Value::Int(ts));
        e
    }

    fn resolve(args: &[Expr], event: &dyn FieldSource) -> Option<Option<i64>> {
        let mut baselines = EngineHashMap::default();
        resolve_event_time_nanos(args, event, None, &mut baselines)
    }

    #[test]
    fn explicit_fourth_arg_takes_precedence() {
        let event = event_with_time("event_time", 11);
        let args = vec![
            Expr::StringLit("e".into()),
            Expr::StringLit("m".into()),
            Expr::Number(1.0),
            field("occur_time"),
        ];
        let event = {
            let mut e = event;
            e.fields.insert(SmolStr::new("occur_time"), Value::Int(42));
            e
        };
        assert_eq!(resolve(&args, &event), Some(Some(42)));
    }

    #[test]
    fn scoped_event_time_is_used_for_custom_time_field() {
        // 窗口 schema 声明 occur_time 时，状态机提取的事件时间经作用域注入；
        // 3 参 baseline_dev 不再依赖硬编码的 event_time 字段。
        let event = event_with_time("occur_time", 123);
        let args = vec![
            Expr::StringLit("e".into()),
            Expr::StringLit("m".into()),
            Expr::Number(1.0),
        ];
        let got = super::super::with_eval_event_time_nanos(Some(777), || resolve(&args, &event));
        assert_eq!(got, Some(Some(777)));
    }

    #[test]
    fn custom_time_field_folds_phase_buckets_end_to_end() {
        use crate::baseline::{BaselineStore, BaselineWindow, Phase};
        let store = BaselineStore::phased(
            8,
            false,
            Phase {
                period_nanos: 60_000_000_000,
                bucket_nanos: 15_000_000_000,
            },
        )
        .with_sigma_floor(1.0);
        let w = |ts: i64, sum: f64, sq: f64| BaselineWindow {
            win_start_nanos: ts,
            win_end_nanos: ts + 15_000_000_000,
            n: 1.0,
            sum,
            sum_sq: sq,
        };
        // bucket0: μ=10；bucket1: μ=100（两桶 σ=0）
        store.append("e", "m", w(0, 10.0, 100.0));
        store.append("e", "m", w(15_000_000_000, 100.0, 10_000.0));
        // 事件只有自定义时间列 occur_time（bucket1 = 15s）
        let event = event_with_time("occur_time", 15_000_000_000);
        let args = vec![
            Expr::StringLit("e".into()),
            Expr::StringLit("m".into()),
            Expr::Number(120.0),
        ];
        let mut baselines = EngineHashMap::default();
        // 状态机按 schema time 字段注入的时间作用域：bucket1 → μ=100，diff=20/floor=20
        let dev = super::super::with_eval_event_time_nanos(Some(15_000_000_000), || {
            baseline_dev_with_store(&store, &args, &event, None, &mut baselines)
        });
        assert_eq!(dev, Some(20.0));
        // 同一事件若按桶0 时间（0）折桶：μ=10 → 零方差正偏离 110
        let dev0 = super::super::with_eval_event_time_nanos(Some(0), || {
            baseline_dev_with_store(&store, &args, &event, None, &mut baselines)
        });
        assert_eq!(dev0, Some(110.0));
        // value == μ 时仍为 0.0
        let same = vec![
            Expr::StringLit("e".into()),
            Expr::StringLit("m".into()),
            Expr::Number(100.0),
        ];
        let dev_same = super::super::with_eval_event_time_nanos(Some(15_000_000_000), || {
            baseline_dev_with_store(&store, &same, &event, None, &mut baselines)
        });
        assert_eq!(dev_same, Some(0.0));
    }

    #[test]
    fn explicit_fourth_arg_overrides_scoped_time_and_accepts_float() {
        let store = {
            use crate::baseline::{BaselineStore, BaselineWindow, Phase};
            let store = BaselineStore::phased(
                8,
                false,
                Phase {
                    period_nanos: 60_000_000_000,
                    bucket_nanos: 15_000_000_000,
                },
            )
            .with_sigma_floor(1.0);
            let w = |ts: i64, sum: f64, sq: f64| BaselineWindow {
                win_start_nanos: ts,
                win_end_nanos: ts + 15_000_000_000,
                n: 1.0,
                sum,
                sum_sq: sq,
            };
            store.append("e", "m", w(0, 10.0, 100.0));
            store.append("e", "m", w(15_000_000_000, 100.0, 10_000.0));
            store
        };
        let event = event_with_time("occur_time", 0);
        let args = vec![
            Expr::StringLit("e".into()),
            Expr::StringLit("m".into()),
            Expr::Number(120.0),
            Expr::Number(15_000_000_000.0),
        ];
        let mut baselines = EngineHashMap::default();
        let dev = super::super::with_eval_event_time_nanos(Some(0), || {
            baseline_dev_with_store(&store, &args, &event, None, &mut baselines)
        });
        assert_eq!(dev, Some(20.0), "显式第 4 参应覆盖作用域时间（选 bucket1）");
    }

    #[test]
    fn legacy_event_time_fallback_and_invalid_fourth_arg() {
        let event = event_with_time("event_time", 99);
        let args = vec![
            Expr::StringLit("e".into()),
            Expr::StringLit("m".into()),
            Expr::Number(1.0),
        ];
        assert_eq!(resolve(&args, &event), Some(Some(99)));
        let bad_args = vec![
            Expr::StringLit("e".into()),
            Expr::StringLit("m".into()),
            Expr::Number(1.0),
            Expr::StringLit("not-a-time".into()),
        ];
        assert_eq!(resolve(&bad_args, &event), None);
    }
}
