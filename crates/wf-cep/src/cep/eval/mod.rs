//! 解释求值器（逐事件标量）：`cep` 状态机的 step / close / conv / key，以及
//! 列式路径的复杂分支回退（issue #82/#83 多层路径物化）都经此求值。
//!
//! 与之对应的**列式批量后端**在 `executor/eval/`（`builtins*` 等）：同名内建
//! 函数两处各有一份实现，语义必须一致——由 `match_engine/tests/`（eval_coverage、
//! l2 一致性）对拍守护。新增内建函数时两处同改。

use std::cell::Cell;

use wf_lang::ast::{BinOp, Expr, MatchArm, ObjectItem};

use super::key::{eval_field_value_src, field_ref_leaf_name, value_to_string};
use super::types::{EngineHashMap, FieldSource, RollingStats, Value, WindowLookup};

pub mod cmp; // engine columnar_eval 跨 crate 消费

mod funcs;
mod funcs_baseline;
mod funcs_misc;
mod funcs_num;
mod funcs_str;
mod funcs_time;

use crate::value_extract::value_to_f64;
use cmp::compare_values;
use funcs::eval_func_call;

// Re-export items from sub-modules that sibling modules (step, close) need.
pub(super) use cmp::{try_eval_expr_to_f64, try_eval_expr_to_value};

thread_local! {
    pub(super) static EVAL_TIME_NANOS: Cell<Option<i64>> = const { Cell::new(None) };
    static EVAL_TIME_SCOPE_DEPTH: Cell<usize> = const { Cell::new(0) };
    /// 当前求值事件的纳秒时间戳（由 CEP 状态机按窗口 schema 声明的 time 字段
    /// 提取后注入）。`baseline_dev()` 3 参形态据此折叠相位桶。
    static EVAL_EVENT_TIME_NANOS: Cell<Option<i64>> = const { Cell::new(None) };
}

/// 在当前作用域内提供求值事件时间（`baseline_dev` 相位折桶用）。
pub fn with_eval_event_time_nanos<T>(nanos: Option<i64>, f: impl FnOnce() -> T) -> T {
    struct Restore(Option<i64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            EVAL_EVENT_TIME_NANOS.with(|slot| slot.set(self.0));
        }
    }
    let prev = EVAL_EVENT_TIME_NANOS.with(|slot| slot.replace(nanos));
    let _restore = Restore(prev);
    f()
}

pub(super) fn current_eval_event_time_nanos() -> Option<i64> {
    EVAL_EVENT_TIME_NANOS.with(|slot| slot.get())
}

struct EvalTimeScope;

impl EvalTimeScope {
    fn enter() -> Self {
        EVAL_TIME_SCOPE_DEPTH.with(|depth| depth.set(depth.get() + 1));
        Self
    }
}

impl Drop for EvalTimeScope {
    fn drop(&mut self) {
        EVAL_TIME_SCOPE_DEPTH.with(|depth| {
            let next_depth = depth.get().saturating_sub(1);
            depth.set(next_depth);
            if next_depth == 0 {
                EVAL_TIME_NANOS.with(|time| time.set(None));
            }
        });
    }
}

fn with_eval_time_scope<T>(f: impl FnOnce() -> T) -> T {
    let _scope = EvalTimeScope::enter();
    f()
}

// ---------------------------------------------------------------------------
// Expression evaluator (L1)
// ---------------------------------------------------------------------------

/// Evaluate an expression against an event, returning a [`Value`].
///
/// Supports: literals, field refs, BinOp (And/Or/comparisons/arithmetic),
/// Neg, InList, and basic FuncCall (contains, startswith, endswith, substr, replace, trim, lower, upper, len, mvcount, mvjoin, mvindex, mvappend, split, mvdedup, abs, round, ceil, floor, sqrt, pow, log, exp, clamp, sign, trunc, is_finite, ltrim, rtrim, concat, join, join_by, indexof, replace_plain, startswith_any, endswith_any, coalesce, merge, isnull, isnotnull, is_blank, null_if_blank, default_if_blank, md5, sha1, sha1_n, sha256, hex, stable_id, mvsort, mvreverse, now, now_s, now_ms, now_us, now_ns, strftime, strptime, has, baseline).
pub fn eval_expr(expr: &Expr, event: &dyn FieldSource) -> Option<Value> {
    with_eval_time_scope(|| {
        let mut empty = EngineHashMap::default();
        eval_expr_ext(expr, event, None, &mut empty)
    })
}

/// Extended expression evaluator with window lookup and baseline store access.
///
/// All recursive calls go through this function (not `eval_expr`) to preserve
/// the `windows` and `baselines` context through compound expressions.
pub fn eval_expr_ext(
    expr: &Expr,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    let _time_scope = EvalTimeScope::enter();
    match expr {
        Expr::Number(n) => Some(Value::Float(*n)),
        Expr::StringLit(s) => Some(Value::Str(s.clone().into())),
        Expr::Bool(b) => Some(Value::Bool(*b)),
        Expr::Field(fr) => eval_field_value_src(event, fr),
        Expr::Object(items) => eval_object_literal(items, event, windows, baselines),
        Expr::Array(items) => eval_array_literal(items, event, windows, baselines),
        Expr::Neg(inner) => eval_neg(inner, event, windows, baselines),
        Expr::Not(inner) => eval_not(inner, event, windows, baselines),
        Expr::BinOp { op, left, right } => eval_binop(*op, left, right, event, windows, baselines),
        Expr::InList {
            expr,
            list,
            negated,
        } => eval_in_list(expr, list, *negated, event, windows, baselines),
        Expr::FuncCall {
            qualifier,
            name,
            args,
        } => eval_func_call_expr(qualifier.as_deref(), name, args, event, windows, baselines),
        Expr::IfThenElse {
            cond,
            then_expr,
            else_expr,
        } => eval_if_then_else(cond, then_expr, else_expr, event, windows, baselines),
        Expr::Match {
            expr,
            arms,
            default,
        } => eval_match_expr(expr, arms, default.as_deref(), event, windows, baselines),
        _ => None,
    }
}

/// `object { k1 = e1; ... }` 字面量：逐 item 求值，一个 value 可写多个 target。
fn eval_object_literal(
    items: &[ObjectItem],
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    let mut map = EngineHashMap::default();
    for item in items {
        let value = eval_expr_ext(&item.value, event, windows, baselines)?;
        for target in &item.targets {
            map.insert(target.clone().into(), value.clone());
        }
    }
    Some(Value::Object(map))
}

/// `array [e1, ...]` 字面量：任一元素求值失败整体为 None。
fn eval_array_literal(
    items: &[Expr],
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    items
        .iter()
        .map(|item| eval_expr_ext(item, event, windows, baselines))
        .collect::<Option<Vec<_>>>()
        .map(Value::Array)
}

/// 一元负号：仅数值可取反。
fn eval_neg(
    inner: &Expr,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    let v = eval_expr_ext(inner, event, windows, baselines)?;
    match v {
        Value::Float(n) => Some(Value::Float(-n)),
        // 精确整数取反；`i64::MIN` 取反溢出 i64 → 退回 f64（2^63 可精确表示）。
        Value::Int(i) => Some(match i.checked_neg() {
            Some(neg) => Value::Int(neg),
            None => Value::Float(-(i as f64)),
        }),
        _ => None,
    }
}

/// 逻辑非：仅布尔可取反。
fn eval_not(
    inner: &Expr,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    match eval_expr_ext(inner, event, windows, baselines)? {
        Value::Bool(b) => Some(Value::Bool(!b)),
        _ => None,
    }
}

/// `expr in (...)` / `expr not in (...)`：任一成员等值即命中（成员通常为字面量）。
fn eval_in_list(
    target: &Expr,
    list: &[Expr],
    negated: bool,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    let target_val = eval_expr_ext(target, event, windows, baselines)?;
    // InList items are typically literals — context not needed, but
    // we pass it for correctness in case of field refs / func calls.
    let found = list.iter().any(|item| {
        eval_expr_ext(item, event, windows, baselines)
            .map(|v| values_equal(&target_val, &v))
            .unwrap_or(false)
    });
    Some(Value::Bool(if negated { !found } else { found }))
}

/// 函数调用分派：`window.has(...)` 与 `baseline(...)` 有专门路径，其余走
/// `eval_func_call`（funcs.rs 的内建分派表）。
fn eval_func_call_expr(
    qualifier: Option<&str>,
    name: &str,
    args: &[Expr],
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    if let Some(window_name) = qualifier
        && name == "has"
    {
        return eval_window_has(window_name, args, event, windows);
    }
    if name == "baseline" && (args.len() == 2 || args.len() == 3) {
        return eval_baseline(args, event, baselines);
    }
    eval_func_call(name, args, event, windows, baselines)
}

/// `if cond then yes else no`：cond 必须为布尔。
fn eval_if_then_else(
    cond: &Expr,
    then_expr: &Expr,
    else_expr: &Expr,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    let cond_val = eval_expr_ext(cond, event, windows, baselines);
    match cond_val {
        Some(Value::Bool(true)) => eval_expr_ext(then_expr, event, windows, baselines),
        Some(Value::Bool(false)) => eval_expr_ext(else_expr, event, windows, baselines),
        _ => None,
    }
}

/// `match <subject> { pat => arm, ... , _ => default }`：模式按值比较（同
/// `in` 的相等语义），短路命中；无默认且未命中 → None。
fn eval_match_expr(
    expr: &Expr,
    arms: &[MatchArm],
    default: Option<&Expr>,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    // issue #110：subject 求值为 None（字段缺失或显式 null）时不短路成 None，
    // 而是视为所有 pattern 均未命中 → 落到 `_` 默认分支（无默认时仍为 None）。
    if let Some(subject) = eval_expr_ext(expr, event, windows, baselines) {
        for arm in arms {
            let hit = arm.patterns.iter().any(|pattern| {
                eval_expr_ext(pattern, event, windows, baselines)
                    .map(|v| values_equal(&subject, &v))
                    .unwrap_or(false)
            });
            if hit {
                return eval_expr_ext(&arm.value, event, windows, baselines);
            }
        }
    }
    match default {
        Some(d) => eval_expr_ext(d, event, windows, baselines),
        None => None,
    }
}

/// Evaluate `window.has(expr [, "field"])`.
fn eval_window_has(
    window_name: &str,
    args: &[Expr],
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
) -> Option<Value> {
    let windows = windows?;
    let lookup_val = eval_expr(&args[0], event)?;
    let lookup_str = value_to_string(&lookup_val);

    // Explicit field name from 2nd arg, or infer from the field ref in 1st arg.
    // For a nested path the inferred column is the leaf member (mirroring how
    // `e.sip` infers `sip`), not the root object field.
    let field_name = match args.get(1) {
        Some(Expr::StringLit(f)) => f.clone(),
        Some(_) => return None,
        None => match &args[0] {
            Expr::Field(fr) => field_ref_leaf_name(fr)?.to_string(),
            _ => return None,
        },
    };

    let values = windows.snapshot_field_values(window_name, &field_name)?;
    Some(Value::Bool(values.contains(&lookup_str)))
}

/// Evaluate `baseline(expr, duration_seconds [, method])`.
///
/// Computes the z-score (number of standard deviations from the running mean)
/// of the current value, then updates the running statistics.
///
/// Supported methods: "mean" (default), "ewma", "median"
fn eval_baseline(
    args: &[Expr],
    event: &dyn FieldSource,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    let current_val = match eval_expr(&args[0], event)? {
        Value::Float(n) => n,
        Value::Int(i) => i as f64,
        _ => return None,
    };

    // Parse optional method argument (default to "mean")
    let method = args
        .get(2)
        .and_then(|arg| match arg {
            Expr::StringLit(s) => Some(s.as_str()),
            _ => None,
        })
        .unwrap_or("mean");

    // Build a key to identify this baseline expression (including method)
    let key = format!("{:?}:{}", args[0], method);

    let stats = baselines
        .entry(key)
        .or_insert_with(|| RollingStats::new_with_method(method));
    let deviation = stats.deviation(current_val);
    stats.update(current_val);
    Some(Value::Float(deviation))
}

fn eval_binop(
    op: BinOp,
    left: &Expr,
    right: &Expr,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    match op {
        BinOp::And => eval_logic_and(left, right, event, windows, baselines),
        BinOp::Or => eval_logic_or(left, right, event, windows, baselines),
        BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Gt | BinOp::Le | BinOp::Ge => {
            let lv = eval_expr_ext(left, event, windows, baselines)?;
            let rv = eval_expr_ext(right, event, windows, baselines)?;
            Some(Value::Bool(compare_values(op, &lv, &rv)))
        }
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            let lv = eval_expr_ext(left, event, windows, baselines)?;
            let rv = eval_expr_ext(right, event, windows, baselines)?;
            let ln = value_to_f64(&lv)?;
            let rn = value_to_f64(&rv)?;
            eval_arithmetic(op, ln, rn)
        }
        _ => None,
    }
}

/// Three-valued (SQL NULL) logical AND.
///
/// Both sides are always evaluated so that partial information is preserved.
/// This is essential for close-step guards where one side references an
/// event field (missing at close time) and the other references
/// close_reason (missing during accumulation).
fn eval_logic_and(
    left: &Expr,
    right: &Expr,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    let lv = eval_expr_ext(left, event, windows, baselines);
    let rv = eval_expr_ext(right, event, windows, baselines);
    match (lv.as_ref(), rv.as_ref()) {
        (Some(Value::Bool(false)), _) | (_, Some(Value::Bool(false))) => Some(Value::Bool(false)),
        (Some(Value::Bool(true)), Some(Value::Bool(true))) => Some(Value::Bool(true)),
        _ => None,
    }
}

/// Three-valued (SQL NULL) logical OR.
fn eval_logic_or(
    left: &Expr,
    right: &Expr,
    event: &dyn FieldSource,
    windows: Option<&dyn WindowLookup>,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> Option<Value> {
    let lv = eval_expr_ext(left, event, windows, baselines);
    let rv = eval_expr_ext(right, event, windows, baselines);
    match (lv.as_ref(), rv.as_ref()) {
        (Some(Value::Bool(true)), _) | (_, Some(Value::Bool(true))) => Some(Value::Bool(true)),
        (Some(Value::Bool(false)), Some(Value::Bool(false))) => Some(Value::Bool(false)),
        _ => None,
    }
}

/// Arithmetic on two numeric values: +, -, *, /, %.
fn eval_arithmetic(op: BinOp, lv: f64, rv: f64) -> Option<Value> {
    let result = match op {
        BinOp::Add => lv + rv,
        BinOp::Sub => lv - rv,
        BinOp::Mul => lv * rv,
        BinOp::Div => {
            if rv == 0.0 {
                return None;
            }
            lv / rv
        }
        BinOp::Mod => {
            if rv == 0.0 {
                return None;
            }
            lv % rv
        }
        _ => return None,
    };
    Some(Value::Float(result))
}

/// `Value` 等值判定 —— `==` / `!=` / `in` / 去重共用的**单一语义**。
///
/// 标量叶子沿用 epsilon 契约（[`cmp::numeric_eq`]）；**结构化值递归比较**：
/// 数组等长且逐元素相等，对象按键集合同长度逐键比较（与插入顺序无关，因为
/// `EngineHashMap` 迭代序不稳定）。类型不匹配（标量 vs 结构化、不同标量类型）
/// → `false`（不声称相等，故 `!=` 为真，见 `cmp::compare_values`）。
///
/// 回归（2026-09-18）：此前 Array/Object 落进 `_ => false`，导致**内容完全相同的
/// 两个结构化值也判不等** —— `where(a.detail == b.detail)` 恒不成立、`!=` 恒成立、
/// `in` 恒不命中、去重不合并。检查器 `compatible` 允许比较 Object/Object 与
/// Array/Array，所以这是一条可达且静默的语义错误。
///
/// 递归深度由输入约束：JSON 列经 `serde_json` 解析（默认递归上限 128），
/// arrow 嵌套列由 schema 深度决定。
///
/// # 与「键同一」的刻意区分（2026-09-18 显式化）
///
/// 本函数是**比较语义**（epsilon）：`0.1 + 0.2 == 0.3` 为真。键层
/// （[`ValueKey`](crate::cep::ValueKey) / [`ScopeKey`](crate::cep::ScopeKey) /
/// stats 的 `DistinctKey`）用的是**精确 canonical 位**，两者刻意不同：
/// epsilon 不是等价关系 —— **非传递**。具体例（EPS 在 0.3 处约合 4 ulp）：
///
/// ```text
/// 0.3 ~ 0.30000000000000004 ~ 0.3000000000000002   （相邻差 1 ulp < EPS）
/// 但 0.3 ≁ 0.3000000000000002                       （差 2.2e-16 ≥ EPS）
/// ```
///
/// 非传递关系无法定义哈希/分桶的同一性（同一元素按插入顺序落不同桶），因此
/// `distinct` 计数、join 索引、作用域分片一律用精确位 —— 它们需要**等价关系**。
/// 副作用是使用者可见的：`where(x == 0.3)` 命中 `0.1 + 0.2`，而
/// `count(distinct x)` 仍把两者算作两个值。
pub fn values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => cmp::numeric_eq(*x, *y),
        // 数值域统一：`Int` 与 `Float` 视为同一值（`|i| < 2^53` 时精确）。
        (Value::Int(x), Value::Int(y)) => x == y,
        (Value::Int(x), Value::Float(y)) => cmp::numeric_eq(*x as f64, *y),
        (Value::Float(x), Value::Int(y)) => cmp::numeric_eq(*x, *y as f64),
        (Value::Str(x), Value::Str(y)) => x == y,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(a, b)| values_equal(a, b))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| values_equal(v, w)))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cep::types::Event;
    use wf_lang::ast::{FieldRef, MatchArm, ObjectItem};

    fn empty_event() -> Event {
        Event {
            fields: EngineHashMap::default(),
        }
    }

    fn eval_ok(expr: &Expr) -> Value {
        eval_expr(expr, &empty_event()).expect("expr should evaluate")
    }

    fn num(v: f64) -> Expr {
        Expr::Number(v)
    }

    fn field(name: &str) -> Expr {
        Expr::Field(FieldRef::Simple(name.to_string()))
    }

    #[test]
    fn binop_arithmetic_and_zero_division() {
        assert_eq!(
            eval_ok(&Expr::BinOp {
                op: BinOp::Add,
                left: Box::new(num(1.0)),
                right: Box::new(num(2.0)),
            }),
            Value::Float(3.0)
        );
        assert_eq!(
            eval_arithmetic(BinOp::Sub, 5.0, 3.0),
            Some(Value::Float(2.0))
        );
        assert_eq!(
            eval_arithmetic(BinOp::Mul, 2.0, 4.0),
            Some(Value::Float(8.0))
        );
        assert_eq!(
            eval_arithmetic(BinOp::Mod, 5.0, 2.0),
            Some(Value::Float(1.0))
        );
        // 除零 / 模零 → None
        assert_eq!(eval_arithmetic(BinOp::Div, 1.0, 0.0), None);
        assert_eq!(eval_arithmetic(BinOp::Mod, 1.0, 0.0), None);
        // 非算术 op → None（eval_binop 不会下发，纯函数自身防御）
        assert_eq!(eval_arithmetic(BinOp::Eq, 1.0, 1.0), None);
    }

    #[test]
    fn in_list_membership_and_negation() {
        let in_list = Expr::InList {
            expr: Box::new(num(2.0)),
            list: vec![num(1.0), num(2.0), num(3.0)],
            negated: false,
        };
        assert_eq!(eval_ok(&in_list), Value::Bool(true));
        // 值相等按 epsilon 语义：2.0 命中
        assert_eq!(
            eval_ok(&Expr::InList {
                expr: Box::new(num(9.0)),
                list: vec![num(1.0), num(2.0)],
                negated: false,
            }),
            Value::Bool(false)
        );
        // negated 翻转
        assert_eq!(
            eval_ok(&Expr::InList {
                expr: Box::new(num(9.0)),
                list: vec![num(1.0)],
                negated: true,
            }),
            Value::Bool(true)
        );
        // 成员求值失败（含非法字段）不 panic、视为未命中
        assert_eq!(
            eval_ok(&Expr::InList {
                expr: Box::new(num(1.0)),
                list: vec![field("missing")],
                negated: false,
            }),
            Value::Bool(false)
        );
    }

    #[test]
    fn if_then_else_and_unary_ops() {
        let ite = |cond: Expr| Expr::IfThenElse {
            cond: Box::new(cond),
            then_expr: Box::new(num(1.0)),
            else_expr: Box::new(num(2.0)),
        };
        assert_eq!(eval_ok(&ite(Expr::Bool(true))), Value::Float(1.0));
        assert_eq!(eval_ok(&ite(Expr::Bool(false))), Value::Float(2.0));
        assert_eq!(eval_expr(&ite(num(3.0)), &empty_event()), None); // 非布尔条件
        assert_eq!(eval_ok(&Expr::Neg(Box::new(num(3.0)))), Value::Float(-3.0));
        assert_eq!(
            eval_expr(
                &Expr::Neg(Box::new(Expr::StringLit("x".into()))),
                &empty_event()
            ),
            None
        );
        assert_eq!(
            eval_ok(&Expr::Not(Box::new(Expr::Bool(false)))),
            Value::Bool(true)
        );
        assert_eq!(
            eval_expr(&Expr::Not(Box::new(num(1.0))), &empty_event()),
            None
        );
    }

    #[test]
    fn match_expr_short_circuits_and_default() {
        let arms = vec![MatchArm {
            patterns: vec![num(2.0)],
            value: Expr::StringLit("two".into()),
        }];
        let m = |subject: Expr, default: Option<Expr>| Expr::Match {
            expr: Box::new(subject),
            arms: arms.clone(),
            default: default.map(Box::new),
        };
        // 命中分支
        assert_eq!(
            eval_ok(&m(num(2.0), Some(num(0.0)))),
            Value::Str("two".into())
        );
        // 未命中 → 默认分支
        assert_eq!(eval_ok(&m(num(9.0), Some(num(0.0)))), Value::Float(0.0));
        // 未命中且无默认 → None
        assert_eq!(eval_expr(&m(num(9.0), None), &empty_event()), None);
    }

    #[test]
    fn match_expr_none_subject_falls_to_default() {
        // issue #110：subject 求值为 None（字段缺失或显式 null）时不直接短路成
        // None，而应落到 `_` 默认分支。
        let arms = vec![MatchArm {
            patterns: vec![Expr::StringLit("high".into())],
            value: Expr::StringLit("HIGH".into()),
        }];
        let m = |subject: Expr, default: Option<Expr>| Expr::Match {
            expr: Box::new(subject),
            arms: arms.clone(),
            default: default.map(Box::new),
        };
        // 缺失字段 + 默认分支 → 默认值
        assert_eq!(
            eval_ok(&m(
                field("missing"),
                Some(Expr::StringLit("UNKNOWN".into()))
            )),
            Value::Str("UNKNOWN".into())
        );
        // 缺失字段 + 无默认 → None（保持 guard 语义：过滤不通过）
        assert_eq!(eval_expr(&m(field("missing"), None), &empty_event()), None);
    }

    #[test]
    fn match_expr_none_subject_default_integration() {
        // 仅 `_` 分支（arms 为空）：无论 subject 是否有值都取默认。
        let only_default = Expr::Match {
            expr: Box::new(field("missing")),
            arms: vec![],
            default: Some(Box::new(Expr::StringLit("D".into()))),
        };
        assert_eq!(eval_ok(&only_default), Value::Str("D".into()));

        // 函数求值为 null 的 subject（to_int("abc") → null）也落默认。
        let null_fn = Expr::Match {
            expr: Box::new(Expr::FuncCall {
                qualifier: None,
                name: "to_int".into(),
                args: vec![Expr::StringLit("abc".into())],
            }),
            arms: vec![MatchArm {
                patterns: vec![num(1.0)],
                value: Expr::StringLit("one".into()),
            }],
            default: Some(Box::new(Expr::StringLit("other".into()))),
        };
        assert_eq!(eval_ok(&null_fn), Value::Str("other".into()));

        // 多模式分支（`a | b`）+ subject 缺失 → 默认。
        let multi = Expr::Match {
            expr: Box::new(field("missing")),
            arms: vec![MatchArm {
                patterns: vec![Expr::StringLit("a".into()), Expr::StringLit("b".into())],
                value: Expr::StringLit("AB".into()),
            }],
            default: Some(Box::new(Expr::StringLit("Z".into()))),
        };
        assert_eq!(eval_ok(&multi), Value::Str("Z".into()));

        // 嵌套 case：内层 subject 缺失各自落默认。
        let nested = Expr::Match {
            expr: Box::new(field("outer")),
            arms: vec![],
            default: Some(Box::new(Expr::Match {
                expr: Box::new(field("inner")),
                arms: vec![MatchArm {
                    patterns: vec![Expr::StringLit("x".into())],
                    value: Expr::StringLit("X".into()),
                }],
                default: Some(Box::new(Expr::StringLit("NESTED".into()))),
            })),
        };
        assert_eq!(eval_ok(&nested), Value::Str("NESTED".into()));
    }

    #[test]
    fn match_expr_default_visible_to_isnull_and_coalesce() {
        // issue #110 的规避写法：case 现在会返回默认值（非 null），因此
        // isnull 为 false、coalesce 取到 case 的默认值而非后续参数。
        let case = || Expr::Match {
            expr: Box::new(field("severity")),
            arms: vec![MatchArm {
                patterns: vec![Expr::StringLit("high".into())],
                value: Expr::StringLit("HIGH".into()),
            }],
            default: Some(Box::new(Expr::StringLit("UNKNOWN".into()))),
        };
        let coalesced = Expr::FuncCall {
            qualifier: None,
            name: "coalesce".into(),
            args: vec![case(), Expr::StringLit("FB".into())],
        };
        assert_eq!(eval_ok(&coalesced), Value::Str("UNKNOWN".into()));

        let isnull = Expr::FuncCall {
            qualifier: None,
            name: "isnull".into(),
            args: vec![case()],
        };
        assert_eq!(eval_ok(&isnull), Value::Bool(false));
    }

    #[test]
    fn object_and_array_literals() {
        let array = Expr::Array(vec![num(1.0), num(2.0)]);
        assert_eq!(
            eval_ok(&array),
            Value::Array(vec![Value::Float(1.0), Value::Float(2.0)])
        );
        let object = Expr::Object(vec![ObjectItem {
            targets: vec!["a".to_string(), "b".to_string()],
            type_hint: None,
            value: num(7.0),
        }]);
        let Value::Object(map) = eval_ok(&object) else {
            panic!("expected object");
        };
        assert_eq!(map.get("a"), Some(&Value::Float(7.0)));
        assert_eq!(map.get("b"), Some(&Value::Float(7.0)));
    }
}
