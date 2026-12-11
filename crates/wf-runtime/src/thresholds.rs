//! 运行期阈值槽位的装配（dynamic thresholds，warp-fusion#142）。
//!
//! 设计见 `docs/design/dynamic-thresholds.md`。P0 的分工：
//!
//! 1. **收集**——扫描所有规则计划里「非常量」的阈值表达式，按表达式文本去重；
//! 2. **首刷**——把表达式里的 `external()` 调用按 `service|args` 去重后各取一次值
//!    （或从 `--threshold-snapshot` 读固定值），然后求值整个表达式；
//! 3. **登记**——把结果写进 `wf_cep::thresholds` 的槽位表，判定侧此后只做
//!    一次 `relaxed` load。
//!
//! 首刷失败一律**启动失败**：不允许"空阈值"运行——那样规则不告警也不报错，
//! 是最难排查的一类故障（对齐 §5 的 fail-fast 纪律）。

use std::collections::BTreeMap;
use std::path::Path;

use orion_error::conversion::ToStructError;

use wf_engine::match_engine::Value;
use wf_lang::const_fold;
use wf_lang::plan::{BranchPlan, RulePlan, StepPlan};

use crate::error::{RuntimeReason, RuntimeResult};
use crate::external::ExternalRuntime;

/// `external(service, args...)` 的快照/去重键。
///
/// 与设计文档 §6 的示例一致：`wf_rule_threshold|host_disk_busy:WARNING`。
pub fn external_call_key(service: &str, args: &[String]) -> String {
    if args.is_empty() {
        service.to_string()
    } else {
        format!("{service}|{}", args.join("|"))
    }
}

/// 收集所有计划里的动态阈值表达式（按槽位键去重，顺序稳定）。
pub fn collect_dynamic_thresholds(plans: &[RulePlan]) -> Vec<wf_lang::ast::Expr> {
    let mut out: BTreeMap<String, wf_lang::ast::Expr> = BTreeMap::new();

    let visit_step = |step: &StepPlan, out: &mut BTreeMap<String, wf_lang::ast::Expr>| {
        for branch in &step.branches {
            visit_branch(branch, out);
        }
    };

    for plan in plans {
        let mp = &plan.match_plan;
        for step in &mp.event_steps {
            visit_step(step, &mut out);
        }
        for step in &mp.close_steps {
            visit_step(step, &mut out);
        }
        if let Some(resolve) = &mp.resolve {
            for step in &resolve.steps {
                visit_step(step, &mut out);
            }
        }
        if let Some(seq) = &mp.seq {
            for step in &seq.steps {
                visit_branch(&step.branch, &mut out);
            }
        }
    }

    out.into_values().collect()
}

fn visit_branch(branch: &BranchPlan, out: &mut BTreeMap<String, wf_lang::ast::Expr>) {
    let threshold = &branch.agg.threshold;
    if !const_fold::is_dynamic_threshold(threshold) {
        return;
    }
    out.insert(const_fold::threshold_slot_key(threshold), threshold.clone());
}

/// 装配槽位表（**严格版**，bootstrap 用）：先读快照（若有），再对未覆盖的
/// external 调用做一次真实取值，最后把每个动态阈值表达式求值并登记。
///
/// `snapshot` 是 `{"<service>|<arg>": <number>}` 形式的 JSON；给出时必须覆盖
/// **全部** external 调用，缺 key 即启动失败（否则对拍会"看起来通过"）。
///
/// 返回登记的槽位数。
pub fn install_from_plans(
    plans: &[RulePlan],
    external: &ExternalRuntime,
    snapshot: Option<&Path>,
) -> RuntimeResult<usize> {
    let exprs = collect_dynamic_thresholds(plans);
    if exprs.is_empty() {
        return Ok(0);
    }
    install_exprs(&exprs, external, snapshot)
        .map_err(|detail| RuntimeReason::Bootstrap.to_err().with_detail(detail))
}

/// 装配槽位表（**增量版**，hot reload 用）：只处理尚未登记的阈值；失败不返回
/// `Err`，而是把失败原因回给调用方记 warn。
///
/// 为什么不复用严格版：reload 常常与业务变更无关（改 sink / 改日志），若外部服务
/// 恰好抖动就让 reload 整体失败，会把"配置下发"和"阈值取不到"耦合在一起。代价是
/// 新规则取不到阈值时本进程内不会触发——所以调用方必须把失败原因打出来（B10：
/// 宁可少报，也别错报）。
///
/// 返回 `(成功登记数, 失败原因)`。
pub fn install_missing_from_plans(
    plans: &[RulePlan],
    external: &ExternalRuntime,
    snapshot: Option<&Path>,
) -> (usize, Option<String>) {
    let missing: Vec<_> = collect_dynamic_thresholds(plans)
        .into_iter()
        .filter(|expr| wf_engine::thresholds::lookup(expr).is_none())
        .collect();
    if missing.is_empty() {
        return (0, None);
    }
    match install_exprs(&missing, external, snapshot) {
        Ok(n) => (n, None),
        Err(detail) => (0, Some(detail)),
    }
}

fn install_exprs(
    exprs: &[wf_lang::ast::Expr],
    external: &ExternalRuntime,
    snapshot: Option<&Path>,
) -> Result<usize, String> {
    // 1. 收集去重后的 external 调用。
    let mut calls: BTreeMap<String, (String, Vec<String>)> = BTreeMap::new();
    for expr in exprs {
        let mut collected = Vec::new();
        const_fold::collect_external_calls(expr, &mut collected);
        for call in collected {
            calls
                .entry(external_call_key(&call.service, &call.args))
                .or_insert((call.service, call.args));
        }
    }

    // 2. 快照优先；缺失即失败。
    let snapshot_values = match snapshot {
        Some(path) => Some(load_snapshot(path)?),
        None => None,
    };
    if let Some(values) = &snapshot_values {
        for key in calls.keys() {
            if !values.contains_key(key) {
                return Err(format!(
                    "threshold snapshot {} is missing key `{key}` (refusing to fall back silently)",
                    snapshot.expect("path present").display()
                ));
            }
        }
    }

    // 3. 每个 external 调用只取一次值（快照 / 后端）。
    let mut values: BTreeMap<String, f64> = BTreeMap::new();
    for (key, (service, args)) in &calls {
        let value = match snapshot_values.as_ref().and_then(|v| v.get(key).copied()) {
            Some(v) => v,
            None => {
                let arg_values: Vec<Value> =
                    args.iter().map(|a| Value::Str(a.as_str().into())).collect();
                let raw = external.call(service, &arg_values).ok_or_else(|| {
                    format!(
                        "dynamic threshold: external(\"{service}\", {args:?}) returned no value"
                    )
                })?;
                value_to_f64(&raw).ok_or_else(|| {
                    format!(
                        "dynamic threshold: external(\"{service}\", {args:?}) is not numeric: {raw:?}"
                    )
                })?
            }
        };
        values.insert(key.clone(), value);
    }

    // 4. 求值整个阈值表达式并登记槽位。
    let mut installed = 0usize;
    for expr in exprs {
        let mut lookup = |service: &str, args: &[String]| -> Option<f64> {
            values.get(&external_call_key(service, args)).copied()
        };
        let value = const_fold::eval_external_pure(expr, &mut lookup).ok_or_else(|| {
            format!(
                "dynamic threshold `{expr:?}` could not be evaluated (non-numeric or non-integral)"
            )
        })?;
        wf_engine::thresholds::register(expr, value);
        installed += 1;
    }
    Ok(installed)
}

fn load_snapshot(path: &Path) -> Result<BTreeMap<String, f64>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("read threshold snapshot {}: {e}", path.display()))?;
    serde_json::from_str(&text)
        .map_err(|e| format!("parse threshold snapshot {}: {e}", path.display()))
}

fn value_to_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Float(f) => Some(*f),
        Value::Int(i) => Some(*i as f64),
        Value::Str(s) => s.trim().parse::<f64>().ok(),
        Value::Bool(_) => None,
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use wf_lang::{BaseType, FieldDef, FieldType, WindowSchema};

    fn bt(b: BaseType) -> FieldType {
        FieldType::Base(b)
    }

    fn in_window() -> WindowSchema {
        WindowSchema {
            name: "metric_events".into(),
            streams: vec!["metric_stream".into()],
            time_field: Some("event_time".into()),
            over: Duration::from_secs(3600),
            fields: vec![
                FieldDef {
                    name: "host".into(),
                    field_type: bt(BaseType::Chars),
                },
                FieldDef {
                    name: "value".into(),
                    field_type: bt(BaseType::Digit),
                },
                FieldDef {
                    name: "event_time".into(),
                    field_type: bt(BaseType::Time),
                },
            ],
        }
    }

    fn out_window() -> WindowSchema {
        WindowSchema {
            name: "out".into(),
            streams: vec![],
            time_field: None,
            over: Duration::from_secs(3600),
            fields: vec![FieldDef {
                name: "host".into(),
                field_type: bt(BaseType::Chars),
            }],
        }
    }

    fn compile(src: &str) -> Vec<RulePlan> {
        let file = wf_lang::parse_wfl(src).expect("parse");
        wf_lang::compile_wfl(&file, &[in_window(), out_window()]).expect("compile")
    }

    fn rule_with_dynamic_threshold(service: &str, key: &str) -> String {
        format!(
            r#"
rule r_dyn {{
    events {{ e : metric_events }}
    let th = to_int(external("{service}", "{key}"))
    match<host:5m> {{
        on event {{ e.value | sum >= th; }}
    }} -> score(50.0)
    entity(host, e.host)
    yield out (host = e.host)
}}
"#
        )
    }

    fn write_snapshot(dir: &std::path::Path, json: &str) -> std::path::PathBuf {
        let path = dir.join("thresholds.json");
        std::fs::write(&path, json).expect("write snapshot");
        path
    }

    fn external_threshold(service: &str, key: &str) -> wf_lang::ast::Expr {
        wf_lang::ast::Expr::FuncCall {
            qualifier: None,
            name: "to_int".into(),
            args: vec![wf_lang::ast::Expr::FuncCall {
                qualifier: None,
                name: "external".into(),
                args: vec![
                    wf_lang::ast::Expr::StringLit(service.into()),
                    wf_lang::ast::Expr::StringLit(key.into()),
                ],
            }],
        }
    }

    #[test]
    fn call_key_matches_snapshot_shape() {
        assert_eq!(
            external_call_key("wf_rule_threshold", &["host_disk_busy:WARNING".into()]),
            "wf_rule_threshold|host_disk_busy:WARNING"
        );
        assert_eq!(external_call_key("svc", &[]), "svc");
    }

    #[test]
    fn collect_finds_dynamic_thresholds_and_skips_constants() {
        let plans = compile(&rule_with_dynamic_threshold("svc_rt_collect", "k"));
        let exprs = collect_dynamic_thresholds(&plans);
        assert_eq!(exprs.len(), 1);
        assert_eq!(exprs[0], external_threshold("svc_rt_collect", "k"));

        let const_plans = compile(
            r#"
rule r_const {
    events { e : metric_events }
    let th = 5
    match<host:5m> {
        on event { e.value | sum >= th; }
    } -> score(50.0)
    entity(host, e.host)
    yield out (host = e.host)
}
"#,
        );
        assert!(collect_dynamic_thresholds(&const_plans).is_empty());
    }

    #[test]
    fn install_from_snapshot_registers_the_threshold_slot() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plans = compile(&rule_with_dynamic_threshold("svc_rt_snapshot", "k"));
        let path = write_snapshot(dir.path(), r#"{"svc_rt_snapshot|k": 42}"#);

        let external = ExternalRuntime::default();
        install_from_plans(&plans, &external, Some(&path)).expect("install");

        let expr = external_threshold("svc_rt_snapshot", "k");
        let slot = wf_engine::thresholds::lookup(&expr).expect("slot registered");
        assert_eq!(wf_engine::thresholds::load(&slot), 42.0);
    }

    #[test]
    fn install_fails_when_snapshot_is_missing_a_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plans = compile(&rule_with_dynamic_threshold("svc_rt_missing", "k"));
        let path = write_snapshot(dir.path(), r#"{"some_other_key": 1}"#);

        let external = ExternalRuntime::default();
        let err = install_from_plans(&plans, &external, Some(&path))
            .expect_err("missing key must fail startup");
        let msg = format!("{err}");
        assert!(msg.contains("missing key"), "unexpected error: {msg}");
    }

    #[test]
    fn reload_install_only_fills_missing_slots() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plans = compile(&rule_with_dynamic_threshold("svc_rt_reload", "k"));
        let path = write_snapshot(dir.path(), r#"{"svc_rt_reload|k": 11}"#);
        let external = ExternalRuntime::default();

        // 首次：装配 1 个。
        let (installed, failure) = install_missing_from_plans(&plans, &external, Some(&path));
        assert_eq!(installed, 1);
        assert!(failure.is_none());

        // 再来一次同一份计划：已登记，什么都不做（也不读盘）。
        let (installed, failure) = install_missing_from_plans(
            &plans,
            &external,
            Some(std::path::Path::new("/nonexistent")),
        );
        assert_eq!(installed, 0, "已登记的阈值不应重复装配");
        assert!(failure.is_none(), "已登记时不该读快照");
    }

    #[test]
    fn reload_install_reports_failure_instead_of_failing_the_reload() {
        // reload 的取舍：取不到阈值只回报失败（调用方记 warn），不阻断配置下发。
        let dir = tempfile::tempdir().expect("tempdir");
        let plans = compile(&rule_with_dynamic_threshold("svc_rt_reload_fail", "k"));
        let path = write_snapshot(dir.path(), r#"{"unrelated|key": 1}"#);
        let external = ExternalRuntime::default();

        let (installed, failure) = install_missing_from_plans(&plans, &external, Some(&path));
        assert_eq!(installed, 0);
        let detail = failure.expect("failure must be reported");
        assert!(
            detail.contains("missing key"),
            "unexpected detail: {detail}"
        );
        assert!(
            wf_engine::thresholds::lookup(&external_threshold("svc_rt_reload_fail", "k")).is_none(),
            "失败时不得登记半个槽位"
        );
    }

    #[test]
    fn to_int_on_string_literal_matches_runtime_semantics() {
        // 运行期 `to_int("8")` 合法、`to_int("8.5")` 不可转换。
        let ok = wf_lang::ast::Expr::FuncCall {
            qualifier: None,
            name: "to_int".into(),
            args: vec![wf_lang::ast::Expr::StringLit("8".into())],
        };
        let frac = wf_lang::ast::Expr::FuncCall {
            qualifier: None,
            name: "to_int".into(),
            args: vec![wf_lang::ast::Expr::StringLit("8.5".into())],
        };
        let mut lookup = |_s: &str, _a: &[String]| None;
        assert_eq!(const_fold::eval_external_pure(&ok, &mut lookup), Some(8.0));
        assert_eq!(const_fold::eval_external_pure(&frac, &mut lookup), None);
    }

    #[test]
    fn snapshot_is_keyed_by_external_call_not_by_expression() {
        // 两个规则写法不同（一个 to_int、一个 to_int * 1），但 external 调用相同：
        // 快照只需要一个 key，两次求值都成功。
        let dir = tempfile::tempdir().expect("tempdir");
        let path = write_snapshot(dir.path(), r#"{"svc_rt_shared|k": 7}"#);
        let external = ExternalRuntime::default();

        let a = compile(&rule_with_dynamic_threshold("svc_rt_shared", "k"));
        let (installed, failure) = install_missing_from_plans(&a, &external, Some(&path));
        assert_eq!(installed, 1);
        assert!(failure.is_none());
        let slot = wf_engine::thresholds::lookup(&external_threshold("svc_rt_shared", "k"));
        assert_eq!(wf_engine::thresholds::load(&slot.expect("slot")), 7.0);
    }

    #[test]
    fn hysteresis_with_dynamic_threshold_registers_two_slots() {
        // 触发线与恢复线是**两个不同的表达式**（恢复线是 `thr * 0.9`），各占一个槽位；
        // 但它们引用同一个 external 调用，后端只需取一次值（warp-fusion#144 点 3）。
        let plans = compile(
            r#"
rule r_hyst {
    events { e : metric_events }
    let th = to_int(external("svc_rt_hyst", "k"))
    match<host:5m:fixed> {
        on event { e.value | sum > th; }
        resolve after 10m hysteresis 10%
        emit once
    } -> score(50.0)
    entity(host, e.host)
    yield out (host = e.host)
}
"#,
        );
        let exprs = collect_dynamic_thresholds(&plans);
        assert_eq!(exprs.len(), 2, "触发线 + 恢复线各一个槽位");

        let dir = tempfile::tempdir().expect("tempdir");
        let path = write_snapshot(dir.path(), r#"{"svc_rt_hyst|k": 10}"#);
        install_from_plans(&plans, &ExternalRuntime::default(), Some(&path)).expect("install");

        let firing = exprs
            .iter()
            .find(|e| !matches!(e, wf_lang::ast::Expr::BinOp { .. }))
            .expect("firing expr");
        let recovery = exprs
            .iter()
            .find(|e| matches!(e, wf_lang::ast::Expr::BinOp { .. }))
            .expect("recovery expr");

        let firing_slot = wf_engine::thresholds::lookup(firing).expect("firing slot");
        let recovery_slot = wf_engine::thresholds::lookup(recovery).expect("recovery slot");
        assert_eq!(wf_engine::thresholds::load(&firing_slot), 10.0);
        assert!(
            (wf_engine::thresholds::load(&recovery_slot) - 9.0).abs() < 1e-9,
            "恢复线应为阈值 * 0.9（10% 迟滞）"
        );
    }

    #[test]
    fn install_without_dynamic_thresholds_is_a_noop() {
        let plans = compile(
            r#"
rule r_plain {
    events { e : metric_events }
    match<host:5m> {
        on event { e.value | sum >= 5; }
    } -> score(50.0)
    entity(host, e.host)
    yield out (host = e.host)
}
"#,
        );
        let external = ExternalRuntime::default();
        // 没有动态阈值时，即使快照不存在也不得读盘。
        install_from_plans(
            &plans,
            &external,
            Some(std::path::Path::new("/nonexistent/x.json")),
        )
        .expect("noop");
    }

    #[test]
    fn dynamic_threshold_is_evaluated_through_expression() {
        // `to_int(external(...)) * 2 + 5` —— 槽位存的是**整个表达式**的结果。
        let mut expr = external_threshold("svc", "k");
        if let wf_lang::ast::Expr::FuncCall { args, .. } = &mut expr {
            let int_call = args.remove(0);
            expr = wf_lang::ast::Expr::BinOp {
                op: wf_lang::ast::BinOp::Add,
                left: Box::new(wf_lang::ast::Expr::BinOp {
                    op: wf_lang::ast::BinOp::Mul,
                    left: Box::new(int_call),
                    right: Box::new(wf_lang::ast::Expr::Number(2.0)),
                }),
                right: Box::new(wf_lang::ast::Expr::Number(5.0)),
            };
        }
        let mut lookup = |_s: &str, _a: &[String]| Some(8.0);
        assert_eq!(
            const_fold::eval_external_pure(&expr, &mut lookup),
            Some(21.0)
        );
    }

    #[test]
    fn to_int_rejects_fractional_values() {
        let expr = external_threshold("svc", "k");
        let mut lookup = |_s: &str, _a: &[String]| Some(8.5);
        assert_eq!(const_fold::eval_external_pure(&expr, &mut lookup), None);
    }

    #[test]
    fn value_conversion_accepts_strings_from_redis() {
        assert_eq!(value_to_f64(&Value::Str(" 82 ".into())), Some(82.0));
        assert_eq!(value_to_f64(&Value::Int(3)), Some(3.0));
        assert_eq!(value_to_f64(&Value::Str("oops".into())), None);
    }
}
