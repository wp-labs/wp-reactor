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

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use orion_error::conversion::ToStructError;
use tokio_util::sync::CancellationToken;

use wf_config::{FusionMode, RuntimeConfig};
use wf_engine::match_engine::Value;
use wf_lang::ast::Expr;
use wf_lang::const_fold;
use wf_lang::plan::{BranchPlan, RulePlan, StepPlan};

use crate::error::{RuntimeReason, RuntimeResult};
use crate::external::ExternalRuntime;
use crate::metrics::RuntimeMetrics;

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
        let value = const_fold::eval_external_pure(expr, &mut lookup)
            .filter(|v| v.is_finite())
            .ok_or_else(|| {
                format!(
                    "dynamic threshold `{expr:?}` could not be evaluated (non-numeric, non-integral or non-finite)"
                )
            })?;
        wf_engine::thresholds::register(expr, value);
        if const_fold::is_dynamic_threshold(expr) {
            register_refreshable_threshold(expr);
        }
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
        Value::Float(f) if f.is_finite() => Some(*f),
        Value::Int(i) => Some(*i as f64),
        Value::Str(s) => s.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
        Value::Bool(_) => None,
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// P1: 后台异步定时刷新（docs/design/dynamic-thresholds.md §5 / §12）
// ---------------------------------------------------------------------------

/// 单个刷新周期的结果计数（按动态阈值表达式计，
/// 一个表达式对应的 `hysteresis` 派生槽位各算一条）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RefreshReport {
    pub updated: usize,
    pub failed: usize,
    pub skipped: usize,
}

/// 外部取值闭包；`None` / 非有限值都视为该 key 刷新失败（保留旧值）。
pub type ThresholdFetch = Arc<dyn Fn(&str, &[String]) -> Option<f64> + Send + Sync>;

/// 动态阈值表达式来源（生产为已登记槽位表；测试可注入固定表达式）。
pub type ThresholdExprSource = Arc<dyn Fn() -> Vec<Expr> + Send + Sync>;

/// 运行期阈值刷新是否启动，以及启动时的刷新间隔。
///
/// 设计 §4.4 / §6：只有 `daemon` 启定时器；`batch`/`replay` 不启动。
/// 给出 `--threshold-snapshot` 时禁止后台刷新，保持离线回放完全可复现。
/// 刷新间隔为 0 视为关闭（避免忙循环）。
pub(crate) fn threshold_refresh_interval(
    mode: FusionMode,
    runtime: &RuntimeConfig,
) -> Option<Duration> {
    if mode != FusionMode::Daemon {
        return None;
    }
    if runtime.thresholds_snapshot.is_some() {
        return None;
    }
    let interval = runtime.thresholds_refresh?.as_duration();
    if interval.is_zero() {
        return None;
    }
    Some(interval)
}

fn refreshable_registry() -> &'static Mutex<BTreeMap<String, Expr>> {
    static REGISTRY: OnceLock<Mutex<BTreeMap<String, Expr>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// 记录一个可定时刷新的动态阈值表达式（按槽位键去重）。
fn register_refreshable_threshold(expr: &Expr) {
    refreshable_registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(const_fold::threshold_slot_key(expr), expr.clone());
}

/// 当前进程已登记的全部动态阈值表达式（顺序稳定）。
pub fn registered_refreshable_thresholds() -> Vec<Expr> {
    refreshable_registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .values()
        .cloned()
        .collect()
}

/// 把可刷新表达式集合同步为「当前生效计划」里的动态阈值。
///
/// hot reload 应用后调用：移除被删除规则的旧表达式，加入新增规则的表达式，
/// 避免后台刷新任务持续为已下线的规则访问后端。
pub fn sync_refreshable_thresholds(plans: &[RulePlan]) {
    let exprs = collect_dynamic_thresholds(plans);
    let mut map = refreshable_registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.clear();
    for expr in exprs {
        map.insert(const_fold::threshold_slot_key(&expr), expr);
    }
}

fn external_fetch(external: &ExternalRuntime, service: &str, args: &[String]) -> Option<f64> {
    let arg_values: Vec<Value> = args.iter().map(|a| Value::Str(a.as_str().into())).collect();
    let raw = external.call(service, &arg_values)?;
    value_to_f64(&raw)
}

/// 一次刷新内部明细：除报告外，还保留 key 级成功/失败集，供退避状态更新。
struct RefreshDetail {
    report: RefreshReport,
    failed_keys: BTreeSet<String>,
    succeeded_keys: BTreeSet<String>,
}

/// 对给定的动态阈值表达式执行一次刷新（同步；调用方可放 `spawn_blocking`）。
///
/// - 同一外部 key 在一个周期内只取一次（跨表达式去重）；
/// - 任一 key 取不到 / 非有限值，依赖它的表达式保留旧槽位值并计入 `failed`；
/// - 求值成功后通过 [`wf_engine::thresholds::register`] 以 `Release` 原子更新槽位；
/// - 超过 `budget` 后剩余 key 跳过（计入 `skipped`，保留旧值，不算失败）。
pub fn refresh_exprs_once<F>(exprs: &[Expr], fetch: &F) -> RefreshReport
where
    F: Fn(&str, &[String]) -> Option<f64>,
{
    refresh_exprs_detail(exprs, fetch, None, &BTreeSet::new()).report
}

fn refresh_exprs_detail<F>(
    exprs: &[Expr],
    fetch: &F,
    budget: Option<Duration>,
    pre_skipped: &BTreeSet<String>,
) -> RefreshDetail
where
    F: Fn(&str, &[String]) -> Option<f64>,
{
    let mut report = RefreshReport::default();
    let mut failed_keys: BTreeSet<String> = BTreeSet::new();
    let mut succeeded_keys: BTreeSet<String> = BTreeSet::new();
    if exprs.is_empty() {
        return RefreshDetail {
            report,
            failed_keys,
            succeeded_keys,
        };
    }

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

    let start = Instant::now();
    let mut values: BTreeMap<String, f64> = BTreeMap::new();
    let mut skipped_keys: BTreeSet<String> = BTreeSet::new();
    for (key, (service, args)) in &calls {
        if pre_skipped.contains(key) {
            skipped_keys.insert(key.clone());
            continue;
        }
        if let Some(limit) = budget
            && start.elapsed() >= limit
        {
            skipped_keys.insert(key.clone());
            continue;
        }
        match fetch(service, args).filter(|v| v.is_finite()) {
            Some(value) => {
                values.insert(key.clone(), value);
                succeeded_keys.insert(key.clone());
            }
            None => {
                failed_keys.insert(key.clone());
                wf_warn!(
                    conf,
                    service = %service,
                    key = %key,
                    "dynamic threshold refresh failed; keeping previous value"
                );
            }
        }
    }

    for expr in exprs {
        let mut collected = Vec::new();
        const_fold::collect_external_calls(expr, &mut collected);
        let mut expr_failed = false;
        let mut expr_skipped = false;
        for call in &collected {
            let key = external_call_key(&call.service, &call.args);
            if failed_keys.contains(&key) {
                expr_failed = true;
            }
            if skipped_keys.contains(&key) {
                expr_skipped = true;
            }
        }
        if expr_failed {
            report.failed += 1;
            continue;
        }
        if expr_skipped {
            report.skipped += 1;
            continue;
        }

        let mut lookup = |service: &str, args: &[String]| -> Option<f64> {
            values.get(&external_call_key(service, args)).copied()
        };
        match const_fold::eval_external_pure(expr, &mut lookup) {
            Some(value) if value.is_finite() => {
                wf_engine::thresholds::register(expr, value);
                report.updated += 1;
            }
            _ => {
                report.failed += 1;
                wf_warn!(
                    conf,
                    threshold = ?expr,
                    "dynamic threshold refresh produced an invalid value; keeping previous value"
                );
            }
        }
    }
    RefreshDetail {
        report,
        failed_keys,
        succeeded_keys,
    }
}

/// 单 key 连续失败退避状态（设计 §5 保护措施 4）：
/// 失败延迟 1× → 2× → 4× …（以刷新间隔为基准，上限 60s）；
/// 恢复成功时清除状态并打 INFO。
#[derive(Default)]
struct RefreshBackoff {
    consecutive_failures: BTreeMap<String, u32>,
    retry_after: BTreeMap<String, Instant>,
}

impl RefreshBackoff {
    fn keys_to_skip(&self, now: Instant) -> BTreeSet<String> {
        self.retry_after
            .iter()
            .filter(|(_, after)| **after > now)
            .map(|(key, _)| key.clone())
            .collect()
    }

    fn record(&mut self, detail: &RefreshDetail, now: Instant, interval: Duration) {
        for key in &detail.succeeded_keys {
            if self.consecutive_failures.remove(key).is_some() {
                self.retry_after.remove(key);
                wf_info!(
                    conf,
                    key = %key,
                    "dynamic threshold refresh recovered"
                );
            }
        }
        for key in &detail.failed_keys {
            let failures = self.consecutive_failures.entry(key.clone()).or_insert(0);
            *failures = failures.saturating_add(1);
            let delay = backoff_delay(interval, *failures);
            self.retry_after.insert(key.clone(), now + delay);
        }
    }
}

fn backoff_delay(interval: Duration, failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(6);
    let factor = 1u32 << shift;
    interval.saturating_mul(factor).min(Duration::from_secs(60))
}

/// 重刷当前计划中的全部动态阈值槽位（hot reload 增量刷新用）。
///
/// 失败只保留旧值并返回计数，不阻断 reload。
pub fn refresh_plan_thresholds(plans: &[RulePlan], external: &ExternalRuntime) -> RefreshReport {
    refresh_plan_thresholds_with(plans, &|service: &str, args: &[String]| {
        external_fetch(external, service, args)
    })
}

fn refresh_plan_thresholds_with<F>(plans: &[RulePlan], fetch: &F) -> RefreshReport
where
    F: Fn(&str, &[String]) -> Option<f64>,
{
    let exprs = collect_dynamic_thresholds(plans);
    refresh_exprs_once(&exprs, fetch)
}

/// 启动后台定时刷新任务（daemon + 配置了 `thresholds_refresh` 且无快照）。
///
/// 每周期：
/// 1. 等待「间隔 ±10% 抖动」；
/// 2. 在 `spawn_blocking` 中拉取并更新所有已登记槽位（不占 tokio worker）；
/// 3. 单次 Tick 有总预算 `min(interval/2, 1s)`，超预算跳过剩余 key；
/// 4. 响应 `CancellationToken`（优雅停机）。
pub async fn run_threshold_refresh(
    interval: Duration,
    external: Arc<ExternalRuntime>,
    metrics: Option<Arc<RuntimeMetrics>>,
    cancel: CancellationToken,
) {
    let fetch: ThresholdFetch =
        Arc::new(move |service: &str, args: &[String]| external_fetch(&external, service, args));
    let source: ThresholdExprSource = Arc::new(registered_refreshable_thresholds);
    run_threshold_refresh_with(interval, source, fetch, metrics, cancel, true).await;
}

pub(crate) async fn run_threshold_refresh_with(
    interval: Duration,
    source: ThresholdExprSource,
    fetch: ThresholdFetch,
    metrics: Option<Arc<RuntimeMetrics>>,
    cancel: CancellationToken,
    jitter: bool,
) {
    if interval.is_zero() {
        return;
    }
    let budget = refresh_budget(interval);
    let mut backoff = RefreshBackoff::default();
    loop {
        let delay = if jitter {
            jittered_interval(interval)
        } else {
            interval
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(delay) => {}
        }
        if cancel.is_cancelled() {
            break;
        }

        let exprs = source();
        if exprs.is_empty() {
            continue;
        }
        let pre_skipped = backoff.keys_to_skip(Instant::now());
        let fetch = Arc::clone(&fetch);
        let mut join = tokio::task::spawn_blocking(move || {
            refresh_exprs_detail(
                &exprs,
                &|s: &str, a: &[String]| fetch(s, a),
                Some(budget),
                &pre_skipped,
            )
        });
        let detail = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            res = &mut join => match res {
                Ok(detail) => detail,
                Err(error) => {
                    wf_warn!(
                        conf,
                        error = %error,
                        "dynamic threshold refresh task failed"
                    );
                    if let Some(metrics) = &metrics {
                        metrics.inc_threshold_refresh_err(1);
                    }
                    continue;
                }
            },
        };
        let report = detail.report;
        backoff.record(&detail, Instant::now(), interval);
        if let Some(metrics) = &metrics {
            if report.updated > 0 {
                metrics.inc_threshold_refresh_ok(report.updated as u64);
            }
            if report.failed > 0 {
                metrics.inc_threshold_refresh_err(report.failed as u64);
            }
        }
        if report.skipped > 0 {
            wf_warn!(
                conf,
                skipped = report.skipped,
                "dynamic threshold refresh skipped entries; they keep previous values"
            );
        }
    }
}

fn refresh_budget(interval: Duration) -> Duration {
    let half = interval / 2;
    if half.is_zero() {
        interval
    } else {
        half.min(Duration::from_secs(1))
    }
}

/// ±10% 抖动，避开多个阈值/实例同相位刷新。
///
/// 不引入额外随机依赖：用系统时间亚秒纳秒作为伪随机源。
fn jittered_interval(base: Duration) -> Duration {
    const JITTER: f64 = 0.10;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    // 0.0 ..= 0.2 in 1/10000 steps -> factor in [0.9, 1.1]
    let offset = (nanos % 2001) as f64 / 10_000.0;
    let factor = (1.0 - JITTER) + offset;
    base.mul_f64(factor)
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

    // -----------------------------------------------------------------------
    // P1 后台刷新 / 失败降级 / 迟滞联动 / 停机取消
    // -----------------------------------------------------------------------

    use std::sync::atomic::{AtomicU64 as TestAtomicU64, AtomicUsize, Ordering as TestOrdering};

    use wf_config::{FusionMode, RuntimeConfig};

    fn runtime_config(extra: &str) -> RuntimeConfig {
        let text = format!(
            r#"
rule_exec_timeout = "10s"
schemas = "*.wfs"
rules = "*.wfl"
{extra}
"#
        );
        toml::from_str(&text).expect("parse RuntimeConfig")
    }

    fn bits(v: f64) -> u64 {
        v.to_bits()
    }

    const FAIL_BITS: u64 = u64::MAX;

    fn hysteresis_rule(service: &str, key: &str) -> String {
        format!(
            r#"
rule r_dyn_hyst {{
    events {{ e : metric_events }}
    let th = to_int(external("{service}", "{key}"))
    match<host:5m:fixed> {{
        on event {{ e.value | sum > th; }}
        resolve after 10m hysteresis 10%
        emit once
    }} -> score(50.0)
    entity(host, e.host)
    yield out (host = e.host)
}}
"#
        )
    }

    fn split_firing_recovery(
        exprs: &[wf_lang::ast::Expr],
    ) -> (&wf_lang::ast::Expr, &wf_lang::ast::Expr) {
        let firing = exprs
            .iter()
            .find(|e| !matches!(e, wf_lang::ast::Expr::BinOp { .. }))
            .expect("firing expr");
        let recovery = exprs
            .iter()
            .find(|e| matches!(e, wf_lang::ast::Expr::BinOp { .. }))
            .expect("recovery expr");
        (firing, recovery)
    }

    #[test]
    fn refresh_gating_respects_mode_and_snapshot() {
        let cfg = runtime_config(r#"thresholds_refresh = "30s""#);
        assert_eq!(
            threshold_refresh_interval(FusionMode::Daemon, &cfg),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            threshold_refresh_interval(FusionMode::Batch, &cfg),
            None,
            "batch/replay 不得启动后台刷新"
        );

        let with_snapshot =
            runtime_config("thresholds_refresh = \"30s\"\nthresholds_snapshot = \"snap.json\"");
        assert_eq!(
            threshold_refresh_interval(FusionMode::Daemon, &with_snapshot),
            None,
            "snapshot 模式禁止后台刷新"
        );

        let disabled = runtime_config("");
        assert_eq!(
            threshold_refresh_interval(FusionMode::Daemon, &disabled),
            None
        );

        let zero = runtime_config(r#"thresholds_refresh = "0s""#);
        assert_eq!(threshold_refresh_interval(FusionMode::Daemon, &zero), None);
    }

    #[test]
    fn refresh_keeps_previous_value_on_failure_and_recovers() {
        let expr = external_threshold("svc_rt_refresh_fail", "k");
        wf_engine::thresholds::register(&expr, 10.0);
        let slot = wf_engine::thresholds::lookup(&expr).expect("slot");
        let exprs = vec![expr];

        let source = TestAtomicU64::new(FAIL_BITS);
        let fetch = |_s: &str, _a: &[String]| -> Option<f64> {
            let bits = source.load(TestOrdering::SeqCst);
            (bits != FAIL_BITS).then(|| f64::from_bits(bits))
        };

        // 后端不可用：保留旧值、计失败。
        let report = refresh_exprs_once(&exprs, &fetch);
        assert_eq!((report.updated, report.failed), (0, 1));
        assert_eq!(wf_engine::thresholds::load(&slot), 10.0);

        // NaN / Inf / 非整值（to_int）同样视为非法值，保留旧值。
        source.store(bits(f64::NAN), TestOrdering::SeqCst);
        assert_eq!(refresh_exprs_once(&exprs, &fetch).failed, 1);
        assert_eq!(wf_engine::thresholds::load(&slot), 10.0);
        source.store(bits(f64::INFINITY), TestOrdering::SeqCst);
        assert_eq!(refresh_exprs_once(&exprs, &fetch).failed, 1);
        assert_eq!(wf_engine::thresholds::load(&slot), 10.0);
        source.store(bits(8.5), TestOrdering::SeqCst);
        assert_eq!(refresh_exprs_once(&exprs, &fetch).failed, 1);
        assert_eq!(wf_engine::thresholds::load(&slot), 10.0);

        // 恢复连通后自动追平。
        source.store(bits(15.0), TestOrdering::SeqCst);
        let report = refresh_exprs_once(&exprs, &fetch);
        assert_eq!((report.updated, report.failed), (1, 0));
        assert_eq!(wf_engine::thresholds::load(&slot), 15.0);
    }

    #[test]
    fn refresh_plan_updates_existing_hysteresis_slots() {
        // 热重载的「既有槽位增量刷新」：两个槽位（触发线 + 迟滞派生恢复线）
        // 都按外部新值刷新，而不是只补未登记 key。
        let plans = compile(&hysteresis_rule("svc_rt_plan_refresh", "k"));
        let exprs = collect_dynamic_thresholds(&plans);
        assert_eq!(exprs.len(), 2);
        for expr in &exprs {
            wf_engine::thresholds::register(expr, 1.0);
        }
        let (firing, recovery) = split_firing_recovery(&exprs);

        let source = TestAtomicU64::new(bits(10.0));
        let fetch = |_s: &str, _a: &[String]| -> Option<f64> {
            Some(f64::from_bits(source.load(TestOrdering::SeqCst)))
        };
        let report = refresh_plan_thresholds_with(&plans, &fetch);
        assert_eq!((report.updated, report.failed), (2, 0));
        let firing_slot = wf_engine::thresholds::lookup(firing).expect("firing");
        let recovery_slot = wf_engine::thresholds::lookup(recovery).expect("recovery");
        assert_eq!(wf_engine::thresholds::load(&firing_slot), 10.0);
        assert!((wf_engine::thresholds::load(&recovery_slot) - 9.0).abs() < 1e-9);

        source.store(bits(20.0), TestOrdering::SeqCst);
        let report = refresh_plan_thresholds_with(&plans, &fetch);
        assert_eq!((report.updated, report.failed), (2, 0));
        assert_eq!(wf_engine::thresholds::load(&firing_slot), 20.0);
        assert!((wf_engine::thresholds::load(&recovery_slot) - 18.0).abs() < 1e-9);
    }

    fn threshold_metric_value(metrics: &RuntimeMetrics, label: &str) -> u64 {
        metrics
            .snapshot()
            .to_records()
            .into_iter()
            .find(|r| {
                r.stage == "threshold"
                    && r.name == "refresh_total"
                    && r.label.as_deref() == Some(label)
            })
            .and_then(|r| r.value.as_u64())
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn background_refresh_updates_hysteresis_degrades_and_cancels() {
        let plans = compile(&hysteresis_rule("svc_rt_loop", "k"));
        let exprs = collect_dynamic_thresholds(&plans);
        let (firing, recovery) = split_firing_recovery(&exprs);
        let firing_slot = wf_engine::thresholds::register(firing, 1.0);
        let recovery_slot = wf_engine::thresholds::register(recovery, 1.0);

        let source_value = Arc::new(TestAtomicU64::new(bits(10.0)));
        let calls = Arc::new(AtomicUsize::new(0));
        let value_for_fetch = Arc::clone(&source_value);
        let calls_for_fetch = Arc::clone(&calls);
        let fetch: ThresholdFetch = Arc::new(move |_s: &str, _a: &[String]| -> Option<f64> {
            calls_for_fetch.fetch_add(1, TestOrdering::SeqCst);
            let bits = value_for_fetch.load(TestOrdering::SeqCst);
            (bits != FAIL_BITS).then(|| f64::from_bits(bits))
        });
        let exprs_for_source = exprs.clone();
        let source: ThresholdExprSource = Arc::new(move || exprs_for_source.clone());
        let metrics = Arc::new(RuntimeMetrics::new(&[], &[], &[], BTreeMap::new()));
        let cancel = CancellationToken::new();

        let handle = tokio::spawn(run_threshold_refresh_with(
            Duration::from_millis(10),
            source,
            fetch,
            Some(Arc::clone(&metrics)),
            cancel.clone(),
            false,
        ));

        // 1. 成功刷新：触发线 + 迟滞派生恢复线都更新。
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if (wf_engine::thresholds::load(&firing_slot) - 10.0).abs() < 1e-9
                    && (wf_engine::thresholds::load(&recovery_slot) - 9.0).abs() < 1e-9
                    && threshold_metric_value(&metrics, "ok") >= 2
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("initial background refresh happened");
        assert!(threshold_metric_value(&metrics, "ok") >= 2);

        // 2. 外部依赖短暂不可用：保留上次有效阈值 + err 指标。
        source_value.store(FAIL_BITS, TestOrdering::SeqCst);
        let calls_before_failure = calls.load(TestOrdering::SeqCst);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if calls.load(TestOrdering::SeqCst) > calls_before_failure
                    && threshold_metric_value(&metrics, "err") >= 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("failure tick happened");
        assert_eq!(wf_engine::thresholds::load(&firing_slot), 10.0);
        assert!((wf_engine::thresholds::load(&recovery_slot) - 9.0).abs() < 1e-9);
        assert!(threshold_metric_value(&metrics, "err") >= 1);

        // 3. 恢复连通：自动追平新值。
        source_value.store(bits(20.0), TestOrdering::SeqCst);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if (wf_engine::thresholds::load(&firing_slot) - 20.0).abs() < 1e-9
                    && (wf_engine::thresholds::load(&recovery_slot) - 18.0).abs() < 1e-9
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("background refresh recovered");
        assert_eq!(wf_engine::thresholds::load(&firing_slot), 20.0);
        assert!((wf_engine::thresholds::load(&recovery_slot) - 18.0).abs() < 1e-9);

        // 4. 优雅停机：取消后任务及时退出，且不再触发外部调用。
        cancel.cancel();
        tokio::time::timeout(Duration::from_millis(500), handle)
            .await
            .expect("refresh task exits on cancel")
            .expect("join");
        let calls_after_cancel = calls.load(TestOrdering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(
            calls.load(TestOrdering::SeqCst),
            calls_after_cancel,
            "cancelled task must stop fetching"
        );
    }

    #[tokio::test]
    async fn background_refresh_cancels_promptly_with_long_interval() {
        let expr = external_threshold("svc_rt_loop_cancel", "k");
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetch = Arc::clone(&calls);
        let fetch: ThresholdFetch = Arc::new(move |_s: &str, _a: &[String]| -> Option<f64> {
            calls_for_fetch.fetch_add(1, TestOrdering::SeqCst);
            Some(1.0)
        });
        let source: ThresholdExprSource = Arc::new(move || vec![expr.clone()]);
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(run_threshold_refresh_with(
            Duration::from_secs(60),
            source,
            fetch,
            None,
            cancel.clone(),
            true,
        ));
        tokio::time::sleep(Duration::from_millis(20)).await;
        cancel.cancel();
        tokio::time::timeout(Duration::from_millis(500), handle)
            .await
            .expect("long-interval task exits on cancel")
            .expect("join");
        assert_eq!(
            calls.load(TestOrdering::SeqCst),
            0,
            "task should exit while sleeping"
        );
    }

    #[test]
    fn refresh_deduplicates_external_calls_across_expressions() {
        let plans = compile(&hysteresis_rule("svc_rt_refresh_dedupe", "k"));
        let exprs = collect_dynamic_thresholds(&plans);
        assert_eq!(exprs.len(), 2);
        let calls = AtomicUsize::new(0);
        let fetch = |_s: &str, _a: &[String]| -> Option<f64> {
            calls.fetch_add(1, TestOrdering::SeqCst);
            Some(10.0)
        };
        let report = refresh_exprs_once(&exprs, &fetch);
        assert_eq!((report.updated, report.failed), (2, 0));
        assert_eq!(
            calls.load(TestOrdering::SeqCst),
            1,
            "同一 external key 在同一周期内只取一次"
        );
    }

    #[test]
    fn refresh_skips_remaining_keys_when_budget_exceeded() {
        let a = external_threshold("svc_rt_budget", "a");
        let b = external_threshold("svc_rt_budget", "b");
        let slot_a = wf_engine::thresholds::register(&a, 1.0);
        let slot_b = wf_engine::thresholds::register(&b, 1.0);

        let fetch = |_s: &str, args: &[String]| -> Option<f64> {
            if args.first().map(String::as_str) == Some("a") {
                std::thread::sleep(Duration::from_millis(20));
            }
            Some(5.0)
        };
        let exprs = vec![a, b];
        let detail = refresh_exprs_detail(
            &exprs,
            &fetch,
            Some(Duration::from_millis(5)),
            &BTreeSet::new(),
        );
        assert_eq!(
            (
                detail.report.updated,
                detail.report.failed,
                detail.report.skipped
            ),
            (1, 0, 1),
            "第一个 key 超预算后剩余 key 应跳过并保留旧值"
        );
        assert_eq!(wf_engine::thresholds::load(&slot_a), 5.0);
        assert_eq!(wf_engine::thresholds::load(&slot_b), 1.0);
    }

    #[test]
    fn refresh_backoff_grows_caps_and_resets_on_recovery() {
        fn detail(failed: &[&str], succeeded: &[&str]) -> RefreshDetail {
            RefreshDetail {
                report: RefreshReport {
                    updated: succeeded.len(),
                    failed: failed.len(),
                    skipped: 0,
                },
                failed_keys: failed.iter().map(|s| s.to_string()).collect(),
                succeeded_keys: succeeded.iter().map(|s| s.to_string()).collect(),
            }
        }

        let interval = Duration::from_millis(100);
        let mut backoff = RefreshBackoff::default();
        let t0 = Instant::now();

        let first = detail(&["svc|k"], &[]);
        backoff.record(&first, t0, interval);
        assert_eq!(backoff.retry_after["svc|k"], t0 + interval);
        assert!(backoff.keys_to_skip(t0).contains("svc|k"));
        assert!(!backoff.keys_to_skip(t0 + interval).contains("svc|k"));

        // 连续失败：退避 2×。
        let t1 = t0 + interval;
        backoff.record(&first, t1, interval);
        assert_eq!(backoff.retry_after["svc|k"], t1 + interval * 2);
        assert!(backoff.keys_to_skip(t1 + interval).contains("svc|k"));
        assert!(!backoff.keys_to_skip(t1 + interval * 2).contains("svc|k"));

        // 持续失败：上限 60s。
        let t2 = t1 + interval * 2;
        for _ in 0..10 {
            backoff.record(&first, t2, interval);
        }
        assert!(backoff.retry_after["svc|k"] <= t2 + Duration::from_secs(60));

        // 恢复成功：清除退避状态。
        let ok = detail(&[], &["svc|k"]);
        backoff.record(&ok, t2 + Duration::from_secs(60), interval);
        assert!(!backoff.consecutive_failures.contains_key("svc|k"));
        assert!(!backoff.retry_after.contains_key("svc|k"));
        assert!(
            !backoff
                .keys_to_skip(t2 + Duration::from_secs(60))
                .contains("svc|k")
        );
    }

    #[test]
    fn refresh_pre_skipped_key_keeps_value_without_extra_call_or_failure() {
        let expr = external_threshold("svc_rt_preskip", "k");
        let slot = wf_engine::thresholds::register(&expr, 7.0);
        let pre_skipped: BTreeSet<String> = BTreeSet::from(["svc_rt_preskip|k".to_string()]);
        let calls = AtomicUsize::new(0);
        let fetch = |_s: &str, _a: &[String]| -> Option<f64> {
            calls.fetch_add(1, TestOrdering::SeqCst);
            Some(9.0)
        };
        let detail = refresh_exprs_detail(&[expr], &fetch, None, &pre_skipped);
        assert_eq!(
            calls.load(TestOrdering::SeqCst),
            0,
            "退避中的 key 不应再调用外部"
        );
        assert_eq!(
            (
                detail.report.updated,
                detail.report.failed,
                detail.report.skipped
            ),
            (0, 0, 1)
        );
        assert_eq!(wf_engine::thresholds::load(&slot), 7.0);
    }
}
