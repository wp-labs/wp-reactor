//! 引擎任务组构造与启动接线：把 runtime 各任务（receiver / window /
//! evictor / rules / alert / metrics …）按配置实例化并拉起，处理启动参数与
//! 传播；生命周期编排见 `lifecycle/mod.rs`。

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64};
use std::time::Duration;

use orion_error::conversion::SourceErr;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use wf_config::FusionConfig;
use wf_engine::match_engine::{CepStateMachine, SharedLimits};
use wf_engine::sink::SinkDispatcher;
use wf_engine::window::{
    EvictionGate, Evictor, Router, RulePush, WINDOW_CHANNEL_DEPTH, WindowAppendReport,
    WindowMailbox, WindowMsg, WindowRegistry, run_window_actor,
};
use wf_lang::ast::Expr;
use wf_lang::plan::RulePlan;

/// Bounded capacity of each rule push channel (a channel carries whole batches
/// of parsed events, `Arc<Vec<Arc<Event>>>`). A full channel blocks the
/// window actor's broadcast — backpressure — instead of buffering unboundedly
/// (50M sustained inject grew RSS to ~13GB with unbounded channels).
///
/// Tuning note (q5 100M freeze, ISSUE_q5_100m_freeze.md): the window actor is
/// a single writer that, per batch, `join_sends` a 30-way broadcast to every
/// rule channel. If ANY rule task pauses transiently (GC / lock contention /
/// residual `recalibrate_memory` scan), its channel fills and the actor's
/// broadcast blocks — stalling *all* window commits, which then backs up the
/// mailbox, exhausts the byte budget, and stops the receiver, so
/// `append_total` can never reach TOTAL (the ~99M tail freeze). A deeper
/// channel lets the actor absorb a transient pause without stalling; it is
/// memory-bounded because each queued `RulePush` keeps its `Arc<RecordBatch>`
/// alive until the (slow) rule task consumes it. 256 (~3.5s of backlog at the
/// q5 ingest rate) covers transient pauses without the unbounded-channel RSS
/// blow-up; raise further only if a *sustained* single-shard skew is observed.
pub(crate) const RULE_CHANNEL_CAPACITY: usize = 64;
use wf_lang::ast::FieldRef;

use crate::alert_task;
use crate::engine_task::{
    BatchDrain, ConvCloseBatch, ConvShardSink, ConvStageConfig, RuleTaskConfig, StatsTaskConfig,
    WindowSource, run_conv_stage_task, run_rule_task, run_stats_task,
};
use crate::error::{RuntimeReason, RuntimeResult};
use crate::evictor_task;
use crate::metrics::{MetricsRecord, MonRecv, RuntimeMetrics, run_metrics_task};
use wp_model_core::model::{DataRecord, DataType, Field, FieldStorage, Value};

use super::types::{RunRule, RunRuleKind, TaskGroup};

#[path = "spawn_receiver.rs"]
mod receiver;

pub(super) use receiver::spawn_receiver_task;
#[path = "spawn_metrics.rs"]
mod metrics;

pub(super) use metrics::{metrics_record_to_data_record, spawn_metrics_task};

// 仅测试（spawn_coverage* / mod tests）消费的 receiver 组 helper——lib 构建无生产
// 使用，`#[allow(unused_imports)]` 组合（StatsBucket / accumulate_* 先例）。
#[allow(unused_imports)]
use receiver::{
    register_builtin_external_sources, resolve_connector_kind, resolve_source_path,
    source_data_format, source_param_to_json, source_stream_tag,
};

// ---------------------------------------------------------------------------
// Phase 2: task spawn helpers — each creates channel + spawns task
// ---------------------------------------------------------------------------

/// Spawn the alert pipeline: one bounded channel + consumer task per
/// [`alert_task::ALERT_CONSUMERS`]. Rule tasks round-robin their emits across
/// the returned senders so output processing is not capped by a single
/// consumer. Returns (alert_txs, task_group).
pub(super) fn spawn_alert_task(
    dispatcher: Arc<SinkDispatcher>,
    metrics: Option<Arc<RuntimeMetrics>>,
    cancel: CancellationToken,
) -> (Arc<alert_task::SinkFanout>, TaskGroup) {
    let mut group = TaskGroup::new("alert");
    let mut by_sink = HashMap::new();

    // Error sinks first: their senders feed the escalation list.
    let mut error_txs: Vec<mpsc::Sender<alert_task::AlertBatch>> = Vec::new();
    for sink in dispatcher.error_sinks() {
        let (tx, rx) = mpsc::channel::<alert_task::AlertBatch>(alert_task::SINK_CHANNEL_CAPACITY);
        error_txs.push(tx);
        let sink = Arc::clone(sink);
        let metrics = metrics.clone();
        let cancel = cancel.child_token();
        group.push(tokio::spawn(async move {
            alert_task::run_sink_consumer(0, rx, sink, Arc::new(Vec::new()), metrics, cancel).await;
            Ok(())
        }));
    }
    let error_txs = Arc::new(error_txs);

    // Regular + default sinks (everything except error and monitor).
    let error_ptrs: HashSet<usize> = dispatcher
        .error_sinks()
        .iter()
        .map(|s| Arc::as_ptr(s) as usize)
        .collect();
    let monitor_ptrs: HashSet<usize> = dispatcher
        .monitor_sinks()
        .iter()
        .map(|s| Arc::as_ptr(s) as usize)
        .collect();
    for sink in dispatcher.all_sinks() {
        let ptr = Arc::as_ptr(sink) as usize;
        if error_ptrs.contains(&ptr) || monitor_ptrs.contains(&ptr) {
            continue;
        }
        // Parallel writers (sink group `parallel`): one bounded channel + one
        // consumer per writer, so the alert fan-out is not capped by a single
        // consumer draining every record serially.
        let writers = sink.parallel.max(1);
        let mut senders = Vec::with_capacity(writers);
        for worker in 0..writers {
            let (tx, rx) =
                mpsc::channel::<alert_task::AlertBatch>(alert_task::SINK_CHANNEL_CAPACITY);
            senders.push(tx);
            let sink = Arc::clone(sink);
            let error_txs = Arc::clone(&error_txs);
            let metrics = metrics.clone();
            let cancel = cancel.child_token();
            group.push(tokio::spawn(async move {
                alert_task::run_sink_consumer(worker, rx, sink, error_txs, metrics, cancel).await;
                Ok(())
            }));
        }
        by_sink.insert(ptr, senders);
    }

    let fanout = Arc::new(alert_task::SinkFanout::new(by_sink, dispatcher));
    (fanout, group)
}

/// Floor for the per-window actor channel byte budget — smaller values would
/// stall the pipeline on even one modest batch.
const MIN_WINDOW_BUFFER_BYTES: usize = 4 * 1024 * 1024;

/// Spawn one single-writer actor per window plus its bounded mailbox, and
/// register the mailboxes on the router (subscription model: each window
/// "subscribes" to its stream's parse output via the channel).
///
/// Must run **before** the parse pool and rule tasks spawn: the parse pool
/// switches to direct dispatch as soon as any mailbox is registered, and rule
/// emits must find the mailboxes in place.
///
/// The per-window byte budget (`runtime.window_buffer_bytes`, default
/// 64 MiB) is the explicit backpressure that replaces the removed window
/// write lock's implicit serialization: in-flight bytes per window are
/// bounded by construction instead of by lock queueing.
pub(super) fn spawn_window_actors(
    config: &FusionConfig,
    router: &Arc<Router>,
    gate: Arc<EvictionGate>,
    cancel: CancellationToken,
    metrics: Option<Arc<RuntimeMetrics>>,
) -> TaskGroup {
    let buffer_bytes = config
        .runtime
        .window_buffer_bytes
        .max(MIN_WINDOW_BUFFER_BYTES);
    let mut group = TaskGroup::new("window_actors");

    let report: WindowAppendReport = match &metrics {
        Some(m) => {
            let m = Arc::clone(m);
            Arc::new(move |window, rows, late| m.report_window_append(window, rows, late))
        }
        None => Arc::new(|_, _, _| {}),
    };

    let fanout = Arc::clone(router.fanout());
    for name in router.registry().window_names() {
        let Some(win) = router.registry().get_window(&name) else {
            continue;
        };
        let Some(notify) = router.registry().get_notifier(&name) else {
            continue;
        };
        let (tx, rx) = mpsc::channel::<WindowMsg>(WINDOW_CHANNEL_DEPTH);
        router.register_mailbox(
            &name,
            WindowMailbox {
                tx,
                budget: Arc::new(tokio::sync::Semaphore::new(buffer_bytes)),
                budget_bytes: buffer_bytes,
            },
        );
        let name: Arc<str> = Arc::from(name.as_str());
        let report = Arc::clone(&report);
        let fanout = Arc::clone(&fanout);
        let gate = Arc::clone(&gate);
        let cancel = cancel.child_token();
        group.push(tokio::spawn(async move {
            run_window_actor(
                name,
                win,
                Arc::clone(&gate),
                fanout,
                notify,
                rx,
                cancel,
                Some(report),
            )
            .await;
            Ok(())
        }));
    }

    group
}

/// Spawn the periodic dynamic-threshold refresh task（P1，daemon）。
///
/// 刷新周期 / 启停条件由 [`crate::thresholds::threshold_refresh_interval`] 判定；
/// 任务在 `CancellationToken` 取消时退出（优雅停机）。
pub(super) fn spawn_threshold_refresh_task(
    interval: Duration,
    external: Arc<crate::external::ExternalRuntime>,
    metrics: Option<Arc<RuntimeMetrics>>,
    cancel: CancellationToken,
) -> TaskGroup {
    let mut group = TaskGroup::new("threshold_refresh");
    group.push(tokio::spawn(async move {
        crate::thresholds::run_threshold_refresh(interval, external, metrics, cancel).await;
        Ok(())
    }));
    group
}

/// Spawn the periodic provider-window refresh task（S2-M3b，daemon）——规格经
/// `provider_refresh::take_specs()` 取出（bootstrap 注册）；空规格 = 空任务组。
pub(super) fn spawn_provider_refresh_task(
    router: &Arc<Router>,
    cancel: CancellationToken,
) -> TaskGroup {
    let router = Arc::clone(router);
    let mut group = TaskGroup::new("provider_refresh");
    group.push(tokio::spawn(async move {
        crate::lifecycle::provider_refresh::run_provider_refresh(router, cancel).await;
        Ok(())
    }));
    group
}

/// Spawn the periodic window evictor task.
pub(super) fn spawn_evictor_task(
    config: &FusionConfig,
    router: &Arc<Router>,
    gate: Arc<EvictionGate>,
    cancel: CancellationToken,
    metrics: Option<Arc<RuntimeMetrics>>,
) -> TaskGroup {
    let evictor = Evictor::new(Arc::clone(&gate));
    let evict_interval = config.window_defaults.evict_interval.as_duration();
    let router = Arc::clone(router);
    let mut group = TaskGroup::new("evictor");
    group.push(tokio::spawn(async move {
        evictor_task::run_evictor(evictor, router, evict_interval, cancel, metrics).await;
        Ok(())
    }));
    group
}

/// Register one consumption-progress slot per consumed window for a rule
/// task (see [`wf_engine::window::WindowProgress`]).
///
/// The task acks `seq + 1` per processed batch; time-based eviction only
/// removes batches every live consumer has acked, so sweeps can no longer
/// drop unconsumed data.
/// stats spill 文件路径（M4）: `WF_SPILL_DIR`（默认 `spill`）下的
/// `spill_{rule}_{pid}{_shard}.rb`。生命周期：窗口 close 后 `cleanup` 删除,
/// 下一窗口复用同一路径（create 删旧建新）; 崩溃残留由启动清理删除（设计
/// §8 时机③）。
/// `shard`：key 分片时每片独立文件（分片 executor 各自独立 spill）。
fn spill_file_path(rule_name: &str, shard: Option<usize>) -> PathBuf {
    let dir = std::env::var("WF_SPILL_DIR").unwrap_or_else(|_| "spill".to_string());
    let dir_path = Path::new(&dir);
    if let Err(e) = std::fs::create_dir_all(dir_path) {
        log::warn!("spill 目录创建失败 {}: {e}", dir_path.display());
    }
    let safe: String = rule_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    match shard {
        Some(s) => dir_path.join(format!("spill_{safe}_{}_{s}.rb", std::process::id())),
        None => dir_path.join(format!("spill_{safe}_{}.rb", std::process::id())),
    }
}

/// 清理指定目录下的 spill 残留文件（设计 §8 时机③ 的核心逻辑; 目录参数便于
/// 单测）。删除 `spill_*.rb` / `spill_*.rbr`（redb 库 + 侧车 WAL），其余文件
/// 与子目录不动。返回删除的文件数。
fn cleanup_leftover_spill_files_in(dir: &std::path::Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0; // 目录不存在 = 无残留
    };
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_spill_file =
            name.starts_with("spill_") && (name.ends_with(".rb") || name.ends_with(".rbr"));
        if !is_spill_file {
            continue;
        }
        // 只删普通文件——目录/符号链接不碰（remove_file 对目录会失败告警）。
        let is_file = entry.file_type().map(|t| t.is_file()).unwrap_or(false);
        if !is_file {
            continue;
        }
        match std::fs::remove_file(entry.path()) {
            Ok(()) => removed += 1,
            Err(e) => log::warn!("spill 启动清理失败 {}: {e}", entry.path().display()),
        }
    }
    removed
}

/// 启动清理崩溃残留的 spill 文件（设计 §8 时机③）: `WF_SPILL_DIR`（默认
/// `spill`）下的 `spill_*.rb/.rbr` 一并删除——残留 = 旧窗口未 close 完（或
/// cleanup rm 失败）的临时缓冲, 无保留价值（spill 无持久化语义, 重启 =
/// 重新 ingest）。由 [`crate::lifecycle::Reactor::start`] 最早调用。
///
/// 假定每个 `WF_SPILL_DIR` 只有一个引擎实例——多实例共用同一目录时应为各
/// 实例配置独立目录（`WF_SPILL_DIR` 环境变量）。
pub(crate) fn cleanup_leftover_spill_files() -> usize {
    let dir = std::env::var("WF_SPILL_DIR").unwrap_or_else(|_| "spill".to_string());
    let removed = cleanup_leftover_spill_files_in(Path::new(&dir));
    if removed > 0 {
        log::info!(
            "spill 启动清理: 删除 {removed} 个崩溃残留文件（{}）",
            Path::new(&dir).display()
        );
    }
    removed
}

/// stats last/top（P4, Q18/Q19）的行字段提取子集: yield/entity 引用字段 ∪ 度量
/// 字段。桶键字段不入行（close 已单独注入 scope_key）。`None` = 全部 schema 列
/// （计划无 last/top 时无需提取——`None` 让执行器跳过整行提取）。
fn stats_row_fields(
    plan: &RulePlan,
    stats_plan: &wf_lang::plan::StatsPlan,
) -> Option<std::sync::Arc<HashSet<String>>> {
    let has_row_measures = stats_plan.measures.iter().any(|m| {
        matches!(
            m.agg,
            wf_lang::plan::StatsAggPlan::Last | wf_lang::plan::StatsAggPlan::Top
        )
    });
    if !has_row_measures {
        return None;
    }
    let mut fields = HashSet::new();
    for f in &plan.yield_plan.fields {
        collect_expr_field_names(&f.value, &mut fields);
    }
    collect_expr_field_names(&plan.entity_plan.entity_id_expr, &mut fields);
    collect_expr_field_names(&plan.score_plan.expr, &mut fields);
    for m in &stats_plan.measures {
        if let Some(fr) = &m.field {
            let n = wf_engine::match_engine::field_ref_name(fr);
            if !n.is_empty() {
                fields.insert(n.to_string());
            }
        }
    }
    // 桶键字段不入行（P5+ 优化: close 已从 scope_key 注入 field_values, 行字段
    // 重复存一份纯属浪费——Q18 键 bidder/auction 去掉后子集 6 → 4 字段, 提取量
    // 与内存 -33%）。只排除简单字段键; 函数键（tier/bucket）yield 不直接读。
    // 注意: 若 last/top 度量字段恰为桶键（如 last(b.auction)）, 其度量值会退化
    // 0.0——yield 读 b.auction 仍经 scope_key 注入, 实际输出不受影响。
    for k in &stats_plan.keys {
        if let Expr::Field(fr) = k {
            let n = wf_engine::match_engine::field_ref_name(fr);
            if !n.is_empty() {
                fields.remove(n);
            }
        }
    }
    Some(std::sync::Arc::new(fields))
}

/// 收集规则计划中所有 `<window>.has(...)` 引用的目标窗口名（issue #35）。
fn collect_window_has_targets(plan: &RulePlan) -> HashSet<String> {
    let mut out = HashSet::new();
    for bind in &plan.binds {
        if let Some(filter) = &bind.filter {
            collect_has_targets_expr(filter, &mut out);
        }
    }
    for lp in &plan.lets {
        collect_has_targets_expr(&lp.expr, &mut out);
    }
    for key in plan.match_plan.key_exprs.iter().flatten() {
        collect_has_targets_expr(key, &mut out);
    }
    collect_has_targets_steps(&plan.match_plan.event_steps, &mut out);
    collect_has_targets_steps(&plan.match_plan.close_steps, &mut out);
    if let Some(resolve) = &plan.match_plan.resolve {
        collect_has_targets_steps(&resolve.steps, &mut out);
    }
    if let Some(seq) = &plan.match_plan.seq {
        for step in &seq.steps {
            collect_has_targets_branch(&step.branch, &mut out);
        }
    }
    if let Some(each) = &plan.each_plan
        && let Some(filter) = &each.filter
    {
        collect_has_targets_expr(filter, &mut out);
    }
    if let Some(stats) = &plan.stats_plan {
        for key in &stats.keys {
            collect_has_targets_expr(key, &mut out);
        }
        for measure in &stats.measures {
            if let Some(filter) = &measure.where_expr {
                collect_has_targets_expr(filter, &mut out);
            }
        }
    }
    for join in &plan.joins {
        if let Some(within) = &join.within {
            if let wf_lang::ast::BoundVal::Expr(expr) = &within.lo.val {
                collect_has_targets_expr(expr, &mut out);
            }
            if let wf_lang::ast::BoundVal::Expr(expr) = &within.hi.val {
                collect_has_targets_expr(expr, &mut out);
            }
        }
        if let Some(emit_at) = &join.emit_at {
            collect_has_targets_expr(emit_at, &mut out);
        }
    }
    if let Some(where_expr) = &plan.r#where {
        collect_has_targets_expr(where_expr, &mut out);
    }
    collect_has_targets_expr(&plan.entity_plan.entity_id_expr, &mut out);
    for field in &plan.yield_plan.fields {
        collect_has_targets_expr(&field.value, &mut out);
    }
    collect_has_targets_expr(&plan.score_plan.expr, &mut out);
    if let Some(conv) = &plan.conv_plan {
        for chain in &conv.chains {
            for op in &chain.ops {
                match op {
                    wf_lang::plan::ConvOpPlan::Sort(keys)
                    | wf_lang::plan::ConvOpPlan::TopTies {
                        sort_keys: keys, ..
                    } => {
                        for key in keys {
                            collect_has_targets_expr(&key.expr, &mut out);
                        }
                    }
                    wf_lang::plan::ConvOpPlan::Dedup(expr)
                    | wf_lang::plan::ConvOpPlan::Where(expr) => {
                        collect_has_targets_expr(expr, &mut out);
                    }
                    _ => {}
                }
            }
        }
    }
    out
}

fn collect_has_targets_steps(steps: &[wf_lang::plan::StepPlan], out: &mut HashSet<String>) {
    for step in steps {
        for branch in &step.branches {
            collect_has_targets_branch(branch, out);
        }
    }
}

fn collect_has_targets_branch(branch: &wf_lang::plan::BranchPlan, out: &mut HashSet<String>) {
    if let Some(guard) = &branch.guard {
        collect_has_targets_expr(guard, out);
    }
    collect_has_targets_expr(&branch.agg.threshold, out);
}

fn collect_has_targets_expr(expr: &Expr, out: &mut HashSet<String>) {
    match expr {
        Expr::FuncCall {
            qualifier,
            name,
            args,
        } => {
            if name == "has"
                && let Some(window_name) = qualifier
            {
                out.insert(window_name.clone());
            }
            for arg in args {
                collect_has_targets_expr(arg, out);
            }
        }
        Expr::BinOp { left, right, .. } => {
            collect_has_targets_expr(left, out);
            collect_has_targets_expr(right, out);
        }
        Expr::Neg(inner) | Expr::Not(inner) => collect_has_targets_expr(inner, out),
        Expr::Object(items) => {
            for item in items {
                collect_has_targets_expr(&item.value, out);
            }
        }
        Expr::Array(items) => {
            for item in items {
                collect_has_targets_expr(item, out);
            }
        }
        Expr::InList { expr, list, .. } => {
            collect_has_targets_expr(expr, out);
            for item in list {
                collect_has_targets_expr(item, out);
            }
        }
        Expr::IfThenElse {
            cond,
            then_expr,
            else_expr,
        } => {
            collect_has_targets_expr(cond, out);
            collect_has_targets_expr(then_expr, out);
            collect_has_targets_expr(else_expr, out);
        }
        Expr::Match {
            expr,
            arms,
            default,
        } => {
            collect_has_targets_expr(expr, out);
            for arm in arms {
                for pattern in &arm.patterns {
                    collect_has_targets_expr(pattern, out);
                }
                collect_has_targets_expr(&arm.value, out);
            }
            if let Some(default) = default {
                collect_has_targets_expr(default, out);
            }
        }
        _ => {}
    }
}

/// 表达式内全部字段名（stats 规则无 join, 所有引用均属 `b` 别名）。
fn collect_expr_field_names(expr: &Expr, out: &mut HashSet<String>) {
    match expr {
        Expr::Field(fr) => {
            let n = wf_engine::match_engine::field_ref_name(fr);
            if !n.is_empty() {
                out.insert(n.to_string());
            }
        }
        Expr::BinOp { left, right, .. } => {
            collect_expr_field_names(left, out);
            collect_expr_field_names(right, out);
        }
        Expr::FuncCall { args, .. } => {
            for a in args {
                collect_expr_field_names(a, out);
            }
        }
        Expr::Neg(inner) => collect_expr_field_names(inner, out),
        Expr::Not(inner) => collect_expr_field_names(inner, out),
        _ => {}
    }
}

fn register_progress(
    router: &Arc<Router>,
    window_sources: &[WindowSource],
) -> HashMap<String, std::sync::Arc<std::sync::atomic::AtomicU64>> {
    window_sources
        .iter()
        .map(|src| {
            let slot = router
                .registry()
                .progress(&src.window_name)
                .expect("progress table exists for every window")
                .register();
            (src.window_name.clone(), slot)
        })
        .collect()
}

/// 同 [`register_progress`]，但注册为 **row-partitioned** 消费者（key / 行号
/// 分片的 match/stats 任务）：每片只处理自己的行子集，一个批次只有在**所有**
/// 分片都 ack 过之后才算被完全消费——完成判定用 min（2026-08-25 review：
/// `wait_for_data_drain` 的 `max||min` 会在最快分片追平时提前排空，慢分片
/// 仍在处理）。驱逐保护（全局 min over 两组）不受影响。
fn register_row_partitioned_progress(
    router: &Arc<Router>,
    window_sources: &[WindowSource],
) -> HashMap<String, std::sync::Arc<std::sync::atomic::AtomicU64>> {
    window_sources
        .iter()
        .map(|src| {
            let slot = router
                .registry()
                .progress(&src.window_name)
                .expect("progress table exists for every window")
                .register_row_partitioned();
            (src.window_name.clone(), slot)
        })
        .collect()
}

/// 收集被**顺序敏感**下游消费的 intermediate target（2026-08-25 review）：
/// Match 状态机（同 key 保序）与 stats 的 last/top 聚合（按行序取极值）都
/// 不允许上游分片乱序——它们的中间窗上游 each 规则必须保持单 worker。
/// 可交换 stats（count/sum/min/max/distinct）与 on-each 下游容忍乱序。
fn collect_order_sensitive_targets(
    rules: &[RunRule],
    intermediate_targets: &HashSet<String>,
) -> HashSet<String> {
    rules
        .iter()
        .filter(|r| match &r.kind {
            RunRuleKind::Match { .. } => true,
            RunRuleKind::Stats { stats_plan, .. } => stats_plan.measures.iter().any(|m| {
                matches!(
                    m.agg,
                    wf_lang::plan::StatsAggPlan::Last | wf_lang::plan::StatsAggPlan::Top
                )
            }),
            RunRuleKind::Each { .. } => false,
        })
        .flat_map(|r| r.executor.plan().binds.iter().map(|b| b.window.clone()))
        .filter(|w| intermediate_targets.contains(w))
        .collect()
}

/// Spawn one independent task per compiled rule.
///
/// `batch` 为 `true`（`FusionMode::Batch`）时创建关机排空屏障：同批回放结束时
/// 所有任务同时被 cancel，`上游规则 --yield--> 中间窗 --bind--> 下游规则` 的链路
/// 需要按最长链长度跑多轮才能把中间行交给下游（issue #140 B11）。daemon 模式为
/// `false`，不创建屏障——关机行为与原来逐字节一致。
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_rule_tasks(
    rules: Vec<RunRule>,
    router: &Arc<Router>,
    intermediate_targets: &HashSet<String>,
    pipe_registry: std::sync::Arc<wf_engine::pipe::PipeRegistry>,
    sink_fanout: Arc<alert_task::SinkFanout>,
    cancel: CancellationToken,
    root_cancel: CancellationToken,
    metrics: Option<Arc<RuntimeMetrics>>,
    eos_tx: watch::Sender<u64>,
    shard_count: usize,
    batch: bool,
) -> TaskGroup {
    let mut group = TaskGroup::new("rules");
    let timeout_scan_interval = Duration::from_secs(1);
    let shard_count = shard_count.max(1);
    // 批量关机排空屏障（#140 B11）：轮数 = 中间窗最长链长度（无链路时为 1）。
    let batch_drain = batch.then(|| BatchDrain::new(intermediate_chain_rounds(&rules)));
    // M1 window-actor-pull-model.md §5: default **pull**; the legacy push
    // broadcast (channel + fanout) is retained as an emergency fallback behind
    // `WFUSION_WINDOW_DISPATCH=push` (byte-identical production behavior, 256
    // stall止血 kept). Pull eliminates the actor single-writer stall that froze
    // q5 100M.
    let use_push = std::env::var("WFUSION_WINDOW_DISPATCH")
        .map(|v| v.eq_ignore_ascii_case("push"))
        .unwrap_or(false);

    // 被**顺序敏感**下游消费的 intermediate target（2026-08-24 q4 分片 +
    // 2026-08-25 review 补 stats last/top）：这些下游对同 key 事件顺序敏感
    // （保序），上游 each 规则分片输出乱序会破坏语义 → 相关 target 的上游
    // each 规则保持单 worker。
    // - Match 状态机：同 key 事件必须按序进入（2026-08-24）；
    // - stats 的 last/top 聚合：按行序取极值，跨片乱序会选错行。
    // stats 可交换聚合（count/sum/min/max/distinct）与 on-each 下游容忍乱序。
    let order_sensitive_targets = collect_order_sensitive_targets(&rules, intermediate_targets);

    for rule in rules {
        // Issue #35：回看型 BufferWindow 读者（`Inner`/`Anti` join 右窗与
        // `window.has()` 目标窗）没有持续阻塞的慢消费者：已 ack 的历史在
        // 单窗 `max_window_bytes` 压力下会被内存驱逐静默截断，早于 `over`
        // 语义。spawn 阶段同步注册 lookback 保护（滑动前沿 = watermark - over），
        // 与首批 append 无竞争。
        let rule_name = rule.executor.plan().name.clone();
        for join in &rule.executor.plan().joins {
            if join.emit_at.is_none()
                && matches!(
                    join.mode,
                    wf_lang::ast::JoinMode::Inner | wf_lang::ast::JoinMode::Anti
                )
                && let Some(win) = router.registry().get_window(&join.right_window)
            {
                win.register_lookback_reader(&rule_name);
            }
        }
        for window_name in collect_window_has_targets(rule.executor.plan()) {
            if let Some(win) = router.registry().get_window(&window_name) {
                win.register_lookback_reader(&rule_name);
            }
        }
        // join 目标窗口接索引（2026-08 RSS/EPS 归因：生产此前未接线
        // `set_join_key` → join_lookup 每事件全量扫描 → q13 等 join 查询
        // CPU 瓶颈 + 消费跟不上 → pull 模式 ack floor 阻止时间驱逐 → 积压
        // RSS 线性涨）。索引按键的 batch seq 维护（M2 seq-cut），pull 模式
        // 也走 O(1) 路径。多条件 join 索引首条件右字段（与 first_join_key 一致）。
        for join in &rule.executor.plan().joins {
            let Some(key) = join
                .conds
                .first()
                .map(|c| wf_engine::match_engine::field_ref_name(&c.right))
            else {
                continue;
            };
            if key.is_empty() {
                continue;
            }
            // 2026-08-23 q13：provider 窗口（side_input）同样接 join 索引——
            // 无索引时 join_lookup 全表扫描（10000 行 × 每事件 → q13b 卡死）。
            if let Some(win) = router.registry().get_window(&join.right_window) {
                win.set_join_key(key.to_string());
                // D4：join 目标窗口在此**同步**预注册保留 pin（deferred `emit at` 与
                // snapshot/asof 两类读者都要）。必须在这里（而不是任务 future 内）：
                // `spawn_rule_tasks` 返回后立即 `spawn_receiver_task` 开始摄入，而
                // 规则任务是 `tokio::spawn` 的，在 future 里注册会与首批 append 竞争
                // ——q4 30M 因此非确定性丢 0~6% 输出（启动期 5 vs 48 次驱逐清扫，
                // 2026-08-24）。
                // - deferred（`emit at`）：需要 `[lo_ns, hi_ns]` 内的行直到到期评估，
                //   按挂起集合推进前沿（见 `DeferredRuntime::publish_retention_floor`）；
                // - snapshot/asof：语义 = join 时刻的完整状态，驱动事件可引用任意老
                //   的实体行（q3 join person / q6·q20 join auction）——**无法按事件
                //   时间精确化**，全保留（i64::MIN）直到任务结束，pin drop 自动释放。
                if join.emit_at.is_some()
                    || matches!(
                        join.mode,
                        wf_lang::ast::JoinMode::Snapshot | wf_lang::ast::JoinMode::Asof { .. }
                    )
                {
                    win.preregister_retention_pin();
                }
            } else if let Some(pw) = router.registry().get_provider(&join.right_window) {
                pw.write()
                    .expect("provider window lock poisoned")
                    .set_join_key(key.to_string());
            }
        }

        let window_sources = resolve_window_sources(&rule.window_aliases, router.registry());

        match rule.kind {
            RunRuleKind::Stats {
                stats_plan,
                time_field,
            } => {
                // 声明式窗口统计: 消费 fanout 投递的 raw RecordBatch（push）或
                // window log（pull）, 列式 process_batch（失败回退行式）, 固定窗口
                // close → alert 复用。
                // 分片（P2）: 桶键全为简单字段（fanout 分片按字段）且 shard_count>1
                // → 按键分片多任务（同 key 同片, 片内桶不跨片拆分）; 空键/含函数键
                // → 单实例。
                // last/top（P4, Q18/Q19）: 行字段提取子集 = yield/entity 引用字段 ∪
                // 度量字段——Q18 5.29M 桶 × 整行 8 字段会到 ~19GB, 子集可降 4× 以上。
                let row_fields = stats_row_fields(rule.executor.plan(), &stats_plan);
                let mut stats = wf_engine::match_engine::StatsExecutor::with_row_fields(
                    stats_plan.clone(),
                    row_fields.clone(),
                );
                // 状态内存 guard（2026-08-25）: 规则 `limits.max_memory` →
                // StatsExecutor 超限拒收新键桶（内存有界 + 每窗口告警 + 计数）。
                // **规则级共享预算**（2026-08-27）：`max_memory` 是规则总驻留上限
                // ——同规则全部分片共用一个内存占用计数, 分片数是引擎内部细节
                // （旧语义 2GB/片 × 10 = 20GB 违背用户直觉）。None = 不设防。
                let state_mem_limit: Option<usize> = rule
                    .executor
                    .plan()
                    .limits_plan
                    .as_ref()
                    .and_then(|l| l.max_memory_bytes);
                let mem_used_shared = state_mem_limit.map(|_| Arc::new(AtomicU64::new(0)));
                stats.set_memory_limit_shared(
                    &rule.executor.plan().name,
                    state_mem_limit,
                    mem_used_shared.clone(),
                );
                // 状态外溢（M4, `docs/design/stats-state-spill-redb.md`）:
                // `limits { disk_provider = "redb" }`（旧键 `spill` 为兼容别名）→
                // redb 落盘、内存只留活跃子集。
                // 支持单实例 + key 分片（每片独立文件 + 独立写 worker, M6）;
                // **输入分片**（空键按行号切分）暂不支持——配置了 spill 则告警
                // 并忽略（见下方 input_shardable 分支）。
                let spill_cfg = rule
                    .executor
                    .plan()
                    .limits_plan
                    .as_ref()
                    .and_then(|l| l.disk_provider.as_ref().map(|_| l.max_disk_bytes));
                // `max_disk` = 规则级共享磁盘预算（2026-08-27）：同规则全部
                // 分片共用一个落盘字节计数器——用户配置的是规则总上限, 分片数是
                // 引擎内部细节（单实例 = 1 个分片, 共享语义自然退化为单片）。
                let spill_used = spill_cfg.map(|_| Arc::new(AtomicU64::new(0)));
                if let Some(max_spill_bytes) = spill_cfg {
                    stats.set_spill_redb(
                        spill_file_path(&rule.executor.plan().name, None),
                        max_spill_bytes,
                        spill_used.clone(),
                    );
                }
                let field_keys: Vec<FieldRef> = stats
                    .plan
                    .keys
                    .iter()
                    .filter_map(|k| match k {
                        wf_lang::ast::Expr::Field(fr) => Some(fr.clone()),
                        _ => None,
                    })
                    .collect();
                let shardable = !field_keys.is_empty()
                    && field_keys.len() == stats.plan.keys.len()
                    && shard_count > 1
                    // 2026-08-29 q11/q6：窗口分片是单一 (keys) 配置，不同 keys
                    // 分片同一窗口互相覆盖 → 后注册者回退单 worker 保正确。
                    && !window_sources.iter().any(|s| {
                        router
                            .fanout()
                            .window_sharding_conflicts(&s.window_name, &field_keys)
                    });
                // 输入行索引分区（空键 stats, 2026-08-24 q15）: 空键 + 度量全部
                // 可交换（count/sum/min/max/distinct——last/top 行序敏感不可归并）
                // + pull 模式 → 按行号均匀切分多任务, close 时协调片（shard 0）
                // 收齐各片 raw 状态归并后统一 emit（`StatsExecutor::merge_partial`）。
                // push 模式暂不输入分片（broadcast 按 key 分区, 无 index 分区路径）。
                // 2026-08-29：空 keys 分片与已有 key 分片同样冲突（覆盖式注册）→ 回退。
                let input_shardable = field_keys.is_empty()
                    && !use_push
                    && shard_count > 1
                    && stats.plan.measures.iter().all(|m| {
                        !matches!(
                            m.agg,
                            wf_lang::plan::StatsAggPlan::Last | wf_lang::plan::StatsAggPlan::Top
                        )
                    })
                    && !window_sources.iter().any(|s| {
                        router
                            .fanout()
                            .window_sharding_conflicts(&s.window_name, &[])
                    });
                if shardable {
                    let keys: Arc<[FieldRef]> = field_keys.into();
                    // M1 pull: 注册 window 键分区, parse 阶段预计算每片行子集。
                    for source in &window_sources {
                        router.fanout().register_window_sharding(
                            &source.window_name,
                            Arc::clone(&keys),
                            shard_count,
                        );
                    }
                    let mut shard_txs = Vec::with_capacity(shard_count);
                    // 分片共享批级 where mask 缓存（2026-08-27 q17）: 同批被 S
                    // 片各整批 eval 3 个 where mask（向量化）——首片算其余 Arc 命中,
                    // 消除 S× 重复（q17 10 片: mask 占 rules CPU ~85%）。
                    let mask_cache =
                        std::sync::Arc::new(wf_engine::match_engine::StatsMaskCache::new());
                    for shard_idx in 0..shard_count {
                        let push_rx = if use_push {
                            let (push_tx, push_rx) =
                                mpsc::channel::<RulePush>(RULE_CHANNEL_CAPACITY);
                            shard_txs.push(push_tx);
                            Some(push_rx)
                        } else {
                            None
                        };
                        let progress = register_row_partitioned_progress(router, &window_sources);
                        let mut shard_stats =
                            wf_engine::match_engine::StatsExecutor::with_row_fields(
                                stats_plan.clone(),
                                row_fields.clone(),
                            );
                        shard_stats.set_memory_limit_shared(
                            &rule.executor.plan().name,
                            state_mem_limit,
                            mem_used_shared.clone(),
                        );
                        // key 分片: 每片独立 executor（无跨片 merge）——spill 按片独立
                        // 启用（每片独立文件 + 每片独立写 worker = 多 worker 多文件）,
                        // 落盘字节记账共享规则级计数（max_disk = 规则总上限）。
                        if let Some(max_spill_bytes) = spill_cfg {
                            shard_stats.set_spill_redb(
                                spill_file_path(&rule.executor.plan().name, Some(shard_idx)),
                                max_spill_bytes,
                                spill_used.clone(),
                            );
                        }
                        let task_config = StatsTaskConfig {
                            stats: shard_stats,
                            executor: rule.executor.clone(),
                            window_sources: window_sources.clone(),
                            sink_fanout: Arc::clone(&sink_fanout),
                            cancel: cancel.child_token(),
                            router: Arc::clone(router),
                            metrics: metrics.clone(),
                            time_field: time_field.clone(),
                            timeout_scan_interval,
                            intermediate_targets: intermediate_targets.clone(),
                            pipe_registry: Arc::clone(&pipe_registry),
                            eos_flush: eos_tx.subscribe(),
                            push_rx,
                            progress: progress.clone(),
                            shard_index: Some(shard_idx),
                            shard_count,
                            merge_rx: None,
                            merge_tx: None,
                            mask_cache: Some(Arc::clone(&mask_cache)),
                            batch_drain: batch_drain.clone(),
                        };
                        if let Some(drain) = &batch_drain {
                            drain.add();
                        }
                        let rc = root_cancel.clone();
                        group.push(tokio::spawn(async move {
                            run_stats_task(task_config, rc).await
                        }));
                    }
                    if use_push {
                        for source in &window_sources {
                            router.fanout().register_sharded(
                                &source.window_name,
                                shard_txs.clone(),
                                Arc::clone(&keys),
                            );
                        }
                    }
                } else if input_shardable {
                    // 输入行索引分区注册（parse 阶段按行号预计算每片行子集）。
                    for source in &window_sources {
                        router
                            .fanout()
                            .register_window_index_sharding(&source.window_name, shard_count);
                    }
                    let (merge_tx, merge_rx) =
                        mpsc::channel::<crate::engine_task::StatsPartial>(shard_count.max(8));
                    let mut merge_rx_opt = Some(merge_rx);
                    // 输入分区分片共享 mask 缓存（2026-08-27 q17, 同 shardable）。
                    let mask_cache =
                        std::sync::Arc::new(wf_engine::match_engine::StatsMaskCache::new());
                    for shard_idx in 0..shard_count {
                        let push_rx = None;
                        let progress = register_row_partitioned_progress(router, &window_sources);
                        let mut shard_stats =
                            wf_engine::match_engine::StatsExecutor::with_row_fields(
                                stats_plan.clone(),
                                row_fields.clone(),
                            );
                        shard_stats.set_memory_limit_shared(
                            &rule.executor.plan().name,
                            state_mem_limit,
                            mem_used_shared.clone(),
                        );
                        if spill_cfg.is_some() {
                            log::warn!(
                                "stats spill 与输入分片组合暂不支持（规则 {}）——本片忽略 spill 配置",
                                rule.executor.plan().name
                            );
                        }
                        let task_config = StatsTaskConfig {
                            stats: shard_stats,
                            executor: rule.executor.clone(),
                            window_sources: window_sources.clone(),
                            sink_fanout: Arc::clone(&sink_fanout),
                            cancel: cancel.child_token(),
                            router: Arc::clone(router),
                            metrics: metrics.clone(),
                            time_field: time_field.clone(),
                            timeout_scan_interval,
                            intermediate_targets: intermediate_targets.clone(),
                            pipe_registry: Arc::clone(&pipe_registry),
                            eos_flush: eos_tx.subscribe(),
                            push_rx,
                            progress: progress.clone(),
                            shard_index: Some(shard_idx),
                            shard_count,
                            // 协调片 = shard 0: 持接收端, close 时收齐 N-1 归并后 emit;
                            // 其余片持发送端, close 时发自身 raw 状态且不 emit。
                            merge_rx: if shard_idx == 0 {
                                merge_rx_opt.take()
                            } else {
                                None
                            },
                            merge_tx: if shard_idx == 0 {
                                None
                            } else {
                                Some(merge_tx.clone())
                            },
                            mask_cache: Some(Arc::clone(&mask_cache)),
                            batch_drain: batch_drain.clone(),
                        };
                        if let Some(drain) = &batch_drain {
                            drain.add();
                        }
                        let rc = root_cancel.clone();
                        group.push(tokio::spawn(async move {
                            run_stats_task(task_config, rc).await
                        }));
                    }
                } else {
                    let push_rx = if use_push {
                        let (push_tx, push_rx) = mpsc::channel::<RulePush>(RULE_CHANNEL_CAPACITY);
                        for source in &window_sources {
                            router
                                .fanout()
                                .register(&source.window_name, push_tx.clone());
                        }
                        Some(push_rx)
                    } else {
                        None
                    };
                    let progress = register_progress(router, &window_sources);
                    let task_config = StatsTaskConfig {
                        stats,
                        executor: rule.executor.clone(),
                        window_sources,
                        sink_fanout: Arc::clone(&sink_fanout),
                        cancel: cancel.child_token(),
                        router: Arc::clone(router),
                        metrics: metrics.clone(),
                        time_field,
                        timeout_scan_interval,
                        intermediate_targets: intermediate_targets.clone(),
                        pipe_registry: Arc::clone(&pipe_registry),
                        eos_flush: eos_tx.subscribe(),
                        push_rx,
                        progress: progress.clone(),
                        shard_index: None,
                        shard_count: 1,
                        merge_rx: None,
                        merge_tx: None,
                        mask_cache: None, // 未分片: 无跨片重复, 不缓存
                        batch_drain: batch_drain.clone(),
                    };
                    if let Some(drain) = &batch_drain {
                        drain.add();
                    }
                    let rc = root_cancel.clone();
                    group.push(tokio::spawn(async move {
                        run_stats_task(task_config, rc).await
                    }));
                }
            }
            RunRuleKind::Each { alias, time_field } => {
                // Stateless each rule. Terminal-output rules (yield target is
                // NOT an intermediate pipe) shard across `shard_count` workers
                // via whole-batch round-robin: no per-event state, so batch
                // reordering is harmless and each `Arc` batch goes to exactly
                // one worker (zero copy, exact metrics, unique wfx_id). Rules
                // feeding an intermediate pipe stay single-worker — a
                // downstream state machine must not see same-key events out
                // of order.
                let target = rule.executor.plan().yield_plan.target.clone();
                // P3：deferred join（emit at）规则单 worker——挂起队列是 per-task 状态，
                // 与 round-robin 分片冲突（设计 §9 风险 5）。
                // 2026-08-24 q4 放宽：§9 风险 5 的分片互斥实为 **join-then-key** 场景
                // （路由键来自 join 侧，键在路由前不可得）；deferred 且路由键在驱动
                // 事件上（`key_join.is_none()`）的规则可整批轮转分片——每 worker 独立
                // 挂起队列/watermark，驱动事件整批分配（每个驱动事件恰一次 → 同
                // worker，pending 无跨 worker 依赖），join 目标窗口共享（并发
                // lookup）。到期输出跨 worker 乱序：仅当下游无 Match 状态机
                // （stats/on-each 可交换聚合）时允许。q4a/q8/q9 均满足。
                let plan = rule.executor.plan();
                let deferred = plan.joins.iter().any(|j| j.emit_at.is_some());
                let deferred_shardable = deferred
                    && plan.match_plan.key_join.is_none()
                    && !order_sensitive_targets.contains(&target);
                // bind **中间管道窗口**（上游 yield 的中间窗口）的 each 规则：
                // - 2026-08-23 起强制单 worker（push 广播订阅）——当时的 round-robin
                //   分片走 **pull 光标**，下游独立游标消费滞后于 pipe append（shutdown
                //   时只消化部分批次，q13b 10M 只处理 ~40%、EMIT 不足）。
                // - 2026-08-25 q13 分片：**push 模式 round-robin** 没有该竞态——flush_pipes
                //   广播带真实窗口 seq，每个批次**恰一次**投递到唯一 shard 通道（无共享
                //   游标、无重复、无漏投），stateless each 跨批乱序无害；有界通道背压
                //   传导到上游（q13a → bid_events），内存有界。安全条件：规则非 deferred
                //   （挂起队列是 per-task 状态）、且其输出目标不被 Match 状态机消费
                //   （下游保序敏感）。
                let consumes_intermediate = plan
                    .binds
                    .iter()
                    .any(|b| intermediate_targets.contains(&b.window));
                let intermediate_shard_safe = consumes_intermediate
                    && !deferred
                    && !order_sensitive_targets.contains(&target);
                // **yield 中间管道窗口**（本规则是上游生产者）的 each 规则：
                // 2026-08-25：q13a 分片放开（列式化后分配量级大降）——EPS
                // 1.52M→3.88M 但 RSS 27-30GB 线性增长（窗口内存正常 ~4GB，
                // 疑窗外分配：events 物化/并发分配，用 MIMALLOC_SHOW_STATS
                // 定位中）。安全条件与消费分片同款：非 deferred、输出目标
                // 不被顺序敏感下游消费。
                let yields_intermediate = intermediate_targets.contains(&target);
                let intermediate_producer_shard_safe =
                    !deferred && !order_sensitive_targets.contains(&target);
                let shardable = shard_count > 1
                    && (!consumes_intermediate || intermediate_shard_safe)
                    && (!yields_intermediate || intermediate_producer_shard_safe)
                    && (!deferred || deferred_shardable);
                // 中间窗消费者的投递必须是 push（广播直接投递；pull+Notify 有
                // append/等待时序竞态，见 2026-08-23 注释）——分片版走 round-robin
                // 订阅，单 worker 版走单 sender 广播订阅。
                let wants_push = use_push || consumes_intermediate;

                if shardable {
                    wf_info!(pipe,
                        rule = %plan.name,
                        shards = shard_count,
                        mode = if wants_push { "push-rr" } else { "pull-rr" },
                        kind = "each",
                        "rule sharded"
                    );
                    let mut shard_txs = Vec::with_capacity(shard_count);
                    for shard_idx in 0..shard_count {
                        // Push mode only (or intermediate-window consumers, which
                        // are always push — see `wants_push`): create the delivery
                        // channel. Pull mode carries no channel — the task pulls
                        // the shared window log directly (whole-batch round-robin
                        // gated by seq).
                        let push_rx = if wants_push {
                            let (push_tx, push_rx) =
                                mpsc::channel::<RulePush>(RULE_CHANNEL_CAPACITY);
                            shard_txs.push(push_tx);
                            Some(push_rx)
                        } else {
                            None
                        };
                        let progress = register_progress(router, &window_sources);
                        let task_config = RuleTaskConfig {
                            machine: None,
                            each_alias: Some(alias.clone()),
                            each_time_field: time_field.clone(),
                            executor: rule.executor.clone(),
                            window_sources: window_sources.clone(),
                            sink_fanout: Arc::clone(&sink_fanout),
                            cancel: cancel.child_token(),
                            timeout_scan_interval,
                            router: Arc::clone(router),
                            metrics: metrics.clone(),
                            intermediate_targets: intermediate_targets.clone(),
                            pipe_registry: Arc::clone(&pipe_registry),
                            eos_flush: eos_tx.subscribe(),
                            push_rx,
                            shard_index: Some(shard_idx),
                            shard_count,
                            key_partitioned: false,
                            progress: progress.clone(),
                            conv_sink: None,
                            batch_drain: batch_drain.clone(),
                        };
                        if let Some(drain) = &batch_drain {
                            drain.add();
                        }
                        let rc = root_cancel.clone();
                        group.push(tokio::spawn(
                            async move { run_rule_task(task_config, rc).await },
                        ));
                    }
                    if wants_push {
                        for source in &window_sources {
                            router
                                .fanout()
                                .register_round_robin(&source.window_name, shard_txs.clone());
                        }
                    }
                } else {
                    wf_info!(pipe,
                        rule = %plan.name,
                        kind = "each",
                        reason = if consumes_intermediate && !intermediate_shard_safe {
                            "intermediate-consumer-unsafe"
                        } else if yields_intermediate && !intermediate_producer_shard_safe {
                            "intermediate-producer-unsafe"
                        } else if deferred && !deferred_shardable {
                            "deferred-unsafe"
                        } else {
                            "single-worker"
                        },
                        "rule single-worker"
                    );
                    // 2026-08-23 q13：bind 中间管道窗口的 each 规则强制 push（fanout
                    // 广播订阅）——flush_pipes 的 broadcast_with_batch 直接投递，
                    // 规避 pull+Notify 的通知竞态（append 与 wait 时序错位时下游
                    // 消费停滞：q13b 只处理已拉取批次，EMIT 严重不足）。广播带
                    // **真实窗口批次 seq**（2026-08-23 修），process_push 的 ack
                    // 反映真实消费进度（saturating 防 MAX+1 回绕）。
                    let push_rx = if use_push || consumes_intermediate {
                        let (push_tx, push_rx) = mpsc::channel::<RulePush>(RULE_CHANNEL_CAPACITY);
                        for source in &window_sources {
                            router
                                .fanout()
                                .register(&source.window_name, push_tx.clone());
                        }
                        Some(push_rx)
                    } else {
                        None
                    };
                    let progress = register_progress(router, &window_sources);
                    let task_config = RuleTaskConfig {
                        machine: None,
                        each_alias: Some(alias),
                        each_time_field: time_field,
                        executor: rule.executor,
                        window_sources,
                        sink_fanout: Arc::clone(&sink_fanout),
                        cancel: cancel.child_token(),
                        timeout_scan_interval,
                        router: Arc::clone(router),
                        metrics: metrics.clone(),
                        intermediate_targets: intermediate_targets.clone(),
                        pipe_registry: Arc::clone(&pipe_registry),
                        eos_flush: eos_tx.subscribe(),
                        push_rx,
                        shard_index: None,
                        shard_count: 1,
                        key_partitioned: false,
                        progress: progress.clone(),
                        conv_sink: None,
                        batch_drain: batch_drain.clone(),
                    };
                    if let Some(drain) = &batch_drain {
                        drain.add();
                    }
                    let rc = root_cancel.clone();
                    group.push(tokio::spawn(
                        async move { run_rule_task(task_config, rc).await },
                    ));
                }
            }
            RunRuleKind::Match {
                match_plan,
                time_field,
                limits,
            } => {
                let name = rule.executor.plan().name.clone();
                let conv_plan = rule.executor.plan().conv_plan.clone();
                let conv_window = rule.executor.plan().conv_window.clone();
                let yield_target = rule.executor.plan().yield_plan.target.clone();
                // P2a + P2c: shard rules with a match key and no *inline* conv.
                // A fixed/hop-window conv rule with a generated conv window becomes
                // shardable（hop：桶对齐 slide、封口 size，2026-08-24）; sliding/
                // session conv stays inline. Conv rules that yield to an
                // intermediate pipe stay inline too (the conv stage emits final
                // sink output only).
                let has_inline_conv = conv_plan.is_some() && conv_window.is_none();
                let conv_to_pipe =
                    conv_window.is_some() && intermediate_targets.contains(yield_target.as_str());
                // issue #80：分片键规格 = keys + 逐位对齐的表达式槽（fanout 对带
                // 表达式键的规则逐行求值分片，普通字段规则 key_exprs 为空 = 现状）。
                let key_spec = wf_engine::window::ShardKeySpec {
                    keys: match_plan.keys.clone().into(),
                    key_exprs: match_plan.key_exprs.clone().into(),
                };
                let shardable = !match_plan.keys.is_empty()
                    && !has_inline_conv
                    && !conv_to_pipe
                    && shard_count > 1
                    // 2026-08-29 q11/q6：窗口分片是单一 (keys) 配置，多规则不同
                    // key 分片同一窗口互相覆盖（bidder/auction/seller 三组注册
                    // bid_events）→ 后注册者回退单 worker 保正确（先注册者用分片）。
                    // 2026-09 表达式键感知：keys 与 key_exprs 全等才算不冲突。
                    && !window_sources.iter().any(|s| {
                        router
                            .fanout()
                            .window_sharding_conflicts_with_exprs(&s.window_name, &key_spec)
                    });

                if shardable {
                    // M1 pull model: register the window's key partition so the
                    // parse stage computes the per-shard row subset once and
                    // stores it on the log (P2 zero re-partition). The pull
                    // rule task then pulls only its `shard_rows[i]` subset.
                    // Harmless in push mode (the broadcast path resolves the
                    // partition from its own delivery subscription instead).
                    for source in &window_sources {
                        router.fanout().register_window_sharding_with_exprs(
                            &source.window_name,
                            key_spec.clone(),
                            shard_count,
                        );
                    }
                    // P2b: one shared rate-limit/budget handle across all shards
                    // (only when the rule carries limits).
                    let shared_limits = limits.as_ref().map(|_| SharedLimits::new());
                    // P2c: a sharded conv rule gets a shared watermark barrier and
                    // one conv-stage task that aggregates raw closes across shards.
                    let conv_ctx = match &conv_window {
                        Some(cw) => {
                            let (tx, rx) = mpsc::channel::<ConvCloseBatch>(RULE_CHANNEL_CAPACITY);
                            let barrier: Arc<Vec<AtomicI64>> = Arc::new(
                                (0..shard_count).map(|_| AtomicI64::new(i64::MIN)).collect(),
                            );
                            let stage_config = ConvStageConfig {
                                executor: rule.executor.clone(),
                                conv_plan: conv_plan.clone(),
                                keys: Arc::clone(&key_spec.keys),
                                over: cw.over,
                                // hop：桶对齐 = slide（封口长度仍 = over = size）。
                                bucket_align: cw.slide.unwrap_or(cw.over),
                                limits: limits.clone(),
                                shared_limits: shared_limits.clone(),
                                barrier: Arc::clone(&barrier),
                                sink_fanout: Arc::clone(&sink_fanout),
                                router: Arc::clone(router),
                                metrics: metrics.clone(),
                                rx,
                                cancel: cancel.child_token(),
                                eos: eos_tx.subscribe(),
                                timeout_scan_interval,
                            };
                            group.push(tokio::spawn(async move {
                                run_conv_stage_task(stage_config).await
                            }));
                            Some((tx, barrier))
                        }
                        None => None,
                    };
                    let mut shard_txs = Vec::with_capacity(shard_count);
                    for shard_idx in 0..shard_count {
                        let mut machine = match &shared_limits {
                            Some(shared) => CepStateMachine::with_limits_shared(
                                name.clone(),
                                match_plan.clone(),
                                time_field.clone(),
                                limits.clone(),
                                Arc::clone(shared),
                            ),
                            None => CepStateMachine::with_limits(
                                name.clone(),
                                match_plan.clone(),
                                time_field.clone(),
                                limits.clone(),
                            ),
                        };
                        if conv_ctx.is_some() {
                            // Emit raw closes to the conv stage (aggregation window).
                            machine.set_raw_conv_mode();
                        }
                        // Push mode only: create the delivery channel. Pull mode
                        // carries no channel — the task pulls its `shard_rows[i]`
                        // subset directly from the shared window log.
                        let push_rx = if use_push {
                            let (push_tx, push_rx) =
                                mpsc::channel::<RulePush>(RULE_CHANNEL_CAPACITY);
                            shard_txs.push(push_tx);
                            Some(push_rx)
                        } else {
                            None
                        };
                        let progress = register_row_partitioned_progress(router, &window_sources);
                        let conv_sink = conv_ctx.as_ref().map(|(tx, _barrier)| ConvShardSink {
                            tx: tx.clone(),
                            barrier_index: shard_idx,
                        });
                        let task_config = RuleTaskConfig {
                            machine: Some(machine),
                            each_alias: None,
                            each_time_field: None,
                            executor: rule.executor.clone(),
                            window_sources: window_sources.clone(),
                            sink_fanout: Arc::clone(&sink_fanout),
                            cancel: cancel.child_token(),
                            timeout_scan_interval,
                            router: Arc::clone(router),
                            metrics: metrics.clone(),
                            intermediate_targets: intermediate_targets.clone(),
                            pipe_registry: Arc::clone(&pipe_registry),
                            eos_flush: eos_tx.subscribe(),
                            push_rx,
                            shard_index: Some(shard_idx),
                            shard_count,
                            key_partitioned: true,
                            progress: progress.clone(),
                            conv_sink,
                            batch_drain: batch_drain.clone(),
                        };
                        if let Some(drain) = &batch_drain {
                            drain.add();
                        }
                        let rc = root_cancel.clone();
                        group.push(tokio::spawn(
                            async move { run_rule_task(task_config, rc).await },
                        ));
                    }
                    if use_push {
                        for source in &window_sources {
                            router.fanout().register_sharded_with_exprs(
                                &source.window_name,
                                shard_txs.clone(),
                                key_spec.clone(),
                            );
                        }
                    }
                } else {
                    // 2026-08-29 q7：单 worker + conv 规则同样走 conv stage——
                    // 内联 apply_conv 按「close 批次」聚合而非窗口桶（批次 ≠ 桶
                    // → 每批 top1，q7 单 worker 54 条 vs oracle 10）。conv stage
                    // 按窗口/watermark 收口聚合，与 sharded 分支同机制（单 shard）。
                    let keys: Arc<[FieldRef]> = match_plan.keys.clone().into();
                    let conv_ctx = match &conv_window {
                        Some(cw) => {
                            let (tx, rx) = mpsc::channel::<ConvCloseBatch>(RULE_CHANNEL_CAPACITY);
                            let barrier: Arc<Vec<AtomicI64>> =
                                Arc::new(vec![AtomicI64::new(i64::MIN)]);
                            let stage_config = ConvStageConfig {
                                executor: rule.executor.clone(),
                                conv_plan: conv_plan.clone(),
                                keys: Arc::clone(&keys),
                                over: cw.over,
                                // hop：桶对齐 = slide（封口长度仍 = over = size）。
                                bucket_align: cw.slide.unwrap_or(cw.over),
                                limits: limits.clone(),
                                shared_limits: None,
                                barrier: Arc::clone(&barrier),
                                sink_fanout: Arc::clone(&sink_fanout),
                                router: Arc::clone(router),
                                metrics: metrics.clone(),
                                rx,
                                cancel: cancel.child_token(),
                                eos: eos_tx.subscribe(),
                                timeout_scan_interval,
                            };
                            group.push(tokio::spawn(async move {
                                run_conv_stage_task(stage_config).await
                            }));
                            Some((tx, barrier))
                        }
                        None => None,
                    };
                    let mut machine =
                        CepStateMachine::with_limits(name, match_plan, time_field, limits);
                    if conv_ctx.is_some() {
                        // Emit raw closes to the conv stage (aggregation window).
                        machine.set_raw_conv_mode();
                    }
                    let push_rx = if use_push {
                        let (push_tx, push_rx) = mpsc::channel::<RulePush>(RULE_CHANNEL_CAPACITY);
                        for source in &window_sources {
                            router
                                .fanout()
                                .register(&source.window_name, push_tx.clone());
                        }
                        Some(push_rx)
                    } else {
                        None
                    };
                    let progress = register_progress(router, &window_sources);
                    let conv_sink = conv_ctx.as_ref().map(|(tx, _barrier)| ConvShardSink {
                        tx: tx.clone(),
                        barrier_index: 0,
                    });
                    let task_config = RuleTaskConfig {
                        machine: Some(machine),
                        each_alias: None,
                        each_time_field: None,
                        executor: rule.executor,
                        window_sources,
                        sink_fanout: Arc::clone(&sink_fanout),
                        cancel: cancel.child_token(),
                        timeout_scan_interval,
                        router: Arc::clone(router),
                        metrics: metrics.clone(),
                        intermediate_targets: intermediate_targets.clone(),
                        pipe_registry: Arc::clone(&pipe_registry),
                        eos_flush: eos_tx.subscribe(),
                        push_rx,
                        shard_index: None,
                        shard_count: 1,
                        key_partitioned: false,
                        progress: progress.clone(),
                        conv_sink,
                        batch_drain: batch_drain.clone(),
                    };
                    if let Some(drain) = &batch_drain {
                        drain.add();
                    }
                    let rc = root_cancel.clone();
                    group.push(tokio::spawn(
                        async move { run_rule_task(task_config, rc).await },
                    ));
                }
            }
        }
    }

    // Drop our copy; the Reactor holds the master fanout so the sink channels
    // stay open until shutdown.
    drop(sink_fanout);

    // 批量排空屏障：所有任务已 spawn → 封口（之后不再登记参与者）。
    if let Some(drain) = &batch_drain {
        drain.seal();
    }

    group
}

/// 中间窗链路的最长跳数 → 关机排空需要的轮数（无链路时为 1）。
///
/// 边：规则 A 的 `yield` 目标是窗口 W，且规则 B `bind` 了 W → A → B。
/// 最长链有 d 条边时，关机需要 d+1 轮：第 1 轮上游 pull+relay，第 2 轮下游
/// 读到上一轮的 relay……最后一轮把链路末端消费完（issue #140 B11）。
fn intermediate_chain_rounds(rules: &[RunRule]) -> usize {
    let mut consumers: HashMap<&str, Vec<usize>> = HashMap::new();
    for (idx, rule) in rules.iter().enumerate() {
        for bind in &rule.executor.plan().binds {
            consumers.entry(bind.window.as_str()).or_default().push(idx);
        }
    }
    let edges: Vec<Vec<usize>> = rules
        .iter()
        .map(|rule| {
            consumers
                .get(rule.executor.plan().yield_plan.target.as_str())
                .cloned()
                .unwrap_or_default()
        })
        .collect();

    fn depth(
        from: usize,
        edges: &[Vec<usize>],
        memo: &mut Vec<Option<usize>>,
        on_stack: &mut Vec<bool>,
    ) -> usize {
        if let Some(d) = memo[from] {
            return d;
        }
        if on_stack[from] {
            return 0; // 环（yield 回环）：防御性截断，不再深入
        }
        on_stack[from] = true;
        let best = edges[from]
            .iter()
            .map(|&to| 1 + depth(to, edges, memo, on_stack))
            .max()
            .unwrap_or(0);
        on_stack[from] = false;
        memo[from] = Some(best);
        best
    }

    let mut memo = vec![None; rules.len()];
    let mut on_stack = vec![false; rules.len()];
    let max_edges = (0..rules.len())
        .map(|i| depth(i, &edges, &mut memo, &mut on_stack))
        .max()
        .unwrap_or(0);
    max_edges + 1
}

/// Resolve which windows a rule needs to subscribe to, based on its direct
/// bind.window → alias mapping.
pub(super) fn resolve_window_sources(
    window_aliases: &HashMap<String, Vec<String>>,
    registry: &WindowRegistry,
) -> Vec<WindowSource> {
    let mut sources = Vec::new();

    for (window_name, aliases) in window_aliases {
        let has_window = registry.get_window(window_name).is_some();
        let has_notify = registry.get_notifier(window_name).is_some();
        if let Some(window) = registry.get_window(window_name)
            && let Some(notify) = registry.get_notifier(window_name)
        {
            sources.push(WindowSource {
                window_name: window_name.clone(),
                window,
                notify,
                aliases: aliases.clone(),
            });
        } else {
            wf_warn!(
                conf,
                window = %window_name,
                has_window = has_window,
                has_notify = has_notify,
                "rule window source skipped — window or notifier missing in registry"
            );
        }
    }

    sources
}

#[cfg(test)]
mod tests {
    use super::{cleanup_leftover_spill_files_in, source_param_to_json};

    #[test]
    fn cleanup_leftover_spill_files_in_removes_only_spill_files() {
        // 设计 §8 时机③：启动清理只删 `spill_*.rb/.rbr`（崩溃残留）, 不动目录
        // 里其他文件（如用户/其他用途的数据文件）与子目录。
        let base = std::env::temp_dir().join(format!(
            "wf_spill_cleanup_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let dir = base.join("spilldir");
        std::fs::create_dir_all(&dir).expect("create temp dir");
        for f in [
            "spill_q18_1234.rb",
            "spill_q18_1234.rbr",
            "spill_q18_1234_2.rb", // key 分片文件
            "spill_q19_9999.rbr",
        ] {
            std::fs::write(dir.join(f), b"stale").expect("write stale file");
        }
        std::fs::write(dir.join("keep.rb"), b"data").expect("write unrelated");
        std::fs::write(dir.join("spill_notes.txt"), b"data").expect("write unrelated");
        // 名为 spill 文件的子目录不得被删（非普通文件）; 符号链接同理（unix）
        std::fs::create_dir(dir.join("spill_dir_x.rb")).expect("create subdir");
        #[cfg(unix)]
        std::os::unix::fs::symlink("keep.rb", dir.join("spill_link_x.rbr")).expect("symlink");

        let removed = cleanup_leftover_spill_files_in(&dir);
        assert_eq!(removed, 4, "只删 4 个 spill 库/侧车文件");
        assert!(!dir.join("spill_q18_1234.rb").exists());
        assert!(!dir.join("spill_q18_1234.rbr").exists());
        assert!(!dir.join("spill_q18_1234_2.rb").exists());
        assert!(!dir.join("spill_q19_9999.rbr").exists());
        assert!(dir.join("keep.rb").exists(), "非 spill 文件保留");
        assert!(dir.join("spill_notes.txt").exists(), "非 .rb/.rbr 后缀保留");
        assert!(
            dir.join("spill_dir_x.rb").is_dir(),
            "子目录不动（非普通文件）"
        );
        #[cfg(unix)]
        assert!(
            dir.join("spill_link_x.rbr").exists(),
            "符号链接不动（非普通文件）"
        );
        std::fs::remove_dir_all(&base).expect("remove temp dir");
    }

    #[test]
    fn cleanup_leftover_spill_files_in_missing_dir_returns_zero() {
        // 首次运行无 spill 目录（或从未建过）→ 返回 0, 不报错。
        let missing = std::env::temp_dir().join(format!(
            "wf_spill_cleanup_missing_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        assert_eq!(cleanup_leftover_spill_files_in(&missing), 0);
    }

    #[test]
    fn source_param_to_json_preserves_connector_types() {
        assert_eq!(source_param_to_json("5514"), serde_json::json!(5514));
        assert_eq!(source_param_to_json("true"), serde_json::json!(true));
        assert_eq!(source_param_to_json("1.5"), serde_json::json!(1.5));
        assert_eq!(
            source_param_to_json("0.0.0.0"),
            serde_json::json!("0.0.0.0")
        );
    }

    #[test]
    fn stats_row_fields_excludes_key_fields() {
        // P5+ 优化: 桶键字段不入行（close 已从 scope_key 注入 field_values）——
        // Q18 键 bidder/auction 从行字段子集排除, 即使 yield/entity 也引用它们。
        use std::collections::HashMap;
        use wf_lang::ast::{CloseMode, FieldRef, MatchMode};
        use wf_lang::plan::{
            BindPlan, EntityPlan, MatchPlan, ScorePlan, StatsAggPlan, StatsMeasurePlan,
            StatsOutputShapePlan, StatsPlan, WindowSpec, YieldField, YieldPlan,
        };

        let stats_plan = StatsPlan {
            window_spec: WindowSpec::Fixed(std::time::Duration::from_secs(1800)),
            keys: vec![
                wf_lang::ast::Expr::Field(FieldRef::Qualified("b".into(), "bidder".into())),
                wf_lang::ast::Expr::Field(FieldRef::Qualified("b".into(), "auction".into())),
            ],
            output_shape: StatsOutputShapePlan::Rows,
            measures: vec![StatsMeasurePlan {
                label: "last_price".into(),
                source_alias: "b".into(),
                where_expr: None,
                agg: StatsAggPlan::Last,
                field: Some(FieldRef::Qualified("b".into(), "price".into())),
                arg: None,
            }],
            tracked_bind_fields: HashMap::new(),
        };
        let plan = super::RulePlan {
            meta: Default::default(),
            name: "q18".into(),
            binds: vec![BindPlan {
                alias: "b".into(),
                window: "bid_events".into(),
                filter: None,
            }],
            lets: vec![],
            match_plan: MatchPlan {
                keys: vec![],
                key_exprs: Vec::new(),
                key_map: None,
                key_join: None,
                window_spec: WindowSpec::Fixed(std::time::Duration::from_secs(10)),
                event_steps: vec![],
                close_steps: vec![],
                close_mode: CloseMode::And,
                resolve: None,
                match_mode: MatchMode::Seq,
                accu: false,
                seq: None,
                tracked_bind_aliases: std::collections::HashSet::new(),
                tracked_bind_fields: HashMap::new(),
                field_modes: Default::default(),
                tracked_plain_fields: std::collections::HashSet::new(),
                needs_field_history: false,
                trigger_event_needed: false,
            },
            each_plan: None,
            stats_plan: Some(stats_plan.clone()),
            joins: vec![],
            r#where: None,
            entity_plan: EntityPlan {
                entity_type: "digit".into(),
                entity_id_expr: wf_lang::ast::Expr::Field(FieldRef::Qualified(
                    "b".into(),
                    "auction".into(),
                )),
            },
            yield_plan: YieldPlan {
                target: "alerts".into(),
                version: None,
                fields: vec![
                    YieldField {
                        name: "id".into(),
                        value: wf_lang::ast::Expr::Field(FieldRef::Qualified(
                            "b".into(),
                            "auction".into(),
                        )),
                    },
                    YieldField {
                        name: "detail".into(),
                        value: wf_lang::ast::Expr::Field(FieldRef::Qualified(
                            "b".into(),
                            "bidder".into(),
                        )),
                    },
                ],
            },
            score_plan: ScorePlan {
                expr: wf_lang::ast::Expr::Number(1.0),
            },
            pattern_origin: None,
            conv_plan: None,
            limits_plan: None,
            conv_window: None,
        };
        let row_fields = super::stats_row_fields(&plan, &stats_plan).expect("last 度量应产出子集");
        assert!(row_fields.contains("price"), "度量字段保留");
        assert!(
            !row_fields.contains("bidder"),
            "桶键不入行（即使 yield 引用）"
        );
        assert!(
            !row_fields.contains("auction"),
            "桶键不入行（即使 entity/yield 引用）"
        );
    }
}

#[cfg(test)]
#[path = "spawn_coverage.rs"]
mod spawn_coverage;
#[cfg(test)]
#[path = "spawn_coverage_more.rs"]
mod spawn_coverage_more;
#[cfg(test)]
#[path = "spawn_r4.rs"]
mod spawn_r4;
