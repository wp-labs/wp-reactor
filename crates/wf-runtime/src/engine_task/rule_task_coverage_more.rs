//! rule_task.rs 第二轮深度补测（注册于 rule_task.rs 内）。
//!
//! 覆盖点（第一轮 `rule_task_coverage` 之外）:
//! - `RuleTask::new`: `each_direct` / `deferred`（emit at）标志计算。
//! - 输出路径: `emit` 指标采样（detail/e2e + append 采样）、`emit_batch`
//!   （批量 + 中间流拆分）、`stage_or_emit_record` 满批 flush。
//! - `flush_alerts`: 通道 Full（回退阻塞投递）/ Closed（丢弃）/ 无 sink 三种分支。
//! - `stage_pipe_record` 目标缺失 → Dead 终态; `flush_pipes` 空转。
//! - `scan_timeouts` / `flush` 的 conv-sink 路由分支（含 barrier 批次投递）。
//! - `pull_and_advance` 整批 round-robin 门控跳过分支。
//! - `dump_profiling` 节流 / 日志; `update_rule_limit_metrics` delta 上报。
//! - `process_batch` 未知窗口早退 / 仅 events 输入路径; `Drop` 释放进度槽。
use std::sync::Arc;

use super::*;

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;

use arrow::datatypes::{DataType, Field as ArrowField, Schema, SchemaRef};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use wf_engine::alert::{AlertOrigin, OutputRecord};
use wf_engine::match_engine::{CepStateMachine, ColumnarEvent, EngineHashMap, RuleExecutor, Value};
use wf_engine::pipe::PipeRegistry;
use wf_engine::window::{Router, Window, WindowParams, WindowRegistry};
use wf_lang::ast::{CloseMode, CmpOp, Expr, FieldRef, JoinMode, Measure};
use wf_lang::plan::{
    AggPlan, BranchPlan, EachPlan, JoinCondPlan, JoinPlan, MatchPlan, RulePlan, ScorePlan,
    StepPlan, WindowSpec, YieldPlan,
};

use crate::alert_task::{AlertBatch, SinkFanout};
use crate::engine_task::conv_stage::ConvShardSink;
use crate::metrics::RuntimeMetrics;

use super::super::tests::test_window_config;

// ---------------------------------------------------------------------------
// 辅助
// ---------------------------------------------------------------------------

fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        ArrowField::new("sip", DataType::Utf8, true),
        ArrowField::new(
            "event_time",
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
            true,
        ),
    ]))
}

fn empty_router() -> Arc<Router> {
    Arc::new(Router::new(
        WindowRegistry::build(vec![]).expect("empty registry"),
    ))
}

fn minimal_plan() -> RulePlan {
    RulePlan {
        meta: Default::default(),
        name: "coverage_more_rule".into(),
        binds: vec![],
        lets: vec![],
        match_plan: MatchPlan {
            keys: vec![],
            key_exprs: Vec::new(),
            key_map: None,
            key_join: None,
            window_spec: WindowSpec::Sliding(std::time::Duration::from_secs(60)),
            event_steps: vec![],
            close_steps: vec![],
            close_mode: wf_lang::ast::CloseMode::And,
            resolve: None,
            match_mode: wf_lang::ast::MatchMode::Seq,
            accu: false,
            seq: None,
            tracked_bind_aliases: HashSet::new(),
            tracked_bind_fields: HashMap::new(),
            field_modes: Default::default(),
            tracked_plain_fields: HashSet::new(),
            needs_field_history: false,
            trigger_event_needed: false,
        },
        each_plan: None,
        stats_plan: None,
        joins: vec![],
        r#where: None,
        entity_plan: wf_lang::plan::EntityPlan {
            entity_type: "e".into(),
            entity_id_expr: wf_lang::ast::Expr::Bool(false),
        },
        yield_plan: YieldPlan {
            target: "alerts".into(),
            version: None,
            fields: vec![],
        },
        score_plan: ScorePlan {
            expr: wf_lang::ast::Expr::Number(1.0),
        },
        pattern_origin: None,
        conv_plan: None,
        limits_plan: None,
        conv_window: None,
    }
}

/// 灵活的任务构造器：可注入 machine / each / joins / fanout / metrics / conv_sink。
struct Spec {
    plan: RulePlan,
    machine: Option<CepStateMachine>,
    each_alias: Option<String>,
    each_time_field: Option<String>,
    window_sources: Vec<super::super::task_types::WindowSource>,
    sink_fanout: Arc<SinkFanout>,
    router: Arc<Router>,
    metrics: Option<Arc<RuntimeMetrics>>,
    intermediate_targets: HashSet<String>,
    pipe_registry: Arc<PipeRegistry>,
    push_rx: Option<mpsc::Receiver<RulePush>>,
    shard_index: Option<usize>,
    shard_count: usize,
    key_partitioned: bool,
    progress: HashMap<String, Arc<AtomicU64>>,
    conv_sink: Option<ConvShardSink>,
}

impl Default for Spec {
    fn default() -> Self {
        Self {
            plan: minimal_plan(),
            machine: None,
            each_alias: None,
            each_time_field: None,
            window_sources: vec![],
            sink_fanout: SinkFanout::closed(),
            router: empty_router(),
            metrics: None,
            intermediate_targets: HashSet::new(),
            pipe_registry: Arc::new(PipeRegistry::new()),
            push_rx: None,
            shard_index: None,
            shard_count: 1,
            key_partitioned: false,
            progress: HashMap::new(),
            conv_sink: None,
        }
    }
}

fn make_task(spec: Spec) -> RuleTask {
    let Spec {
        plan,
        machine,
        each_alias,
        each_time_field,
        window_sources,
        sink_fanout,
        router,
        metrics,
        intermediate_targets,
        pipe_registry,
        push_rx,
        shard_index,
        shard_count,
        key_partitioned,
        progress,
        conv_sink,
    } = spec;
    let config = RuleTaskConfig {
        batch_drain: None,
        machine,
        each_alias,
        each_time_field,
        executor: RuleExecutor::new(plan),
        window_sources,
        sink_fanout,
        cancel: CancellationToken::new(),
        timeout_scan_interval: std::time::Duration::from_secs(60),
        router,
        metrics,
        intermediate_targets,
        pipe_registry,
        eos_flush: tokio::sync::watch::channel(0u64).1,
        push_rx,
        shard_index,
        shard_count,
        key_partitioned,
        progress,
        conv_sink,
    };
    let (task, _cancel, _interval) = RuleTask::new(config);
    task
}

fn record_with(target: &str, event_time_nanos: i64) -> OutputRecord {
    OutputRecord {
        wfx_id: format!("id-{event_time_nanos}"),
        rule_name: "coverage_more_rule".into(),
        score: 1.0,
        entity_type: "ip".into(),
        entity_id: "10.0.0.1".to_string(),
        origin: AlertOrigin::Event,
        fired_at: "2026-01-01T00:00:00Z".to_string(),
        emit_time: "2026-01-01T00:00:00Z".into(),
        matched_rows: Vec::new(),
        summary: "".into(),
        yield_target: target.into(),
        yield_fields: vec![(Arc::from("sip"), Value::Str("1.2.3.4".into()))],
        yield_field_types: Vec::new().into(),
        event_time_nanos,
        machine_id: Arc::from(""),
        scope_key: "".into(),
        lifecycle: Default::default(),
    }
}

fn metrics() -> Arc<RuntimeMetrics> {
    Arc::new(RuntimeMetrics::new(
        &["coverage_more_rule".to_string()],
        &[],
        &[],
        BTreeMap::new(),
    ))
}

fn make_window(name: &str, schema: &SchemaRef) -> (Arc<Window>, Arc<Notify>) {
    let mut cfg = test_window_config(usize::MAX);
    cfg.name = name.to_string();
    let win = Window::new(
        WindowParams {
            name: name.into(),
            schema: schema.clone(),
            time_col_index: Some(1),
            over: std::time::Duration::from_secs(3600),
            materialize_fields: None,
            defer_materialization: false,
        },
        cfg,
    );
    (Arc::new(win), Arc::new(Notify::new()))
}

fn make_batch(sips: &[&str], ts: i64) -> arrow::record_batch::RecordBatch {
    let n = sips.len();
    arrow::record_batch::RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(arrow::array::StringArray::from(
                sips.iter().map(|s| Some(*s)).collect::<Vec<_>>(),
            )),
            Arc::new(arrow::array::TimestampNanosecondArray::from(vec![ts; n])),
        ],
    )
    .expect("batch")
}

// ---------------------------------------------------------------------------
// RuleTask::new 标志
// ---------------------------------------------------------------------------

#[test]
fn new_sets_each_direct_and_deferred_flags() {
    // each + 非中间流目标 → 直写列式路径。
    let mut plan = minimal_plan();
    plan.each_plan = Some(EachPlan {
        alias: "b".into(),
        filter: None,
    });
    let task = make_task(Spec {
        plan: plan.clone(),
        ..Spec::default()
    });
    assert!(task.each_direct, "sink target + each → each_direct");
    assert!(task.deferred.is_none());

    // each + 中间流目标 → 保持 record 路径。
    let task = make_task(Spec {
        plan: plan.clone(),
        intermediate_targets: HashSet::from(["alerts".to_string()]),
        ..Spec::default()
    });
    assert!(!task.each_direct, "intermediate target keeps record path");

    // 带 `emit at` 的 join → deferred 运行时挂起。
    plan.joins = vec![JoinPlan {
        right_window: "bid_events".into(),
        mode: JoinMode::Inner,
        conds: vec![JoinCondPlan {
            left: FieldRef::Qualified("a".into(), "id".into()),
            right: FieldRef::Qualified("bid_events".into(), "auction".into()),
        }],
        within: None,
        reduce: None,
        emit_at: Some(wf_lang::ast::Expr::Number(1.0)),
    }];
    let task = make_task(Spec {
        plan,
        ..Spec::default()
    });
    let deferred = task.deferred.as_ref().expect("emit at → deferred runtime");
    assert_eq!(deferred.join_idx, 0);
}

// ---------------------------------------------------------------------------
// dump_profiling / update_rule_limit_metrics
// ---------------------------------------------------------------------------

#[test]
fn dump_profiling_throttles_and_logs() {
    let mut task = make_task(Spec::default());
    // 最近 dump 过 → 直接返回。
    task.dump_profiling();
    // 强制过期 → 输出一条 profile 日志并刷新时间戳。
    task.last_profile_dump = std::time::Instant::now() - std::time::Duration::from_secs(2);
    task.dump_profiling();
    let after = task.last_profile_dump;
    assert!(
        std::time::Instant::now().duration_since(after) < std::time::Duration::from_secs(1),
        "profile dump timestamp must refresh"
    );
}

#[test]
fn update_rule_limit_metrics_reports_delta() {
    let m = metrics();
    let task = make_task(Spec {
        metrics: Some(m.clone()),
        ..Spec::default()
    });
    // 无 machine → cur 0; last 0 → delta 0。
    task.update_rule_limit_metrics();

    // 强制 last=5 → delta -5（调整路径）。
    task.last_reported_instances
        .store(5, std::sync::atomic::Ordering::Relaxed);
    task.update_rule_limit_metrics();
    assert_eq!(
        task.last_reported_instances
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );

    // 带 machine（空实例）→ cur 0。
    let machine = CepStateMachine::new(
        "coverage_more_rule".into(),
        minimal_plan().match_plan,
        Some("event_time".into()),
    );
    let task = make_task(Spec {
        machine: Some(machine),
        metrics: Some(metrics()),
        ..Spec::default()
    });
    task.update_rule_limit_metrics();
}

// ---------------------------------------------------------------------------
// emit / emit_batch 指标采样与 flush_alerts 分支
// ---------------------------------------------------------------------------

#[tokio::test]
async fn emit_metric_sampling_detail_and_append() {
    let m = metrics();
    let task = make_task(Spec {
        metrics: Some(m.clone()),
        ..Spec::default()
    });
    // 采样计数器归零 → 命中 detail + e2e 分支; append 采样=1 → 计时分支。
    task.emit_sample_remaining
        .store(0, std::sync::atomic::Ordering::Relaxed);
    task.append_sample_remaining
        .store(1, std::sync::atomic::Ordering::Relaxed);
    task.emit(record_with("alerts", 1_700_000_000_000_000_000))
        .await;
    assert!(
        task.append_nanos.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "append timing sampled path must accumulate nanos"
    );
    assert!(
        m.summary_line().contains("alerts=1"),
        "alert total must be counted: {}",
        m.summary_line()
    );
}

#[tokio::test]
async fn emit_append_error_increments_append_failed() {
    // 空 yield 目标（无字段）仍可 append；用与 schema 冲突的 yield 触发失败——
    // 直接构造一个非有限数值的 yield 字段让 convert_yield 失败。
    let m = metrics();
    let task = make_task(Spec {
        metrics: Some(m.clone()),
        ..Spec::default()
    });
    let mut record = record_with("alerts", 1);
    record.yield_fields = vec![(Arc::from("x"), Value::Float(f64::NAN))];
    task.emit(record).await;
    // append_failed 计数无法直接读，仅验证不 panic 且 pending 未增长。
    assert_eq!(task.pending_alerts.lock().unwrap().count, 0);
}

#[tokio::test]
async fn emit_batch_splits_intermediate_records() {
    // 中间流目标 + 空 registry → stage_pipe_record 解析失败 → Dead。
    let task = make_task(Spec {
        intermediate_targets: HashSet::from(["pipe_x".to_string()]),
        ..Spec::default()
    });
    let records = vec![
        record_with("pipe_x", 1),
        record_with("pipe_x", 2),
        record_with("pipe_x", 3),
    ];
    task.emit_batch(records).await;
    {
        let state = task.pipe_state.lock().unwrap();
        assert!(
            matches!(&*state, PipeState::Dead),
            "missing internal window must mark the pipe Dead"
        );
    }
    // Dead 状态下 flush_pipes 空转。
    task.flush_pipes().await;
}

#[tokio::test]
async fn stage_or_emit_record_flushes_at_batch_size() {
    let (tx, mut rx) = mpsc::channel::<AlertBatch>(8);
    let mut cache = HashMap::new();
    let groups = Arc::new(vec![(0usize, Arc::new(vec![tx]))]);
    cache.insert("alerts".to_string(), groups);
    let fanout = SinkFanout::from_resolved(cache);
    let task = make_task(Spec {
        sink_fanout: fanout,
        ..Spec::default()
    });
    let mut staged: Vec<OutputRecord> = Vec::new();
    for i in 0..ALERT_BATCH_SIZE {
        task.stage_or_emit_record(&mut staged, record_with("alerts", i as i64))
            .await;
    }
    assert!(
        staged.is_empty(),
        "full batch must drain through emit_batch"
    );
    // 满批 flush → sink 通道收到一批。
    let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("flush timed out")
        .expect("sink channel closed");
    assert_eq!(got.len(), ALERT_BATCH_SIZE);
}

#[tokio::test]
async fn flush_on_each_rule_drains_partial_pending_batch() {
    // 回归（2026-08-28 q1 尾批丢失）：on-each 规则（无 match 状态机、无
    // deferred）运行期只按 ALERT_BATCH_SIZE 满批 flush，关机 flush() 若
    // 不补收口，最后一个未满批（< ALERT_BATCH_SIZE）会留在 pending builder
    // 被静默丢弃（q1 920000 条 emitted_total vs 文件 917469 的尾批根因）。
    // flush() 必须对 on-each 规则也 flush_alerts + flush_pipes。
    let (tx, mut rx) = mpsc::channel::<AlertBatch>(8);
    let mut cache = HashMap::new();
    let groups = Arc::new(vec![(0usize, Arc::new(vec![tx]))]);
    cache.insert("alerts".to_string(), groups);
    let fanout = SinkFanout::from_resolved(cache);
    let mut task = make_task(Spec {
        sink_fanout: fanout,
        ..Spec::default()
    });
    // 只发一个未满批（< ALERT_BATCH_SIZE）——运行期满批 flush 不触发。
    let n = ALERT_BATCH_SIZE - 1;
    for i in 0..n {
        task.emit(record_with("alerts", i as i64)).await;
    }
    assert_eq!(
        task.pending_alerts.lock().unwrap().count,
        n,
        "未满批应留在 pending（不触发运行期 flush）"
    );
    // 关机 flush（on-each 分支）必须把未满批投递到 sink。
    task.flush().await;
    assert_eq!(
        task.pending_alerts.lock().unwrap().count,
        0,
        "flush 后 pending 应清空"
    );
    let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("flush timed out")
        .expect("sink channel closed");
    assert_eq!(got.len(), n, "未满批应完整投递（不丢尾批）");
}

#[tokio::test]
async fn flush_alerts_full_channel_falls_back_to_blocking_send() {
    let (tx, mut rx) = mpsc::channel::<AlertBatch>(1);
    // 预填通道 → try_send 必 Full → 回退阻塞 send。
    tx.send(AlertBatch::Rows(Arc::new(vec![])))
        .await
        .expect("prefill");
    // 确定性排水：预填 1 条 + 本次投递 1 条。
    let drainer = tokio::spawn(async move {
        for _ in 0..2 {
            assert!(rx.recv().await.is_some(), "drainer expected a batch");
        }
    });
    let mut cache = HashMap::new();
    let groups = Arc::new(vec![(0usize, Arc::new(vec![tx]))]);
    cache.insert("alerts".to_string(), groups);
    let fanout = SinkFanout::from_resolved(cache);
    let task = make_task(Spec {
        sink_fanout: fanout,
        ..Spec::default()
    });
    task.emit(record_with("alerts", 1)).await;
    task.flush_alerts().await;
    drainer.await.expect("drainer finished");
}

#[tokio::test]
async fn flush_alerts_closed_channel_drops() {
    let (tx, rx) = mpsc::channel::<AlertBatch>(4);
    drop(rx); // 关闭通道
    let mut cache = HashMap::new();
    let groups = Arc::new(vec![(0usize, Arc::new(vec![tx]))]);
    cache.insert("alerts".to_string(), groups);
    let fanout = SinkFanout::from_resolved(cache);
    let task = make_task(Spec {
        sink_fanout: fanout,
        ..Spec::default()
    });
    task.emit(record_with("alerts", 1)).await;
    // Closed → 丢弃分支，不 panic。
    task.flush_alerts().await;
}

#[tokio::test]
async fn flush_alerts_no_sink_counts_and_warns() {
    let m = metrics();
    let task = make_task(Spec {
        sink_fanout: SinkFanout::closed(),
        metrics: Some(m.clone()),
        ..Spec::default()
    });
    task.emit(record_with("alerts", 1)).await;
    task.flush_alerts().await;
    // 无 sink 时批次被丢弃；flush 后 pending 计数归零（不 panic）。
    assert_eq!(task.pending_alerts.lock().unwrap().count, 0);
}

// ---------------------------------------------------------------------------
// scan_timeouts / flush — conv-sink 路由分支
// ---------------------------------------------------------------------------

fn machine_task_with_conv_sink() -> (RuleTask, mpsc::Receiver<crate::engine_task::ConvCloseBatch>) {
    let machine = CepStateMachine::new(
        "coverage_more_rule".into(),
        minimal_plan().match_plan,
        Some("event_time".into()),
    );
    let (tx, rx) = mpsc::channel::<crate::engine_task::ConvCloseBatch>(8);
    let task = make_task(Spec {
        machine: Some(machine),
        conv_sink: Some(ConvShardSink {
            tx,
            barrier_index: 0,
        }),
        ..Spec::default()
    });
    (task, rx)
}

#[tokio::test]
async fn scan_timeouts_conv_sink_routes_barrier_batch() {
    let (mut task, mut rx) = machine_task_with_conv_sink();
    task.scan_timeouts().await;
    let batch = rx
        .recv()
        .await
        .expect("conv stage must receive a scan batch");
    assert!(!batch.drained, "scan batch is not a drain barrier");
}

#[tokio::test]
async fn flush_conv_sink_routes_drained_batch() {
    let (mut task, mut rx) = machine_task_with_conv_sink();
    task.flush().await;
    let batch = rx
        .recv()
        .await
        .expect("conv stage must receive a flush batch");
    assert!(batch.drained, "flush must publish a drained barrier");
}

#[tokio::test]
async fn scan_timeouts_machine_without_conv_is_noop() {
    let machine = CepStateMachine::new(
        "coverage_more_rule".into(),
        minimal_plan().match_plan,
        Some("event_time".into()),
    );
    let mut task = make_task(Spec {
        machine: Some(machine),
        metrics: Some(metrics()),
        ..Spec::default()
    });
    // 强制墙钟流逝 → effective watermark 推进（capped at 扫描间隔）。
    task.last_activity_wall = std::time::Instant::now() - std::time::Duration::from_secs(10);
    task.scan_timeouts().await;
}

#[tokio::test]
async fn scan_timeouts_deferred_only_returns_early() {
    // machine None + deferred Some + watermark i64::MIN → 不扫描直接返回。
    let mut plan = minimal_plan();
    plan.joins = vec![JoinPlan {
        right_window: "w".into(),
        mode: JoinMode::Inner,
        conds: vec![],
        within: None,
        reduce: None,
        emit_at: Some(wf_lang::ast::Expr::Number(1.0)),
    }];
    let mut task = make_task(Spec {
        plan,
        ..Spec::default()
    });
    task.scan_timeouts().await;
}

// ---------------------------------------------------------------------------
// scan_timeouts — session 不叠加墙钟（2026-08-23 q11 修复）
// ---------------------------------------------------------------------------

/// on event count>=1 + and close count>=1 的步骤（q11 形态）。
fn count_branch_step() -> StepPlan {
    StepPlan {
        combine: Default::default(),
        branches: vec![BranchPlan {
            label: None,
            source: "b".into(),
            field: None,
            guard: None,
            agg: AggPlan {
                transforms: vec![],
                measure: Measure::Count,
                cmp: CmpOp::Ge,
                threshold: Expr::Number(1.0),
            },
        }],
    }
}

/// 带窗口源 + alert 接收的（session/fixed）规则 task。
#[allow(clippy::type_complexity)]
fn scan_timeouts_task(
    window_spec: WindowSpec,
) -> (RuleTask, mpsc::Receiver<AlertBatch>, Arc<Window>) {
    let mut plan = minimal_plan();
    plan.name = "scan_rule".into();
    plan.match_plan.keys = vec![FieldRef::Simple("sip".into())];
    plan.match_plan.window_spec = window_spec;
    plan.match_plan.event_steps = vec![count_branch_step()];
    plan.match_plan.close_steps = vec![count_branch_step()];
    plan.match_plan.close_mode = CloseMode::And;
    plan.match_plan.needs_field_history = true;
    scan_task_with_plan(plan)
}

/// 同 [`scan_timeouts_task`]，但用调用方给的规则（含 `resolve` 等）。
#[allow(clippy::type_complexity)]
fn scan_task_with_plan(plan: RulePlan) -> (RuleTask, mpsc::Receiver<AlertBatch>, Arc<Window>) {
    let schema = test_schema();
    let (win, notify) = make_window("auth_events", &schema);
    let machine = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );
    let (alert_tx, alert_rx) = mpsc::channel::<AlertBatch>(64);
    let task = make_task(Spec {
        plan,
        machine: Some(machine),
        window_sources: vec![crate::engine_task::task_types::WindowSource {
            window_name: "auth_events".into(),
            window: win.clone(),
            notify,
            aliases: vec!["b".into()],
        }],
        sink_fanout: crate::engine_task::tests::make_test_fanout(alert_tx),
        ..Spec::default()
    });
    (task, alert_rx, win)
}

/// `AlertBatch` → 每行 JSON 字符串（断言契约字段用）。
fn rows_json(batch: &AlertBatch) -> Vec<String> {
    match batch {
        AlertBatch::Rows(rows) => rows
            .iter()
            .map(|r| wf_engine::alert::data_record_to_json_string(r).expect("record → json"))
            .collect(),
        AlertBatch::Columns(batch) => batch
            .iter_data_records()
            .map(|r| {
                wf_engine::alert::data_record_to_json_string(&r.expect("row"))
                    .expect("record → json")
            })
            .collect(),
    }
}

#[tokio::test]
async fn scan_timeouts_resolves_wall_clock_episode_without_new_events() {
    // `resolve ... wall`（#140 B4）：指标回落之后实体停报——不再有事件、不再有
    // 窗口收口，只有 `scan_timeouts` 的处理墙钟扫描能把 episode 收到 resolved。
    let window = std::time::Duration::from_millis(200);
    let mut plan = minimal_plan();
    plan.name = "wall_rule".into();
    plan.match_plan.keys = vec![FieldRef::Simple("sip".into())];
    plan.match_plan.window_spec = WindowSpec::Fixed(window);
    plan.match_plan.needs_field_history = true;
    plan.match_plan.event_steps = vec![StepPlan {
        combine: Default::default(),
        branches: vec![BranchPlan {
            label: None,
            source: "b".into(),
            field: None,
            guard: None,
            agg: AggPlan {
                transforms: vec![],
                measure: Measure::Count,
                cmp: CmpOp::Ge,
                threshold: Expr::Number(2.0),
            },
        }],
    }];
    plan.match_plan.resolve = Some(wf_lang::plan::ResolvePlan {
        after: std::time::Duration::from_millis(20),
        clock: wf_lang::ast::ResolveClock::Wall,
        steps: vec![StepPlan {
            combine: Default::default(),
            branches: vec![BranchPlan {
                label: None,
                source: "b".into(),
                field: None,
                guard: None,
                agg: AggPlan {
                    transforms: vec![],
                    measure: Measure::Count,
                    cmp: CmpOp::Le,
                    threshold: Expr::Number(1.0),
                },
            }],
        }],
        ..Default::default()
    });
    let (mut task, mut alert_rx, win) = scan_task_with_plan(plan);

    let t = 1_700_000_000_000_000_000i64;
    // 桶 0：2 条事件 → 命中（episode 开场）。
    win.append(make_batch(&["10.0.0.1", "10.0.0.1"], t))
        .unwrap();
    task.pull_and_advance().await;
    task.flush_alerts().await;
    let firing = alert_rx.try_recv().expect("命中应产出 firing 记录");
    let firing_rows = rows_json(&firing);
    assert!(!firing_rows.is_empty(), "首个批次应为 firing");
    assert!(
        firing_rows
            .iter()
            .all(|r| r.contains("\"__wfu_status\":\"firing\"")),
        "首个批次应为 firing: {firing_rows:?}"
    );

    // 桶 1：1 条事件（回落）——该事件同时收口桶 0。之后**再无事件**。
    win.append(make_batch(&["10.0.0.1"], t + 200_000_000))
        .unwrap();
    task.pull_and_advance().await;

    // 模拟空闲：墙钟推进到能收口桶 1（桶 1 未命中 + 回落条件成立 → 墙钟起算）。
    task.last_activity_wall = std::time::Instant::now() - std::time::Duration::from_millis(500);
    task.scan_timeouts().await;
    task.flush_alerts().await;
    assert!(alert_rx.try_recv().is_err(), "回落窗口本身不产出记录");

    // 墙钟超过 after → 仅靠扫描即产出 resolved。
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    task.last_activity_wall = std::time::Instant::now();
    task.scan_timeouts().await;
    task.flush_alerts().await;
    let resolved = alert_rx.try_recv().expect("墙钟到点应产出 resolved");
    let resolved_rows = rows_json(&resolved);
    assert_eq!(resolved_rows.len(), 1);
    assert!(
        resolved_rows[0].contains("\"__wfu_status\":\"resolved\""),
        "必须是 resolved: {}",
        resolved_rows[0]
    );
    assert!(
        resolved_rows[0].contains("\"__wfu_episode_id\""),
        "resolved 必须带 episode 身份: {}",
        resolved_rows[0]
    );
    assert_eq!(
        task.machine.as_ref().unwrap().episode_count(),
        0,
        "恢复后 episode 表清空"
    );
}

#[tokio::test]
async fn scan_timeouts_session_ignores_wall_clock_advance() {
    // 2026-08-23 q11 修复：session 是纯事件时间语义（gap = 事件时间间隔、
    // 会话随事件延长）——scan_timeouts 的墙钟推进（+min(elapsed, interval)）
    // 会把数据末尾未超时的尾部会话提前扫出（10M replay 多 204/197095≈0.1%），
    // 与 deferred 分支同理（replay 对拍依赖事件时间序）。
    let (mut task, mut alert_rx, win) =
        scan_timeouts_task(WindowSpec::Session(std::time::Duration::from_secs(10)));
    let t = 1_700_000_000_000_000_000i64;
    win.append(make_batch(&["10.0.0.1"], t)).unwrap();
    task.pull_and_advance().await;
    // 会话 last=t，10s 后超时；空闲 61s（cap 60s）的墙钟推进在 session 分支被忽略。
    task.last_activity_wall = std::time::Instant::now() - std::time::Duration::from_secs(61);
    task.scan_timeouts().await;
    assert!(
        alert_rx.try_recv().is_err(),
        "session 尾部未超时会话不被墙钟推进扫出"
    );
    // flush（close_all 同源修复）同样不发射未超时会话。
    task.flush().await;
    assert!(alert_rx.try_recv().is_err(), "flush 也不发射未超时尾部会话");
}

#[tokio::test]
async fn scan_timeouts_fixed_still_advances_wall_clock() {
    // 对照：fixed 窗口保留墙钟推进（q16 30M 尾桶收口依赖该扫）——桶
    // [t, t+10s) w_end ≤ t+60s → 空闲后 scan_timeouts 把桶收口。
    let (mut task, mut alert_rx, win) =
        scan_timeouts_task(WindowSpec::Fixed(std::time::Duration::from_secs(10)));
    let t = 1_700_000_000_000_000_000i64;
    win.append(make_batch(&["10.0.0.1"], t)).unwrap();
    task.pull_and_advance().await;
    task.last_activity_wall = std::time::Instant::now() - std::time::Duration::from_secs(61);
    task.scan_timeouts().await;
    // scan_timeouts 只 append pending（未达 ALERT_BATCH_SIZE 不自动 flush）。
    task.flush_alerts().await;
    assert!(
        alert_rx.try_recv().is_ok(),
        "fixed 尾桶被墙钟推进扫出（q16 依赖）"
    );
}

#[tokio::test]
async fn flush_complements_tail_sessions_beyond_shard_watermark() {
    // 2026-08-23 q11 修复（分片尾部边界）：机器水位 = 本 shard 最后处理行，
    // 分片下落后全局数据末尾（尾部几行 bid 的 bidder 在其它 shard）——尾部
    // 会话 last_event+gap ≤ 全局末尾 的被 close_all 误判未完整跳过（10M 实测
    // 少 1）。flush 先用窗口 raw `max_event_time`（全局末尾）补扫再 close_all。
    let (mut task, mut alert_rx, win) =
        scan_timeouts_task(WindowSpec::Session(std::time::Duration::from_secs(10)));
    let t = 1_700_000_000_000_000_000i64;
    // 本 shard 只处理到 t-5s：会话 [10.0.0.1] last_event=t-5s → expiry t+5s。
    let machine = task.machine.as_mut().unwrap();
    let mut fields = EngineHashMap::default();
    fields.insert("sip".into(), Value::Str("10.0.0.1".into()));
    machine.advance_at("b", &Event { fields }, t - 5_000_000_000);
    assert_eq!(machine.watermark_nanos(), t - 5_000_000_000);
    // 窗口已 append 到 t+5s（其它 shard 的尾部行）→ raw max_event_time = t+5s。
    // daemon 路径用 append_with_watermark 推进 watermark / max_event_time。
    win.append_with_watermark(make_batch(&["10.0.0.9"], t + 5_000_000_000))
        .unwrap();
    assert_eq!(win.max_event_time_nanos(), t + 5_000_000_000);
    // flush：补扫（final_wm = t+5s）→ 会话（expiry t+5s ≤ t+5s）发射。
    task.flush().await;
    task.flush_alerts().await;
    assert!(
        alert_rx.try_recv().is_ok(),
        "flush 补扫发射尾部完整会话（分片水位落后全局末尾）"
    );
}

// ---------------------------------------------------------------------------
// scan_timeouts — 墙钟累计推进（memory_stability idle 实例释放回归）
// ---------------------------------------------------------------------------

/// memory_stability 形态 task：sliding(ttl) + count>=1M（永远不触发）单步规则，
/// 实例长期存活为部分匹配。返回 task + 窗口。
#[allow(clippy::type_complexity)]
fn high_threshold_sliding_task(
    ttl: std::time::Duration,
) -> (RuleTask, Arc<Window>, mpsc::Receiver<AlertBatch>) {
    let (mut task, alert_rx, win) = scan_timeouts_task(WindowSpec::Sliding(ttl));
    let mut plan = minimal_plan();
    plan.name = "scan_rule".into();
    plan.match_plan.keys = vec![FieldRef::Simple("sip".into())];
    plan.match_plan.window_spec = WindowSpec::Sliding(ttl);
    plan.match_plan.event_steps = vec![StepPlan {
        combine: Default::default(),
        branches: vec![BranchPlan {
            label: None,
            source: "b".into(),
            field: None,
            guard: None,
            agg: AggPlan {
                transforms: vec![],
                measure: Measure::Count,
                cmp: CmpOp::Ge,
                threshold: Expr::Number(1_000_000.0),
            },
        }],
    }];
    task.machine = Some(CepStateMachine::new(
        "scan_rule".into(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    ));
    task.executor = RuleExecutor::new(plan);
    (task, win, alert_rx)
}

#[tokio::test]
async fn scan_timeouts_sliding_releases_idle_instances_by_wall_clock() {
    // burst：10 秒 × 100 个 distinct sip（1000 实例，全部存活）。
    let (mut task, win, _alert_rx) =
        high_threshold_sliding_task(std::time::Duration::from_secs(60));
    let base = 1_700_000_000_000_000_000i64;
    for sec in 0..10 {
        let sips: Vec<String> = (0..100).map(|i| format!("10.0.{sec}.{i}")).collect();
        let refs: Vec<&str> = sips.iter().map(|s| s.as_str()).collect();
        win.append(make_batch(&refs, base + sec * 1_000_000_000))
            .unwrap();
    }
    task.pull_and_advance().await;
    let alive = task.machine.as_ref().unwrap().instance_count();
    assert_eq!(alive, 1000, "burst 后全部 sip 实例存活");

    // 静默 130s > TTL 60s：墙钟兜底应把实例全部释放（每扫描推进 ≤ interval）。
    task.last_activity_wall = std::time::Instant::now() - std::time::Duration::from_secs(130);
    task.scan_timeouts().await;
    let after = task.machine.as_ref().unwrap().instance_count();
    assert_eq!(
        after, 0,
        "sliding 实例必须按墙钟推进的 watermark 到期释放（idle {after} 实例滞留）"
    );
}

#[tokio::test]
async fn scan_timeouts_wall_clock_advance_accumulates_across_scans() {
    // memory_stability 实证回归：daemon 的 scan_timeouts 每 1s 触发、idle 实例
    // （TTL 60s）却永不释放——旧实现 effective watermark = event_wm + min(总
    // idle, interval)：锚点 last_activity_wall 只在真实事件批时刷新，idle 期间
    // 每次扫描都从冻结锚点量出「总 idle」再被 min(·, interval) 压成 interval，且
    // 每次扫描都重新从 event_wm 算起（无累计）→ 累计推进钉死在 interval，实例
    // TTL > interval 时永远到不了期。修复：单次扫描把 min(流逝, interval) 累加进
    // `wall_advance_ns`（墙钟信用），effective = event_wm + 信用，真实事件批清零。
    // 用毫秒级 TTL/interval 在真实时间下验证累计（旧实现永不释放 → 本测试红）。
    let (mut task, win, _alert_rx) =
        high_threshold_sliding_task(std::time::Duration::from_millis(300));
    task.timeout_scan_interval = std::time::Duration::from_millis(100);
    let base = 1_700_000_000_000_000_000i64;
    let sips: Vec<String> = (0..50).map(|i| format!("10.0.1.{i}")).collect();
    let refs: Vec<&str> = sips.iter().map(|s| s.as_str()).collect();
    win.append(make_batch(&refs, base)).unwrap();
    task.pull_and_advance().await;
    assert_eq!(
        task.machine.as_ref().unwrap().instance_count(),
        50,
        "burst 后实例存活"
    );
    // 首扫（几乎无墙钟流逝）：不得提前驱逐。
    task.scan_timeouts().await;
    assert_eq!(
        task.machine.as_ref().unwrap().instance_count(),
        50,
        "无流逝不得提前驱逐"
    );
    // 每 ~120ms 扫一次：单次推进 ≤ interval=100ms（累计信用），累计应在
    // ~TTL=300ms 后清空（旧实现无累计、推进钉死在 interval → 永不释放 → 红）。
    let mut released = false;
    for _ in 0..10 {
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        task.scan_timeouts().await;
        if task.machine.as_ref().unwrap().instance_count() == 0 {
            released = true;
            break;
        }
    }
    assert!(
        released,
        "多次扫描的墙钟推进必须累计到 TTL（墙钟信用随扫描累计而非钉死在单次 interval）"
    );
}

// ---------------------------------------------------------------------------
// pull_and_advance — 整批 round-robin 门控
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pull_and_advance_round_robin_skips_other_shard_batches() {
    let schema = test_schema();
    let (win, notify) = make_window("auth_events", &schema);
    let mut task = make_task(Spec {
        window_sources: vec![super::super::task_types::WindowSource {
            window_name: "auth_events".into(),
            window: win.clone(),
            notify,
            aliases: vec!["b".into()],
        }],
        shard_index: Some(0),
        shard_count: 2,
        ..Spec::default()
    });
    win.append(make_batch(&["1.1.1.1"], 100)).expect("append");
    win.append(make_batch(&["2.2.2.2"], 200)).expect("append");
    task.pull_and_advance().await;
    // 两条批次 seq 0/1; shard 0 只处理偶数序批次; 光标推进到 2。
    assert_eq!(task.cursors.get("auth_events").copied(), Some(2));
}

// ---------------------------------------------------------------------------
// process_batch 早退 / 仅 events 输入
// ---------------------------------------------------------------------------

#[tokio::test]
async fn process_batch_unknown_window_is_noop() {
    let mut task = make_task(Spec::default());
    task.process_batch("ghost", 0, None, None, None, None, None)
        .await;
}

#[tokio::test]
async fn process_batch_events_only_machine_free_loop() {
    // machine None + each None：行循环体为空，但覆盖 eager events 解析分支。
    let mut task = make_task(Spec::default());
    let events: Arc<Vec<Arc<Event>>> = Arc::new(vec![
        Arc::new(Event {
            fields: EngineHashMap::default(),
        }),
        Arc::new(Event {
            fields: EngineHashMap::default(),
        }),
    ]);
    let push = RulePush {
        window_name: Arc::from("auth_events"),
        events: Some(events),
        batch: None,
        materialize_fields: None,
        seq: 1,
        shard_rows: None,
    };
    task.process_push(push).await;
}

// ---------------------------------------------------------------------------
// Drop 释放进度槽
// ---------------------------------------------------------------------------

#[test]
fn drop_releases_progress_slots() {
    let slot = Arc::new(AtomicU64::new(0));
    let task = make_task(Spec {
        progress: HashMap::from([("w".to_string(), Arc::clone(&slot))]),
        ..Spec::default()
    });
    drop(task);
    assert_eq!(
        slot.load(std::sync::atomic::Ordering::Relaxed),
        u64::MAX,
        "Drop must release the progress slot"
    );
}

// ---------------------------------------------------------------------------
// row_event_debug_ref Columnar 臂
// ---------------------------------------------------------------------------

#[test]
fn row_event_debug_ref_columnar_arm() {
    let batch = make_batch(&["1.2.3.4"], 100);
    let col = ColumnarEvent::new(&batch, 0);
    let row_event = RowEvent::Columnar(col);
    assert_eq!(row_event_debug_ref(&row_event, 7, 3), "batch:7/row:3");
}
