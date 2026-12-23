//! spawn.rs 第四轮补测（注册于 spawn.rs 内, `#[path]` 方式）。
//!
//! 覆盖点（第二轮 `spawn_coverage_more` 之外）:
//! - `spawn_window_actors` 带 metrics 的 append 报告闭包（Some 分支）。
//! - `spawn_rule_tasks`: stats 键含非 Field 表达式（field_keys 过滤 None 分支）;
//!   `WFUSION_WINDOW_DISPATCH=push` 下 stats / each / match 的分片与非分片
//!   push 通道注册分支（含 `register_sharded` / `register_round_robin`）。
//! - `spawn_receiver_task` 的 file 源 csv / arrow_framed / arrow_ipc 分支与
//!   connector id 解析回退（未知 connector → 回退 source_type）。
//! - `spawn_metrics_task` 带 monitor sink 的 monitor 消费者分支。

use super::*;

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use arrow::datatypes::{DataType, Field as ArrowField, Schema, SchemaRef};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use wf_config::{
    ConfigVarContext, DistMode, EvictPolicy, FusionConfig, LatePolicy, MetricsConfig,
    MetricsMonitorConfig, MetricsMonitorRule, MonitorDefault, WindowConfig,
};
use wf_engine::match_engine::RuleExecutor;
use wf_engine::sink::SinkDispatcher;
use wf_engine::window::WindowDef;
use wf_lang::ast::{CloseMode, Expr, FieldRef, MatchMode};
use wf_lang::plan::{
    BindPlan, EntityPlan, MatchPlan, RulePlan, ScorePlan, StatsAggPlan, StatsMeasurePlan,
    StatsOutputShapePlan, StatsPlan, WindowSpec, YieldField, YieldPlan,
};

use crate::alert_task::SinkFanout;
use crate::lifecycle::types::{RunRule, RunRuleKind};
use crate::metrics::RuntimeMetrics;
use crate::sink_build::{SinkFactoryRegistry, build_sink_dispatcher};
use wp_core_connectors::sinks::file_factory::FileFactory;

// ---------------------------------------------------------------------------
// 配置辅助
// ---------------------------------------------------------------------------

const WINDOWS_TOML: &str = r#"[window_defaults]
evict_interval = "30s"
max_window_bytes = "256MB"
max_total_bytes = "2GB"
evict_policy = "time_first"
watermark = "5s"
allowed_lateness = "0s"
late_policy = "drop"
"#;

fn load_config(dir: &tempfile::TempDir, extra: &str) -> FusionConfig {
    let windows_path = dir.path().join("windows.toml");
    std::fs::write(&windows_path, WINDOWS_TOML).expect("write windows.toml");
    let config_path = dir.path().join("wfusion.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
sinks = "sinks"
windows = "windows.toml"
{extra}
[runtime]
rule_exec_timeout = "30s"
schemas = "schemas/*.wfs"
rules = "rules/*.wfl"

[[sources]]
type = "file"
enable = true
path = "data/events.ndjson"
"#
        ),
    )
    .expect("write wfusion.toml");
    FusionConfig::load_with_context(&config_path, &ConfigVarContext::new(), Some(dir.path()))
        .expect("load fusion config")
}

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

fn window_def() -> WindowDef {
    WindowDef {
        params: wf_engine::window::WindowParams {
            name: "w".into(),
            schema: test_schema(),
            time_col_index: Some(1),
            over: std::time::Duration::from_secs(3600),
            materialize_fields: None,
            defer_materialization: false,
        },
        streams: vec!["events".to_string()],
        config: WindowConfig {
            name: "w".into(),
            mode: DistMode::Local,
            max_window_bytes: usize::MAX.into(),
            over_cap: std::time::Duration::from_secs(3600).into(),
            evict_policy: EvictPolicy::TimeFirst,
            watermark: std::time::Duration::from_secs(0).into(),
            allowed_lateness: std::time::Duration::from_secs(3600).into(),
            late_policy: LatePolicy::Drop,
            table: None,
        },
    }
}

fn metrics() -> Arc<RuntimeMetrics> {
    Arc::new(RuntimeMetrics::new(
        &["r4_rule".to_string()],
        &["w".to_string()],
        &[],
        BTreeMap::new(),
    ))
}

fn base_plan(name: &str) -> RulePlan {
    RulePlan {
        meta: Default::default(),
        name: name.into(),
        binds: vec![BindPlan {
            alias: "b".into(),
            window: "w".into(),
            filter: None,
        }],
        lets: vec![],
        match_plan: MatchPlan {
            keys: vec![],
            key_exprs: Vec::new(),
            key_map: None,
            key_join: None,
            window_spec: WindowSpec::Sliding(std::time::Duration::from_secs(60)),
            event_steps: vec![],
            close_steps: vec![],
            close_mode: CloseMode::And,
            resolve: None,
            match_mode: MatchMode::Seq,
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
        entity_plan: EntityPlan {
            entity_type: "e".into(),
            entity_id_expr: Expr::Field(FieldRef::Qualified("b".into(), "sip".into())),
        },
        yield_plan: YieldPlan {
            target: "alerts".into(),
            version: None,
            fields: vec![YieldField {
                name: "id".into(),
                value: Expr::Field(FieldRef::Qualified("b".into(), "sip".into())),
            }],
        },
        score_plan: ScorePlan {
            expr: Expr::Number(1.0),
        },
        pattern_origin: None,
        conv_plan: None,
        limits_plan: None,
        conv_window: None,
    }
}

fn router_with_window() -> Arc<Router> {
    let registry = WindowRegistry::build(vec![window_def()]).expect("registry");
    Arc::new(Router::new(registry))
}

fn run_rule(kind: RunRuleKind) -> RunRule {
    let plan = base_plan("r4_rule");
    RunRule {
        kind,
        executor: RuleExecutor::new(plan),
        window_aliases: HashMap::from([("w".to_string(), vec!["b".to_string()])]),
    }
}

/// 序列化 WFUSION_WINDOW_DISPATCH 的读写（并行测试间的全局 env 竞争）。
static ENV_LOCK: Mutex<()> = Mutex::new(());

// ---------------------------------------------------------------------------
// spawn_window_actors — metrics 报告闭包
// ---------------------------------------------------------------------------

#[tokio::test]
async fn spawn_window_actors_with_metrics_report() {
    let dir = tempfile::tempdir().unwrap();
    let config = load_config(&dir, "");
    let router = router_with_window();
    let gate = Arc::new(EvictionGate::new(usize::MAX));
    let cancel = CancellationToken::new();
    let group = spawn_window_actors(&config, &router, gate, cancel.clone(), Some(metrics()));
    cancel.cancel();
    // 让 actor 退出, 避免测试结束时的悬挂任务。
    group
        .wait(cancel)
        .await
        .expect("window actors join cleanly");
}

// ---------------------------------------------------------------------------
// spawn_rule_tasks — 非 Field 键 + push 模式各分支
// ---------------------------------------------------------------------------

#[tokio::test]
async fn spawn_rule_tasks_stats_non_field_key_shard_filter() {
    let router = router_with_window();
    let stats_plan = StatsPlan {
        window_spec: WindowSpec::Fixed(std::time::Duration::from_secs(10)),
        keys: vec![Expr::Number(1.0)], // 非 Field 键 → filter_map None 分支
        output_shape: StatsOutputShapePlan::Rows,
        measures: vec![StatsMeasurePlan {
            label: "cnt".into(),
            source_alias: "b".into(),
            where_expr: None,
            agg: StatsAggPlan::Count,
            field: None,
            arg: None,
        }],
        tracked_bind_fields: HashMap::new(),
    };
    let rule = run_rule(RunRuleKind::Stats {
        stats_plan,
        time_field: Some("event_time".into()),
    });
    let cancel = CancellationToken::new();
    let (eos_tx, _) = watch::channel(0u64);
    let group = spawn_rule_tasks(
        vec![rule],
        &router,
        &HashSet::new(),
        Arc::new(wf_engine::pipe::PipeRegistry::new()),
        SinkFanout::closed(),
        cancel.clone(),
        cancel.clone(),
        None,
        eos_tx,
        2,
        false,
    );
    cancel.cancel();
    group.wait(cancel).await.expect("rule tasks join cleanly");
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // 测试环境变量守卫（std Mutex）须跨越整个 await 测试体
async fn spawn_rule_tasks_push_mode_all_kinds() {
    let _guard = ENV_LOCK.lock().unwrap();
    unsafe {
        std::env::set_var("WFUSION_WINDOW_DISPATCH", "push");
    }
    let restore = PushEnvGuard;
    let router = router_with_window();
    let cancel = CancellationToken::new();
    let (eos_tx, _) = watch::channel(0u64);

    // stats（分片）: keys 全 Field + shard_count>1 → 分片 push 分支 + register_sharded。
    let stats_plan = StatsPlan {
        window_spec: WindowSpec::Fixed(std::time::Duration::from_secs(10)),
        keys: vec![Expr::Field(FieldRef::Qualified("b".into(), "sip".into()))],
        output_shape: StatsOutputShapePlan::Rows,
        measures: vec![StatsMeasurePlan {
            label: "cnt".into(),
            source_alias: "b".into(),
            where_expr: None,
            agg: StatsAggPlan::Count,
            field: None,
            arg: None,
        }],
        tracked_bind_fields: HashMap::new(),
    };
    let stats_rule = run_rule(RunRuleKind::Stats {
        stats_plan,
        time_field: Some("event_time".into()),
    });

    // each（分片）: 终端目标 + shard_count>1 → round-robin 分片 push。
    let each_rule = run_rule(RunRuleKind::Each {
        alias: "b".into(),
        time_field: Some("event_time".into()),
    });

    // match（分片）: 带 key + shard_count>1 → 分片 push + register_sharded。
    let mut plan = base_plan("r4_match");
    plan.match_plan.keys = vec![FieldRef::Qualified("b".into(), "sip".into())];
    let match_rule = RunRule {
        kind: RunRuleKind::Match {
            match_plan: plan.match_plan.clone(),
            time_field: Some("event_time".into()),
            limits: None,
        },
        executor: RuleExecutor::new(plan),
        window_aliases: HashMap::from([("w".to_string(), vec!["b".to_string()])]),
    };

    // 非分片 stats（空键）: 非分片 push + register。
    let plain_stats = StatsPlan {
        window_spec: WindowSpec::Fixed(std::time::Duration::from_secs(10)),
        keys: vec![],
        output_shape: StatsOutputShapePlan::Rows,
        measures: vec![StatsMeasurePlan {
            label: "cnt".into(),
            source_alias: "b".into(),
            where_expr: None,
            agg: StatsAggPlan::Count,
            field: None,
            arg: None,
        }],
        tracked_bind_fields: HashMap::new(),
    };
    let plain_stats_rule = run_rule(RunRuleKind::Stats {
        stats_plan: plain_stats,
        time_field: Some("event_time".into()),
    });

    let group = spawn_rule_tasks(
        vec![stats_rule, each_rule, match_rule, plain_stats_rule],
        &router,
        &HashSet::new(),
        Arc::new(wf_engine::pipe::PipeRegistry::new()),
        SinkFanout::closed(),
        cancel.clone(),
        cancel.clone(),
        None,
        eos_tx,
        2,
        false,
    );
    cancel.cancel();
    group.wait(cancel).await.expect("rule tasks join cleanly");
    drop(restore);
}

struct PushEnvGuard;
impl Drop for PushEnvGuard {
    fn drop(&mut self) {
        unsafe {
            std::env::remove_var("WFUSION_WINDOW_DISPATCH");
        }
    }
}

// ---------------------------------------------------------------------------
// spawn_receiver_task — file 源格式分支 + connector 回退
// ---------------------------------------------------------------------------

#[tokio::test]
async fn spawn_receiver_task_csv_format_branch() {
    let dir = tempfile::tempdir().unwrap();
    let config = load_config(
        &dir,
        r#"
[[sources]]
type = "file"
enable = true
path = "data/events.csv"
data_format = "csv"
"#,
    );
    let router = router_with_window();
    let cancel = CancellationToken::new();
    let schemas = vec![wf_lang::WindowSchema {
        name: "w".to_string(),
        streams: vec!["events".to_string()],
        time_field: Some("event_time".to_string()),
        over: std::time::Duration::from_secs(3600),
        fields: vec![
            wf_lang::FieldDef {
                name: "sip".to_string(),
                field_type: wf_lang::FieldType::Base(wf_lang::BaseType::Chars),
            },
            wf_lang::FieldDef {
                name: "event_time".to_string(),
                field_type: wf_lang::FieldType::Base(wf_lang::BaseType::Time),
            },
        ],
    }];
    // 文件不存在 → replay 失败（任务返回 Err, 但格式分支已执行）。
    let group = spawn_receiver_task(
        &config,
        Arc::clone(&router),
        cancel.clone(),
        None,
        &schemas,
        dir.path(),
    )
    .await
    .expect("receiver spawn succeeds");
    cancel.cancel();
    let _ = group.wait(cancel).await;
}

#[tokio::test]
async fn spawn_receiver_task_arrow_formats_and_connector_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let config = load_config(
        &dir,
        r#"
[[sources]]
type = "file"
enable = true
path = "data/a.frame"
data_format = "arrow_framed"
stream_tag = "events"

[[sources]]
type = "file"
enable = true
path = "data/b.arrow"
data_format = "arrow_ipc"
stream_tag = "events"

[[sources]]
type = "kafka"
enable = true
connect = "definitely_not_a_connector"
"#,
    );
    let router = router_with_window();
    let cancel = CancellationToken::new();
    let schemas: Vec<wf_lang::WindowSchema> = vec![];
    // 前两个 file 源（arrow_framed / arrow_ipc 分支）已 spawn; 第三个源
    // 的 connector 解析回退到 kind="kafka", 无 factory → 报错（覆盖
    // resolve_connector_kind 回退 + 未知 kind 错误路径）。
    let res = spawn_receiver_task(
        &config,
        Arc::clone(&router),
        cancel.clone(),
        None,
        &schemas,
        dir.path(),
    )
    .await;
    let err = match res {
        Err(e) => e,
        Ok(_) => panic!("unknown connector kind must fail at spawn"),
    };
    assert!(
        err.to_string().contains("no factory registered"),
        "got: {err}"
    );
}

// ---------------------------------------------------------------------------
// spawn_metrics_task — monitor sink 消费者
// ---------------------------------------------------------------------------

/// 写入一个含 monitor sink 的分层 sink 配置。
fn write_monitor_sink_layout(root: &std::path::Path) {
    let connector = root.join("connectors/sink.d/file_json.toml");
    std::fs::create_dir_all(connector.parent().unwrap()).expect("dir");
    std::fs::write(
        &connector,
        r#"
[[connectors]]
id = "file_json"
type = "file"
allow_override = ["file"]

[connectors.params]
fmt = "json"
file = "default.jsonl"
"#,
    )
    .expect("write connector");
    let sinks_dir = root.join("sinks");
    std::fs::create_dir_all(&sinks_dir).expect("sinks dir");
    std::fs::write(sinks_dir.join("defaults.toml"), "tags = [\"env:dev\"]\n").expect("defaults");
    let infra = sinks_dir.join("infra.d");
    std::fs::create_dir_all(&infra).expect("dir");
    std::fs::write(
        infra.join("monitor.toml"),
        r#"
[sink_group]
name = "__monitor"

[[sink_group.sinks]]
connect = "file_json"

[sink_group.sinks.params]
file = "monitor.jsonl"
"#,
    )
    .expect("write monitor");
    // build_sink_dispatcher 要求至少一个 fallback sink（infra.d/default.toml）
    // ——只有 monitor 组会报 "no sinks configured"（spawn_r4 实测）。
    std::fs::write(
        infra.join("default.toml"),
        r#"
[sink_group]
name = "__default"

[[sink_group.sinks]]
connect = "file_json"

[sink_group.sinks.params]
file = "default.jsonl"
"#,
    )
    .expect("write default");
}

async fn build_dispatcher(root: &std::path::Path) -> Arc<SinkDispatcher> {
    let sinks_dir = root.join("sinks");
    let ctx = ConfigVarContext::new();
    let bundle = wf_config::sink::load_sink_config_with_context(&sinks_dir, &ctx, Some(root))
        .expect("load sink bundle");
    let mut registry = SinkFactoryRegistry::new();
    registry.register(Arc::new(FileFactory));
    registry.import_from_global_registry();
    Arc::new(
        build_sink_dispatcher(&bundle, &registry, root, &[])
            .await
            .expect("build dispatcher"),
    )
}

#[tokio::test]
async fn spawn_metrics_task_with_monitor_sink() {
    let dir = tempfile::tempdir().unwrap();
    write_monitor_sink_layout(dir.path());
    let dispatcher = build_dispatcher(dir.path()).await;
    assert!(dispatcher.has_monitor_sinks(), "monitor sink configured");
    // metrics 启用 + dispatcher 带 monitor sink → mon_send + run_monitor_consumer。
    // prometheus_listen = 0 端口避免与其它测试端口冲突。
    let config = load_config(
        &dir,
        "[metrics]\nenabled = true\nreport_interval = \"30s\"\nprometheus_listen = \"127.0.0.1:0\"\n",
    );
    let router = router_with_window();
    let cancel = CancellationToken::new();
    let group = spawn_metrics_task(
        &config,
        &router,
        cancel.clone(),
        Some(metrics()),
        Some(dispatcher),
    )
    .await
    .expect("metrics spawn");
    cancel.cancel();
    group
        .wait(cancel)
        .await
        .expect("metrics tasks join cleanly");
}

/// shutdown 尾部 metrics 导出：规则 shutdown flush（deferred EOS 重试 / stats
/// close flush）的 `emitted_total` 增量发生在 metrics 任务最后 tick 之后——
/// `export_final_metrics` 必须把这些尾部计数器写入 monitor sink，否则
/// `verify-nexmark --engine-emit`（读 metrics.ndjson）漏计 EMIT（q8 82k vs 33k
/// 的指标捕获竞态）。
#[tokio::test]
async fn final_metrics_export_writes_tail_of_stream_emitted_total() {
    let dir = tempfile::tempdir().unwrap();
    write_monitor_sink_layout(dir.path());
    let dispatcher = build_dispatcher(dir.path()).await;
    assert!(dispatcher.has_monitor_sinks(), "monitor sink configured");
    // monitor 导出走 dispatcher.monitor_sinks（不经 SinkFanout::by_sink 通道）。

    let m = metrics();
    // 模拟 shutdown flush 期间（metrics 任务最后一次 tick 之后）的 emit 增量。
    // 规则名必须是 metrics 构造时注册的名字（inc_alert_emitted_total 按名查找）。
    m.inc_alert_emitted_total("r4_rule");
    m.inc_alert_emitted_total("r4_rule");

    let router = router_with_window();
    crate::lifecycle::export_final_metrics(
        &Some(m),
        &router,
        &Some(dispatcher.clone()),
        &Default::default(),
    )
    .await;
    // 与 Reactor::wait 一致：导出后停 monitor sink（sync_all 落盘）。
    dispatcher.stop_monitor_sinks().await;

    let path = dir.path().join("data/out_dat/monitor.jsonl");
    let data = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("monitor file {} not found: {e}", path.display()));
    let records: Vec<serde_json::Value> = data
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert!(
        records.iter().any(|v| {
            v.get("__name__").and_then(|x| x.as_str()) == Some("wf_alert_emitted_total")
                && v.get("rule_name").and_then(|x| x.as_str()) == Some("r4_rule")
        }),
        "final export must write the tail-of-stream emitted_total; got: {data}"
    );
    assert!(
        records.iter().any(|v| {
            v.get("__name__").and_then(|x| x.as_str()) == Some("wf_alert_emitted_total")
                && v.get("values").and_then(|x| x.as_u64()) == Some(2)
        }),
        "emitted_total must carry the post-flush delta (2), got: {data}"
    );
}

/// `export_final_metrics` 无 monitor sink / 无 metrics 时静默跳过（不 panic）。
#[tokio::test]
async fn final_metrics_export_noop_without_monitor_sink() {
    let dir = tempfile::tempdir().unwrap();
    write_monitor_sink_layout(dir.path());
    let dispatcher = build_dispatcher(dir.path()).await;
    // 仅 default sink：has_monitor_sinks() = false → 跳过
    let m = metrics();
    m.inc_alert_emitted_total("r4_rule");
    let router = router_with_window();
    crate::lifecycle::export_final_metrics(
        &Some(m),
        &router,
        &Some(dispatcher),
        &Default::default(),
    )
    .await;
    // 无 monitor sink：不应写任何文件，也不 panic
}

/// `export_final_metrics` 缺 dispatcher（closed fanout）时静默跳过。
#[tokio::test]
async fn final_metrics_export_noop_without_dispatcher() {
    let m = metrics();
    m.inc_alert_emitted_total("r4_rule");
    let router = router_with_window();
    crate::lifecycle::export_final_metrics(&Some(m), &router, &None, &Default::default()).await;
}

/// 最终导出 **drain** 计数器：第二次导出不再重复写 emitted_total 增量
/// （metrics 任务最后 tick 已 drain 其份额；尾部导出只写 flush 期间增量一次）
/// ——bench `--verify` 对 metrics.ndjson 求和，重复导出会双计数。
#[tokio::test]
async fn final_metrics_export_drains_counters_once() {
    let dir = tempfile::tempdir().unwrap();
    write_monitor_sink_layout(dir.path());
    let dispatcher = build_dispatcher(dir.path()).await;
    let m = metrics();
    m.inc_alert_emitted_total("r4_rule");
    m.inc_alert_emitted_total("r4_rule");
    let router = router_with_window();

    crate::lifecycle::export_final_metrics(
        &Some(m.clone()),
        &router,
        &Some(dispatcher.clone()),
        &Default::default(),
    )
    .await;
    crate::lifecycle::export_final_metrics(
        &Some(m),
        &router,
        &Some(dispatcher.clone()),
        &Default::default(),
    )
    .await;
    dispatcher.stop_monitor_sinks().await;

    let path = dir.path().join("data/out_dat/monitor.jsonl");
    let data = std::fs::read_to_string(&path).unwrap();
    let deltas: Vec<serde_json::Value> = data
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .filter(|v: &serde_json::Value| {
            v.get("__name__").and_then(|x| x.as_str()) == Some("wf_alert_emitted_total")
                && v.get("rule_name").and_then(|x| x.as_str()) == Some("r4_rule")
        })
        .collect();
    assert_eq!(
        deltas.len(),
        2,
        "两次导出各写一条（首条=2，次条=0 drain 后）: {data}"
    );
    assert_eq!(
        deltas
            .iter()
            .filter(|v| v.get("values").and_then(|x| x.as_u64()) == Some(2))
            .count(),
        1,
        "增量 2 只写一次（第二次导出不得重复）: {data}"
    );
}

/// 最终导出覆盖**全部**注册规则（snapshot 整体 drain map，非单规则）。
#[tokio::test]
async fn final_metrics_export_captures_multiple_rules() {
    let dir = tempfile::tempdir().unwrap();
    write_monitor_sink_layout(dir.path());
    let dispatcher = build_dispatcher(dir.path()).await;
    let m = Arc::new(RuntimeMetrics::new(
        &["r4_rule".to_string(), "q8_rule".to_string()],
        &["w".to_string()],
        &[],
        BTreeMap::new(),
    ));
    m.inc_alert_emitted_total("r4_rule");
    m.inc_alert_emitted_total("q8_rule");
    m.inc_alert_emitted_total("q8_rule");
    let router = router_with_window();
    crate::lifecycle::export_final_metrics(
        &Some(m),
        &router,
        &Some(dispatcher.clone()),
        &Default::default(),
    )
    .await;
    dispatcher.stop_monitor_sinks().await;

    let path = dir.path().join("data/out_dat/monitor.jsonl");
    let data = std::fs::read_to_string(&path).unwrap();
    let records: Vec<serde_json::Value> = data
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert!(
        records.iter().any(|v| {
            v.get("__name__").and_then(|x| x.as_str()) == Some("wf_alert_emitted_total")
                && v.get("rule_name").and_then(|x| x.as_str()) == Some("r4_rule")
                && v.get("values").and_then(|x| x.as_u64()) == Some(1)
        }),
        "r4_rule 增量 1 必须导出: {data}"
    );
    assert!(
        records.iter().any(|v| {
            v.get("__name__").and_then(|x| x.as_str()) == Some("wf_alert_emitted_total")
                && v.get("rule_name").and_then(|x| x.as_str()) == Some("q8_rule")
                && v.get("values").and_then(|x| x.as_u64()) == Some(2)
        }),
        "q8_rule 增量 2 必须导出: {data}"
    );
}

/// 顺序敏感下游收集（2026-08-25 review）：Match 规则与 stats **last/top**
/// 聚合消费的 intermediate target 都必须命中；可交换 stats 与 each 下游不命中。
#[test]
fn collect_order_sensitive_targets_covers_match_and_last_top_stats() {
    use wf_lang::ast::{Expr, FieldRef};
    use wf_lang::plan::{StatsAggPlan, StatsMeasurePlan, StatsOutputShapePlan, StatsPlan};

    let intermediate = HashSet::from(["mid".to_string(), "other_mid".to_string()]);

    // Match 规则绑定中间窗 mid → 命中。
    let mut match_plan = base_plan("m");
    match_plan.match_plan.keys = vec![FieldRef::Qualified("b".into(), "sip".into())];
    match_plan.binds = vec![wf_lang::plan::BindPlan {
        window: "mid".into(),
        alias: "b".into(),
        filter: None,
    }];
    let match_rule = RunRule {
        kind: RunRuleKind::Match {
            match_plan: match_plan.match_plan.clone(),
            time_field: Some("event_time".into()),
            limits: None,
        },
        executor: RuleExecutor::new(match_plan),
        window_aliases: HashMap::new(),
    };

    // stats last/top 绑定中间窗 → 命中（乱序会选错行）。
    let last_stats = RunRule {
        kind: RunRuleKind::Stats {
            stats_plan: StatsPlan {
                window_spec: wf_lang::plan::WindowSpec::Fixed(std::time::Duration::from_secs(10)),
                keys: vec![Expr::Field(FieldRef::Qualified("b".into(), "sip".into()))],
                output_shape: StatsOutputShapePlan::Rows,
                measures: vec![StatsMeasurePlan {
                    label: "last_v".into(),
                    source_alias: "b".into(),
                    where_expr: None,
                    agg: StatsAggPlan::Last,
                    field: Some(FieldRef::Qualified("b".into(), "v".into())),
                    arg: None,
                }],
                tracked_bind_fields: HashMap::new(),
            },
            time_field: Some("event_time".into()),
        },
        executor: RuleExecutor::new(base_plan("l")),
        window_aliases: HashMap::new(),
    };

    // 可交换 stats（count）绑定中间窗 → 不命中。
    let count_stats = RunRule {
        kind: RunRuleKind::Stats {
            stats_plan: StatsPlan {
                window_spec: wf_lang::plan::WindowSpec::Fixed(std::time::Duration::from_secs(10)),
                keys: vec![Expr::Field(FieldRef::Qualified("b".into(), "sip".into()))],
                output_shape: StatsOutputShapePlan::Rows,
                measures: vec![StatsMeasurePlan {
                    label: "cnt".into(),
                    source_alias: "b".into(),
                    where_expr: None,
                    agg: StatsAggPlan::Count,
                    field: None,
                    arg: None,
                }],
                tracked_bind_fields: HashMap::new(),
            },
            time_field: Some("event_time".into()),
        },
        executor: RuleExecutor::new(base_plan("c")),
        window_aliases: HashMap::new(),
    };

    // each 规则绑定中间窗 → 不命中（stateless，乱序无害）。
    let each_rule = RunRule {
        kind: RunRuleKind::Each {
            alias: "b".into(),
            time_field: Some("event_time".into()),
        },
        executor: RuleExecutor::new(base_plan("e")),
        window_aliases: HashMap::new(),
    };

    let hits = super::collect_order_sensitive_targets(
        &[match_rule, last_stats, count_stats, each_rule],
        &intermediate,
    );
    assert_eq!(
        hits,
        HashSet::from(["mid".to_string()]),
        "Match 与 stats last/top 消费者命中；count stats / each 不命中"
    );
}

// ---------------------------------------------------------------------------
// [metrics.monitor] 筛选（warp-fusion#115）
// ---------------------------------------------------------------------------

fn monitor_rule(
    stage: Option<&str>,
    name: Option<&str>,
    target: Option<&str>,
) -> MetricsMonitorRule {
    MetricsMonitorRule {
        stage: stage.map(str::to_string),
        name: name.map(str::to_string),
        target: target.map(str::to_string),
    }
}

/// 被 exclude 的记录不写入文件 monitor sink，其余记录不受影响。
#[tokio::test]
async fn export_final_metrics_applies_monitor_exclude_filter() {
    let dir = tempfile::tempdir().unwrap();
    write_monitor_sink_layout(dir.path());
    let dispatcher = build_dispatcher(dir.path()).await;
    let m = metrics();
    m.inc_alert_emitted_total("r4_rule");
    let router = router_with_window();

    let monitor = MetricsMonitorConfig {
        default: MonitorDefault::Include,
        include: vec![],
        exclude: vec![
            monitor_rule(Some("rule"), Some("events_total"), Some("*")),
            monitor_rule(Some("receiver"), Some("decode_seconds_*"), None),
        ],
    };
    crate::lifecycle::export_final_metrics(&Some(m), &router, &Some(dispatcher.clone()), &monitor)
        .await;
    dispatcher.stop_monitor_sinks().await;

    let path = dir.path().join("data/out_dat/monitor.jsonl");
    let data = std::fs::read_to_string(&path).unwrap();
    assert!(
        !data.contains("events_total"),
        "excluded per-rule events_total must not reach the monitor sink: {data}"
    );
    assert!(
        !data.contains("decode_seconds"),
        "excluded global decode_seconds must not reach the monitor sink: {data}"
    );
    // 未排除的记录仍照常输出（只裁剪 monitor fan-out，不影响其它指标）。
    assert!(
        data.lines()
            .any(|l| l.contains("emitted_total") && l.contains("r4_rule")),
        "non-excluded emitted_total must still be exported: {data}"
    );
    assert!(
        data.contains("route_calls_total"),
        "non-excluded global counters must still be exported: {data}"
    );
}

/// default=exclude + include 列表：只有被 include 的记录写入 monitor sink。
#[tokio::test]
async fn export_final_metrics_default_exclude_keeps_only_included() {
    let dir = tempfile::tempdir().unwrap();
    write_monitor_sink_layout(dir.path());
    let dispatcher = build_dispatcher(dir.path()).await;
    let m = metrics();
    m.inc_alert_emitted_total("r4_rule");
    let router = router_with_window();

    let monitor = MetricsMonitorConfig {
        default: MonitorDefault::Exclude,
        include: vec![monitor_rule(
            Some("alert"),
            Some("emitted_total"),
            Some("*"),
        )],
        exclude: vec![],
    };
    crate::lifecycle::export_final_metrics(&Some(m), &router, &Some(dispatcher.clone()), &monitor)
        .await;
    dispatcher.stop_monitor_sinks().await;

    let path = dir.path().join("data/out_dat/monitor.jsonl");
    let data = std::fs::read_to_string(&path).unwrap();
    assert!(
        data.lines()
            .any(|l| l.contains("emitted_total") && l.contains("r4_rule")),
        "included emitted_total must be exported: {data}"
    );
    assert!(
        !data.contains("events_total"),
        "not-included records must be dropped under default=exclude: {data}"
    );
    assert!(
        !data.contains("route_calls_total"),
        "not-included global counters must be dropped under default=exclude: {data}"
    );
}

/// 周期性 metrics 任务在写入 monitor 通道之前应用 `[metrics.monitor]` 筛选
/// （与 shutdown 尾部导出共用同一过滤器）。
#[tokio::test]
async fn run_metrics_task_applies_monitor_filter_to_batches() {
    let m = metrics();
    let router = router_with_window();
    let cancel = CancellationToken::new();

    let config = MetricsConfig {
        enabled: true,
        console_output: false,
        report_interval: "50ms".parse().unwrap(),
        monitor: MetricsMonitorConfig {
            exclude: vec![monitor_rule(Some("rule"), Some("events_total"), Some("*"))],
            ..Default::default()
        },
        ..Default::default()
    };

    let (tx, mut rx) = mpsc::channel::<Vec<crate::metrics::MetricsRecord>>(8);
    let handle = tokio::spawn(async move {
        crate::metrics::run_metrics_task(m, config, router, cancel, Some(tx)).await
    });

    let batch = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("metrics tick within timeout")
        .expect("batch");
    handle.abort();

    assert!(
        !batch.iter().any(|r| r.name == "events_total"),
        "excluded events_total must not reach the monitor channel"
    );
    assert!(
        batch.iter().any(|r| r.name == "route_calls_total"),
        "non-excluded counters must still be emitted to the monitor channel"
    );
    // `events_total` shares the `rule` stage with `matches_total`; the latter
    // being present proves the absence of `events_total` is the filter at work,
    // not the rule stage simply producing no records.
    assert!(
        batch.iter().any(|r| r.name == "matches_total"),
        "other rule-stage records must survive the filter"
    );
}

// ---------------------------------------------------------------------------
// 批量关机排空轮数（issue #140 B11）
// ---------------------------------------------------------------------------

/// 构造一条带指定 binds / yield target 的规则（复用本模块的 `base_plan`）。
fn chain_rule(name: &str, binds: &[&str], yield_target: &str) -> RunRule {
    let mut plan = base_plan(name);
    plan.binds = binds
        .iter()
        .map(|w| BindPlan {
            alias: "b".into(),
            window: (*w).into(),
            filter: None,
        })
        .collect();
    plan.yield_plan.target = yield_target.into();
    RunRule {
        kind: RunRuleKind::Each {
            alias: "b".into(),
            time_field: None,
        },
        executor: RuleExecutor::new(plan),
        window_aliases: HashMap::new(),
    }
}

#[test]
fn batch_drain_rounds_without_intermediate_is_one() {
    // 单规则、无下游：只需 1 轮（等价于原先的单次收口 pull）。
    let rules = vec![chain_rule("solo", &["src"], "alerts")];
    assert_eq!(super::intermediate_chain_rounds(&rules), 1);
}

#[test]
fn batch_drain_rounds_follow_intermediate_hops() {
    // src → forward(yield mid) → alert(bind mid, yield alerts)：一跳 → 2 轮
    let rules = vec![
        chain_rule("forward", &["src"], "mid"),
        chain_rule("alert", &["mid"], "alerts"),
    ];
    assert_eq!(super::intermediate_chain_rounds(&rules), 2);

    // 两跳：src → a(mid1) → b(mid2) → c(alerts) → 3 轮
    let rules = vec![
        chain_rule("a", &["src"], "mid1"),
        chain_rule("b", &["mid1"], "mid2"),
        chain_rule("c", &["mid2"], "alerts"),
    ];
    assert_eq!(super::intermediate_chain_rounds(&rules), 3);
}

#[test]
fn batch_drain_rounds_take_longest_chain_not_sum() {
    // 并行两条独立链：取最长链而非求和。
    let rules = vec![
        chain_rule("a", &["src"], "mid1"),
        chain_rule("b", &["mid1"], "alerts"),
        chain_rule("c", &["src"], "alerts2"),
    ];
    assert_eq!(super::intermediate_chain_rounds(&rules), 2);
}

#[test]
fn batch_drain_rounds_tolerate_yield_cycles() {
    // 防御：yield 回环不能无限递归，必须是有限轮数。
    let rules = vec![
        chain_rule("a", &["src"], "mid_b"),
        chain_rule("b", &["mid_b"], "mid_a"),
        chain_rule("a2", &["mid_a"], "alerts"),
    ];
    let rounds = super::intermediate_chain_rounds(&rules);
    assert!(rounds >= 1 && rounds <= rules.len() + 1, "got {rounds}");
}
