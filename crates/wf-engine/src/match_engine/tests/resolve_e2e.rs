//! 告警生命周期端到端：WFL 源 → 编译 → CEP 状态机 → 告警输出 → 列批 → JSON。
//!
//! 覆盖 Phase 2c 的 yield 元字段接线（`@__wfu_status` / `@__wfu_episode_id`）
//! 与"resolved 记录带契约字段"的完整链路（设计文档 §8）。

use std::sync::Arc;
use std::time::Duration;

use wf_lang::{BaseType, FieldDef, FieldType, WindowSchema, compile_wfl, parse_wfl};

use crate::alert::{AlertColumnBuilder, AlertStatus, OutputRecord, data_record_to_json_string};
use crate::match_engine::RuleExecutor;
use crate::match_engine::cep::{CepStateMachine, Event, Value};

const NS: i64 = 1_000_000_000;
const BUCKET: i64 = 60 * NS;

fn schemas() -> Vec<WindowSchema> {
    vec![
        WindowSchema {
            name: "metrics".into(),
            streams: vec!["m".into()],
            time_field: Some("event_time".into()),
            over: Duration::from_secs(3600),
            fields: vec![
                FieldDef {
                    name: "host".into(),
                    field_type: FieldType::Base(BaseType::Chars),
                },
                FieldDef {
                    name: "event_time".into(),
                    field_type: FieldType::Base(BaseType::Time),
                },
            ],
        },
        WindowSchema {
            name: "alerts".into(),
            streams: vec![],
            time_field: None,
            over: Duration::from_secs(3600),
            fields: vec![
                FieldDef {
                    name: "host".into(),
                    field_type: FieldType::Base(BaseType::Chars),
                },
                FieldDef {
                    name: "status".into(),
                    field_type: FieldType::Base(BaseType::Chars),
                },
                FieldDef {
                    name: "episode".into(),
                    field_type: FieldType::Base(BaseType::Chars),
                },
            ],
        },
    ]
}

const SRC: &str = r#"
rule cpu_level {
    events { e : metrics }
    match<host:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m { e | count <= 1; }
    } -> score(80.0)
    entity(host, e.host)
    yield alerts (
        host    = e.host,
        status  = @__wfu_status,
        episode = @__wfu_episode_id,
    )
}
"#;

fn host_event() -> Event {
    Event {
        fields: [("host", Value::Str("h1".into()))]
            .into_iter()
            .map(|(k, v)| (k.into(), v))
            .collect(),
    }
}

#[test]
fn wfl_resolve_end_to_end_emits_resolved_record() {
    let file = parse_wfl(SRC).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    assert!(plan.match_plan.resolve.is_some(), "resolve 已编译进计划");

    let exec = RuleExecutor::new(plan.clone());
    assert!(exec.lifecycle_enabled());
    let mut sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );

    // 桶 0：3 条事件 → 命中（建立 episode；事件路径已发射，close 不产记录）
    for i in 1..=3 {
        let _ = sm.advance_at("e", &host_event(), i);
    }
    let outs = sm.scan_expired_at_skip_non_alerting_unbounded(BUCKET + 1);
    assert!(outs.is_empty(), "命中桶不产 close 记录");

    // 桶 1：1 条（回落，未满 after）→ 无 resolved
    let _ = sm.advance_at("e", &host_event(), BUCKET + 1);
    let outs = sm.scan_expired_at_skip_non_alerting_unbounded(2 * BUCKET + 1);
    assert!(outs.is_empty(), "after 未到不发 resolved");

    // 桶 2：1 条 → 连续回落满 2m → resolved
    let _ = sm.advance_at("e", &host_event(), 2 * BUCKET + 1);
    let outs = sm.scan_expired_at_skip_non_alerting_unbounded(3 * BUCKET + 1);
    assert_eq!(outs.len(), 1, "满足 after 后输出一条 resolved");

    let rec = exec
        .execute_close(&outs[0])
        .expect("execute_close")
        .expect("resolved 记录必须产出");
    assert_eq!(rec.lifecycle.status, AlertStatus::Resolved);

    // 真实落盘路径：列批 → 行视图 → JSON（sink 消费的就是这一层）
    let mut builder = AlertColumnBuilder::new_with_lifecycle(Arc::from("alerts"));
    builder.append_record(&rec).expect("append record");
    let batch = builder.finish();
    let row = batch.iter_data_records().next().unwrap().unwrap();
    let json = data_record_to_json_string(&row).unwrap();

    assert!(json.contains("\"__wfu_status\":\"resolved\""), "{json}");
    assert!(json.contains("\"__wfu_episode_id\""), "{json}");
    assert!(
        json.contains("\"__wfu_episode_start_time\""),
        "episode 起始时间必须随 resolved 输出: {json}"
    );
    assert!(
        json.contains("\"__wfu_episode_end_time\""),
        "episode 结束时间必须随 resolved 输出: {json}"
    );
    // yield 表达式里的元字段引用必须求值（不是空串）
    assert!(
        json.contains("\"status\":\"resolved\""),
        "yield 引用了 @__wfu_status: {json}"
    );
    assert!(
        !json.contains("\"episode\":\"\""),
        "yield 引用了 @__wfu_episode_id: {json}"
    );
    // entity / yield 的普通字段仍正常
    assert!(json.contains("\"host\":\"h1\""), "{json}");
    // origin 沿用产出路径：resolved 由窗口到期产出 → close:timeout。
    // 消费侧必须靠 __wfu_status 判定状态，不得把 origin 当状态机。
    assert!(
        json.contains("\"__wfu_origin\":\"close:timeout\""),
        "resolved 的 origin 来自 close 路径: {json}"
    );
    assert!(
        !json.contains("__wfu_origin\":\"resolved\""),
        "不得新增 Origin::Resolved: {json}"
    );
}

#[test]
fn wfl_resolve_flush_drains_open_episodes() {
    // 停机/热加载：flush 时对 open episode 输出 resolved（不合成 firing）。
    let file = parse_wfl(SRC).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    let mut sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );

    for i in 1..=3 {
        let _ = sm.advance_at("e", &host_event(), i);
    }
    let _ = sm.scan_expired_at_skip_non_alerting_unbounded(BUCKET + 1);
    assert_eq!(sm.episode_count(), 1);

    let drained = sm.drain_resolved_episodes();
    assert_eq!(drained.len(), 1, "flush 收尾必须产出 resolved");
    let res = drained[0].resolved.expect("resolved");
    assert_eq!(res.starts_at, 0, "starts_at = 首命中桶起点");
    assert_eq!(res.ends_at, BUCKET, "ends_at = 最后命中桶末端");
    assert_eq!(sm.episode_count(), 0, "收尾后 episode 表清空");

    // 收尾产出的 origin 是 close:flush（与窗口到期的 close:timeout 区分）。
    let exec = RuleExecutor::new(plan);
    let rec = exec
        .execute_close(&drained[0])
        .expect("execute_close")
        .expect("flush resolved 必须产出");
    assert_eq!(rec.origin.as_str(), "close:flush");
    // 收尾记录的事件时间回填为 episode 末端（而不是 epoch 0）。
    assert_eq!(
        rec.event_time_nanos, BUCKET,
        "resolved 的 event_time 取最后一次命中桶末端"
    );

    // 幂等：再收一次无输出
    assert!(sm.drain_resolved_episodes().is_empty());
}

// ---------------------------------------------------------------------------
// 多桶时序：抖动 / 多次恢复 / 身份区分
// ---------------------------------------------------------------------------

fn setup() -> (RuleExecutor, CepStateMachine) {
    let file = parse_wfl(SRC).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    let exec = RuleExecutor::new(plan.clone());
    let sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );
    (exec, sm)
}

/// 向第 `bucket` 个桶注入 `n` 条事件（事件时间落在桶内）。
fn feed_bucket(sm: &mut CepStateMachine, bucket: i64, n: i64) {
    for i in 1..=n {
        let _ = sm.advance_at("e", &host_event(), bucket * BUCKET + i);
    }
}

/// 以 `bucket_end + 1` 为水位收口第 `bucket` 个桶。
fn close_bucket(
    sm: &mut CepStateMachine,
    bucket: i64,
) -> Vec<crate::match_engine::cep::CloseOutput> {
    sm.scan_expired_at_skip_non_alerting_unbounded((bucket + 1) * BUCKET + 1)
}

fn resolved_of(
    exec: &RuleExecutor,
    outs: &[crate::match_engine::cep::CloseOutput],
) -> Vec<OutputRecord> {
    outs.iter()
        .filter_map(|c| exec.execute_close(c).ok().flatten())
        .filter(|r| r.lifecycle.status == AlertStatus::Resolved)
        .collect()
}

#[test]
fn wfl_resolve_jitter_merges_into_single_recovery() {
    // after=2m。桶 0 命中，桶 1 回落（未满 after），桶 2 再次命中（重置计时），
    // 桶 3/4 连续回落 → 只产出**一条** resolved（不是抖动时成对推送）。
    let (exec, mut sm) = setup();

    feed_bucket(&mut sm, 0, 3);
    assert!(resolved_of(&exec, &close_bucket(&mut sm, 0)).is_empty());

    feed_bucket(&mut sm, 1, 1);
    assert!(resolved_of(&exec, &close_bucket(&mut sm, 1)).is_empty());

    feed_bucket(&mut sm, 2, 3);
    assert!(resolved_of(&exec, &close_bucket(&mut sm, 2)).is_empty());
    feed_bucket(&mut sm, 3, 1);
    assert!(resolved_of(&exec, &close_bucket(&mut sm, 3)).is_empty());

    feed_bucket(&mut sm, 4, 1);
    let resolved = resolved_of(&exec, &close_bucket(&mut sm, 4));
    assert_eq!(resolved.len(), 1, "抖动期间不推送，最终只恢复一次");
    assert_eq!(sm.episode_count(), 0);
    // ends_at = 最后一次命中桶（桶 2）末端，而不是恢复发射时刻
    assert_eq!(
        resolved[0].lifecycle.episode_end.as_deref(),
        Some("1970-01-01T00:03:00.000Z")
    );
}

#[test]
fn wfl_resolve_multiple_episodes_get_distinct_ids() {
    // 同一规则/实体两次独立告警，两条 resolved 必须带不同 episode_id
    // （否则消费侧会把两次恢复归并成一条）。
    let (exec, mut sm) = setup();

    // episode #1：桶 0 命中，桶 1/2 回落 → 恢复（starts=0, ends=60s）
    feed_bucket(&mut sm, 0, 3);
    let _ = close_bucket(&mut sm, 0);
    feed_bucket(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    feed_bucket(&mut sm, 2, 1);
    let first = resolved_of(&exec, &close_bucket(&mut sm, 2));
    assert_eq!(first.len(), 1);

    // episode #2：桶 3 命中，桶 4/5 回落 → 恢复（starts=180s, ends=240s）
    feed_bucket(&mut sm, 3, 3);
    let _ = close_bucket(&mut sm, 3);
    feed_bucket(&mut sm, 4, 1);
    let _ = close_bucket(&mut sm, 4);
    feed_bucket(&mut sm, 5, 1);
    let second = resolved_of(&exec, &close_bucket(&mut sm, 5));
    assert_eq!(second.len(), 1);

    let id1 = first[0].lifecycle.episode_id.as_deref().unwrap();
    let id2 = second[0].lifecycle.episode_id.as_deref().unwrap();
    assert_ne!(id1, id2, "不同 episode 必须不同身份");
    assert_eq!(
        first[0].lifecycle.episode_start.as_deref(),
        Some("1970-01-01T00:00:00.000Z")
    );
    assert_eq!(
        second[0].lifecycle.episode_start.as_deref(),
        Some("1970-01-01T00:03:00.000Z")
    );
    assert_eq!(
        second[0].lifecycle.episode_end.as_deref(),
        Some("1970-01-01T00:04:00.000Z")
    );
    assert_eq!(sm.episode_count(), 0);
}
