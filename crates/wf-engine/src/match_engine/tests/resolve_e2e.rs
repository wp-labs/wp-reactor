//! 告警生命周期端到端：WFL 源 → 编译 → CEP 状态机 → 告警输出 → 列批 → JSON。
//!
//! 覆盖 Phase 2c 的 yield 元字段接线（`@__wfu_status` / `@__wfu_episode_id`）
//! 与"resolved 记录带契约字段"的完整链路（设计文档 §8）。

use std::sync::Arc;
use std::time::Duration;

use wf_lang::{BaseType, FieldDef, FieldType, WindowSchema, compile_wfl, parse_wfl};

use crate::alert::{AlertColumnBuilder, AlertStatus, OutputRecord, data_record_to_json_string};
use crate::match_engine::RuleExecutor;
use crate::match_engine::cep::{CepStateMachine, CloseReason, Event, Value};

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
                    name: "cpu".into(),
                    field_type: FieldType::Base(BaseType::Float),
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

// 带 `and close` 的变体：命中由 close 路径产出，事件路径不开 episode。
const SRC_CLOSE: &str = r#"
rule cpu_close {
    events { e : metrics }
    match<host:1m:fixed> {
        on event { e | count >= 3; }
        and close { e | count >= 2; }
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

// 区间告警：`avg >= 80 && avg < 90` 是同一 step 的两个谓词（AND），不是两个
// 时序阶段。恢复条件 = 互补的 `||`。
const SRC_INTERVAL: &str = r#"
rule cpu_band {
    events { e : metrics }
    match<host:1m:fixed> {
        on event { e.cpu | avg >= 80 && e.cpu | avg < 90; }
        resolve after 2m { e.cpu | avg < 80 || e.cpu | avg >= 90; }
    } -> score(80.0)
    entity(host, e.host)
    yield alerts (
        host    = e.host,
        status  = @__wfu_status,
        episode = @__wfu_episode_id,
    )
}
"#;

// 区间 + 引擎机械展开迟滞：恢复 = `avg < 80*0.9 || avg >= 90*1.1` = `avg < 72 || avg >= 99`。
const SRC_INTERVAL_HYST: &str = r#"
rule cpu_band_hyst {
    events { e : metrics }
    match<host:1m:fixed> {
        on event { e.cpu | avg >= 80 && e.cpu | avg < 90; }
        resolve after 2m hysteresis 10%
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

fn host_event_cpu(cpu: f64) -> Event {
    Event {
        fields: [
            ("host", Value::Str("h1".into())),
            ("cpu", Value::Float(cpu)),
        ]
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
        !json.contains("__wfu_severity"),
        "未配置 severity 的规则不得输出分档字段: {json}"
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
        !json.contains("__wfu_origin\":\"resolved"),
        "不得新增 Origin::Resolved: {json}"
    );
}

#[test]
fn wfl_close_rule_firing_row_carries_episode_identity() {
    // #140：带 `and close` 的规则命中由 close 路径产出（事件路径不开 episode）。
    // firing 行必须与后终 resolved 带**同一个** episode 身份（设计文档 §16.1），
    // 否则消费侧无法 1:1 配对，恢复通知就找不到对应的告警。
    let file = parse_wfl(SRC_CLOSE).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    let exec = RuleExecutor::new(plan.clone());
    let mut sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );

    // 桶 0：3 条事件 → 事件步 + close 步均成立 → 命中记录由 close 路径产出。
    feed_bucket(&mut sm, 0, 3);
    let outs = close_bucket(&mut sm, 0);
    assert_eq!(outs.len(), 1, "命中桶产出一条 close 记录");
    assert!(outs[0].resolved.is_none(), "命中桶不产 resolved");
    assert_eq!(
        outs[0].episode_start,
        Some(0),
        "close 路径的命中行必须带 episode 起点"
    );

    let firing = exec
        .execute_close(&outs[0])
        .expect("execute_close")
        .expect("firing 记录必须产出");
    assert_eq!(firing.lifecycle.status, AlertStatus::Firing);
    assert!(firing.lifecycle.episode_end.is_none(), "firing 不猜 endsAt");
    let firing_id = firing.lifecycle.episode_id.clone().expect("firing 带身份");

    // 落盘形状：firing 行出现 __wfu_status=firing + 身份，但不出现 end_time。
    let mut builder = AlertColumnBuilder::new_with_lifecycle(Arc::from("alerts"));
    builder.append_record(&firing).expect("append record");
    let batch = builder.finish();
    let row = batch.iter_data_records().next().unwrap().unwrap();
    let json = data_record_to_json_string(&row).unwrap();
    assert!(json.contains("\"__wfu_status\":\"firing\""), "{json}");
    assert!(json.contains("\"__wfu_episode_id\""), "{json}");
    assert!(
        !json.contains("\"__wfu_episode_end_time\""),
        "firing 不带 endsAt: {json}"
    );
    assert!(
        json.contains("\"status\":\"firing\""),
        "yield 可引用状态: {json}"
    );

    // 桶 1/2：回落 → 满 after 后 resolved，身份与 firing 相同。
    feed_bucket(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    feed_bucket(&mut sm, 2, 1);
    let resolved = resolved_of(&exec, &close_bucket(&mut sm, 2));
    assert_eq!(resolved.len(), 1, "close 形态的规则也要能恢复");
    assert_eq!(
        resolved[0].lifecycle.episode_id.as_deref(),
        Some(&*firing_id),
        "resolved 必须与 firing 是同一个 episode id"
    );
}

#[test]
fn wfl_interval_and_rule_fires_and_resolves() {
    // B6/B7：`on event { avg >= 80 && avg < 90 }` 单事件内两个谓词同时成立即命中；
    // 恢复条件 `avg < 80 || avg >= 90` 一旦越界即回落。
    let file = parse_wfl(SRC_INTERVAL).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    let exec = RuleExecutor::new(plan.clone());
    let mut sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );

    // 桶 0：cpu=85（区间内）→ 单条事件即命中（不是两阶段时序）。
    let firing = exec
        .execute_match(&firing_ctx(&mut sm, 0, 85.0))
        .expect("区间步应命中");
    let firing_id = firing.lifecycle.episode_id.clone().expect("firing 带身份");
    let _ = close_bucket(&mut sm, 0);

    // 桶 1：cpu=95（越过上界）→ 不命中，起算恢复计时。
    assert!(
        !matches!(
            sm.advance_at("e", &host_event_cpu(95.0), BUCKET + 1),
            crate::match_engine::cep::StepResult::Matched(_)
        ),
        "超上界不应命中"
    );
    let _ = close_bucket(&mut sm, 1);

    // 桶 2：cpu=95 → after 满 → resolved，身份与 firing 相同。
    let _ = sm.advance_at("e", &host_event_cpu(95.0), 2 * BUCKET + 1);
    let resolved = resolved_of(&exec, &close_bucket(&mut sm, 2));
    assert_eq!(resolved.len(), 1, "区间告警必须能恢复");
    assert_eq!(
        resolved[0].lifecycle.episode_id.as_deref(),
        Some(&*firing_id),
        "resolved 与 firing 共用 episode id"
    );
}

/// 向第 `bucket` 个桶注入一条 `cpu` 事件并返回首次命中的 `MatchedContext`。
fn firing_ctx(
    sm: &mut CepStateMachine,
    bucket: i64,
    cpu: f64,
) -> crate::match_engine::cep::MatchedContext {
    for i in 1..=8 {
        if let crate::match_engine::cep::StepResult::Matched(ctx) =
            sm.advance_at("e", &host_event_cpu(cpu), bucket * BUCKET + i)
        {
            return ctx;
        }
    }
    panic!("bucket {bucket} cpu={cpu} 未命中");
}

#[test]
fn wfl_interval_hysteresis_deadband_then_resolve() {
    // `hysteresis 10%` 把区间的恢复扩张成 `avg < 72 || avg >= 99`：
    // 75 落在迟滞死区（不命中也不恢复），100 越过上界后才恢复。
    let file = parse_wfl(SRC_INTERVAL_HYST).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    let exec = RuleExecutor::new(plan.clone());
    let mut sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );

    // 桶 0：cpu=85（区间内）→ 命中。
    let firing = exec
        .execute_match(&firing_ctx(&mut sm, 0, 85.0))
        .expect("firing");
    let firing_id = firing.lifecycle.episode_id.clone().expect("id");
    let _ = close_bucket(&mut sm, 0);

    // 桶 1：cpu=75 落在迟滞死区 [72, 99) → 不命中也不恢复。
    let _ = sm.advance_at("e", &host_event_cpu(75.0), BUCKET + 1);
    let outs = close_bucket(&mut sm, 1);
    assert!(
        outs.iter().all(|o| o.resolved.is_none()),
        "迟滞死区不应恢复"
    );
    assert_eq!(sm.episode_count(), 1, "episode 保持打开");

    // 桶 2：cpu=100 >= 99 → 越过迟滞上界，满 after 后恢复。
    let _ = sm.advance_at("e", &host_event_cpu(100.0), 2 * BUCKET + 1);
    let resolved = resolved_of(&exec, &close_bucket(&mut sm, 2));
    assert_eq!(resolved.len(), 1, "越过迟滞上界后恢复");
    assert_eq!(
        resolved[0].lifecycle.episode_id.as_deref(),
        Some(&*firing_id),
        "resolved 与 firing 共用 episode id"
    );
}

#[test]
fn firing_and_resolved_row_shape_matches_column_batch() {
    // 行式（`to_data_record`）与列式（`iter_data_records`）两条落盘路径必须**逐字段
    // 一致**（名称/顺序/类型/值）——sink 按行式落库、列式走 Arrow，两条路径必须可对齐。
    // 同时钉住：只有带 episode 身份的记录才出现生命周期字段，且 firing 不带 endsAt。
    let (exec, mut sm) = setup();

    let mut firing = None;
    for i in 1..=3 {
        if let crate::match_engine::cep::StepResult::Matched(ctx) =
            sm.advance_at("e", &host_event(), i)
        {
            firing = Some(exec.execute_match(&ctx).expect("firing"));
        }
    }
    let _ = close_bucket(&mut sm, 0);
    let firing = firing.expect("必须有一条 firing");

    feed_bucket(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    feed_bucket(&mut sm, 2, 1);
    let resolved = resolved_of(&exec, &close_bucket(&mut sm, 2));
    assert_eq!(resolved.len(), 1);

    for rec in [&firing, &resolved[0]] {
        let row = rec.to_data_record().expect("row path");
        let mut builder = AlertColumnBuilder::new_with_lifecycle(Arc::from("alerts"));
        builder.append_record(rec).expect("append");
        let batch = builder.finish();
        let col_row = batch
            .iter_data_records()
            .next()
            .expect("row")
            .expect("row ok");

        assert_eq!(
            row.items.len(),
            col_row.items.len(),
            "行式与列式字段数不一致"
        );
        for (a, b) in row.items.iter().zip(col_row.items.iter()) {
            assert_eq!(a.get_name(), b.get_name(), "字段顺序/名称必须一致");
            assert_eq!(
                a.get_meta(),
                b.get_meta(),
                "字段类型不一致: {}",
                a.get_name()
            );
            assert_eq!(
                a.get_value(),
                b.get_value(),
                "字段值不一致: {}",
                a.get_name()
            );
        }

        let names: Vec<&str> = row.items.iter().map(|f| f.get_name()).collect();
        match rec.lifecycle.status {
            AlertStatus::Firing => {
                assert!(names.contains(&"__wfu_status"), "firing 必须带 status");
                assert!(names.contains(&"__wfu_episode_id"), "firing 必须带身份");
                assert!(
                    !names.contains(&"__wfu_episode_end_time"),
                    "firing 不带 endsAt: {names:?}"
                );
            }
            AlertStatus::Resolved => {
                assert!(
                    names.contains(&"__wfu_episode_end_time"),
                    "resolved 必须带 endsAt"
                );
            }
        }
    }
}

#[test]
fn non_lifecycle_record_keeps_legacy_shape() {
    // 未启用生命周期的记录（`episode_start_time_nanos = None`）：四个 `__wfu_episode_*` /
    // `__wfu_status` 字段一个都不能出现（旧消费侧零改动）。
    let (exec, _sm) = setup();
    let ctx = crate::match_engine::cep::MatchedContext {
        rule_name: "r".into(),
        scope_key: vec![crate::match_engine::Value::Str("h1".into())],
        step_data: vec![],
        bind_data: vec![],
        event_time_nanos: 0,
        event_first_time_nanos: 0,
        event_last_time_nanos: 0,
        evidence_first_time_nanos: 0,
        evidence_last_time_nanos: 0,
        first_match_time_nanos: None,
        window_start_time_nanos: 0,
        window_end_time_nanos: 60,
        episode_start_time_nanos: None,
        machine_id: String::new(),
        trigger_event: None,
        severity: None,
        prev_severity: None,
        escalated: false,
    };
    let rec = exec.execute_match(&ctx).expect("record");
    assert!(!rec.lifecycle.has_episode());

    let row = rec.to_data_record().expect("row path");
    let names: Vec<&str> = row.items.iter().map(|f| f.get_name()).collect();
    for lc in [
        "__wfu_status",
        "__wfu_episode_id",
        "__wfu_episode_start_time",
        "__wfu_episode_end_time",
    ] {
        assert!(!names.contains(&lc), "legacy 记录不得出现 {lc}: {names:?}");
    }
    // 对照：同样的规则在 ctx 带 episode 起点时**必须**写出身份。
    let mut with_episode = ctx;
    with_episode.episode_start_time_nanos = Some(0);
    let rec = exec.execute_match(&with_episode).expect("record");
    assert!(rec.lifecycle.has_episode());
}

#[test]
fn wfl_emit_once_reports_one_firing_and_shared_episode_identity() {
    // `emit once`（默认）：稳态每桶命中只发**一条** firing，且它带 episode 身份——
    // 与后终的 resolved 同一个 id（消费侧因此能 1:1 配对，不需要自己推断）。
    let (exec, mut sm) = setup();

    let mut firings = Vec::new();
    for bucket in 0..3i64 {
        for i in 1..=3i64 {
            if let crate::match_engine::cep::StepResult::Matched(ctx) =
                sm.advance_at("e", &host_event(), bucket * BUCKET + i)
            {
                firings.push(exec.execute_match(&ctx).expect("firing 必须产出"));
            }
        }
        let _ = close_bucket(&mut sm, bucket);
    }
    assert_eq!(firings.len(), 1, "emit once：3 个命中桶只发一条 firing");

    let firing = &firings[0];
    assert_eq!(firing.lifecycle.status, AlertStatus::Firing);
    let firing_id = firing
        .lifecycle
        .episode_id
        .as_deref()
        .expect("firing 必须带 episode 身份");
    assert_eq!(
        firing.lifecycle.episode_start.as_deref(),
        Some("1970-01-01T00:00:00.000Z"),
        "episode 起点 = 首个命中桶"
    );
    assert!(
        firing.lifecycle.episode_end.is_none(),
        "firing 不猜 endsAt（D2）"
    );

    // 回落满 after → resolved 必须与 firing 同一个 episode_id。
    feed_bucket(&mut sm, 3, 1);
    let _ = close_bucket(&mut sm, 3);
    feed_bucket(&mut sm, 4, 1);
    let resolved = resolved_of(&exec, &close_bucket(&mut sm, 4));
    assert_eq!(resolved.len(), 1);
    assert_eq!(
        resolved[0].lifecycle.episode_id.as_deref(),
        Some(firing_id),
        "同一条告警身份：firing 与 resolved 共用 episode_id"
    );

    // 行视图契约：firing 行同样带 `__wfu_status` / `__wfu_episode_*`。
    let mut builder = AlertColumnBuilder::new_with_lifecycle(Arc::from("alerts"));
    builder.append_record(firing).expect("append firing");
    builder
        .append_record(&resolved[0])
        .expect("append resolved");
    let batch = builder.finish();
    let rows: Vec<String> = batch
        .iter_data_records()
        .map(|r| data_record_to_json_string(&r.expect("row")).expect("json"))
        .collect();
    assert!(
        rows[0].contains("\"__wfu_status\":\"firing\""),
        "{}",
        rows[0]
    );
    assert!(
        rows[0].contains(&format!("\"__wfu_episode_id\":\"{firing_id}\"")),
        "{}",
        rows[0]
    );
    assert!(
        rows[1].contains("\"__wfu_status\":\"resolved\""),
        "{}",
        rows[1]
    );
    assert!(
        !rows[0].contains("__wfu_episode_end_time"),
        "firing 不带 episode_end：{}",
        rows[0]
    );
}

#[test]
fn wfl_emit_every_keeps_per_window_firings() {
    // 显式 `emit every`：稳态每桶都发一条 firing（2.8.x 行为），但身份仍来自同一
    // episode——消费侧可按 episode_id 归并重复。
    let src = SRC.replace(
        "        resolve after 2m { e | count <= 1; }",
        "        resolve after 2m { e | count <= 1; }\n        emit every",
    );
    let file = parse_wfl(&src).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    let exec = RuleExecutor::new(plan.clone());
    assert_eq!(
        plan.match_plan.resolve.as_ref().expect("resolve").emit,
        wf_lang::ast::FiringEmit::Every
    );
    let mut sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );

    let mut firings = Vec::new();
    for bucket in 0..3i64 {
        for i in 1..=3i64 {
            if let crate::match_engine::cep::StepResult::Matched(ctx) =
                sm.advance_at("e", &host_event(), bucket * BUCKET + i)
            {
                firings.push(exec.execute_match(&ctx).expect("firing 必须产出"));
            }
        }
        let _ = close_bucket(&mut sm, bucket);
    }
    assert_eq!(firings.len(), 3, "emit every：每个命中桶一条");
    let ids: Vec<_> = firings
        .iter()
        .map(|f| f.lifecycle.episode_id.clone().expect("episode 身份"))
        .collect();
    assert!(
        ids.iter().all(|id| id == &ids[0]),
        "同一 episode 的重复 firing 身份必须一致"
    );
}

#[test]
fn wfl_resolve_flush_discards_open_episodes() {
    // 停机 / EOS / 热加载：open episode 直接丢弃，**不合成 resolved**。
    // 这里不再有数据，不等于指标已回落——把“关闭”报成“恢复”是错报（#140 B10）。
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
    assert_eq!(sm.episode_count(), 1, "桶 0 命中后 episode 处于 open");

    // 收尾：不产出任何记录，只清表 + 释放账本。
    assert_eq!(sm.discard_open_episodes(), 1, "丢弃 1 个 open episode");
    assert_eq!(sm.episode_count(), 0, "收尾后 episode 表清空");
    // 幂等：再收一次无副作用。
    assert_eq!(sm.discard_open_episodes(), 0);

    // 收尾之后仍可从零开新 episode（丢弃不残留状态）。
    for i in 1..=3 {
        let _ = sm.advance_at("e", &host_event(), 2 * BUCKET + i);
    }
    let _ = sm.scan_expired_at_skip_non_alerting_unbounded(3 * BUCKET + 1);
    assert_eq!(sm.episode_count(), 1);
}

#[test]
fn wfl_resolve_flush_never_resolves_even_with_apparent_drop() {
    // 边界：flush 只负责收口尾部告警，**不推进生命周期**——因此即使收口的那
    // 几个桶看起来是回落，也不会输出 resolved。
    //
    // 原因：EOS 时最后几个桶是**残缺窗口**（事件只到了一部分）。残缺桶里的
    // 低计数/低均值分不清“指标真的回落了”还是“数据还没到”，拿它当恢复证据
    // 就是误报。episode 状态只由**完整到期窗口**（expiry）推进。
    let file = parse_wfl(SRC).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    let exec = RuleExecutor::new(plan.clone());
    let mut sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );

    // 桶 0 命中；桶 1 回落且正常到期（累计只 1m < after 2m）。
    for i in 1..=3 {
        let _ = sm.advance_at("e", &host_event(), i);
    }
    let _ = sm.scan_expired_at_skip_non_alerting_unbounded(BUCKET + 1);
    let _ = sm.advance_at("e", &host_event(), BUCKET + 1);
    let _ = sm.scan_expired_at_skip_non_alerting_unbounded(2 * BUCKET + 1);
    assert_eq!(sm.episode_count(), 1, "未满 after，episode 仍 open");

    // 桶 2 回落但**未到期**（没有水位推进，直接 flush 收口）。
    let _ = sm.advance_at("e", &host_event(), 2 * BUCKET + 1);
    let outs = sm.close_all(CloseReason::Flush);
    assert!(
        resolved_of(&exec, &outs).is_empty(),
        "flush 不得把残缺尾桶当恢复证据"
    );
    assert_eq!(sm.episode_count(), 1, "episode 保留到丢弃时");
    assert_eq!(sm.discard_open_episodes(), 1);
    assert_eq!(sm.episode_count(), 0);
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

// ---------------------------------------------------------------------------
// 值分档（severity）：firing / escalate / resolved 契约字段 + 同一 episode 身份
// ---------------------------------------------------------------------------

const SRC_SEVERITY: &str = r#"
rule cpu_sev {
    events { e : metrics }
    match<host:1m:fixed> {
        on event { cpu: e.cpu | avg >= 80; }
        resolve after 2m { e.cpu | avg < 80; }
        severity warning  when cpu >= 80
        severity critical when cpu >= 90
    } -> score(cpu)
    entity(host, e.host)
    yield alerts (
        host   = e.host,
        status = @__wfu_status,
    )
}
"#;

fn record_json(rec: &OutputRecord) -> String {
    let mut builder = AlertColumnBuilder::new_with_lifecycle(Arc::from("alerts"));
    builder.append_record(rec).expect("append");
    let batch = builder.finish();
    let row = batch.iter_data_records().next().unwrap().unwrap();
    let json = data_record_to_json_string(&row).unwrap();
    // 行式与列式必须逐字段一致。
    let row_json = data_record_to_json_string(&rec.to_data_record().unwrap()).unwrap();
    assert_eq!(json, row_json, "行式/列式契约字段必须一致");
    json
}

fn feed_matched(
    sm: &mut CepStateMachine,
    cpu: f64,
    bucket: i64,
) -> Vec<crate::match_engine::cep::MatchedContext> {
    let mut out = Vec::new();
    for i in 1..=3 {
        if let crate::match_engine::cep::StepResult::Matched(ctx) =
            sm.advance_at("e", &host_event_cpu(cpu), bucket * BUCKET + i)
        {
            out.push(ctx);
        }
    }
    out
}

#[test]
fn wfl_severity_firing_escalate_resolved_contract() {
    let file = parse_wfl(SRC_SEVERITY).expect("parse");
    let plans = compile_wfl(&file, &schemas()).expect("compile");
    let plan = plans.into_iter().next().expect("one rule");
    let exec = RuleExecutor::new(plan.clone());
    let mut sm = CepStateMachine::new(
        plan.name.clone(),
        plan.match_plan.clone(),
        Some("event_time".into()),
    );

    // 桶 0：avg=85 → warning 首次 firing。
    let firing = feed_matched(&mut sm, 85.0, 0);
    assert_eq!(firing.len(), 1, "首桶一条 firing");
    let firing_json = record_json(&exec.execute_match(&firing[0]).unwrap());
    assert!(
        firing_json.contains("\"__wfu_severity\":\"warning\""),
        "{firing_json}"
    );
    assert!(
        firing_json.contains("\"__wfu_severity_level\":1"),
        "warning 的全局级别是 1: {firing_json}"
    );
    assert!(
        firing_json.contains("\"__wfu_alert_event\":\"fire\""),
        "{firing_json}"
    );
    assert!(
        firing_json.contains("\"__wfu_alert_value\":85"),
        "{firing_json}"
    );
    assert!(
        !firing_json.contains("__wfu_prev_severity"),
        "{firing_json}"
    );
    let episode = firing[0].episode_start_time_nanos.expect("firing 带身份");
    let _ = sm.scan_expired_at_skip_non_alerting_unbounded(BUCKET + 1);

    // 桶 1：avg=95 → critical 升级（emit once 下仍发射），同一 episode。
    let escalations = feed_matched(&mut sm, 95.0, 1);
    assert_eq!(escalations.len(), 1, "升级必须发射");
    let esc_json = record_json(&exec.execute_match(&escalations[0]).unwrap());
    assert!(
        esc_json.contains("\"__wfu_severity\":\"critical\""),
        "{esc_json}"
    );
    assert!(
        esc_json.contains("\"__wfu_severity_level\":2"),
        "critical 的全局级别是 2: {esc_json}"
    );
    assert!(
        esc_json.contains("\"__wfu_prev_severity\":\"warning\""),
        "{esc_json}"
    );
    assert!(
        esc_json.contains("\"__wfu_alert_event\":\"escalate\""),
        "{esc_json}"
    );
    assert!(esc_json.contains("\"__wfu_alert_value\":95"), "{esc_json}");
    assert!(
        esc_json.contains("\"__wfu_score\":95"),
        "escalate 的 score 取窗口均值: {esc_json}"
    );
    assert!(
        firing_json.contains("\"__wfu_score\":85"),
        "firing 的 score 取窗口均值: {firing_json}"
    );
    assert_eq!(escalations[0].episode_start_time_nanos, Some(episode));
    // 同一 episode_id
    let ep_id = |json: &str| {
        let key = "\"__wfu_episode_id\":\"";
        let start = json.find(key).unwrap() + key.len();
        json[start..start + 16].to_string()
    };
    assert_eq!(ep_id(&firing_json), ep_id(&esc_json), "升级不换 episode_id");

    // 持续回落 → resolved 带最高档 critical。
    let mut resolved = None;
    for bucket in 1..8 {
        for out in sm.scan_expired_at_skip_non_alerting_unbounded((bucket + 1) * BUCKET + 1) {
            if out.resolved.is_some() {
                resolved = Some(out);
            }
        }
        if resolved.is_some() {
            break;
        }
        let _ = feed_matched(&mut sm, 70.0, bucket + 1);
    }
    let rec = exec
        .execute_close(&resolved.expect("should resolve"))
        .unwrap()
        .expect("resolved record");
    let res_json = record_json(&rec);
    assert!(
        res_json.contains("\"__wfu_status\":\"resolved\""),
        "{res_json}"
    );
    assert!(
        res_json.contains("\"__wfu_severity\":\"critical\""),
        "{res_json}"
    );
    assert!(
        res_json.contains("\"__wfu_severity_level\":2"),
        "resolved 带最高级别 2: {res_json}"
    );
    assert!(
        res_json.contains("\"__wfu_alert_event\":\"resolve\""),
        "{res_json}"
    );
    assert!(
        res_json.contains("\"__wfu_score\":95"),
        "resolved 的 score 注入 episode 峰值: {res_json}"
    );
    assert_eq!(ep_id(&res_json), ep_id(&firing_json), "resolved 同身份");
}
