//! 告警生命周期（episode）语义用例：`match<...:fixed>` + `resolve after` 的
//! 窗口关闭状态机。设计见 `docs/design/alert-lifecycle-design.md` §7。
//!
//! 覆盖：命中建立 episode、连续回落满足 `after` 后输出 resolved、`after` 内抖动
//! 不恢复、恢复后重新开 episode、迟滞死区不恢复、无命中不建 episode、限速抑制
//! 仍算"条件成立"（不发假恢复）、conv 不吞 resolved。

use std::time::Duration;

use wf_lang::ast::{
    CloseMode, CmpOp, Expr, FieldRef, FieldSelector, FiringEmit, MatchMode, Measure, ResolveClock,
    StepCombine, Transform,
};
use wf_lang::plan::{
    AggPlan, BranchPlan, ConvChainPlan, ConvOpPlan, ConvPlan, MatchPlan, ResolvePlan, StepPlan,
    WindowSpec,
};

use super::{CepStateMachine, CloseOutput, CloseReason, Event, StepResult, Value};
use crate::cep::{EpisodeResolution, apply_conv_filtered};

const BUCKET: u64 = 60;
const NS: i64 = 1_000_000_000;

fn branch(source: &str, measure: Measure, cmp: CmpOp, threshold: f64) -> BranchPlan {
    BranchPlan {
        label: None,
        source: source.to_string(),
        field: None,
        guard: None,
        agg: AggPlan {
            transforms: vec![],
            measure,
            cmp,
            threshold: Expr::Number(threshold),
        },
    }
}

fn step(branch: BranchPlan) -> StepPlan {
    StepPlan {
        combine: Default::default(),
        branches: vec![branch],
    }
}

/// 固定 1m 桶；`on event { e | count >= fire }`；恢复条件 `count <= recover`。
fn plan(fire: f64, after: Duration, recover: f64) -> MatchPlan {
    MatchPlan {
        keys: vec![FieldRef::Simple("sip".into())],
        key_exprs: Vec::new(),
        key_map: None,
        key_join: None,
        window_spec: WindowSpec::Fixed(Duration::from_secs(BUCKET)),
        event_steps: vec![step(branch("e", Measure::Count, CmpOp::Ge, fire))],
        close_steps: vec![],
        close_mode: CloseMode::Or,
        resolve: Some(ResolvePlan {
            after,
            hysteresis_percent: None,
            steps: vec![step(branch("e", Measure::Count, CmpOp::Le, recover))],
            emit: FiringEmit::Once,
            clock: Default::default(),
            severities: Vec::new(),
        }),
        tracked_bind_aliases: Default::default(),
        tracked_bind_fields: Default::default(),
        field_modes: Default::default(),
        tracked_plain_fields: Default::default(),
        match_mode: MatchMode::Seq,
        seq: None,
        accu: false,
        needs_field_history: false,
        trigger_event_needed: false,
    }
}

/// 默认：命中需 3 条事件，回落判定 `count <= 1`。
fn plan_default(after: Duration) -> MatchPlan {
    plan(3.0, after, 1.0)
}

fn ev(sip: &str) -> Event {
    Event {
        fields: [("sip", Value::Str(sip.into()))]
            .into_iter()
            .map(|(k, v)| (k.into(), v))
            .collect(),
    }
}

fn ev_cpu(sip: &str, cpu: f64) -> Event {
    Event {
        fields: [("sip", Value::Str(sip.into())), ("cpu", Value::Float(cpu))]
            .into_iter()
            .map(|(k, v)| (k.into(), v))
            .collect(),
    }
}

fn bucket_ts(bucket: u64, offset_ns: i64) -> i64 {
    (bucket * BUCKET) as i64 * NS + offset_ns
}

/// 向第 `bucket` 个桶注入 `n` 条事件（偏移 1..=n ns）。
fn feed(sm: &mut CepStateMachine, bucket: u64, n: usize) {
    feed_sip(sm, "10.0.0.1", bucket, n);
}

/// 向指定 `sip` 的第 `bucket` 个桶注入 `n` 条事件，返回命中（`Matched`）次数。
fn feed_sip(sm: &mut CepStateMachine, sip: &str, bucket: u64, n: usize) {
    for i in 1..=n {
        let _ = sm.advance_at("e", &ev(sip), bucket_ts(bucket, i as i64));
    }
}

/// 同 [`feed_sip`]，但统计事件路径发车（`StepResult::Matched`）的次数。
fn feed_sip_hits(sm: &mut CepStateMachine, sip: &str, bucket: u64, n: usize) -> usize {
    let mut hits = 0;
    for i in 1..=n {
        if matches!(
            sm.advance_at("e", &ev(sip), bucket_ts(bucket, i as i64)),
            StepResult::Matched(_)
        ) {
            hits += 1;
        }
    }
    hits
}

/// 改 `resolve.emit`（`emit once | emit every`）。
fn with_emit(mut plan: MatchPlan, emit: FiringEmit) -> MatchPlan {
    if let Some(r) = plan.resolve.as_mut() {
        r.emit = emit;
    }
    plan
}

/// 改 `resolve.clock`（`event | wall`）。
fn with_clock(mut plan: MatchPlan, clock: ResolveClock) -> MatchPlan {
    if let Some(r) = plan.resolve.as_mut() {
        r.clock = clock;
    }
    plan
}

/// 墙钟基准（真实量级：2023-11-14 附近的假值）。
const WALL0: i64 = 1_700_000_000_000_000_000;

#[test]
fn wall_clock_resolves_without_further_events() {
    // `resolve after 2m wall`：实体在回落之后停报（没有新事件、没有新窗口收口）→
    // 墙钟到点仍能恢复。事件时间规则在此场景下永远不会恢复。
    let plan = with_clock(plan_default(Duration::from_secs(120)), ResolveClock::Wall);
    let mut sm = CepStateMachine::new("r".into(), plan, None);

    // 桶 0 命中（事件时间）
    sm.set_processing_wall(WALL0);
    feed(&mut sm, 0, 3);
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 1);

    // 桶 1 回落：窗口在墙钟 WALL0 收口 → 起算（事件时间只走了 1m < after）。
    sm.set_processing_wall(WALL0);
    feed(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    assert_eq!(sm.episode_count(), 1, "事件时钟/墙钟都未到点");

    // 此后**没有任何事件**（实体停报），只靠墙钟推进：1m 时还不恢复，2m 时恢复。
    assert!(sm.scan_wall_resolved(WALL0 + 60 * NS).is_empty());
    let resolved = sm.scan_wall_resolved(WALL0 + 120 * NS);
    assert_eq!(resolved.len(), 1, "墙钟满 after 后恢复");
    let res = resolved[0].resolved.expect("resolved");
    assert_eq!(res.starts_at, bucket_ts(0, 0), "episode 起点仍是首命中桶");
    assert_eq!(res.ends_at, bucket_ts(1, 0), "ends_at = 最后一次命中桶末端");
    assert_eq!(sm.episode_count(), 0);
    // 幂等：再扫一次没有输出。
    assert!(sm.scan_wall_resolved(WALL0 + 600 * NS).is_empty());
}

#[test]
fn wall_clock_does_not_resolve_without_observed_drop() {
    // 命中后直接停报（从未观察到“条件不成立”的窗口）→ 墙钟再久也不报恢复：
    // 停止上报是另一类告警，不能报成“已恢复”（§7.6 / #140 B10 的取舍）。
    let plan = with_clock(plan_default(Duration::from_secs(120)), ResolveClock::Wall);
    let mut sm = CepStateMachine::new("r".into(), plan, None);
    sm.set_processing_wall(WALL0);
    feed(&mut sm, 0, 3);
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 1);
    assert!(
        sm.scan_wall_resolved(WALL0 + 3600 * NS).is_empty(),
        "没有回落证据就不得伪造恢复"
    );
    assert_eq!(sm.episode_count(), 1);
}

#[test]
fn event_clock_ignores_wall_scan() {
    // 默认（事件时间）规则的 episode 不会被墙钟扫描碰——保证旧规则零行为变化。
    let mut sm = CepStateMachine::new("r".into(), plan_default(Duration::from_secs(120)), None);
    sm.set_processing_wall(WALL0);
    feed(&mut sm, 0, 3);
    let _ = close_bucket(&mut sm, 0);
    feed(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    assert!(sm.scan_wall_resolved(WALL0 + 3600 * NS).is_empty());
    assert_eq!(sm.episode_count(), 1);
}

/// 以 `bucket_end + 1ns` 为水位收口第 `bucket` 个桶（生产路径：skip-non-alerting）。
fn close_bucket(sm: &mut CepStateMachine, bucket: u64) -> Vec<CloseOutput> {
    sm.scan_expired_at_skip_non_alerting(bucket_ts(bucket + 1, 1))
}

#[test]
fn emit_once_emits_one_firing_per_episode() {
    // 稳态（每桶命中）下：`emit once` 只在 episode 首个命中桶发一条 firing，
    // `emit every` 每桶发一条（2.8.x 行为）。episode 状态两者都持续刷新。
    let cases = [(FiringEmit::Once, 1usize), (FiringEmit::Every, 5)];
    for (emit, expected) in cases {
        let plan = with_emit(plan_default(Duration::from_secs(120)), emit);
        let mut sm = CepStateMachine::new("r".into(), plan, None);
        let mut hits = 0;
        for bucket in 0..5u64 {
            hits += feed_sip_hits(&mut sm, "10.0.0.1", bucket, 3);
            let _ = close_bucket(&mut sm, bucket);
        }
        assert_eq!(hits, expected, "emit={emit:?} 的 firing 条数");
        assert_eq!(sm.episode_count(), 1, "稳态只有一个 episode");

        // 收尾：连续回落满 after → 仍正常恢复（抑制发射不影响生命周期）。
        feed_sip(&mut sm, "10.0.0.1", 5, 1);
        let _ = close_bucket(&mut sm, 5);
        feed_sip(&mut sm, "10.0.0.1", 6, 1);
        let outs = close_bucket(&mut sm, 6);
        let resolved: Vec<_> = outs.iter().filter(|o| o.resolved.is_some()).collect();
        assert_eq!(resolved.len(), 1, "emit={emit:?} 仍应恢复");
        assert_eq!(
            resolved[0].resolved.expect("resolved").starts_at,
            bucket_ts(0, 0),
            "episode 起点 = 首个命中桶（与发射次数无关）"
        );
    }
}

#[test]
fn emit_every_reopens_after_resolve() {
    // 恢复之后重新命中 → 新 episode 的 firing 必须重新发（`once` 按 episode 计数，
    // 不是按 key 永久去重）。
    let plan = with_emit(plan_default(Duration::from_secs(120)), FiringEmit::Once);
    let mut sm = CepStateMachine::new("r".into(), plan, None);

    assert_eq!(
        feed_sip_hits(&mut sm, "10.0.0.1", 0, 3),
        1,
        "首个 episode 发一条"
    );
    let _ = close_bucket(&mut sm, 0);
    feed_sip(&mut sm, "10.0.0.1", 1, 1);
    let _ = close_bucket(&mut sm, 1);
    feed_sip(&mut sm, "10.0.0.1", 2, 1);
    let outs = close_bucket(&mut sm, 2);
    assert_eq!(outs.iter().filter(|o| o.resolved.is_some()).count(), 1);
    assert_eq!(sm.episode_count(), 0);

    // 新 episode：桶 3 再次命中 → 必须再发一条 firing。
    assert_eq!(
        feed_sip_hits(&mut sm, "10.0.0.1", 3, 3),
        1,
        "新 episode 重新发"
    );
    let _ = close_bucket(&mut sm, 3);
    assert_eq!(sm.episode_count(), 1);
}

#[test]
fn emit_once_exposes_episode_start_to_emit_side() {
    // 发射侧靠 `MatchedContext.episode_start_time_nanos` 生成 episode 身份；
    // 稳态重复命中时它必须恒为**首个命中桶**起点（与 `emit every` 同值）。
    let plan = with_emit(plan_default(Duration::from_secs(120)), FiringEmit::Every);
    let mut sm = CepStateMachine::new("r".into(), plan, None);
    let mut starts = Vec::new();
    for bucket in 0..3u64 {
        for i in 1..=3 {
            if let StepResult::Matched(ctx) =
                sm.advance_at("e", &ev("10.0.0.1"), bucket_ts(bucket, i))
            {
                starts.push(ctx.episode_start_time_nanos.expect("生命周期开启"));
            }
        }
        let _ = close_bucket(&mut sm, bucket);
    }
    assert!(!starts.is_empty());
    assert!(
        starts.iter().all(|s| *s == bucket_ts(0, 0)),
        "episode 起点必须是首命中桶：{starts:?}"
    );
}

#[test]
fn close_mode_episode_capacity_rejection_counted_once() {
    // 带 close 块的规则 episode 在 close 路径开：容量拒收也要在那里计一次
    // （事件路径不会开、不计数），否则 `alert.episodes_dropped_total` 恒为 0。
    use wf_lang::plan::{ExceedAction, LimitsPlan};

    let limits = LimitsPlan {
        max_memory_bytes: None,
        max_instances: Some(1),
        max_throttle: None,
        on_exceed: ExceedAction::Throttle,
        disk_provider: None,
        max_disk_bytes: None,
    };
    let mut plan = plan_default(Duration::from_secs(120));
    plan.close_steps = vec![step(branch("e", Measure::Count, CmpOp::Ge, 2.0))];
    plan.close_mode = CloseMode::And;
    let mut sm = CepStateMachine::with_limits("r".into(), plan, None, Some(limits));

    // 实体 A 在桶 0 开场（实例与 episode 共用 `max_instances` 上限，所以必须先
    // 收口桶 0 释放实例槽位，才能让 B 的实例入场、从而走到 episode 拒收）。
    feed_sip(&mut sm, "10.0.0.1", 0, 3);
    let outs = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 1, "A 在 close 路径开场");
    assert_eq!(sm.episodes_dropped(), 0);
    assert!(
        outs.iter().all(|o| o.resolved.is_none()),
        "命中窗口不产 resolved"
    );

    // 实体 B 在桶 1 命中：实例可入场（槽位已释放），episode 已到顶 → 拒收计一次。
    feed_sip(&mut sm, "10.0.0.2", 1, 3);
    let outs = close_bucket(&mut sm, 1);
    assert_eq!(sm.episode_count(), 1, "上限 1 → 只保留一个 episode");
    assert_eq!(sm.episodes_dropped(), 1, "close 路径的拒收计一次");
    assert!(
        outs.iter().all(|o| o.resolved.is_none()),
        "被拒收的 episode 不得伪造恢复"
    );
}

#[test]
fn close_mode_rule_opens_episode_at_close() {
    // 回归（review 发现）：带 `and close` 的规则命中由 close 路径产出，事件路径
    // 不开 episode——若不在这里补建，`resolve` + `on close` 会**永远不恢复**
    // （2.9.0 引入的回归）。
    let mut plan = plan_default(Duration::from_secs(120));
    plan.close_steps = vec![step(branch("e", Measure::Count, CmpOp::Ge, 2.0))];
    plan.close_mode = CloseMode::And;
    let mut sm = CepStateMachine::new("r".into(), plan, None);

    // 桶 0：3 条事件 → 事件步成立 + close 步成立（且 close）→ 在 close 路径开 episode。
    feed(&mut sm, 0, 3);
    let outs = close_bucket(&mut sm, 0);
    assert_eq!(
        outs.iter().filter(|o| o.resolved.is_some()).count(),
        0,
        "命中窗口不产 resolved"
    );
    // 命中行由 close 路径产出，必须带上 episode 起点，发射侧才能写
    // `__wfu_episode_id`，与后终 resolved 配对（§16.1）。
    let firing_starts: Vec<i64> = outs.iter().filter_map(|o| o.episode_start).collect();
    assert_eq!(
        firing_starts,
        vec![bucket_ts(0, 0)],
        "close 路径的命中行必须带 episode 起点"
    );
    assert_eq!(sm.episode_count(), 1, "close 路径必须补建 episode");
    assert_eq!(sm.episodes_dropped(), 0, "补建不累加拒收计数");

    // 桶 1/2：回落（1 条，低于 close 阈值）→ 连续满 after(2m) 后恢复。
    feed(&mut sm, 1, 1);
    let outs = close_bucket(&mut sm, 1);
    assert_eq!(outs.iter().filter(|o| o.resolved.is_some()).count(), 0);
    feed(&mut sm, 2, 1);
    let outs = close_bucket(&mut sm, 2);
    let resolved: Vec<_> = outs.iter().filter_map(|o| o.resolved).collect();
    assert_eq!(resolved.len(), 1, "close 形态的规则也要能恢复");
    assert_eq!(resolved[0].starts_at, bucket_ts(0, 0), "起点 = 首命中桶");
    assert_eq!(
        resolved[0].ends_at,
        bucket_ts(1, 0),
        "ends_at = 最后一次命中桶末端"
    );
    assert_eq!(sm.episode_count(), 0);
}

#[test]
fn emit_once_budget_survives_a_throttled_fire() {
    // 首次命中被限速抑制时，`emit once` 的额度不能被消耗——否则这个 episode
    // 永远没有 firing 记录（消费侧看不到告警，只有后终一条 resolved）。
    use wf_lang::plan::{ExceedAction, LimitsPlan, RateSpec};

    let limits = LimitsPlan {
        max_memory_bytes: None,
        max_instances: None,
        max_throttle: Some(RateSpec {
            count: 1,
            per: Duration::from_secs(60),
        }),
        on_exceed: ExceedAction::Throttle,
        disk_provider: None,
        max_disk_bytes: None,
    };
    let plan = with_emit(plan_default(Duration::from_secs(120)), FiringEmit::Once);
    let mut sm = CepStateMachine::with_limits("r".into(), plan, None, Some(limits));

    // 桶 0：A 先命中消耗限速预算，B 同桶命中被抑制（但 episode 已开场）。
    assert_eq!(feed_sip_hits(&mut sm, "10.0.0.1", 0, 3), 1, "A 正常发射");
    assert_eq!(
        feed_sip_hits(&mut sm, "10.0.0.2", 0, 3),
        0,
        "B 被限速抑制（不发射）"
    );
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 2, "两个实体都有 episode");

    // 桶 1（新的限速窗口）：B 再次命中 → `emit once` 额度仍在 → 必须发射。
    let mut b_hits = 0;
    for i in 1..=3 {
        if matches!(
            sm.advance_at("e", &ev("10.0.0.2"), bucket_ts(1, i)),
            StepResult::Matched(_)
        ) {
            b_hits += 1;
        }
    }
    assert_eq!(b_hits, 1, "被抑制过的首条 firing 必须在下一个窗口补发");
}

#[test]
fn wall_resolution_releases_shared_episode_budget() {
    // 墙钟恢复也要释放跳分片 episode 账本（与 close 路径一致），否则长时间
    // 运行后账本只增不减，新 episode 会被永久拒收。
    let shared = crate::cep::SharedLimits::new();
    let plan = with_clock(plan_default(Duration::from_secs(120)), ResolveClock::Wall);
    let mut sm = CepStateMachine::with_limits_shared("r".into(), plan, None, None, shared.clone());

    sm.set_processing_wall(WALL0);
    feed(&mut sm, 0, 3);
    let _ = close_bucket(&mut sm, 0);
    sm.set_processing_wall(WALL0);
    feed(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    assert_eq!(shared.episode_count(), 1, "开场即入账本");

    let resolved = sm.scan_wall_resolved(WALL0 + 120 * NS);
    assert_eq!(resolved.len(), 1);
    assert_eq!(shared.episode_count(), 0, "墙钟恢复必须释放账本槽位");
    assert_eq!(sm.episode_count(), 0);
}

#[test]
fn episode_resolves_after_quiet_windows() {
    // after = 2m（= 2 个桶）
    let mut sm = CepStateMachine::new("r".into(), plan_default(Duration::from_secs(120)), None);

    // 桶 0：3 条事件 → 命中
    feed(&mut sm, 0, 3);
    let outs = close_bucket(&mut sm, 0);
    assert!(outs.is_empty(), "命中桶不产出 close 记录（事件路径已发射）");
    assert_eq!(sm.episode_count(), 1, "命中即建立 episode");

    // 桶 1：1 条事件（不命中）→ 起算恢复计时，未到 after
    feed(&mut sm, 1, 1);
    let outs = close_bucket(&mut sm, 1);
    assert!(outs.is_empty(), "after 未到不发 resolved");
    assert_eq!(sm.episode_count(), 1);

    // 桶 2：1 条事件 → 连续回落满 2 个桶 → resolved
    feed(&mut sm, 2, 1);
    let outs = close_bucket(&mut sm, 2);
    assert_eq!(outs.len(), 1, "满足 after 后输出一条 resolved");
    let res = outs[0].resolved.expect("resolved 事件");
    assert_eq!(res.starts_at, bucket_ts(0, 0), "starts_at = 首命中桶起点");
    assert_eq!(
        res.ends_at,
        bucket_ts(1, 0),
        "ends_at = 最后一次命中桶末端（不是恢复发射时刻）"
    );
    assert_eq!(sm.episode_count(), 0, "resolved 后 episode 关闭");
}

#[test]
fn jitter_within_after_does_not_resolve() {
    let mut sm = CepStateMachine::new("r".into(), plan_default(Duration::from_secs(180)), None);

    feed(&mut sm, 0, 3);
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 1);

    // 桶 1 回落（未到 after）
    feed(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);

    // 桶 2 再次命中 → 清空 false_since，不发 resolved
    feed(&mut sm, 2, 3);
    let outs = close_bucket(&mut sm, 2);
    assert!(outs.iter().all(|o| o.resolved.is_none()));
    assert_eq!(sm.episode_count(), 1, "抖动期间 episode 保持打开");

    // 桶 3、4、5 回落：从桶 2 末端重新计时（after=180s = 3 个桶）
    feed(&mut sm, 3, 1);
    assert!(
        close_bucket(&mut sm, 3)
            .iter()
            .all(|o| o.resolved.is_none())
    );
    feed(&mut sm, 4, 1);
    assert!(
        close_bucket(&mut sm, 4)
            .iter()
            .all(|o| o.resolved.is_none())
    );
    feed(&mut sm, 5, 1);
    let outs = close_bucket(&mut sm, 5);
    assert_eq!(outs.len(), 1, "从最后一次命中起满 after 才恢复");
    assert_eq!(
        outs[0].resolved.expect("resolved").ends_at,
        bucket_ts(3, 0),
        "ends_at = 最后一次命中（桶 2）的末端"
    );
}

#[test]
fn resolved_then_new_episode_starts_fresh() {
    let mut sm = CepStateMachine::new("r".into(), plan_default(Duration::from_secs(120)), None);

    feed(&mut sm, 0, 3);
    let _ = close_bucket(&mut sm, 0);
    feed(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    feed(&mut sm, 2, 1);
    let outs = close_bucket(&mut sm, 2);
    assert_eq!(outs.len(), 1);
    assert_eq!(sm.episode_count(), 0);

    // 桶 3 再次命中 → 新 episode
    feed(&mut sm, 3, 3);
    let outs = close_bucket(&mut sm, 3);
    assert!(outs.is_empty());
    assert_eq!(sm.episode_count(), 1);

    // 桶 4、5 回落 → 第二条 resolved 的 starts_at 是桶 3
    feed(&mut sm, 4, 1);
    let _ = close_bucket(&mut sm, 4);
    feed(&mut sm, 5, 1);
    let outs = close_bucket(&mut sm, 5);
    assert_eq!(outs.len(), 1);
    let res = outs[0].resolved.expect("resolved");
    assert_eq!(res.starts_at, bucket_ts(3, 0), "新 episode 的起点是桶 3");
    assert_eq!(res.ends_at, bucket_ts(4, 0));
}

#[test]
fn hysteresis_dead_band_does_not_start_resolution() {
    // fire: count >= 3；recover: count <= 0。1 条事件的桶落在死区。
    let mut sm = CepStateMachine::new("r".into(), plan(3.0, Duration::from_secs(120), 0.0), None);

    feed(&mut sm, 0, 3);
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 1);

    for bucket in 1..=5u64 {
        feed(&mut sm, bucket, 1);
        let outs = close_bucket(&mut sm, bucket);
        assert!(
            outs.iter().all(|o| o.resolved.is_none()),
            "死区窗口不得产出 resolved"
        );
    }
    assert_eq!(sm.episode_count(), 1, "死区保持 episode 打开");
}

#[test]
fn quiet_rule_never_creates_episode() {
    // 从不命中（每桶 1 条 < 3）：close 快速路径保持原样，不建 episode、不产记录。
    let mut sm = CepStateMachine::new("r".into(), plan_default(Duration::from_secs(120)), None);
    for bucket in 0..3u64 {
        feed(&mut sm, bucket, 1);
        assert!(close_bucket(&mut sm, bucket).is_empty());
    }
    assert_eq!(sm.episode_count(), 0);
}

#[test]
fn throttled_fire_still_counts_as_qualified() {
    use wf_lang::plan::{ExceedAction, LimitsPlan, RateSpec};

    // 每 60s 只允许 1 条告警：keyB 的命中会被限速抑制，但"条件成立"仍要记入
    // episode（否则限速期间会被误判为回落 → 假恢复）。
    let limits = LimitsPlan {
        max_memory_bytes: None,
        max_instances: None,
        max_throttle: Some(RateSpec {
            count: 1,
            per: Duration::from_secs(60),
        }),
        on_exceed: ExceedAction::Throttle,
        disk_provider: None,
        max_disk_bytes: None,
    };
    let mut sm = CepStateMachine::with_limits(
        "r".into(),
        plan_default(Duration::from_secs(120)),
        None,
        Some(limits),
    );

    // keyA 命中（消耗限速预算）
    feed(&mut sm, 0, 3);
    // keyB 同桶命中 → 被限速抑制（不产生告警），但仍算条件成立
    for i in 1..=3 {
        let _ = sm.advance_at("e", &ev("10.0.0.2"), bucket_ts(0, i));
    }
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 2, "被限速抑制的命中也要建立 episode");
}

#[test]
fn episodes_are_per_scope_and_independent() {
    // episode 以 (rule, scope_key) 为粒度：同一规则下不同实体的生命周期互不影响。
    let mut sm = CepStateMachine::new("r".into(), plan_default(Duration::from_secs(120)), None);

    // 两个实体同桶命中 → 两个独立 episode
    for i in 1..=3 {
        let _ = sm.advance_at("e", &ev("10.0.0.1"), bucket_ts(0, i));
        let _ = sm.advance_at("e", &ev("10.0.0.2"), bucket_ts(0, i));
    }
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 2);

    // 只有 .1 回落并满足 after → 只恢复 .1，.2 保持命中
    feed(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    let _ = sm.advance_at("e", &ev("10.0.0.1"), bucket_ts(2, 1));
    // .2 在桶 2 继续命中（3 条）→ episode 保持打开
    for i in 1..=3 {
        let _ = sm.advance_at("e", &ev("10.0.0.2"), bucket_ts(2, i));
    }
    let outs = close_bucket(&mut sm, 2);
    let resolved: Vec<_> = outs.iter().filter(|o| o.resolved.is_some()).collect();
    assert_eq!(resolved.len(), 1, "只有回落实体恢复");
    assert_eq!(
        resolved[0].scope_key,
        vec![Value::Str("10.0.0.1".into())],
        "恢复的必须是 .1"
    );
    assert_eq!(sm.episode_count(), 1, "仍在命中的 .2 保持打开");
}

#[test]
fn max_instances_drops_new_episode_without_fake_resolved() {
    // episodes 表跨桶存续（实例到期移除、episode 不随实例消失），因此 episode
    // 上限可能在实例槽位空闲后发挥作用：新实体命中时不再为它开 episode，只计数，
    // 不得伪造 resolved。
    use wf_lang::plan::{ExceedAction, LimitsPlan};

    let limits = LimitsPlan {
        max_memory_bytes: None,
        max_instances: Some(2),
        max_throttle: None,
        on_exceed: ExceedAction::Throttle,
        disk_provider: None,
        max_disk_bytes: None,
    };
    let mut sm = CepStateMachine::with_limits(
        "r".into(),
        plan_default(Duration::from_secs(120)),
        None,
        Some(limits),
    );

    // 桶 0：两个实体都命中 → 2 个 open episode（实例已到期移除，episode 保留）
    for i in 1..=3 {
        let _ = sm.advance_at("e", &ev("10.0.0.1"), bucket_ts(0, i));
        let _ = sm.advance_at("e", &ev("10.0.0.2"), bucket_ts(0, i));
    }
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 2);
    assert_eq!(sm.episodes_dropped(), 0);

    // 桶 1：第三个实体命中 → episodes 已达上限 → 拒收，只计数。
    for i in 1..=3 {
        let _ = sm.advance_at("e", &ev("10.0.0.3"), bucket_ts(1, i));
    }
    let outs = close_bucket(&mut sm, 1);
    assert!(
        outs.iter().all(|o| o.resolved.is_none()),
        "拒收 episode 不得伪造恢复"
    );
    assert_eq!(sm.episode_count(), 2, "已有 episode 不受影响");
    assert_eq!(sm.episodes_dropped(), 1, "被拒收的 episode 计入计量");

    // 收尾：停机/EOS 不发 resolved（关闭 ≠ 恢复），只丢弃并清理。
    assert_eq!(sm.discard_open_episodes(), 2, "返回被丢弃的 episode 数");
    assert_eq!(sm.episode_count(), 0);
    // 幂等：表已空，再收一次不会出现负数/重复计数。
    assert_eq!(sm.discard_open_episodes(), 0);
}

#[test]
fn discard_open_episodes_emits_nothing_and_releases_shared_budget() {
    // B10（#140）：停机/EOS 收尾不得把“关闭”报成“恢复”——既不产出记录，
    // 又必须释放跳分片 episode 账本（否则下游分片以为槽位仍被占，后续 episode
    // 全被拒）。共享账本是这里唯一容易泄漏的副作用，所以单独覆盖。
    use wf_lang::plan::{ExceedAction, LimitsPlan};

    let limits = LimitsPlan {
        max_memory_bytes: None,
        max_instances: Some(1),
        max_throttle: None,
        on_exceed: ExceedAction::Throttle,
        disk_provider: None,
        max_disk_bytes: None,
    };
    let shared = crate::cep::SharedLimits::new();
    let plan = plan_default(Duration::from_secs(120));
    let mut a = CepStateMachine::with_limits_shared(
        "r".into(),
        plan.clone(),
        None,
        Some(limits.clone()),
        shared.clone(),
    );
    let mut b =
        CepStateMachine::with_limits_shared("r".into(), plan, None, Some(limits), shared.clone());

    // shard a：持续命中 3 个桶 → episode 仍 open（永不回落）。
    for bucket in 0..3u64 {
        feed(&mut a, bucket, 3);
        let outs = close_bucket(&mut a, bucket);
        assert!(
            outs.iter().all(|o| o.resolved.is_none()),
            "持续命中不应产出 resolved"
        );
    }
    assert_eq!(a.episode_count(), 1);
    assert_eq!(shared.episode_count(), 1);

    // shard b 命中 → 跨分片上限已满（模拟真实分片行为）。
    feed_sip(&mut b, "10.0.0.2", 0, 3);
    let _ = close_bucket(&mut b, 0);
    assert_eq!(b.episode_count(), 0);
    assert_eq!(b.episodes_dropped(), 1);

    // a 停机：丢弃不产出，但账本必须回到 0。
    assert_eq!(a.discard_open_episodes(), 1);
    assert_eq!(a.episode_count(), 0);
    assert_eq!(shared.episode_count(), 0, "丢弃必须释放跳分片账本");

    // b 重新命中：帐本已释放 → 可以开 episode（未泄漏）。
    feed_sip(&mut b, "10.0.0.2", 1, 3);
    let _ = close_bucket(&mut b, 1);
    assert_eq!(b.episode_count(), 1, "账本泄漏会永久拒收后续 episode");
    assert_eq!(shared.episode_count(), 1);
}

#[test]
fn episode_budget_is_shared_across_shards() {
    // 分片下 episode 上限必须是**跳分片总量**：实例槽位可能已释放（实例到期），
    // 但 episode 仍存活，所以不能直接用实例计数约束。共享账本 CAS 精确。
    use wf_lang::plan::{ExceedAction, LimitsPlan};

    let limits = LimitsPlan {
        max_memory_bytes: None,
        max_instances: Some(1),
        max_throttle: None,
        on_exceed: ExceedAction::Throttle,
        disk_provider: None,
        max_disk_bytes: None,
    };
    let shared = crate::cep::SharedLimits::new();
    let plan = plan_default(Duration::from_secs(120));
    let mut a = CepStateMachine::with_limits_shared(
        "r".into(),
        plan.clone(),
        None,
        Some(limits.clone()),
        shared.clone(),
    );
    let mut b =
        CepStateMachine::with_limits_shared("r".into(), plan, None, Some(limits), shared.clone());

    // shard a：桶 0 命中 → 开 episode，实例到期释放（实例槽位归零）。
    feed_sip(&mut a, "10.0.0.1", 0, 3);
    let _ = close_bucket(&mut a, 0);
    assert_eq!(a.episode_count(), 1);
    assert_eq!(shared.episode_count(), 1, "共享账本记录跨分片 episode");

    // shard b：实例槽位空闲（a 的实例已移除）可录用，但 episode 已到顶 → 拒收。
    feed_sip(&mut b, "10.0.0.2", 0, 3);
    let _ = close_bucket(&mut b, 0);
    assert_eq!(b.episode_count(), 0, "跨分片 episode 上限已满");
    assert_eq!(b.episodes_dropped(), 1, "拒收计入本分片 delta");
    assert_eq!(shared.episode_count(), 1);

    // shard a 恢复：先收口桶 1（释放实例槽位，否则 max_instances=1 会拒掉桶 2 实例），
    // 再收口桶 2。after=2m，桶 1 末只走了 1m → 不恢复。
    feed_sip(&mut a, "10.0.0.1", 1, 1);
    let no_resolve = close_bucket(&mut a, 1);
    assert!(
        no_resolve.iter().all(|o| o.resolved.is_none()),
        "after 未到不恢复"
    );
    feed_sip(&mut a, "10.0.0.1", 2, 1);
    let outs = close_bucket(&mut a, 2);
    assert_eq!(
        outs.iter().filter(|o| o.resolved.is_some()).count(),
        1,
        "after=2m、连续两个回落桶后恢复"
    );
    assert_eq!(shared.episode_count(), 0, "恢复释放共享槽位");

    // shard b 再命中 → 现在可以开 episode。
    feed_sip(&mut b, "10.0.0.2", 3, 3);
    let _ = close_bucket(&mut b, 3);
    assert_eq!(b.episode_count(), 1);
    assert_eq!(shared.episode_count(), 1);
}

#[test]
fn conv_does_not_swallow_resolved_outputs() {
    // resolved 不满足 close_is_qualified：conv 的 top/dedup 只作用于命中列表，
    // 恢复事件必须原样透传，不能被 top-N 截断。
    let resolved = CloseOutput {
        episode_start: None,
        rule_name: "r".into(),
        scope_key: vec![Value::Str("10.0.0.1".into())],
        close_reason: CloseReason::Timeout,
        event_ok: false,
        close_ok: true,
        close_mode: CloseMode::And,
        event_emitted: false,
        event_step_data: vec![],
        close_step_data: vec![],
        bind_data: vec![],
        watermark_nanos: 0,
        machine_id: "m".into(),
        event_first_time_nanos: 0,
        event_last_time_nanos: 0,
        evidence_first_time_nanos: 0,
        evidence_last_time_nanos: 0,
        window_start_time_nanos: 0,
        window_end_time_nanos: 0,
        first_match_time_nanos: None,
        last_event_nanos: 0,
        row_fields: None,
        row_field_names: None,
        resolved: Some(EpisodeResolution {
            starts_at: 0,
            ends_at: NS,
        }),
        severity: None,
    };

    let conv = ConvPlan {
        chains: vec![ConvChainPlan {
            ops: vec![ConvOpPlan::Top(0)],
        }],
    };
    let out = apply_conv_filtered(vec![resolved], Some(&conv), &[]);
    assert_eq!(out.len(), 1, "top(0) 也不得丢弃 resolved");
    assert!(out[0].resolved.is_some());
}

// ---------------------------------------------------------------------------
// B6/B7：区间/多谓词（`&&`）—— 触发与恢复
// ---------------------------------------------------------------------------

/// 区间步分支：`e.cpu | <measure> <cmp> <threshold>`。
fn cpu_branch(cmp: CmpOp, threshold: f64) -> BranchPlan {
    BranchPlan {
        label: None,
        source: "e".into(),
        field: Some(FieldSelector::Dot("cpu".into())),
        guard: None,
        agg: AggPlan {
            transforms: vec![],
            measure: Measure::Avg,
            cmp,
            threshold: Expr::Number(threshold),
        },
    }
}

fn feed_cpu_hits(sm: &mut CepStateMachine, sip: &str, bucket: u64, values: &[f64]) -> usize {
    let mut hits = 0;
    for (i, v) in values.iter().enumerate() {
        if matches!(
            sm.advance_at("e", &ev_cpu(sip, *v), bucket_ts(bucket, i as i64 + 1)),
            StepResult::Matched(_)
        ) {
            hits += 1;
        }
    }
    hits
}

fn interval_plan(after: Duration) -> MatchPlan {
    // on event { e.cpu | avg >= 80 && e.cpu | avg < 90; }
    // resolve after <after> { e.cpu | avg < 80 || e.cpu | avg >= 90; }
    let mut plan = plan_default(after);
    plan.event_steps = vec![StepPlan {
        combine: StepCombine::And,
        branches: vec![cpu_branch(CmpOp::Ge, 80.0), cpu_branch(CmpOp::Lt, 90.0)],
    }];
    plan.resolve = Some(ResolvePlan {
        after,
        hysteresis_percent: None,
        steps: vec![StepPlan {
            combine: StepCombine::Or,
            branches: vec![cpu_branch(CmpOp::Lt, 80.0), cpu_branch(CmpOp::Ge, 90.0)],
        }],
        emit: FiringEmit::Once,
        clock: Default::default(),
        severities: Vec::new(),
    });
    plan
}

#[test]
fn interval_and_step_is_single_stage_not_a_sequence() {
    // 单个 `&&` 步：两个谓词在**同一事件**上同时成立即命中（不是先满足 >=80
    // 再等下一个事件满足 <90 的两阶段时序）。
    let mut sm = CepStateMachine::new("r".into(), interval_plan(Duration::from_secs(120)), None);
    // 单条 cpu=85 即命中（若按 `;` 拆成两阶段则需第二个事件）。
    assert_eq!(feed_cpu_hits(&mut sm, "10.0.0.1", 0, &[85.0]), 1);
}

#[test]
fn interval_and_step_rejects_out_of_range_samples() {
    // cpu=95 超出上界（<90 不成立）→ 不命中；cpu=75 低于下界 → 不命中。
    let mut sm = CepStateMachine::new("r".into(), interval_plan(Duration::from_secs(120)), None);
    assert_eq!(
        feed_cpu_hits(&mut sm, "10.0.0.1", 0, &[95.0]),
        0,
        "超上界不命中"
    );

    let mut sm2 = CepStateMachine::new("r".into(), interval_plan(Duration::from_secs(120)), None);
    assert_eq!(
        feed_cpu_hits(&mut sm2, "10.0.0.1", 0, &[75.0]),
        0,
        "低于下界不命中"
    );
}

#[test]
fn interval_recovers_when_either_bound_is_violated() {
    // 恢复条件 = 触发条件的补（`&&` → `||`）：一旦任意一边越界（>=90 或 <80）
    // 即视为回落，迟滞后输出 resolved。
    let mut sm = CepStateMachine::new("r".into(), interval_plan(Duration::from_secs(120)), None);

    // 桶 0：cpu=85（区间内）→ 命中，建立 episode。
    assert_eq!(feed_cpu_hits(&mut sm, "10.0.0.1", 0, &[85.0]), 1);
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 1);

    // 桶 1：cpu=95（越过上界）→ 不再命中，起算恢复计时（after 未到）。
    assert_eq!(feed_cpu_hits(&mut sm, "10.0.0.1", 1, &[95.0]), 0);
    let outs = close_bucket(&mut sm, 1);
    assert!(outs.iter().all(|o| o.resolved.is_none()));

    // 桶 2：cpu=95 → 连续越界满 2 个桶 → resolved。
    assert_eq!(feed_cpu_hits(&mut sm, "10.0.0.1", 2, &[95.0]), 0);
    let outs = close_bucket(&mut sm, 2);
    let resolved: Vec<_> = outs.iter().filter_map(|o| o.resolved).collect();
    assert_eq!(resolved.len(), 1, "区间告警必须能恢复");
    assert_eq!(resolved[0].starts_at, bucket_ts(0, 0));
    assert_eq!(resolved[0].ends_at, bucket_ts(1, 0));
    assert_eq!(sm.episode_count(), 0);
}

#[test]
fn interval_and_step_needs_accumulated_avg_inside_band() {
    // 均值跨事件累积：[75] 低于下界不命中；再注入 95 → 均值 (75+95)/2 = 85 落入
    // 区间 [80,90) → 同一步的两个谓词同时成立，命中一次。
    let mut sm = CepStateMachine::new("r".into(), interval_plan(Duration::from_secs(120)), None);
    assert_eq!(
        feed_cpu_hits(&mut sm, "10.0.0.1", 0, &[75.0, 95.0]),
        1,
        "均值 85 落入区间即命中"
    );
}

/// 带 `distinct` 的计数分支（对 cpu 去重后计数）。
fn cpu_count_distinct_branch(cmp: CmpOp, threshold: f64) -> BranchPlan {
    BranchPlan {
        label: None,
        source: "e".into(),
        field: Some(FieldSelector::Dot("cpu".into())),
        guard: None,
        agg: AggPlan {
            transforms: vec![Transform::Distinct],
            measure: Measure::Count,
            cmp,
            threshold: Expr::Number(threshold),
        },
    }
}

#[test]
fn interval_and_step_tolerates_distinct_duplicate() {
    // 两个分支都带 `distinct`：重复样本被去重过滤时，不能把整个 AND 步误判失败。
    // 85,85,95 → 去重计数 1,1,2；第 3 个事件使 >=2 与 <=10 同时成立 → 只命中一次。
    let mut plan = plan_default(Duration::from_secs(120));
    plan.event_steps = vec![StepPlan {
        combine: StepCombine::And,
        branches: vec![
            cpu_count_distinct_branch(CmpOp::Ge, 2.0),
            cpu_count_distinct_branch(CmpOp::Le, 10.0),
        ],
    }];
    plan.resolve = None;
    let mut sm = CepStateMachine::new("r".into(), plan, None);
    assert_eq!(
        feed_cpu_hits(&mut sm, "10.0.0.1", 0, &[85.0, 85.0, 95.0]),
        1,
        "去重过滤的分支不应让 AND 步失败"
    );
}

#[test]
fn interval_and_step_with_different_sources_accumulates_each() {
    // 不同 source 的 AND：a 分支累积 a 事件、b 分支累积 b 事件；两边都满足才命中。
    // （验证非喂入分支用**已有累积状态**判定，而不是本事件未喂就算失败。）
    use wf_lang::ast::FieldSelector;
    let a = BranchPlan {
        label: None,
        source: "a".into(),
        field: Some(FieldSelector::Dot("cpu".into())),
        guard: None,
        agg: AggPlan {
            transforms: vec![],
            measure: Measure::Count,
            cmp: CmpOp::Ge,
            threshold: Expr::Number(2.0),
        },
    };
    let b = BranchPlan {
        label: None,
        source: "b".into(),
        field: Some(FieldSelector::Dot("cpu".into())),
        guard: None,
        agg: AggPlan {
            transforms: vec![],
            measure: Measure::Count,
            cmp: CmpOp::Ge,
            threshold: Expr::Number(1.0),
        },
    };
    let mut plan = plan_default(Duration::from_secs(120));
    plan.event_steps = vec![StepPlan {
        combine: StepCombine::And,
        branches: vec![a, b],
    }];
    plan.resolve = None;
    let mut sm = CepStateMachine::new("r".into(), plan, None);

    // 先喂两条 a 事件（b 尚未满足）→ 不命中。
    assert_eq!(
        sm.advance_at("a", &ev_cpu("10.0.0.1", 85.0), bucket_ts(0, 1)),
        StepResult::Accumulate,
        "a 只到 1 条，不命中"
    );
    assert_eq!(
        sm.advance_at("a", &ev_cpu("10.0.0.1", 85.0), bucket_ts(0, 2)),
        StepResult::Accumulate,
        "a 满足但 b 未满足 → 不命中"
    );
    // 再喂一条 b 事件 → 两边都满足 → 命中（a 分支用已有累积状态判定）。
    assert!(
        matches!(
            sm.advance_at("b", &ev_cpu("10.0.0.1", 85.0), bucket_ts(0, 3)),
            StepResult::Matched(_)
        ),
        "b 达到阈值后 AND 步命中"
    );
}

#[test]
fn resolve_and_step_requires_all_predicates_to_hold() {
    // 恢复条件本身写成 AND（`avg >= 90 && avg < 200`）：两个谓词同时成立才恢复。
    // 覆盖 `evaluate_close_step` 的 And 正向路径。
    let mut plan = interval_plan(Duration::from_secs(120));
    plan.resolve = Some(ResolvePlan {
        after: Duration::from_secs(120),
        hysteresis_percent: None,
        steps: vec![StepPlan {
            combine: StepCombine::And,
            branches: vec![cpu_branch(CmpOp::Ge, 90.0), cpu_branch(CmpOp::Lt, 200.0)],
        }],
        emit: FiringEmit::Once,
        clock: Default::default(),
        severities: Vec::new(),
    });
    let mut sm = CepStateMachine::new("r".into(), plan, None);

    // 桶 0：cpu=85（区间内）→ 命中。
    assert_eq!(feed_cpu_hits(&mut sm, "10.0.0.1", 0, &[85.0]), 1);
    let _ = close_bucket(&mut sm, 0);

    // 桶 1：cpu=95，恢复两谓词均成立（>=90 且 <200），after 未满。
    assert_eq!(feed_cpu_hits(&mut sm, "10.0.0.1", 1, &[95.0]), 0);
    let outs = close_bucket(&mut sm, 1);
    assert!(outs.iter().all(|o| o.resolved.is_none()));

    // 桶 2：cpu=95 → 满 after → resolved。
    assert_eq!(feed_cpu_hits(&mut sm, "10.0.0.1", 2, &[95.0]), 0);
    let resolved: Vec<_> = close_bucket(&mut sm, 2)
        .into_iter()
        .filter_map(|o| o.resolved)
        .collect();
    assert_eq!(resolved.len(), 1, "AND 恢复条件两谓词同时成立才恢复");
}

// ---------------------------------------------------------------------------
// 值分档（severity）：升级不换身份，档位只升不降，resolved 带最高档
// ---------------------------------------------------------------------------

fn severity_plan(after: Duration) -> MatchPlan {
    let mut fire = cpu_branch(CmpOp::Ge, 80.0);
    fire.label = Some("cpu".into());
    let mut p = plan(3.0, after, 1.0);
    p.event_steps = vec![step(fire)];
    p.resolve = Some(ResolvePlan {
        after,
        hysteresis_percent: None,
        steps: vec![step(cpu_branch(CmpOp::Lt, 80.0))],
        emit: FiringEmit::Once,
        clock: Default::default(),
        severities: vec![
            wf_lang::plan::SeverityPlan {
                name: "warning".into(),
                level: 1,
                label: "cpu".into(),
                step_index: 0,
                branch_index: 0,
                measure: Measure::Avg,
                cmp: CmpOp::Ge,
                threshold: 80.0,
            },
            wf_lang::plan::SeverityPlan {
                name: "critical".into(),
                level: 2,
                label: "cpu".into(),
                step_index: 0,
                branch_index: 0,
                measure: Measure::Avg,
                cmp: CmpOp::Ge,
                threshold: 90.0,
            },
        ],
    });
    p
}

/// 在第 `bucket` 个桶注入一条事件，返回首次命中。
fn first_matched(
    sm: &mut CepStateMachine,
    sip: &str,
    bucket: u64,
    cpu: f64,
) -> Option<crate::cep::MatchedContext> {
    for i in 1..=4 {
        if let StepResult::Matched(ctx) =
            sm.advance_at("e", &ev_cpu(sip, cpu), bucket_ts(bucket, i))
        {
            return Some(ctx);
        }
    }
    None
}

#[test]
fn severity_escalates_on_same_episode_and_never_downgrades() {
    let mut sm = CepStateMachine::new("r".into(), severity_plan(Duration::from_secs(120)), None);

    // 桶 0：avg=85 → warning（首条 firing）。
    let first = first_matched(&mut sm, "10.0.0.1", 0, 85.0).expect("should fire");
    let ep = first.episode_start_time_nanos.expect("lifecycle");
    assert_eq!(
        first.severity.as_ref().map(|s| s.name.as_str()),
        Some("warning")
    );
    assert!(first.prev_severity.is_none());
    let _ = close_bucket(&mut sm, 0);

    // 桶 1：avg=95 → critical 升级（emit once 下仍要发一条升级事件）。
    let second = first_matched(&mut sm, "10.0.0.1", 1, 95.0).expect("escalation must emit");
    assert_eq!(
        second.severity.as_ref().map(|s| s.name.as_str()),
        Some("critical")
    );
    assert_eq!(
        second.prev_severity.as_ref().map(|s| s.name.as_str()),
        Some("warning"),
        "升级事件必须带旧档"
    );
    assert_eq!(second.episode_start_time_nanos, Some(ep), "升级不换身份");
    let _ = close_bucket(&mut sm, 1);

    // 桶 2：avg=85 → 降回 warning，但档位只升不降：不再发射（emit once）、也不降档。
    assert!(
        first_matched(&mut sm, "10.0.0.1", 2, 85.0).is_none(),
        "降档不应产生新记录"
    );
    let _ = close_bucket(&mut sm, 2);
}

#[test]
fn resolved_record_carries_highest_severity() {
    let mut sm = CepStateMachine::new("r".into(), severity_plan(Duration::from_secs(120)), None);

    let _ = first_matched(&mut sm, "10.0.0.1", 0, 85.0).expect("fire warning");
    let _ = close_bucket(&mut sm, 0);
    let _ = first_matched(&mut sm, "10.0.0.1", 1, 95.0).expect("escalate critical");

    let mut resolved = None;
    for bucket in 1..8 {
        for out in close_bucket(&mut sm, bucket) {
            if out.resolved.is_some() {
                resolved = Some(out);
            }
        }
        if resolved.is_some() {
            break;
        }
        // 持续回落：后续桶 avg 70 < 80。
        let _ = first_matched(&mut sm, "10.0.0.1", bucket + 1, 70.0);
    }

    let out = resolved.expect("should resolve after sustained recovery");
    assert_eq!(
        out.severity.as_ref().map(|s| s.name.as_str()),
        Some("critical"),
        "resolved 带 episode 达到过的最高档"
    );
}

#[test]
fn severity_emit_every_reports_latched_level() {
    // `emit every` 的逐窗心跳也报 episode 的最高档，避免消费侧看到伪降级。
    let mut p = severity_plan(Duration::from_secs(120));
    p.resolve.as_mut().unwrap().emit = FiringEmit::Every;
    let mut sm = CepStateMachine::new("r".into(), p, None);

    let a = first_matched(&mut sm, "10.0.0.1", 0, 85.0).expect("warning fire");
    assert_eq!(
        a.severity.as_ref().map(|s| s.name.as_str()),
        Some("warning")
    );
    let _ = close_bucket(&mut sm, 0);

    let b = first_matched(&mut sm, "10.0.0.1", 1, 95.0).expect("critical fire");
    assert_eq!(
        b.severity.as_ref().map(|s| s.name.as_str()),
        Some("critical")
    );
    assert_eq!(
        b.prev_severity.as_ref().map(|s| s.name.as_str()),
        Some("warning")
    );
    let _ = close_bucket(&mut sm, 1);

    // 值回落到 warning 区间：心跳仍报 critical（latch），不产生“降级”记录。
    let c = first_matched(&mut sm, "10.0.0.1", 2, 85.0).expect("heartbeat");
    assert_eq!(
        c.severity.as_ref().map(|s| s.name.as_str()),
        Some("critical")
    );
    assert!(c.prev_severity.is_none());
}

// ---------------------------------------------------------------------------
// 值分档 review 补充：无数据分支 / 声明顺序无关 / 无档位 fire 后首次进入档位
// ---------------------------------------------------------------------------

fn tier(name: &str, level: u8, cmp: CmpOp, threshold: f64) -> wf_lang::plan::SeverityPlan {
    wf_lang::plan::SeverityPlan {
        name: name.into(),
        level,
        label: "cpu".into(),
        step_index: 0,
        branch_index: 0,
        measure: Measure::Avg,
        cmp,
        threshold,
    }
}

#[test]
fn severity_ignores_labels_without_data() {
    // 标签分支从未被喂入：Min 的哨兵是 +INF、Max 是 -INF，不能产出假档位。
    let states = vec![crate::cep::StepState::new(1)];
    let min_tier = wf_lang::plan::SeverityPlan {
        measure: Measure::Min,
        cmp: CmpOp::Ge,
        threshold: 0.0,
        ..tier("critical", 2, CmpOp::Ge, 0.0)
    };
    assert!(
        crate::cep::severity_from_states(std::slice::from_ref(&min_tier), &states).is_none(),
        "Min 无数据（+INF）不能命中 >= 0"
    );
    let max_tier = wf_lang::plan::SeverityPlan {
        measure: Measure::Max,
        cmp: CmpOp::Le,
        threshold: 0.0,
        ..tier("critical", 2, CmpOp::Le, 0.0)
    };
    assert!(
        crate::cep::severity_from_states(&[max_tier], &states).is_none(),
        "Max 无数据（-INF）不能命中 <= 0"
    );
    // 有档位但没有任何一步 / 分支索引越界 → 不 panic、不产档。
    assert!(crate::cep::severity_from_states(&[tier("info", 0, CmpOp::Ge, 0.0)], &[]).is_none());
}

#[test]
fn severity_picks_highest_global_level_not_declaration_order() {
    // 故意把 critical 写在前面：级别由词表决定，取最高满足项（critical）。
    let mut p = severity_plan(Duration::from_secs(120));
    p.resolve.as_mut().unwrap().severities = vec![
        tier("critical", 2, CmpOp::Ge, 90.0),
        tier("warning", 1, CmpOp::Ge, 80.0),
    ];
    let mut sm = CepStateMachine::new("r".into(), p, None);
    let hit = first_matched(&mut sm, "10.0.0.1", 0, 92.0).expect("fire");
    assert_eq!(
        hit.severity.as_ref().map(|s| (s.name.as_str(), s.level)),
        Some(("critical", 2)),
        "声明顺序不影响级别选择"
    );
}

#[test]
fn severity_escalates_when_fire_had_no_tier() {
    // 触发线 80，档位从 90 起：fire 时 85 没有任何档位（severity=None）。
    // 之后 92 首次进入 warning，即使 emit once 也必须发一条升级（旧档缺失）。
    let mut p = severity_plan(Duration::from_secs(120));
    p.resolve.as_mut().unwrap().severities = vec![
        tier("warning", 1, CmpOp::Ge, 90.0),
        tier("critical", 2, CmpOp::Ge, 95.0),
    ];
    let mut sm = CepStateMachine::new("r".into(), p, None);

    let first = first_matched(&mut sm, "10.0.0.1", 0, 85.0).expect("fire");
    assert!(first.severity.is_none(), "85 未进入任何档位");
    assert!(!first.escalated);
    let _ = close_bucket(&mut sm, 0);

    let second = first_matched(&mut sm, "10.0.0.1", 1, 92.0).expect("escalation must emit");
    assert_eq!(
        second.severity.as_ref().map(|s| (s.name.as_str(), s.level)),
        Some(("warning", 1))
    );
    assert!(second.prev_severity.is_none(), "fire 行本来没有档位");
    assert!(second.escalated, "首次进入档位算一次升级");

    let _ = close_bucket(&mut sm, 1);
    let third = first_matched(&mut sm, "10.0.0.1", 2, 96.0).expect("critical escalation");
    assert_eq!(
        third.severity.as_ref().map(|s| s.name.as_str()),
        Some("critical")
    );
    assert_eq!(
        third.prev_severity.as_ref().map(|s| s.name.as_str()),
        Some("warning")
    );
    assert!(third.escalated);
}
