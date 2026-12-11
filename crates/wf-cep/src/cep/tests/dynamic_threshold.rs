//! 动态阈值槽位（warp-fusion#142，`docs/design/dynamic-thresholds.md`）的
//! 判定侧语义：`check_threshold` 只读槽位，值变化立即影响触发。
//!
//! 槽位表是**进程级**的，因此每个用例使用各自独有的 `external(service, key)`，
//! 避免并行测试互相覆盖。

use std::time::Duration;

use wf_lang::ast::{BinOp, CmpOp, Expr, FieldRef, Measure, StepCombine};
use wf_lang::plan::{AggPlan, BranchPlan, MatchPlan, StepPlan, WindowSpec};

use super::{CepStateMachine, Event, StepResult, Value};

const NS: i64 = 1_000_000_000;

fn str_val(s: &str) -> Value {
    Value::Str(s.to_string().into())
}

fn num(n: f64) -> Value {
    Value::Float(n)
}

fn event(fields: Vec<(&str, Value)>) -> Event {
    Event {
        fields: fields.into_iter().map(|(k, v)| (k.into(), v)).collect(),
    }
}

/// `to_int(external(service, key))` —— 与 checker 内联后计划里的形状一致。
fn dynamic_threshold(service: &str, key: &str) -> Expr {
    Expr::FuncCall {
        qualifier: None,
        name: "to_int".into(),
        args: vec![Expr::FuncCall {
            qualifier: None,
            name: "external".into(),
            args: vec![Expr::StringLit(service.into()), Expr::StringLit(key.into())],
        }],
    }
}

fn sum_plan(threshold: Expr) -> MatchPlan {
    MatchPlan {
        keys: vec![FieldRef::Simple("sip".into())],
        window_spec: WindowSpec::Fixed(Duration::from_secs(60)),
        event_steps: vec![StepPlan {
            branches: vec![BranchPlan {
                label: None,
                source: "e".into(),
                field: Some(wf_lang::ast::FieldSelector::Dot("v".into())),
                guard: None,
                agg: AggPlan {
                    transforms: vec![],
                    measure: Measure::Sum,
                    cmp: CmpOp::Ge,
                    threshold,
                },
            }],
            combine: StepCombine::Or,
        }],
        ..Default::default()
    }
}

fn feed_sum(sm: &mut CepStateMachine, sip: &str, value: f64, at_ns: i64) -> StepResult {
    let e = event(vec![("sip", str_val(sip)), ("v", num(value))]);
    sm.advance_at("e", &e, at_ns)
}

#[test]
fn registered_slot_value_drives_the_trigger() {
    let expr = dynamic_threshold("svc_cep_dyn", "trigger");
    crate::thresholds::register(&expr, 5.0);

    let mut sm = CepStateMachine::new("r_dyn".to_string(), sum_plan(expr.clone()), None);
    assert!(matches!(
        feed_sum(&mut sm, "10.0.0.1", 2.0, NS),
        StepResult::Accumulate
    ));
    assert!(matches!(
        feed_sum(&mut sm, "10.0.0.1", 2.0, 2 * NS),
        StepResult::Accumulate
    ));
    // sum = 6 >= 阈值 5
    assert!(matches!(
        feed_sum(&mut sm, "10.0.0.1", 2.0, 3 * NS),
        StepResult::Matched(_)
    ));
}

#[test]
fn updating_the_slot_changes_the_trigger_without_rebuilding_the_plan() {
    let expr = dynamic_threshold("svc_cep_dyn", "update");
    crate::thresholds::register(&expr, 5.0);
    let plan = sum_plan(expr.clone());

    // 阈值 5：sum=6 命中。
    let mut sm = CepStateMachine::new("r_dyn_a".to_string(), plan.clone(), None);
    let _ = feed_sum(&mut sm, "10.0.0.1", 2.0, NS);
    let _ = feed_sum(&mut sm, "10.0.0.1", 2.0, 2 * NS);
    assert!(matches!(
        feed_sum(&mut sm, "10.0.0.1", 2.0, 3 * NS),
        StepResult::Matched(_)
    ));

    // 同一份计划，槽位改成 10：同一个累加（6）不再命中。
    assert!(crate::thresholds::store(&expr, 10.0));
    let mut sm = CepStateMachine::new("r_dyn_b".to_string(), plan, None);
    let _ = feed_sum(&mut sm, "10.0.0.2", 2.0, NS);
    let _ = feed_sum(&mut sm, "10.0.0.2", 2.0, 2 * NS);
    assert!(matches!(
        feed_sum(&mut sm, "10.0.0.2", 2.0, 3 * NS),
        StepResult::Accumulate
    ));
}

#[test]
fn unregistered_dynamic_threshold_keeps_legacy_never_fires_behavior() {
    // 没有 bootstrap / 没有登记 → 沿用引入动态阈值前的语义：恒不满足。
    // hand-built plan 与未装配的进程不会因为“读到未定义值”而误报。
    let expr = dynamic_threshold("svc_cep_dyn", "never-registered");
    let mut sm = CepStateMachine::new("r_dyn_unset".to_string(), sum_plan(expr), None);
    for i in 0..10 {
        let result = feed_sum(&mut sm, "10.0.0.9", 100.0, (i + 1) * NS);
        assert!(matches!(result, StepResult::Accumulate));
    }
}

#[test]
fn constant_threshold_never_resolves_a_slot() {
    // 回归：常量阈值不走槽位分支，行为与引入前一致。
    let agg = AggPlan {
        transforms: vec![],
        measure: Measure::Sum,
        cmp: CmpOp::Ge,
        threshold: Expr::Number(5.0),
    };
    let bs = super::super::state::BranchState::for_agg(&agg);
    assert!(bs.threshold_slot.is_none());

    let mut sm = CepStateMachine::new("r_const".to_string(), sum_plan(Expr::Number(5.0)), None);
    assert!(matches!(
        feed_sum(&mut sm, "10.0.0.2", 6.0, NS),
        StepResult::Matched(_)
    ));
}

#[test]
fn branch_state_shares_the_registered_slot() {
    let expr = dynamic_threshold("svc_cep_dyn", "share");
    let slot = crate::thresholds::register(&expr, 7.0);
    let agg = AggPlan {
        transforms: vec![],
        measure: Measure::Sum,
        cmp: CmpOp::Ge,
        threshold: expr,
    };
    let bs = super::super::state::BranchState::for_agg(&agg);
    let resolved = bs
        .threshold_slot
        .expect("dynamic threshold resolves a slot");
    assert!(std::sync::Arc::ptr_eq(&resolved, &slot));
    assert_eq!(crate::thresholds::load(&resolved), 7.0);
}

#[test]
fn slot_bit_roundtrip_is_exact() {
    // f64 走 bits：0.1 这类非二进制精确值不能有精度损失。
    let expr = dynamic_threshold("svc_cep_dyn", "bits");
    let slot = crate::thresholds::register(&expr, 0.1);
    assert_eq!(crate::thresholds::load(&slot).to_bits(), 0.1_f64.to_bits());
}

#[test]
fn non_dynamic_non_foldable_threshold_can_still_use_a_slot() {
    // hand-built plan（测试 / bench）可以用任意不可折叠表达式登记槽位：
    // `for_agg` 的判据是“不可折叠”，不依赖 checker 的 dynamic 分类。
    let expr = Expr::Field(wf_lang::ast::FieldRef::Simple("th".into()));
    let slot = crate::thresholds::register(&expr, 3.0);
    let agg = AggPlan {
        transforms: vec![],
        measure: Measure::Sum,
        cmp: CmpOp::Ge,
        threshold: expr,
    };
    let bs = super::super::state::BranchState::for_agg(&agg);
    let resolved = bs.threshold_slot.expect("non-foldable threshold resolves");
    assert!(std::sync::Arc::ptr_eq(&resolved, &slot));
}

#[test]
fn dynamic_threshold_works_for_min_and_max_measures() {
    // min/max 走同一条数值比较路径（非数值字段才退回值比较）。
    for measure in [Measure::Min, Measure::Max] {
        let key = format!("range-{measure:?}");
        let expr = dynamic_threshold("svc_cep_dyn", &key);
        crate::thresholds::register(&expr, 4.0);
        let plan = MatchPlan {
            keys: vec![FieldRef::Simple("sip".into())],
            window_spec: WindowSpec::Fixed(Duration::from_secs(60)),
            event_steps: vec![StepPlan {
                branches: vec![BranchPlan {
                    label: None,
                    source: "e".into(),
                    field: Some(wf_lang::ast::FieldSelector::Dot("v".into())),
                    guard: None,
                    agg: AggPlan {
                        transforms: vec![],
                        measure,
                        cmp: CmpOp::Ge,
                        threshold: expr,
                    },
                }],
                combine: StepCombine::Or,
            }],
            ..Default::default()
        };
        let mut sm = CepStateMachine::new(format!("r_dyn_{measure:?}"), plan, None);
        let mut fired = false;
        for i in 0..3 {
            if matches!(
                feed_sum(&mut sm, "10.0.0.10", 5.0, (i + 1) * NS),
                StepResult::Matched(_)
            ) {
                fired = true;
            }
        }
        assert!(fired, "{measure:?}: 5 >= slot 4 应触发");
    }
}

// ---------------------------------------------------------------------------
// 动态阈值 + resolve 的完整链路（warp-fusion#144 点 3）
//
// 编译期把 `hysteresis` 展开成 `thr * 0.9` 之后，触发线与恢复线是**两个槽位**；
// 这里验证 CepStateMachine 真的按这两个槽位做「命中 → 回落 → 恢复」。
// ---------------------------------------------------------------------------

const BUCKET: u64 = 60;

fn resolve_plan(fire: Expr, recover: Expr) -> MatchPlan {
    let branch = |cmp: CmpOp, threshold: Expr| BranchPlan {
        label: None,
        source: "e".into(),
        field: None,
        guard: None,
        agg: AggPlan {
            transforms: vec![],
            measure: Measure::Count,
            cmp,
            threshold,
        },
    };
    MatchPlan {
        keys: vec![FieldRef::Simple("sip".into())],
        window_spec: WindowSpec::Fixed(Duration::from_secs(BUCKET)),
        event_steps: vec![StepPlan {
            branches: vec![branch(CmpOp::Ge, fire)],
            combine: StepCombine::Or,
        }],
        resolve: Some(wf_lang::plan::ResolvePlan {
            // 两个回落桶（60s 桶 × 2 = after）后才恢复，与既有 resolve 用例同形。
            after: Duration::from_secs(2 * BUCKET),
            hysteresis_percent: Some(10.0),
            steps: vec![StepPlan {
                branches: vec![branch(CmpOp::Le, recover)],
                combine: StepCombine::Or,
            }],
            emit: wf_lang::ast::FiringEmit::Once,
            clock: wf_lang::ast::ResolveClock::Event,
            severities: Vec::new(),
        }),
        ..Default::default()
    }
}

fn bucket_ts(bucket: u64, offset_ns: i64) -> i64 {
    (bucket * BUCKET) as i64 * NS + offset_ns
}

fn feed_count(sm: &mut CepStateMachine, bucket: u64, n: usize) -> usize {
    let mut hits = 0;
    for i in 1..=n {
        let e = event(vec![("sip", str_val("10.0.0.9"))]);
        if matches!(
            sm.advance_at("e", &e, bucket_ts(bucket, i as i64)),
            StepResult::Matched(_)
        ) {
            hits += 1;
        }
    }
    hits
}

fn close_bucket(sm: &mut CepStateMachine, bucket: u64) -> Vec<super::CloseOutput> {
    sm.scan_expired_at_skip_non_alerting(bucket_ts(bucket + 1, 1))
}

#[test]
fn dynamic_threshold_slots_drive_firing_and_recovery() {
    let fire = dynamic_threshold("svc_cep_resolve", "fire");
    let base = dynamic_threshold("svc_cep_resolve", "fire");
    let recover = Expr::BinOp {
        op: BinOp::Mul,
        left: Box::new(base),
        right: Box::new(Expr::Number(0.9)),
    };
    let fire_slot = crate::thresholds::register(&fire, 10.0);
    let recover_slot = crate::thresholds::register(&recover, 9.0);

    let mut sm = CepStateMachine::new("r_dyn_resolve".into(), resolve_plan(fire, recover), None);

    // 桶 0：10 次命中（count >= 10）→ firing
    assert_eq!(feed_count(&mut sm, 0, 10), 1, "首次命中应发一条");
    let _ = close_bucket(&mut sm, 0);
    assert_eq!(sm.episode_count(), 1);

    // 桶 1：1 次（count <= 9，恢复线）→ 回落起算
    assert_eq!(feed_count(&mut sm, 1, 1), 0, "回落桶不应再 fire");
    let _ = close_bucket(&mut sm, 1);
    assert_eq!(sm.episode_count(), 1, "after 未到点，不恢复");

    // 桶 2：仍无命中 → 满 after 后恢复（事件时钟需要窗口收口，故仍要一条事件）
    assert_eq!(feed_count(&mut sm, 2, 1), 0, "回落桶仍不 fire");
    let outs = close_bucket(&mut sm, 2);
    assert_eq!(
        outs.iter().filter(|o| o.resolved.is_some()).count(),
        1,
        "恢复线槽位生效后应变出 resolved"
    );
    assert_eq!(sm.episode_count(), 0);

    // 槽位仍是活句柄（P1 刷新任务就是这样改值的）。
    assert_eq!(crate::thresholds::load(&fire_slot), 10.0);
    assert_eq!(crate::thresholds::load(&recover_slot), 9.0);
}

#[test]
fn recovery_slot_value_controls_whether_it_resolves() {
    // 把恢复线槽位改成 0（count <= 0 永远不成立）→ 同样输入**不会**恢复。
    // 这条用例证明恢复判定确实读槽位，而不是读编译期常量。
    let fire = dynamic_threshold("svc_cep_resolve", "fire2");
    let recover = Expr::BinOp {
        op: BinOp::Mul,
        left: Box::new(dynamic_threshold("svc_cep_resolve", "fire2")),
        right: Box::new(Expr::Number(0.9)),
    };
    crate::thresholds::register(&fire, 10.0);
    let recover_slot = crate::thresholds::register(&recover, 0.0);

    let mut sm = CepStateMachine::new(
        "r_dyn_resolve_none".into(),
        resolve_plan(fire, recover),
        None,
    );
    assert_eq!(feed_count(&mut sm, 0, 10), 1);
    let _ = close_bucket(&mut sm, 0);
    let _ = feed_count(&mut sm, 1, 1);
    let _ = close_bucket(&mut sm, 1);
    let _ = feed_count(&mut sm, 2, 1);
    let outs = close_bucket(&mut sm, 2);
    assert_eq!(
        outs.iter().filter(|o| o.resolved.is_some()).count(),
        0,
        "恢复线为 0 时 count <= 0 不成立，不应恢复"
    );
    assert_eq!(sm.episode_count(), 1, "episode 仍活动");
    assert_eq!(crate::thresholds::load(&recover_slot), 0.0);
}

#[test]
fn close_step_dynamic_threshold_uses_its_own_slot() {
    // 回归（review 发现）：`resolve` 复用事件步累加器，所以它在 close 路径上
    // 需要按**自己的**阈值表达式解析槽位；而真正的 `on close` 步有自己的
    // `close_step_states`（创建时已解析）。两者不能混。
    let fire = dynamic_threshold("svc_cep_close", "fire");
    let close_th = dynamic_threshold("svc_cep_close", "close");
    crate::thresholds::register(&fire, 100.0); // 事件步永不命中
    crate::thresholds::register(&close_th, 3.0);

    let mut plan = resolve_plan(fire, Expr::Number(0.0));
    plan.resolve = None;
    plan.close_steps = vec![StepPlan {
        branches: vec![BranchPlan {
            label: None,
            source: "e".into(),
            field: None,
            guard: None,
            agg: AggPlan {
                transforms: vec![],
                measure: Measure::Count,
                cmp: CmpOp::Ge,
                threshold: close_th,
            },
        }],
        combine: StepCombine::Or,
    }];

    let mut sm = CepStateMachine::new("r_dyn_close".into(), plan, None);
    let _ = feed_count(&mut sm, 0, 3);
    let outs = close_bucket(&mut sm, 0);
    assert_eq!(outs.len(), 1, "收口应产出一条 close 输出");
    assert!(
        outs[0].close_ok,
        "close 步的 count=3 >= 槽位 3 应满足（自己的槽位，不是事件步的 100）"
    );
}
