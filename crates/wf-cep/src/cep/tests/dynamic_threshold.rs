//! 动态阈值槽位（warp-fusion#142，`docs/design/dynamic-thresholds.md`）的
//! 判定侧语义：`check_threshold` 只读槽位，值变化立即影响触发。
//!
//! 槽位表是**进程级**的，因此每个用例使用各自独有的 `external(service, key)`，
//! 避免并行测试互相覆盖。

use std::time::Duration;

use wf_lang::ast::{CmpOp, Expr, FieldRef, Measure, StepCombine};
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
