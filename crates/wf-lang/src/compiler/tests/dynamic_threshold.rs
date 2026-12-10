//! 动态阈值（warp-fusion#142）的编译期行为：
//! `let` 绑定的 external-pure 阈值必须在计划里**自包含**（内联成
//! `to_int(external(...))`），否则 `wf-cep` 无法按表达式文本找到槽位，
//! 判定会静默退化成"永不满足"。

use crate::ast::{BinOp, Expr};
use crate::compiler::compile_wfl;
use crate::explain;
use crate::wfl_parser::parse_wfl;

use super::*;

fn dynamic_rule() -> &'static str {
    r#"
rule r {
    events { e : auth_events }
    let base = to_int(external("wf_rule_threshold", "r:WARNING"))
    let th = base * 2 + 1
    match<sip:5m> {
        on event { e.count | sum >= th; }
    } -> score(50.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#
}

#[test]
fn dynamic_threshold_is_inlined_into_the_plan() {
    let file = parse_wfl(dynamic_rule()).expect("parse");
    let plans = compile_wfl(&file, &[auth_events_window(), output_window()]).expect("compile");
    let threshold = &plans[0].match_plan.event_steps[0].branches[0].agg.threshold;

    // 内联后不应再引用任何 `let` 名（自包含）。
    assert!(
        !matches!(threshold, Expr::Field(_)),
        "threshold must not reference a rule-level `let` after inlining, got {threshold:?}"
    );
    assert!(
        crate::const_fold::contains_external_call(threshold),
        "inlined threshold must carry the external() call, got {threshold:?}"
    );
    assert!(
        crate::const_fold::is_dynamic_threshold(threshold),
        "inlined threshold must classify as dynamic, got {threshold:?}"
    );

    // 结构：((to_int(external(..)) * 2) + 1)
    let Expr::BinOp {
        op: BinOp::Add,
        left,
        right,
    } = threshold
    else {
        panic!("expected `... + 1`, got {threshold:?}");
    };
    assert_eq!(**right, Expr::Number(1.0));
    let Expr::BinOp {
        op: BinOp::Mul,
        left: base,
        right: two,
    } = &**left
    else {
        panic!("expected `... * 2`, got {left:?}");
    };
    assert_eq!(**two, Expr::Number(2.0));
    let Expr::FuncCall { name, args, .. } = &**base else {
        panic!("expected to_int(..), got {base:?}");
    };
    assert_eq!(name, "to_int");
    assert!(matches!(&args[0], Expr::FuncCall { name, .. } if name == "external"));
}

#[test]
fn constant_let_threshold_is_folded_to_a_literal() {
    let src = r#"
rule r {
    events { e : auth_events }
    let TH = 5
    match<sip:5m> {
        on event { e.count | sum >= TH; }
    } -> score(50.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let file = parse_wfl(src).expect("parse");
    let plans = compile_wfl(&file, &[auth_events_window(), output_window()]).expect("compile");
    let threshold = &plans[0].match_plan.event_steps[0].branches[0].agg.threshold;
    assert_eq!(*threshold, Expr::Number(5.0));
    assert!(crate::const_fold::is_foldable_threshold(threshold));
    assert!(!crate::const_fold::is_dynamic_threshold(threshold));
}

#[test]
fn resolve_step_dynamic_threshold_is_inlined_too() {
    let src = r#"
rule r {
    events { e : auth_events }
    let lo = to_int(external("wf_rule_threshold", "r:ok"))
    match<sip:5m:fixed> {
        on event { e.count | sum >= 10; }
        resolve after 10m { e.count | sum < lo; }
        emit once
    } -> score(50.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let file = parse_wfl(src).expect("parse");
    let plans = compile_wfl(&file, &[auth_events_window(), output_window()]).expect("compile");
    let resolve = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    let threshold = &resolve.steps[0].branches[0].agg.threshold;
    assert!(crate::const_fold::is_dynamic_threshold(threshold));
}

#[test]
fn explain_marks_dynamic_threshold_as_runtime() {
    let file = parse_wfl(dynamic_rule()).expect("parse");
    let schemas = [auth_events_window(), output_window()];
    let plans = compile_wfl(&file, &schemas).expect("compile");
    let expl = explain::explain_rules(&plans, &schemas);
    let step = expl[0]
        .match_expl
        .event_steps
        .first()
        .expect("one event step");
    assert!(
        step.contains("runtime("),
        "explain must mark a dynamic threshold as runtime(...), got: {step}"
    );
}
