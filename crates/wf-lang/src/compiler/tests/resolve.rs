//! `resolve` 编译用例：AST → `MatchPlan.resolve`，以及 `hysteresis` 的
//! 编译期展开（翻转比较符 + 缩放阈值）。

use super::*;

fn cpu_rule(resolve_tail: &str) -> String {
    format!(
        r#"
rule cpu_level {{
    events {{ e : auth_events }}
    match<sip:1m:fixed> {{
        on event {{ e.count | avg > 8; }}
        {resolve_tail}
    }} -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}}
"#
    )
}

#[test]
fn resolve_plan_absent_for_plain_rule() {
    let plans = compile_with(
        r#"
rule plain {
    events { e : auth_events }
    match<sip:1m:fixed> { on event { e | count >= 1; } } -> score(50.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#,
        &[auth_events_window(), output_window()],
    );
    assert!(
        plans[0].match_plan.resolve.is_none(),
        "未写 resolve 的规则必须保持旧行为"
    );
}

#[test]
fn resolve_plan_carries_explicit_steps() {
    let src = cpu_rule("resolve after 2m { e.count | avg < 7.2; }");
    let plans = compile_with(&src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    assert_eq!(r.after, Duration::from_secs(120));
    assert_eq!(r.hysteresis_percent, None);
    assert_eq!(r.steps.len(), 1);
    assert_eq!(r.steps[0].branches.len(), 1);
    assert_eq!(r.steps[0].branches[0].agg.cmp, CmpOp::Lt);
}

#[test]
fn hysteresis_upper_bound_expands_downwards() {
    // avg > 8, hysteresis 10%  →  avg <= 7.2
    let src = cpu_rule("resolve after 2m hysteresis 10%");
    let plans = compile_with(&src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    assert_eq!(r.hysteresis_percent, Some(10.0));
    assert_eq!(r.steps.len(), 1, "hysteresis 展开为单个步骤");

    let branch = &r.steps[0].branches[0];
    assert_eq!(branch.agg.cmp, CmpOp::Le);
    match &branch.agg.threshold {
        Expr::Number(v) => assert!((v - 7.2).abs() < 1e-9, "expected 7.2, got {v}"),
        other => panic!("expected numeric threshold, got {other:?}"),
    }
}

#[test]
fn hysteresis_lower_bound_expands_upwards() {
    // avg < 5, hysteresis 20%  →  avg >= 6.0
    let src = r#"
rule low_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg < 5; }
        resolve after 2m hysteresis 20%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    let branch = &r.steps[0].branches[0];
    assert_eq!(branch.agg.cmp, CmpOp::Ge);
    match &branch.agg.threshold {
        Expr::Number(v) => assert!((v - 6.0).abs() < 1e-9, "expected 6.0, got {v}"),
        other => panic!("expected numeric threshold, got {other:?}"),
    }
}

#[test]
fn hysteresis_ge_flips_to_strict_lt() {
    // avg >= 8, hysteresis 10%  →  avg < 7.2（严格小于，避免撞线翻滚）
    let src = cpu_rule("resolve after 2m hysteresis 10%").replace("avg > 8", "avg >= 8");
    let plans = compile_with(&src, &[auth_events_window(), output_window()]);
    let branch = &plans[0].match_plan.resolve.as_ref().unwrap().steps[0].branches[0];
    assert_eq!(branch.agg.cmp, CmpOp::Lt);
    match &branch.agg.threshold {
        Expr::Number(v) => assert!((v - 7.2).abs() < 1e-9, "expected 7.2, got {v}"),
        other => panic!("expected numeric threshold, got {other:?}"),
    }
}

#[test]
fn hysteresis_le_flips_to_strict_gt() {
    // avg <= 8, hysteresis 10%  →  avg > 8.8
    let src = r#"
rule low_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg <= 8; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let branch = &plans[0].match_plan.resolve.as_ref().unwrap().steps[0].branches[0];
    assert_eq!(branch.agg.cmp, CmpOp::Gt);
    match &branch.agg.threshold {
        Expr::Number(v) => assert!((v - 8.8).abs() < 1e-9, "expected 8.8, got {v}"),
        other => panic!("expected numeric threshold, got {other:?}"),
    }
}

#[test]
fn hysteresis_extreme_percentages_scale_positively() {
    // 0.1% 和 99.9% 都合法（(0,100) 开区间），展开后阈值严格为正且有限。
    for pct in [0.1_f64, 99.9] {
        let src = cpu_rule(&format!("resolve after 2m hysteresis {pct}%"));
        let plans = compile_with(&src, &[auth_events_window(), output_window()]);
        let branch = &plans[0].match_plan.resolve.as_ref().unwrap().steps[0].branches[0];
        assert_eq!(branch.agg.cmp, CmpOp::Le);
        match &branch.agg.threshold {
            Expr::Number(v) => {
                assert!(v.is_finite() && *v > 0.0, "pct={pct} → {v}");
                let expected = 8.0 * (1.0 - pct / 100.0);
                assert!(
                    (v - expected).abs() < 1e-9,
                    "pct={pct} → {v}, expected {expected}"
                );
            }
            other => panic!("expected numeric threshold, got {other:?}"),
        }
    }
}

#[test]
fn hysteresis_interval_expands_to_or_complement() {
    // `avg >= 8 && avg < 10` + hysteresis 10%
    //   → `avg < 7.2 || avg >= 11.0`（`&&` 的补是 `||`，阈值向外扩）
    let src = r#"
rule band_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg >= 8 && e.count | avg < 10; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    assert_eq!(r.steps.len(), 1, "区间展开为单个步骤");
    let step = &r.steps[0];
    assert_eq!(
        step.combine,
        StepCombine::Or,
        "`&&` 条件的恢复是 `||`（补）"
    );
    assert_eq!(step.branches.len(), 2);

    // 下界 `>= 8` → `< 7.2`
    assert_eq!(step.branches[0].agg.cmp, CmpOp::Lt);
    match &step.branches[0].agg.threshold {
        Expr::Number(v) => assert!((v - 7.2).abs() < 1e-9, "expected 7.2, got {v}"),
        other => panic!("expected numeric threshold, got {other:?}"),
    }
    // 上界 `< 10` → `>= 11.0`
    assert_eq!(step.branches[1].agg.cmp, CmpOp::Ge);
    match &step.branches[1].agg.threshold {
        Expr::Number(v) => assert!((v - 11.0).abs() < 1e-9, "expected 11.0, got {v}"),
        other => panic!("expected numeric threshold, got {other:?}"),
    }
}

#[test]
fn explicit_interval_resolve_compiles_and_is_or() {
    // 显式恢复块也可以写多谓词（`||` 补）：与 `&&` 触发步按位置镜像。
    let src = r#"
rule band_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg >= 8 && e.count | avg < 10; }
        resolve after 2m { e.count | avg < 8 || e.count | avg >= 10; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    assert_eq!(r.steps.len(), 1);
    assert_eq!(r.steps[0].combine, StepCombine::Or);
    assert_eq!(r.steps[0].branches.len(), 2);
    assert_eq!(plans[0].match_plan.event_steps[0].combine, StepCombine::And);
}

#[test]
fn hysteresis_or_branches_expand_to_and_complement() {
    // `avg > 8 || avg < 3` + hysteresis 10% → `avg <= 7.2 && avg >= 3.3`
    // （`||` 的补是 `&&`，逐分支翻转比较符 / 缩放阈值）。
    let src = r#"
rule either_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg > 8 || e.count | avg < 3; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    assert_eq!(r.steps.len(), 1);
    let step = &r.steps[0];
    assert_eq!(step.combine, StepCombine::And, "`||` 的补是 `&&`");
    assert_eq!(step.branches.len(), 2);
    assert_eq!(step.branches[0].agg.cmp, CmpOp::Le);
    match &step.branches[0].agg.threshold {
        Expr::Number(v) => assert!((v - 7.2).abs() < 1e-9, "expected 7.2, got {v}"),
        other => panic!("expected numeric threshold, got {other:?}"),
    }
    assert_eq!(step.branches[1].agg.cmp, CmpOp::Ge);
    match &step.branches[1].agg.threshold {
        Expr::Number(v) => assert!((v - 3.3).abs() < 1e-9, "expected 3.3, got {v}"),
        other => panic!("expected numeric threshold, got {other:?}"),
    }
}
