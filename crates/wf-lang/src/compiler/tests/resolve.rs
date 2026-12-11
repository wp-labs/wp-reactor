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

// ---------------------------------------------------------------------------
// hysteresis 糖 + 动态阈值（warp-fusion#144 点 3）
//
// 糖的展开只需把"阈值 ×(1±h)"从编译期算好的数字，改成可承载运行期取值的
// 表达式节点；常量路径必须与引入动态阈值之前**逐字节一致**。
// ---------------------------------------------------------------------------

#[test]
fn hysteresis_with_constant_let_scales_to_a_literal() {
    // 顺带修好的老 wart：`let TH = 8` 过去被 checker 误拒（看的是内联前 AST）。
    let src = r#"
rule cpu_level {
    events { e : auth_events }
    let TH = 8
    match<sip:1m:fixed> {
        on event { e.count | avg > TH; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    let branch = &r.steps[0].branches[0];
    assert_eq!(branch.agg.cmp, CmpOp::Le);
    match &branch.agg.threshold {
        Expr::Number(v) => assert!((v - 7.2).abs() < 1e-9, "expected 7.2, got {v}"),
        other => panic!("constant let 必须折叠成字面量（与手写 8 一致），got {other:?}"),
    }
}

#[test]
fn hysteresis_with_dynamic_threshold_keeps_a_scalable_expression() {
    let src = r#"
rule cpu_level {
    events { e : auth_events }
    let th = to_int(external("wf_rule_threshold", "cpu_level:WARNING"))
    match<sip:1m:fixed> {
        on event { e.count | avg > th; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    let branch = &r.steps[0].branches[0];
    assert_eq!(branch.agg.cmp, CmpOp::Le, "上界条件取反为 <=");

    // 必须是 `thr * 0.9` 的表达式（不是字面量），且整体仍是动态阈值
    let Expr::BinOp { op, left, right } = &branch.agg.threshold else {
        panic!("expected `thr * factor`, got {:?}", branch.agg.threshold);
    };
    assert_eq!(*op, BinOp::Mul);
    assert_eq!(**right, Expr::Number(0.9));
    assert!(
        crate::const_fold::is_dynamic_threshold(left),
        "左值应保持 external-pure（可注册槽位），got {left:?}"
    );

    // 触发侧与恢复侧是两个不同的表达式 → bootstrap 会注册两个槽位
    let firing = &plans[0].match_plan.event_steps[0].branches[0].agg.threshold;
    assert_ne!(
        crate::const_fold::threshold_slot_key(firing),
        crate::const_fold::threshold_slot_key(&branch.agg.threshold),
        "恢复线是独立表达式，不能与触发线共用槽位"
    );
}

#[test]
fn hysteresis_with_dynamic_threshold_flips_multi_predicate_combine() {
    // `&&` 区间 + 动态阈值：展开后每个分支各自缩放，组合方式取补（&& ↔ ||）。
    let src = r#"
rule range_level {
    events { e : auth_events }
    let lo = to_int(external("wf_rule_threshold", "range:lo"))
    let hi = to_int(external("wf_rule_threshold", "range:hi"))
    match<sip:1m:fixed> {
        on event { e.count | avg >= lo && e.count | sum < hi; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    let step = &r.steps[0];
    assert_eq!(step.combine, StepCombine::Or, "&& 的补是 ||");
    assert_eq!(step.branches.len(), 2);
    for b in &step.branches {
        assert!(
            matches!(&b.agg.threshold, Expr::BinOp { op: BinOp::Mul, .. }),
            "每个分支都要缩放，got {:?}",
            b.agg.threshold
        );
    }
}

#[test]
fn hysteresis_with_dynamic_unbound_at_lower_bound_scales_upwards() {
    // `avg < th`（下界条件）→ 恢复线 = th * 1.1，比较符取反为 `>= t`。
    let src = r#"
rule low_level {
    events { e : auth_events }
    let th = to_int(external("wf_rule_threshold", "low_level:WARNING"))
    match<sip:1m:fixed> {
        on event { e.count | avg < th; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    let branch = &r.steps[0].branches[0];
    assert_eq!(branch.agg.cmp, CmpOp::Ge, "下界条件取反为 >=");
    match &branch.agg.threshold {
        Expr::BinOp { op, right, .. } => {
            assert_eq!(*op, BinOp::Mul);
            match **right {
                Expr::Number(v) => assert!((v - 1.1).abs() < 1e-9, "expected 1.1, got {v}"),
                ref other => panic!("expected numeric factor, got {other:?}"),
            }
        }
        other => panic!("expected `thr * 1.1`, got {other:?}"),
    }
}

#[test]
fn hysteresis_with_dynamic_let_chain_keeps_both_sides_dynamic() {
    // `let base = external(...)` → `let th = base * 2`：触发线是 `base*2`，
    // 恢复线是 `(base*2) * 1.1`，两者都必须是 external-pure（可注册槽位）。
    let src = r#"
rule cpu_level {
    events { e : auth_events }
    let base = to_int(external("wf_rule_threshold", "cpu:base"))
    let th = base * 2
    match<sip:1m:fixed> {
        on event { e.count | avg > th; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let plans = compile_with(src, &[auth_events_window(), output_window()]);
    let firing = &plans[0].match_plan.event_steps[0].branches[0].agg.threshold;
    assert!(
        crate::const_fold::is_dynamic_threshold(firing),
        "触发线应保持动态，got {firing:?}"
    );
    let r = plans[0].match_plan.resolve.as_ref().expect("resolve plan");
    let recovery = &r.steps[0].branches[0].agg.threshold;
    assert!(
        crate::const_fold::is_dynamic_threshold(recovery),
        "恢复线应保持动态（let 链不能被折叠掉），got {recovery:?}"
    );
    assert_ne!(
        crate::const_fold::threshold_slot_key(firing),
        crate::const_fold::threshold_slot_key(recovery)
    );
}
