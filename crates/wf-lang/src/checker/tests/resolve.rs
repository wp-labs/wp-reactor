//! `resolve`（告警生命周期）checker 校验用例：
//! R2 单 stage / R3 `:fixed` / R4 hysteresis 适用性 / R5 accu 互斥 /
//! R6 步骤约束 / R8 lint，以及 phase-2 的"尚未执行"告警。

use super::*;

fn schemas() -> Vec<WindowSchema> {
    vec![auth_events_window(), output_window()]
}

fn warnings(input: &str) -> Vec<String> {
    let file = parse_wfl(input).expect("parse should succeed");
    check_wfl(&file, &schemas())
        .into_iter()
        .filter(|e| e.severity == Severity::Warning)
        .map(|e| e.message)
        .collect()
}

/// 编译后取 `resolve.emit`（`emit once | emit every`）。
fn emit_policy(input: &str) -> crate::ast::FiringEmit {
    let file = parse_wfl(input).expect("parse should succeed");
    let plans = crate::compile_wfl(&file, &schemas()).expect("compile should succeed");
    plans[0].match_plan.resolve.as_ref().expect("resolve").emit
}

/// 编译后取 `resolve.clock`（`event | wall`）。
fn resolve_clock(input: &str) -> crate::ast::ResolveClock {
    let file = parse_wfl(input).expect("parse should succeed");
    let plans = crate::compile_wfl(&file, &schemas()).expect("compile should succeed");
    plans[0].match_plan.resolve.as_ref().expect("resolve").clock
}

// ---------------------------------------------------------------------------
// 通过路径
// ---------------------------------------------------------------------------

#[test]
fn resolve_explicit_steps_on_fixed_window_ok() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m { e | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
}

#[test]
fn resolve_hysteresis_on_single_numeric_threshold_ok() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg > 8; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
}

#[test]
fn resolve_coexists_with_close_block_ok() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 1; }
        and close { e | count >= 2; }
        resolve after 2m { e | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
}

// ---------------------------------------------------------------------------
// R2 / R3 / R5
// ---------------------------------------------------------------------------

#[test]
fn resolve_requires_fixed_window() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m> {
        on event { e | count >= 3; }
        resolve after 2m { e | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "requires a `:fixed` window");
}

#[test]
fn resolve_rejected_with_accu() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event<accu> { e | count >= 3; }
        resolve after 2m { e | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "on event<accu>");
}

#[test]
fn resolve_rejected_in_pipeline_stage() {
    let input = r#"
rule pipe_resolve {
    events { d : fw_events }
    match<sip,dport:5m> {
        on event { ev: d | count >= 1; }
        on close { d | count >= 3; }
    }
    |> match<sip:10m:fixed> {
        on event { _in | count >= 1; }
        resolve after 2m { _in | count <= 1; }
    } -> score(80.0)
    entity(ip, _in.sip)
    yield out (x = _in.sip)
}
"#;
    let sch = vec![fw_events_window(), output_window()];
    assert_has_error(input, &sch, "single-stage rules");
}

#[test]
fn emit_once_parses_and_no_errors() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m { e | count <= 1; }
        emit once
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
    assert_eq!(emit_policy(input), crate::ast::FiringEmit::Once);
}

#[test]
fn emit_every_after_resolve_parses() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m hysteresis 10%
        emit every
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
    assert_eq!(emit_policy(input), crate::ast::FiringEmit::Every);
}

#[test]
fn emit_without_resolve_is_a_syntax_error() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        emit once
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert!(
        parse_wfl(input).is_err(),
        "`emit` 必须与 `resolve` 同现（没有 episode 概念）"
    );
}

#[test]
fn emit_policy_warns_on_close_block() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 1; }
        and close { e | count >= 2; }
        resolve after 2m { e | count <= 1; }
        emit every
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert!(
        warnings(input).iter().any(|w| w.contains("on close")),
        "带 close 块时应提示 `emit` 不生效"
    );
}

#[test]
fn resolve_wall_clock_parses_and_warns() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m hysteresis 10% wall
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
    assert_eq!(resolve_clock(input), crate::ast::ResolveClock::Wall);
    assert!(
        warnings(input).iter().any(|w| w.contains("wall clock")),
        "wall 时钟不可重放，应给出提示"
    );
}

#[test]
fn resolve_default_clock_is_event() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m { e | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
    assert_eq!(resolve_clock(input), crate::ast::ResolveClock::Event);
}

// ---------------------------------------------------------------------------
// R4：hysteresis 形态
// ---------------------------------------------------------------------------

#[test]
fn hysteresis_rejected_with_guard() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e && e.action == "cpu" | count >= 3; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "must not carry a `&&` guard");
}

#[test]
fn hysteresis_rejected_on_computed_threshold() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg > e.count; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "requires a constant numeric threshold");
}

#[test]
fn hysteresis_rejected_on_equality() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | count == 3; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "==` / `!=");
}

#[test]
fn hysteresis_rejects_out_of_range_percent() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg > 8; }
        resolve after 2m hysteresis 120%
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "must be in (0, 100)");
}

// ---------------------------------------------------------------------------
// R6b：resolve 步骤必须与 on event 结构镜像
// ---------------------------------------------------------------------------

#[test]
fn resolve_rejects_structural_mismatch() {
    // fire 用 count，resolve 用 avg → 无法复用同一累加器
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m { e.count | avg < 2; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "must mirror the `on event` step");
}

#[test]
fn resolve_rejects_step_count_mismatch() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m { e | count <= 1; e | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "must mirror the `on event` block");
}

#[test]
fn resolve_accepts_matching_guard() {
    // 结构镜像允许保留相同 guard（只允许比较符/阈值不同）。
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e && e.action == "cpu" | count >= 3; }
        resolve after 2m { e && e.action == "cpu" | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
}

#[test]
fn resolve_rejects_guard_mismatch() {
    // guard 不同 → 无法复用同一累积器（R6b）。
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e && e.action == "cpu" | count >= 3; }
        resolve after 2m { e && e.action == "mem" | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "must mirror the `on event` step");
}

#[test]
fn resolve_rejects_transform_mismatch() {
    // fire 带 distinct 变换、resolve 不带 → 度量不是同一口径（R6b）。
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | distinct | sum >= 3; }
        resolve after 2m { e | sum <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "must mirror the `on event` step");
}

// ---------------------------------------------------------------------------
// B6/B7：区间/多谓词（`&&`）
// ---------------------------------------------------------------------------

#[test]
fn resolve_hysteresis_multi_predicate_interval_ok() {
    // 区间双档：`avg >= 8 && avg < 10` 是单 step 的两个谓词（而非两个时序 stage），
    // hysteresis 可机械展开为 `&&` 的补。
    let input = r#"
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
    assert_no_errors(input, &schemas());
}

#[test]
fn resolve_explicit_interval_complement_ok() {
    // 显式恢复块：`&&` 触发步按位置镜像为 `||` 补步（同 source/field/measure）。
    let input = r#"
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
    assert_no_errors(input, &schemas());
}

#[test]
fn resolve_rejects_interval_branch_count_mismatch() {
    // 触发是 2 谓词、恢复只写 1 个 → 仍按位置镜像失败。
    let input = r#"
rule band_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg >= 8 && e.count | avg < 10; }
        resolve after 2m { e.count | avg < 8; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "same number of branches");
}

#[test]
fn resolve_warns_when_multibranch_combine_not_complemented() {
    // 触发是 `&&`、恢复也写 `&&`（没取补）→ 提醒：恢复应是触发的补（`||`）。
    let input = r#"
rule band_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg >= 8 && e.count | avg < 10; }
        resolve after 2m { e.count | avg < 8 && e.count | avg >= 10; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_warning(input, &schemas(), "complement");
}

#[test]
fn resolve_complemented_multibranch_combine_has_no_warning() {
    // 正确取补（`&&` → `||`）不应产生该警告。
    let input = r#"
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
    let ws = warnings(input);
    assert!(
        !ws.iter().any(|w| w.contains("complement")),
        "正确取补不应报警告: {ws:?}"
    );
}

#[test]
fn resolve_warns_when_after_shorter_than_window() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 30s { e | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    let warn = warnings(input);
    assert!(
        warn.iter().any(|w| w.contains("shorter than the window")),
        "expected after<window lint, got {warn:?}"
    );
}

#[test]
fn resolve_rejected_with_conv() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m { e | count <= 1; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
    conv { sort(-count) | top(1) ; }
}
"#;
    assert_has_error(input, &schemas(), "together with `conv`");
}

#[test]
fn resolve_rejects_non_constant_threshold() {
    // 恢复谓词在 close 上下文的合成事件里求值（只有 close_reason）——阈值引用
    // 事件字段永远折叠不出 → 永不成立。编译期就拒绝，避免“永不恢复”的静默错。
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e | count >= 3; }
        resolve after 2m { e | count <= e.count; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "compile-time constant");
}

#[test]
fn resolve_accepts_constant_let_threshold() {
    // 规则级常量 let 阈值在检查/编译期内联为字面量（issue #90），与手写 7.2 等价。
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    let T = 7.2
    match<sip:1m:fixed> {
        on event { e.count | avg > 8; }
        resolve after 2m { e.count | avg <= T; }
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
}

// ---------------------------------------------------------------------------
// 值分档（severity）：requires resolve / 标签存在 / 名称唯一 / 不支持 close 路径
// ---------------------------------------------------------------------------

#[test]
fn severity_tiers_ok_and_compile_to_label_indices() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { cpu: e.count | avg >= 8; }
        resolve after 2m hysteresis 10%
        severity warning when cpu >= 8
        severity critical when cpu >= 9
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());

    let file = parse_wfl(input).expect("parse");
    let plans = crate::compile_wfl(&file, &schemas()).expect("compile");
    let sevs = &plans[0]
        .match_plan
        .resolve
        .as_ref()
        .expect("resolve")
        .severities;
    assert_eq!(sevs.len(), 2);
    assert_eq!(sevs[0].name, "warning");
    assert_eq!(sevs[0].level, 1, "warning 是全局级别 1");
    assert_eq!(sevs[0].label, "cpu");
    assert_eq!(sevs[0].step_index, 0);
    assert_eq!(sevs[0].branch_index, 0);
    assert_eq!(sevs[0].measure, crate::ast::Measure::Avg);
    assert_eq!(sevs[1].name, "critical");
    assert_eq!(sevs[1].level, 2, "critical 是全局级别 2");
    assert_eq!(sevs[1].threshold, 9.0);
}

#[test]
fn severity_unknown_name_rejected() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { cpu: e.count | avg >= 8; }
        resolve after 2m hysteresis 10%
        severity urgent when cpu >= 9
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "unknown severity `urgent`");
}

#[test]
fn severity_levels_are_global_not_declaration_order() {
    // 只声明 critical（跳过 info/warning）：level 仍是 2，不是 0。
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { cpu: e.count | avg >= 8; }
        resolve after 2m hysteresis 10%
        severity critical when cpu >= 9
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_no_errors(input, &schemas());
    let file = parse_wfl(input).expect("parse");
    let plans = crate::compile_wfl(&file, &schemas()).expect("compile");
    let sevs = &plans[0]
        .match_plan
        .resolve
        .as_ref()
        .expect("resolve")
        .severities;
    assert_eq!(sevs[0].level, 2);
}

#[test]
fn severity_requires_resolve_clause() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { cpu: e.count | avg >= 8; }
        severity critical when cpu >= 9
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(
        input,
        &schemas(),
        "`severity` requires a `resolve after ...` clause",
    );
}

#[test]
fn severity_label_must_be_an_event_branch_label() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { e.count | avg >= 8; }
        resolve after 2m hysteresis 10%
        severity critical when missing >= 9
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "is not a labeled `on event` branch");
}

#[test]
fn severity_duplicate_name_rejected() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { cpu: e.count | avg >= 8; }
        resolve after 2m hysteresis 10%
        severity warning when cpu >= 8
        severity warning when cpu >= 9
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "duplicate severity name `warning`");
}

#[test]
fn severity_rejected_on_close_path() {
    let input = r#"
rule cpu_level {
    events { e : auth_events }
    match<sip:1m:fixed> {
        on event { cpu: e.count | avg >= 8; }
        and close { e | count >= 1; }
        resolve after 2m hysteresis 10%
        severity critical when cpu >= 9
    } -> score(80.0)
    entity(ip, e.sip)
    yield out (x = e.sip)
}
"#;
    assert_has_error(input, &schemas(), "not supported together with `on close`");
}
