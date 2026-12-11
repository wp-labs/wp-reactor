use std::time::Duration;

use crate::ast::{Expr, FieldRef, SystemVar};
use crate::compile_wfl;
use crate::schema::{BaseType, FieldDef, FieldType, WindowSchema};
use crate::wfl_parser::parse_wfl;

use super::explain_rules;
use super::format::{format_duration, format_expr};

fn bt(b: BaseType) -> FieldType {
    FieldType::Base(b)
}

fn auth_events_window() -> WindowSchema {
    WindowSchema {
        name: "auth_events".to_string(),
        streams: vec!["auth_stream".to_string()],
        time_field: Some("event_time".to_string()),
        over: Duration::from_secs(3600),
        fields: vec![
            FieldDef {
                name: "sip".to_string(),
                field_type: bt(BaseType::Ip),
            },
            FieldDef {
                name: "action".to_string(),
                field_type: bt(BaseType::Chars),
            },
            FieldDef {
                name: "event_time".to_string(),
                field_type: bt(BaseType::Time),
            },
        ],
    }
}

fn security_alerts_window() -> WindowSchema {
    WindowSchema {
        name: "security_alerts".to_string(),
        streams: vec![],
        time_field: None,
        over: Duration::from_secs(3600),
        fields: vec![
            FieldDef {
                name: "sip".to_string(),
                field_type: bt(BaseType::Ip),
            },
            FieldDef {
                name: "fail_count".to_string(),
                field_type: bt(BaseType::Digit),
            },
            FieldDef {
                name: "message".to_string(),
                field_type: bt(BaseType::Chars),
            },
        ],
    }
}

#[test]
fn explain_brute_force_rule() {
    let input = r#"
rule brute_force_then_scan {
    events {
        fail : auth_events && action == "failed"
    }
    match<sip:5m> {
        on event {
            fail | count >= 3;
        }
        on close {
            fail | count >= 1;
        }
    } -> score(70.0)
    entity(ip, fail.sip)
    yield security_alerts (
        sip = fail.sip,
        fail_count = count(fail),
        message = fmt("{} brute force detected", fail.sip)
    )
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let explanations = explain_rules(&plans, schemas);

    assert_eq!(explanations.len(), 1);
    let expl = &explanations[0];
    assert_eq!(expl.name, "brute_force_then_scan");
    assert_eq!(expl.bindings.len(), 1);
    assert_eq!(expl.bindings[0].alias, "fail");
    assert_eq!(expl.bindings[0].window, "auth_events");
    assert!(expl.bindings[0].filter.is_some());

    assert_eq!(expl.match_expl.event_steps.len(), 1);
    assert_eq!(expl.match_expl.close_steps.len(), 1);
    assert_eq!(expl.score, "70.0");
    assert_eq!(expl.entity_type, "ip");
    assert_eq!(expl.entity_id, "fail.sip");
    assert_eq!(expl.yield_target, "security_alerts");
    assert_eq!(expl.yield_fields.len(), 3);

    // Verify Display output
    let output = format!("{}", expl);
    assert!(output.contains("Rule: brute_force_then_scan"));
    assert!(output.contains("fail -> auth_events"));
    assert!(output.contains("action == \"failed\""));
    assert!(output.contains("Score: 70.0"));
    assert!(output.contains("Entity: ip = fail.sip"));
    assert!(output.contains("sip"));
    assert!(output.contains("Field Lineage:"));
}

#[test]
fn format_expr_variants() {
    assert_eq!(format_expr(&Expr::Number(42.0)), "42.0");
    assert_eq!(format_expr(&Expr::Number(3.24)), "3.24");
    assert_eq!(format_expr(&Expr::StringLit("hello".into())), "\"hello\"");
    assert_eq!(format_expr(&Expr::Bool(true)), "true");
    assert_eq!(format_expr(&Expr::SystemVar(SystemVar::Score)), "@score");
    assert_eq!(
        format_expr(&Expr::Field(FieldRef::Qualified("a".into(), "b".into()))),
        "a.b"
    );
    assert_eq!(
        format_expr(&Expr::FuncCall {
            qualifier: None,
            name: "count".into(),
            args: vec![Expr::Field(FieldRef::Simple("fail".into()))]
        }),
        "count(fail)"
    );
}

#[test]
fn format_path_segments_renders_without_stray_dots() {
    use crate::ast::PathSegment;

    // `.member` is dot-joined; `[index]` is not — no `.[0]`-style artifacts.
    let segments = vec![
        PathSegment::Field("roles_obj".into()),
        PathSegment::Field("related".into()),
        PathSegment::Index(0),
        PathSegment::Field("process".into()),
        PathSegment::Field("name".into()),
    ];
    assert_eq!(
        super::format::format_path_segments(&segments),
        "roles_obj.related[0].process.name"
    );
    // Single member renders bare; empty path renders empty.
    assert_eq!(
        super::format::format_path_segments(&[PathSegment::Field("uid".into())]),
        "uid"
    );
    assert_eq!(super::format::format_path_segments(&[]), "");

    // format_field_ref prefixes the alias.
    assert_eq!(
        super::format::format_field_ref(&FieldRef::Path {
            alias: "e".into(),
            segments,
        }),
        "e.roles_obj.related[0].process.name"
    );
}

#[test]
fn explain_shows_pattern_origin() {
    let input = r#"
pattern burst(alias, key, win, threshold) {
    match<${key}:${win}> {
        on event { ${alias} | count >= ${threshold}; }
    } -> score(50.0)
}

rule brute_force {
    events {
        fail : auth_events && action == "failed"
    }
    burst(fail, sip, 5m, 5)
    entity(ip, fail.sip)
    yield security_alerts (
        sip = fail.sip,
        fail_count = count(fail),
        message = fmt("{} brute force detected", fail.sip)
    )
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let explanations = explain_rules(&plans, schemas);

    assert_eq!(explanations.len(), 1);
    let expl = &explanations[0];

    // Pattern origin should be present
    let (pat_name, pat_args) = expl
        .pattern_origin
        .as_ref()
        .expect("pattern_origin should be Some");
    assert_eq!(pat_name, "burst");
    assert_eq!(pat_args, &["fail", "sip", "5m", "5"]);

    // Display output should include Pattern line
    let output = format!("{}", expl);
    assert!(
        output.contains("Pattern: burst(fail, sip, 5m, 5)"),
        "explain output should show pattern origin: {}",
        output
    );
    assert!(output.contains("Rule: brute_force"));
    assert!(output.contains("Score: 50.0"));
}

#[test]
fn explain_no_pattern_origin_for_standard_rule() {
    let input = r#"
rule brute_force_then_scan {
    events {
        fail : auth_events && action == "failed"
    }
    match<sip:5m> {
        on event {
            fail | count >= 3;
        }
    } -> score(70.0)
    entity(ip, fail.sip)
    yield security_alerts (
        sip = fail.sip,
        fail_count = count(fail),
        message = fmt("{} brute force detected", fail.sip)
    )
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let explanations = explain_rules(&plans, schemas);

    assert!(
        explanations[0].pattern_origin.is_none(),
        "standard rule should not have pattern_origin"
    );
    let output = format!("{}", explanations[0]);
    assert!(
        !output.contains("Pattern:"),
        "standard rule should not show Pattern line"
    );
}

#[test]
fn format_duration_preserves_milliseconds() {
    assert_eq!(format_duration(&Duration::from_millis(100)), "100ms");
    assert_eq!(format_duration(&Duration::from_millis(1500)), "1500ms");
}

#[test]
fn explain_shows_on_event_accu() {
    let input = r#"
rule accu_rule {
    events { s : auth_events }
    match<sip:5m> {
        on event<accu> { s | count >= 2; }
    } -> score(50.0)
    entity(ip, s.sip)
    yield security_alerts (sip = s.sip, fail_count = 2)
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let explanations = explain_rules(&plans, schemas);
    let expl = &explanations[0];

    assert!(expl.match_expl.accu, "match explanation must carry accu");
    let output = format!("{}", expl);
    assert!(
        output.contains("on event<accu>"),
        "explain output must render <accu>, got:\n{output}"
    );
}

// ---------------------------------------------------------------------------
// Extra coverage: format_expr variants, explain sections, lineage, limits
// ---------------------------------------------------------------------------

use crate::ast::{BinOp, CmpOp, Measure, Transform};

#[test]
fn format_expr_extra_variants() {
    // WfuMeta
    assert_eq!(
        format_expr(&Expr::WfuMeta(crate::wfu_meta::WfuMetaField::EmitTime)),
        "@__wfu_emit_time"
    );
    // PresetParam
    assert_eq!(format_expr(&Expr::PresetParam("x".into())), "$x");
    // Neg
    assert_eq!(format_expr(&Expr::Neg(Box::new(Expr::Number(3.0)))), "-3.0");
    // BinOp arithmetic
    assert_eq!(
        format_expr(&Expr::BinOp {
            op: BinOp::Mul,
            left: Box::new(Expr::Number(2.0)),
            right: Box::new(Expr::Number(3.0)),
        }),
        "2.0 * 3.0"
    );
    // FuncCall with qualifier
    assert_eq!(
        format_expr(&Expr::FuncCall {
            qualifier: Some("stat".into()),
            name: "count".into(),
            args: vec![Expr::Field(FieldRef::Simple("fail".into()))],
        }),
        "stat.count(fail)"
    );
    // InList (not in)
    assert_eq!(
        format_expr(&Expr::InList {
            expr: Box::new(Expr::Field(FieldRef::Qualified("e".into(), "sip".into()))),
            list: vec![
                Expr::StringLit("1.2.3.4".into()),
                Expr::StringLit("5.6.7.8".into()),
            ],
            negated: true,
        }),
        "e.sip not in (\"1.2.3.4\", \"5.6.7.8\")"
    );
    // InList (in)
    assert_eq!(
        format_expr(&Expr::InList {
            expr: Box::new(Expr::Field(FieldRef::Simple("x".into()))),
            list: vec![Expr::Number(1.0)],
            negated: false,
        }),
        "x in (1.0)"
    );
    // IfThenElse
    assert_eq!(
        format_expr(&Expr::IfThenElse {
            cond: Box::new(Expr::Bool(true)),
            then_expr: Box::new(Expr::Number(1.0)),
            else_expr: Box::new(Expr::Number(2.0)),
        }),
        "if true then 1.0 else 2.0"
    );
    // Bracketed field ref
    assert_eq!(
        format_expr(&Expr::Field(FieldRef::Bracketed("e".into(), "dip".into()))),
        "e[\"dip\"]"
    );
    // Path with empty segments renders alias only
    assert_eq!(
        format_expr(&Expr::Field(FieldRef::Path {
            alias: "e".into(),
            segments: vec![],
        })),
        "e"
    );
    // SystemVar variants
    assert_eq!(
        format_expr(&Expr::SystemVar(SystemVar::EventFirstTime)),
        "@event_first_time"
    );
    assert_eq!(
        format_expr(&Expr::SystemVar(SystemVar::WindowStartTime)),
        "@window_start_time"
    );
    assert_eq!(
        format_expr(&Expr::SystemVar(SystemVar::EmitTime)),
        "@emit_time"
    );
    assert_eq!(
        format_expr(&Expr::SystemVar(SystemVar::FirstMatchTime)),
        "@first_match_time"
    );
}

#[test]
fn format_helpers_cover_all_variants() {
    use super::format::{format_cmp, format_measure, format_transform};

    assert_eq!(format_cmp(CmpOp::Eq), "==");
    assert_eq!(format_cmp(CmpOp::Ne), "!=");
    assert_eq!(format_cmp(CmpOp::Lt), "<");
    assert_eq!(format_cmp(CmpOp::Gt), ">");
    assert_eq!(format_cmp(CmpOp::Le), "<=");
    assert_eq!(format_cmp(CmpOp::Ge), ">=");

    assert_eq!(format_measure(Measure::Count), "count");
    assert_eq!(format_measure(Measure::Sum), "sum");
    assert_eq!(format_measure(Measure::Avg), "avg");
    assert_eq!(format_measure(Measure::Min), "min");
    assert_eq!(format_measure(Measure::Max), "max");

    assert_eq!(format_transform(&Transform::Distinct), "distinct");
}

#[test]
fn format_duration_all_units() {
    use super::format::format_duration;

    assert_eq!(format_duration(&Duration::ZERO), "0s");
    assert_eq!(format_duration(&Duration::from_millis(1500)), "1500ms");
    assert_eq!(format_duration(&Duration::from_millis(100)), "100ms");
    assert_eq!(format_duration(&Duration::from_secs(86400 * 2)), "2d");
    assert_eq!(format_duration(&Duration::from_secs(7200)), "2h");
    assert_eq!(format_duration(&Duration::from_secs(180)), "3m");
    assert_eq!(format_duration(&Duration::from_secs(45)), "45s");
}

#[test]
fn explain_session_window_and_close_mode() {
    let input = r#"
rule r {
    events { s : auth_events }
    match<sip:session(30m)> {
        on event { ev: s | count >= 1; }
        on close { cl: s | count >= 1; }
    } -> score(50.0)
    entity(ip, s.sip)
    yield security_alerts (sip = s.sip, fail_count = 2)
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let expl = &explain_rules(&plans, schemas)[0];

    assert_eq!(expl.match_expl.window_spec, "session(gap=30m)");
    assert_eq!(expl.match_expl.close_steps.len(), 1);
    assert_eq!(expl.match_expl.close_mode, Some(crate::ast::CloseMode::Or));
    assert_eq!(expl.match_expl.event_steps.len(), 1);
}

#[test]
fn explain_seq_step_formats_neg_and_within() {
    let input = r#"
rule r {
    events { a : auth_events }
    match<:5m> {
        on event seq {
            has a within 2s;
            not has a within 3s;
        }
    } -> score(50.0)
    entity(ip, a.sip)
    yield security_alerts (sip = a.sip, fail_count = 2)
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let expl = &explain_rules(&plans, schemas)[0];
    let seq = expl.match_expl.seq.as_ref().expect("seq steps");
    assert_eq!(seq.len(), 2);
    assert!(
        seq[0].contains("within 2s"),
        "seq step should carry within, got: {}",
        seq[0]
    );
    assert!(
        seq[1].contains("not "),
        "negated seq step should be prefixed with not, got: {}",
        seq[1]
    );
    assert!(seq[1].contains("within 3s"), "got: {}", seq[1]);
}

#[test]
fn explain_joins_renders_modes_reduce_and_emit() {
    let auction_win = WindowSchema {
        name: "auction_events".to_string(),
        streams: vec!["auction_stream".to_string()],
        time_field: Some("event_time".to_string()),
        over: Duration::from_secs(3600),
        fields: vec![
            FieldDef {
                name: "id".to_string(),
                field_type: bt(BaseType::Digit),
            },
            FieldDef {
                name: "category".to_string(),
                field_type: bt(BaseType::Chars),
            },
            FieldDef {
                name: "price".to_string(),
                field_type: bt(BaseType::Digit),
            },
            FieldDef {
                name: "dateTime".to_string(),
                field_type: bt(BaseType::Time),
            },
            FieldDef {
                name: "event_time".to_string(),
                field_type: bt(BaseType::Time),
            },
        ],
    };
    let bid_win = WindowSchema {
        name: "bid_events".to_string(),
        streams: vec!["bid_stream".to_string()],
        time_field: Some("event_time".to_string()),
        over: Duration::from_secs(3600),
        fields: vec![
            FieldDef {
                name: "auction".to_string(),
                field_type: bt(BaseType::Digit),
            },
            FieldDef {
                name: "bidder".to_string(),
                field_type: bt(BaseType::Chars),
            },
            FieldDef {
                name: "price".to_string(),
                field_type: bt(BaseType::Digit),
            },
            FieldDef {
                name: "event_time".to_string(),
                field_type: bt(BaseType::Time),
            },
        ],
    };
    let out = WindowSchema {
        name: "out".to_string(),
        streams: vec![],
        time_field: None,
        over: Duration::from_secs(3600),
        fields: vec![FieldDef {
            name: "bidder".to_string(),
            field_type: bt(BaseType::Chars),
        }],
    };
    let input = r#"
rule r {
    events { b : bid_events }
    match<auction:5m> { on event { b | count >= 1; } } -> score(50.0)
    join auction_events snapshot reduce maxrow(price) tie(dateTime desc) as winner
        within [b.event_time, b.event_time]
        on b.auction == auction_events.id
    join bid_events anti within 10s on b.auction == bid_events.auction
    join auction_events asof within 30s on b.auction == auction_events.id
    entity(ip, b.bidder)
    yield out (bidder = b.bidder)
}
"#;
    let schemas = &[bid_win, auction_win, out];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let expl = &explain_rules(&plans, schemas)[0];

    let joined = expl.joins.join("\n");
    assert!(joined.contains("snapshot"), "got: {joined}");
    assert!(
        joined.contains("reduce maxrow(price) tie(dateTime desc) as winner"),
        "got: {joined}"
    );
    assert!(joined.contains("within ["), "got: {joined}");
    assert!(joined.contains("anti"), "got: {joined}");
    assert!(joined.contains("asof within 30s"), "got: {joined}");
}

#[test]
fn explain_limits_and_conv_and_lineage() {
    let input = r#"
rule r {
    events { s : auth_events }
    match<sip:1h:fixed> {
        on event { fail: s.sip | distinct | count >= 1; }
    } -> score(50.0)
    entity(ip, s.sip)
    yield security_alerts (
        sip = s.sip,
        fail_count = count(s),
        message = "m"
    )
    conv { sort(-sip) | top(5) ; where(fail_count >= 1) ; }
    limits {
        max_memory = "256MB";
        max_instances = 3;
        max_throttle = "100/min";
        on_exceed = "fail_rule";
    }
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let expl = &explain_rules(&plans, schemas)[0];

    let conv = expl.conv.as_ref().expect("conv");
    assert_eq!(conv.len(), 2);
    assert!(conv[0].contains("sort(-sip) | top(5)"), "got: {}", conv[0]);
    assert!(
        conv[1].contains("where(fail_count >= 1.0)"),
        "got: {}",
        conv[1]
    );

    let limits = expl.limits.as_ref().expect("limits");
    assert!(limits.contains("max_memory=268435456B"), "got: {limits}");
    assert!(limits.contains("max_instances=3"), "got: {limits}");
    assert!(limits.contains("max_throttle=100/1m"), "got: {limits}");
    assert!(limits.contains("on_exceed=FailRule"), "got: {limits}");

    // Lineage: s.sip traces through the bind alias.
    let (name, origin) = &expl.lineage[0];
    assert_eq!(name, "sip");
    assert_eq!(origin, "auth_events.sip (via s)");
    // count(s) traces over the set-level alias reference.
    let (name, origin) = &expl.lineage[1];
    assert_eq!(name, "fail_count");
    assert_eq!(origin, "count(s) over set-level ref to auth_events");
    // A string literal lineage falls back to the formatted expression.
    let (_, origin) = &expl.lineage[2];
    assert_eq!(origin, "\"m\"");
}

#[test]
fn explain_empty_keys_and_field_lineage_plain() {
    let input = r#"
rule r {
    events { s : auth_events }
    match<:5m> {
        on event { s | count >= 1; }
    } -> score(50.0)
    entity(ip, s.sip)
    yield security_alerts (sip = s.sip, fail_count = 2)
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let expl = &explain_rules(&plans, schemas)[0];

    assert_eq!(expl.match_expl.keys, "(none)");
    assert_eq!(expl.score, "50.0");
    // Bind-alias-free plain field name lineage.
    let (name, origin) = &expl.lineage[0];
    assert_eq!(name, "sip");
    assert_eq!(origin, "auth_events.sip (via s)");
}

/// stats 规则的 `disk_provider`/`max_disk` 在 explain limits 节显示
/// （2026-08-27 改名: 旧名 spill 不再出现）。
#[test]
fn explain_limits_disk_provider_shown_for_stats_rule() {
    let input = r#"
rule r {
    events { e : auth_events }
    stats<10s:fixed> group by (e.sip) { e | count as n; }
    entity(digit, e.sip)
    yield security_alerts (sip = e.sip, fail_count = 2, message = "m")
    limits { disk_provider = "redb"; max_disk = "8GB"; }
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let expl = &explain_rules(&plans, schemas)[0];
    let limits = expl.limits.as_ref().expect("limits");
    assert!(limits.contains("disk_provider=Redb"), "got: {limits}");
    assert!(limits.contains("max_disk=8589934592B"), "got: {limits}");
}

/// 一致性：常量 `let` 阈值内联是纯编译期重写，`explain` 对「内联版」与「手写字面量版」
/// 必须给出完全相同的说明（否则 ops 看到的解释与实际执行语义脱节）。
#[test]
fn explain_is_identical_for_const_let_and_literal_threshold() {
    let schemas = vec![auth_events_window(), security_alerts_window()];
    let compile = |src: &str| {
        let file = parse_wfl(src).expect("parse");
        compile_wfl(&file, &schemas).expect("compile")
    };
    let literal = explain_rules(&compile(LITERAL_SRC), &schemas);
    let via_let = explain_rules(&compile(VIA_LET_SRC), &schemas);
    assert_eq!(
        format!("{literal:?}"),
        format!("{via_let:?}"),
        "explain 输出必须与手写字面量版逐字一致"
    );
}

const LITERAL_SRC: &str = r#"
rule literal_threshold {
    events { e : auth_events }
    match<sip:5m> { on event { e.action | distinct | count >= 3; } } -> score(50.0)
    entity(ip, e.sip)
    yield security_alerts (sip = e.sip, fail_count = 1, message = "x")
}
"#;

const VIA_LET_SRC: &str = r#"
rule literal_threshold {
    events { e : auth_events }
    let THRESHOLD = 3
    match<sip:5m> { on event { e.action | distinct | count >= THRESHOLD; } } -> score(50.0)
    entity(ip, e.sip)
    yield security_alerts (sip = e.sip, fail_count = 1, message = "x")
}
"#;

#[test]
fn explain_renders_and_combined_step() {
    // `&&`（区间/多谓词）在 explain 里必须渲染成 ` && `，不能一律按 ` || ` 拼接。
    let input = r#"
rule band_count {
    events { e : auth_events }
    match<sip:5m> {
        on event { e | count >= 3 && e | count <= 10; }
    } -> score(50.0)
    entity(ip, e.sip)
    yield security_alerts (sip = e.sip, fail_count = 1, message = "x")
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let file = parse_wfl(input).unwrap();
    let plans = compile_wfl(&file, schemas).unwrap();
    let explanations = explain_rules(&plans, schemas);
    let step = &explanations[0].match_expl.event_steps[0];
    assert!(step.contains(" && "), "expected ` && ` join, got {step:?}");
    assert!(
        !step.contains(" || "),
        "must not render ` || ` for And step: {step:?}"
    );
}

// ---------------------------------------------------------------------------
// resolve / severity lifecycle rendering
// ---------------------------------------------------------------------------

fn metrics_events_window() -> WindowSchema {
    WindowSchema {
        name: "metrics_events".to_string(),
        streams: vec!["metrics_stream".to_string()],
        time_field: Some("event_time".to_string()),
        over: Duration::from_secs(300),
        fields: vec![
            FieldDef {
                name: "host".to_string(),
                field_type: bt(BaseType::Chars),
            },
            FieldDef {
                name: "cpu".to_string(),
                field_type: bt(BaseType::Digit),
            },
            FieldDef {
                name: "event_time".to_string(),
                field_type: bt(BaseType::Time),
            },
        ],
    }
}

fn severity_alerts_window() -> WindowSchema {
    WindowSchema {
        name: "severity_alerts".to_string(),
        streams: vec![],
        time_field: None,
        over: Duration::ZERO,
        fields: vec![
            FieldDef {
                name: "host".to_string(),
                field_type: bt(BaseType::Chars),
            },
            FieldDef {
                name: "status".to_string(),
                field_type: bt(BaseType::Chars),
            },
            FieldDef {
                name: "severity".to_string(),
                field_type: bt(BaseType::Chars),
            },
            FieldDef {
                name: "value".to_string(),
                field_type: bt(BaseType::Float),
            },
        ],
    }
}

fn explain_one(input: &str, schemas: &[WindowSchema]) -> super::RuleExplanation {
    let file = parse_wfl(input).expect("parse");
    let plans = compile_wfl(&file, schemas).expect("compile");
    let mut explanations = explain_rules(&plans, schemas);
    assert_eq!(explanations.len(), 1);
    explanations.remove(0)
}

/// `hysteresis` 是糖，编译期会展开成步骤；explain 必须展示作者写的百分比，
/// 同时把 severity 档位（名称 / 全局级别 / 绑定标签 / 比较 / 阈值）一并列出。
#[test]
fn explain_renders_resolve_hysteresis_and_severity_tiers() {
    let input = r#"
rule cpu_severity {
    events { m : metrics_events }
    match<host:30s:fixed> {
        on event { cpu: m.cpu | avg >= 80; }
        resolve after 30s hysteresis 10%
        severity warning  when cpu >= 80
        severity critical when cpu >= 90
        emit once
    } -> score(cpu)
    entity(host, m.host)
    yield severity_alerts (
        host = m.host,
        status = @__wfu_status,
        severity = @__wfu_severity,
        value = @__wfu_alert_value,
    )
}
"#;
    let schemas = &[metrics_events_window(), severity_alerts_window()];
    let expl = explain_one(input, schemas);

    let resolve = expl
        .match_expl
        .resolve
        .as_ref()
        .expect("resolve must be explained");
    assert_eq!(resolve.after, "30s");
    assert_eq!(resolve.clock, "event");
    assert_eq!(resolve.emit, "once");
    assert_eq!(resolve.hysteresis_percent, Some(10.0));
    // Sugar form: the compiler fills `steps`, but explain must prefer the
    // authored percentage and not dump the expanded predicates.
    let output = format!("{}", expl);
    assert!(
        !output.contains("recovered when:"),
        "hysteresis must render as a percentage, not expanded steps: {output}"
    );
    assert!(
        !output.contains("72.0"),
        "expanded hysteresis predicate leaked: {output}"
    );

    assert_eq!(expl.match_expl.severities.len(), 2);
    let warn = &expl.match_expl.severities[0];
    assert_eq!(warn.name, "warning");
    assert_eq!(warn.level, 1);
    assert_eq!(warn.label, "cpu");
    assert_eq!(warn.cmp, ">=");
    assert_eq!(warn.threshold, "80.0");
    let crit = &expl.match_expl.severities[1];
    assert_eq!(crit.name, "critical");
    assert_eq!(crit.level, 2);
    assert_eq!(crit.threshold, "90.0");

    let output = format!("{}", expl);
    assert!(
        output.contains("resolve: after 30s (event) emit once"),
        "{output}"
    );
    assert!(output.contains("hysteresis 10%"), "{output}");
    assert!(output.contains("severity:"), "{output}");
    assert!(
        output.contains("warning  (level 1) when cpu >= 80.0"),
        "{output}"
    );
    assert!(
        output.contains("critical (level 2) when cpu >= 90.0"),
        "{output}"
    );
    // Lock the whole match block: ordering (`resolve` before `severity`, both
    // before `Score`), indentation, tier alignment and header text.
    let expected_block = concat!(
        "  Match <host> fixed 30s:\n",
        "    on event:\n",
        "      step 1: cpu: m.cpu | avg >= 80.0\n",
        "    resolve: after 30s (event) emit once\n",
        "      hysteresis 10%\n",
        "    severity:\n",
        "      warning  (level 1) when cpu >= 80.0\n",
        "      critical (level 2) when cpu >= 90.0\n",
    );
    assert!(
        output.contains(expected_block),
        "match block mismatch; got:\n{output}"
    );
    // Severity lives under the match block, before Score.
    let severity_pos = output.find("severity:").unwrap();
    let score_pos = output.find("  Score:").unwrap();
    assert!(severity_pos < score_pos, "{output}");
}

/// 显式 `resolve { ... }`：渲染恢复谓词（而不是迟滞百分比）。
#[test]
fn explain_renders_explicit_resolve_steps() {
    let input = r#"
rule explicit_recovery {
    events { m : metrics_events }
    match<host:1m:fixed> {
        on event { m.cpu | avg >= 80; }
        resolve after 90s { m.cpu | avg < 80; }
        emit every
    } -> score(70.0)
    entity(host, m.host)
    yield severity_alerts (host = m.host, status = @__wfu_status, severity = "x", value = 0.0)
}
"#;
    let schemas = &[metrics_events_window(), severity_alerts_window()];
    let expl = explain_one(input, schemas);

    let resolve = expl
        .match_expl
        .resolve
        .as_ref()
        .expect("resolve must be explained");
    assert_eq!(resolve.after, "90s");
    assert_eq!(resolve.emit, "every");
    assert_eq!(resolve.hysteresis_percent, None);
    assert_eq!(resolve.steps.len(), 1);
    assert!(resolve.steps[0].contains("< 80.0"), "{:?}", resolve.steps);
    assert!(expl.match_expl.severities.is_empty());

    let output = format!("{}", expl);
    assert!(
        output.contains("resolve: after 90s (event) emit every"),
        "{output}"
    );
    assert!(output.contains("recovered when:"), "{output}");
    assert!(output.contains("step 1:"), "{output}");
    assert!(!output.contains("hysteresis"), "{output}");
    assert!(!output.contains("severity:"), "{output}");
}

/// `wall` 时钟必须在 explain 中可见（它改变了恢复的可重放性）。
#[test]
fn explain_renders_wall_clock() {
    let input = r#"
rule wall_recovery {
    events { m : metrics_events }
    match<host:1m:fixed> {
        on event { m.cpu | avg >= 80; }
        resolve after 2m { m.cpu | avg < 80; } wall
    } -> score(70.0)
    entity(host, m.host)
    yield severity_alerts (host = m.host, status = @__wfu_status, severity = "x", value = 0.0)
}
"#;
    let schemas = &[metrics_events_window(), severity_alerts_window()];
    let expl = explain_one(input, schemas);

    let resolve = expl.match_expl.resolve.as_ref().expect("resolve");
    assert_eq!(resolve.after, "2m");
    assert_eq!(resolve.clock, "wall");
    assert_eq!(resolve.emit, "once");
    assert_eq!(resolve.hysteresis_percent, None);
    assert_eq!(resolve.steps.len(), 1);

    let output = format!("{}", expl);
    assert!(
        output.contains("resolve: after 2m (wall) emit once"),
        "{output}"
    );
}

/// 未声明 `resolve` / `severity` 的规则：字段为空，且 Display 输出零变化。
#[test]
fn explain_omits_resolve_and_severity_when_absent() {
    let input = r#"
rule plain {
    events { fail : auth_events && action == "failed" }
    match<sip:5m> {
        on event { fail | count >= 3; }
    } -> score(50.0)
    entity(ip, fail.sip)
    yield security_alerts (sip = fail.sip, fail_count = 1, message = "x")
}
"#;
    let schemas = &[auth_events_window(), security_alerts_window()];
    let expl = explain_one(input, schemas);

    assert!(expl.match_expl.resolve.is_none());
    assert!(expl.match_expl.severities.is_empty());

    let output = format!("{}", expl);
    assert!(!output.contains("    resolve:"), "{output}");
    assert!(!output.contains("    severity:"), "{output}");
}

/// 档位覆盖 `info`（level 0）、小数 / 负数字面量、以及 `==` 比较符：
/// 渲染必须原样携带比较符与数值，并按最长档位名对齐。
#[test]
fn explain_renders_severity_levels_and_numeric_thresholds() {
    let input = r#"
rule severity_numbers {
    events { m : metrics_events }
    match<host:1m:fixed> {
        on event { cpu: m.cpu | avg >= 10; }
        resolve after 1m { m.cpu | avg < 10; }
        severity info     when cpu == 0.5
        severity warning  when cpu >= 10.5
        severity critical when cpu >= 90.5
    } -> score(cpu)
    entity(host, m.host)
    yield severity_alerts (
        host = m.host,
        status = @__wfu_status,
        severity = @__wfu_severity,
        value = @__wfu_alert_value,
    )
}
"#;
    let schemas = &[metrics_events_window(), severity_alerts_window()];
    let expl = explain_one(input, schemas);

    let sev = &expl.match_expl.severities;
    assert_eq!(sev.len(), 3);
    assert_eq!(sev[0].name, "info");
    assert_eq!(sev[0].level, 0);
    assert_eq!(sev[0].cmp, "==");
    assert_eq!(sev[0].threshold, "0.5");
    assert_eq!(sev[1].name, "warning");
    assert_eq!(sev[1].level, 1);
    assert_eq!(sev[1].threshold, "10.5");
    assert_eq!(sev[2].name, "critical");
    assert_eq!(sev[2].level, 2);
    assert_eq!(sev[2].threshold, "90.5");

    let output = format!("{}", expl);
    assert!(
        output.contains("      info     (level 0) when cpu == 0.5"),
        "{output}"
    );
    assert!(
        output.contains("      warning  (level 1) when cpu >= 10.5"),
        "{output}"
    );
    assert!(
        output.contains("      critical (level 2) when cpu >= 90.5"),
        "{output}"
    );
}

/// `hysteresis` 与 `wall` 可叠加：explain 必须同时保留两者，且仍不展开
/// 编译期生成的回落谓词。
#[test]
fn explain_renders_hysteresis_with_wall_clock() {
    let input = r#"
rule wall_hysteresis {
    events { m : metrics_events }
    match<host:1m:fixed> {
        on event { cpu: m.cpu | avg >= 80; }
        resolve after 2m hysteresis 10% wall
        severity warning when cpu >= 80
    } -> score(cpu)
    entity(host, m.host)
    yield severity_alerts (host = m.host, status = @__wfu_status, severity = @__wfu_severity, value = @__wfu_alert_value)
}
"#;
    let schemas = &[metrics_events_window(), severity_alerts_window()];
    let expl = explain_one(input, schemas);

    let resolve = expl.match_expl.resolve.as_ref().expect("resolve");
    assert_eq!(resolve.after, "2m");
    assert_eq!(resolve.clock, "wall");
    assert_eq!(resolve.emit, "once");
    assert_eq!(resolve.hysteresis_percent, Some(10.0));
    // The compiler fills `steps` for the sugar form; explain must hide them.
    assert!(!resolve.steps.is_empty());

    let output = format!("{}", expl);
    assert!(
        output.contains("resolve: after 2m (wall) emit once"),
        "{output}"
    );
    assert!(output.contains("hysteresis 10%"), "{output}");
    assert!(!output.contains("recovered when:"), "{output}");
    assert!(output.contains("severity:"), "{output}");
}

#[test]
fn explain_shows_expanded_recovery_line_for_dynamic_hysteresis() {
    // `hysteresis` 形态默认只渲染百分比；当恢复线来自 external 时必须把它展开出来，
    // 否则 explain 里看不出"恢复线是运行期阈值"（warp-fusion#144 点 3）。
    let src = r#"
rule cpu_level {
    events { m : metrics_events }
    let th = to_int(external("wf_rule_threshold", "cpu:WARNING"))
    match<host:1m:fixed> {
        on event { m.cpu | avg > th; }
        resolve after 2m hysteresis 10%
    } -> score(80.0)
    entity(host, m.host)
    yield severity_alerts ( host = m.host )
}
"#;
    let schemas = &[metrics_events_window(), severity_alerts_window()];
    let text = format!("{}", explain_one(src, schemas));
    assert!(
        text.contains("hysteresis 10%"),
        "应保留作者写的百分比:\n{text}"
    );
    assert!(
        text.contains("expanded recovery line") && text.contains("runtime("),
        "应展开静态恢复线（含 runtime 标记）:\n{text}"
    );
}
