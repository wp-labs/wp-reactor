//! Round-2 coverage-fill tests for `executor/close_exec.rs` — the branches
//! `executor/coverage_extra.rs` does not reach:
//!
//! - `build_close_alert` with a **non-constant score** (eval_score path):
//!   numeric field → Ok; non-numeric → error;
//! - entity id: missing plain field → empty string on the per-record path;
//!   non-field expression (function call) → `eval_entity_id` stringify;
//! - coerce `Ok(None)` → optional missing yield field omitted from the record;
//! - `execute_close_direct_batch_columnar` literal **Bool / StringLit** const
//!   columns, and the per-row `stage_yield_cell` error path (untyped object
//!   with a non-finite number passes coerce, fails at export → `failed++`).
use std::sync::Arc;

use std::collections::HashMap;

use wf_lang::ast::{CloseMode, CmpOp, Expr, FieldRef, MatchMode, Measure};
use wf_lang::plan::{
    AggPlan, BindPlan, BranchPlan, EntityPlan, MatchPlan, ResolvePlan, RulePlan, ScorePlan,
    StepPlan, WindowSpec, YieldField, YieldPlan,
};
use wf_lang::{BaseType, FieldType};

use crate::alert::{AlertColumnBuilder, AlertStatus, data_record_to_json_string};
use crate::match_engine::EpisodeResolution;
use crate::match_engine::RuleExecutor;
use crate::match_engine::cep::{CloseOutput, CloseReason, EngineHashMap, StepData, Value};

fn num(n: f64) -> Value {
    Value::Float(n)
}

fn str_val(s: &str) -> Value {
    Value::Str(s.to_string().into())
}

fn simple_key(name: &str) -> FieldRef {
    FieldRef::Simple(name.to_string())
}

fn count_ge(n: f64) -> AggPlan {
    AggPlan {
        transforms: vec![],
        measure: Measure::Count,
        cmp: CmpOp::Ge,
        threshold: Expr::Number(n),
    }
}

fn branch(source: &str, agg: AggPlan) -> BranchPlan {
    BranchPlan {
        label: None,
        source: source.to_string(),
        field: None,
        guard: None,
        agg,
    }
}

fn step(branches: Vec<BranchPlan>) -> StepPlan {
    StepPlan {
        combine: Default::default(),
        branches,
    }
}

fn simple_plan(keys: Vec<FieldRef>, steps: Vec<StepPlan>) -> MatchPlan {
    MatchPlan {
        keys,
        key_exprs: Vec::new(),
        key_map: None,
        key_join: None,
        window_spec: WindowSpec::Sliding(std::time::Duration::from_secs(300)),
        event_steps: steps,
        close_steps: vec![],
        close_mode: CloseMode::Or,
        resolve: None,
        tracked_bind_aliases: std::collections::HashSet::new(),
        tracked_bind_fields: HashMap::new(),
        field_modes: Default::default(),
        tracked_plain_fields: std::collections::HashSet::new(),
        seq: None,
        match_mode: MatchMode::Seq,
        accu: false,
        needs_field_history: false,
        trigger_event_needed: false,
    }
}

fn simple_rule_plan(
    name: &str,
    match_plan: MatchPlan,
    score_expr: Expr,
    entity_type: &str,
    entity_id_expr: Expr,
) -> RulePlan {
    RulePlan {
        meta: Default::default(),
        conv_window: None,
        name: name.to_string(),
        binds: vec![BindPlan {
            alias: "fail".to_string(),
            window: "w".to_string(),
            filter: None,
        }],
        lets: Vec::new(),
        match_plan,
        each_plan: None,
        stats_plan: None,
        joins: vec![],
        r#where: None,
        entity_plan: EntityPlan {
            entity_type: entity_type.to_string(),
            entity_id_expr,
        },
        yield_plan: YieldPlan {
            target: "alerts".to_string(),
            version: None,
            fields: vec![],
        },
        score_plan: ScorePlan { expr: score_expr },
        pattern_origin: None,
        conv_plan: None,
        limits_plan: None,
    }
}

fn close_output(event_step_data: Vec<StepData>, close_step_data: Vec<StepData>) -> CloseOutput {
    CloseOutput {
        episode_start: None,
        rule_name: "r1".to_string(),
        scope_key: vec![str_val("10.0.0.1")],
        close_reason: CloseReason::Timeout,
        event_ok: true,
        close_ok: true,
        close_mode: CloseMode::And,
        event_emitted: false,
        event_step_data,
        close_step_data,
        bind_data: vec![],
        watermark_nanos: 0,
        machine_id: String::new(),
        event_first_time_nanos: 0,
        event_last_time_nanos: 0,
        first_match_time_nanos: None,
        evidence_first_time_nanos: 0,
        evidence_last_time_nanos: 0,
        window_start_time_nanos: 0,
        window_end_time_nanos: 0,
        last_event_nanos: 123,
        row_fields: None,
        row_field_names: None,
        resolved: None,
        severity: None,
    }
}

fn step_data(
    label: Option<&str>,
    measure_value: f64,
    field_values: EngineHashMap<String, Vec<Value>>,
) -> StepData {
    StepData {
        satisfied_branch_index: 0,
        label: label.map(|s| s.to_string()),
        measure_value,
        event_first_time_nanos: None,
        event_last_time_nanos: None,
        collected_values: Vec::new(),
        field_values,
    }
}

/// One event step `fail count >= 1` (label "fail", measure 1.0) + close data.
fn default_close() -> CloseOutput {
    close_output(
        vec![step_data(Some("fail"), 1.0, EngineHashMap::default())],
        vec![],
    )
}

fn default_plan() -> RulePlan {
    simple_rule_plan(
        "r1",
        simple_plan(
            vec![simple_key("sip")],
            vec![step(vec![branch("fail", count_ge(1.0))])],
        ),
        Expr::Number(70.0),
        "ip",
        Expr::Field(FieldRef::Simple("sip".into())),
    )
}

#[test]
fn close_alert_non_constant_score_lanes() {
    // Score from a numeric field (the step label measure) → eval_score Ok.
    let mut plan = default_plan();
    plan.score_plan = ScorePlan {
        expr: Expr::Field(FieldRef::Simple("fail".into())),
    };
    let exec = RuleExecutor::new(plan);
    let rec = exec.execute_close(&default_close()).unwrap().unwrap();
    assert_eq!(rec.score, 1.0);

    // Score from a function call that yields a non-numeric value → error.
    let mut plan = default_plan();
    plan.score_plan = ScorePlan {
        expr: Expr::FuncCall {
            qualifier: None,
            name: "upper".into(),
            args: vec![Expr::Field(FieldRef::Simple("sip".into()))],
        },
    };
    let exec = RuleExecutor::new(plan);
    let err = exec
        .execute_close(&default_close())
        .expect_err("non-numeric score must error");
    assert!(err.to_string().contains("non-numeric"), "{err}");
}

#[test]
fn close_alert_entity_id_lanes() {
    // Missing plain field → empty string (per-record path).
    let mut plan = default_plan();
    plan.entity_plan.entity_id_expr = Expr::Field(FieldRef::Simple("absent".into()));
    let exec = RuleExecutor::new(plan);
    let rec = exec.execute_close(&default_close()).unwrap().unwrap();
    assert_eq!(rec.entity_id, "");

    // Non-field expression → eval_entity_id stringifies the result.
    let mut plan = default_plan();
    plan.entity_plan.entity_id_expr = Expr::FuncCall {
        qualifier: None,
        name: "upper".into(),
        args: vec![Expr::Field(FieldRef::Simple("sip".into()))],
    };
    let exec = RuleExecutor::new(plan);
    let rec = exec.execute_close(&default_close()).unwrap().unwrap();
    assert_eq!(rec.entity_id, "10.0.0.1");
}

#[test]
fn close_alert_omits_optional_missing_yield_field() {
    // A yield typed Float whose source field is absent everywhere: the eval
    // falls back to an empty string, coerce returns Ok(None) → the field is
    // omitted (not an error, not an empty cell).
    let mut plan = default_plan();
    plan.yield_plan.fields = vec![YieldField {
        name: "fv".into(),
        value: Expr::Field(FieldRef::Simple("missing_field".into())),
    }];
    let exec = RuleExecutor::new_with_yield_field_types(
        plan,
        HashMap::from([("fv".into(), FieldType::Base(BaseType::Float))]),
    );
    let rec = exec.execute_close(&default_close()).unwrap().unwrap();
    assert!(
        rec.yield_fields.is_empty(),
        "optional missing field must be omitted, got {:?}",
        rec.yield_fields
    );
}

#[test]
fn close_direct_batch_columnar_literal_bool_and_string_columns() {
    // Bool / StringLit / Number literal yields become batch-constant columns.
    let mut plan = default_plan();
    plan.yield_plan.fields = vec![
        YieldField {
            name: "b".into(),
            value: Expr::Bool(true),
        },
        YieldField {
            name: "s".into(),
            value: Expr::StringLit("lit".into()),
        },
        YieldField {
            name: "n".into(),
            value: Expr::Number(9.0),
        },
    ];
    let exec = RuleExecutor::new(plan);
    assert!(exec.close_plan_columnar_safe());

    let mut builder = AlertColumnBuilder::new(Arc::from("alerts"));
    let stats = exec.execute_close_direct_batch_columnar(&[default_close()], &mut builder, 0);
    assert_eq!(stats.appended, 1);
    assert_eq!(stats.failed, 0);
    assert_eq!(builder.len(), 1);

    let batch = builder.finish();
    let mut records = batch.iter_data_records().collect::<Vec<_>>();
    let record = records.pop().unwrap().unwrap();
    assert_eq!(
        record.get_value("b"),
        Some(&wp_model_core::model::Value::from(true))
    );
    assert_eq!(
        record.get_value("s"),
        Some(&wp_model_core::model::Value::from("lit"))
    );
    // 未声明类型的小整值沿用 Float（|v| < 2^53）。
    assert_eq!(
        record.get_value("n"),
        Some(&wp_model_core::model::Value::from(9.0_f64))
    );
}

#[test]
fn close_direct_batch_columnar_stage_error_marks_row_failed() {
    // An untyped yield whose value is an object containing a non-finite
    // number: coerce passes it through (no type), but export fails at
    // `stage_yield_cell` → `stats.failed` increments and the row is
    // **skipped** (no columns touched, not appended — B1 fix).
    let mut plan = default_plan();
    plan.yield_plan.fields = vec![YieldField {
        name: "obj".into(),
        value: Expr::Field(FieldRef::Simple("risk".into())),
    }];
    // `risk` resolves from close step field_values as an object with NaN.
    let mut fv = EngineHashMap::default();
    fv.insert(
        "risk".to_string(),
        vec![Value::Object(EngineHashMap::from_iter([(
            "score".into(),
            num(f64::NAN),
        )]))],
    );
    let close = close_output(vec![], vec![step_data(Some("c1"), 1.0, fv)]);
    let exec = RuleExecutor::new(plan);

    let mut builder = AlertColumnBuilder::new(Arc::from("alerts"));
    let stats = exec.execute_close_direct_batch_columnar(&[close], &mut builder, 0);
    assert_eq!(stats.failed, 1);
    assert_eq!(stats.appended, 0);
    assert!(builder.is_empty());
}

#[test]
fn resolved_close_emits_lifecycle_contract() {
    // resolve 规则：resolved close 必须产出记录，并携带 __wfu_status /
    // __wfu_episode_*；firing 记录保持既有字段集（缺省即 firing）。
    let mut plan = default_plan();
    plan.match_plan.resolve = Some(ResolvePlan {
        after: std::time::Duration::from_secs(120),
        hysteresis_percent: None,
        steps: vec![],
        emit: wf_lang::ast::FiringEmit::Once,
        clock: Default::default(),
        severities: Vec::new(),
    });
    let exec = RuleExecutor::new(plan);
    assert!(exec.lifecycle_enabled());
    assert!(
        !exec.close_plan_columnar_safe(),
        "resolve 规则回落行式 close"
    );

    let firing = exec
        .execute_close(&default_close())
        .unwrap()
        .expect("普通命中仍产出");
    assert_eq!(firing.lifecycle.status, AlertStatus::Firing);

    let mut close = default_close();
    close.resolved = Some(EpisodeResolution {
        starts_at: 0,
        ends_at: 60_000_000_000,
    });
    let rec = exec
        .execute_close(&close)
        .unwrap()
        .expect("resolved 也产出记录");
    assert_eq!(rec.lifecycle.status, AlertStatus::Resolved);
    let id = rec.lifecycle.episode_id.as_deref().expect("episode id");
    assert_eq!(id.len(), 16, "episode_id 为 16 hex");
    assert_eq!(
        rec.lifecycle.episode_start.as_deref(),
        Some("1970-01-01T00:00:00.000Z")
    );
    assert_eq!(
        rec.lifecycle.episode_end.as_deref(),
        Some("1970-01-01T00:01:00.000Z")
    );

    // 行式契约：resolved 带 4 个字段，firing 不带。
    let firing_json = data_record_to_json_string(&firing.to_data_record().unwrap()).unwrap();
    assert!(
        !firing_json.contains("__wfu_status"),
        "firing 记录保持旧字段集: {firing_json}"
    );
    let resolved_json = data_record_to_json_string(&rec.to_data_record().unwrap()).unwrap();
    assert!(
        resolved_json.contains("\"__wfu_status\":\"resolved\""),
        "{resolved_json}"
    );
    assert!(resolved_json.contains("\"__wfu_episode_id\""));
    assert!(resolved_json.contains("\"__wfu_episode_start_time\""));
    assert!(resolved_json.contains("\"__wfu_episode_end_time\""));

    // 列式契约：同一批中 firing 行不带生命周期字段（列在首条 resolved 时回填），
    // resolved 行带。
    let mut builder = AlertColumnBuilder::new_with_lifecycle(Arc::from("alerts"));
    builder.append_record(&firing).unwrap();
    builder.append_record(&rec).unwrap();
    let batch = builder.finish();
    let rows: Vec<_> = batch.iter_data_records().map(|r| r.unwrap()).collect();
    assert_eq!(rows.len(), 2);
    let row0 = data_record_to_json_string(&rows[0]).unwrap();
    assert!(!row0.contains("__wfu_status"), "firing 行: {row0}");
    let row1 = data_record_to_json_string(&rows[1]).unwrap();
    assert!(row1.contains("\"__wfu_status\":\"resolved\""), "{row1}");
    assert!(row1.contains("\"__wfu_episode_id\""), "{row1}");
    // 行式与列式必须逐字段一致（含字段顺序）——锁住生命周期列的插入位置。
    assert_eq!(
        resolved_json, row1,
        "to_data_record 与 iter_data_records 的 resolved 记录必须一致"
    );

    // 跨批复用回归：`finish()` 把列移走后 builder 长期驻留，下一批必须仍带
    // 生命周期列（否则 flush 后的第二批起会静默丢字段）。
    builder.append_record(&rec).unwrap();
    let batch2 = builder.finish();
    let row = batch2.iter_data_records().next().unwrap().unwrap();
    let json2 = data_record_to_json_string(&row).unwrap();
    assert!(
        json2.contains("\"__wfu_status\":\"resolved\""),
        "跨批仍带生命周期列: {json2}"
    );
}

#[test]
fn episode_id_is_deterministic_and_identity_scoped() {
    // episode_id 是 `(rule, scope_key, starts_at)` 的稳定哈希：消费侧据此把
    // resolved 归并到同一告警身份。同输入必须稳定（重跑/重放一致），任一
    // 分量变化必须换身份（rule / 实体 / 起始桶）。
    let build = super::alert::build_episode_id;
    let scope_a = vec![str_val("host-a")];
    let scope_b = vec![str_val("host-b")];

    let id = build("cpu_level", &scope_a, 1_000);
    assert_eq!(id.len(), 16, "16 hex: {id}");
    assert!(
        id.chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "lowercase hex: {id}"
    );

    // 同输入 → 同 id（跨调用稳定）。
    assert_eq!(id, build("cpu_level", &scope_a, 1_000));
    // 任一分量变化 → 不同 id。
    assert_ne!(id, build("mem_level", &scope_a, 1_000), "rule 变更换身份");
    assert_ne!(id, build("cpu_level", &scope_b, 1_000), "实体变更换身份");
    assert_ne!(id, build("cpu_level", &scope_a, 2_000), "起始桶变更换身份");

    // 值类型不同维度不同：同渲染不同 Value 类型不能碰撞（多列 key 场景）。
    assert_ne!(
        build("r", &[num(1.0)], 0),
        build("r", &[str_val("1")], 0),
        "数值/字符串同 Literal 也必须是不同身份"
    );
    // 多列 key：顺序敏感。
    assert_ne!(
        build("r", &[str_val("a"), str_val("b")], 0),
        build("r", &[str_val("b"), str_val("a")], 0),
        "key 列顺序不同 → 不同身份"
    );
}
