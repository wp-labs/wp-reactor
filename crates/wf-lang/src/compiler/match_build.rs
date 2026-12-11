//! Match 结构编译（compiler/mod.rs 拆件，2026-09-04）：`compile_match`（key/key_map
//! 去重、window、on_event/on_close/seq 步骤）与 join-then-key 路径 A 解析
//! （`resolve_join_key`，镜像 checker K1b/K1c），步骤/分支编译（`compile_step`/
//! `compile_branch`）。Binds/Entity 等其余部件见 rules.rs / clause_build.rs。

use super::*;

use super::clause_build::measure_output_name;
use crate::ast::{BinOp, CmpOp, Expr, StepCombine};
use crate::plan::ResolvePlan;

// ---------------------------------------------------------------------------
// Match
// ---------------------------------------------------------------------------

pub(super) fn compile_match(
    mc: &MatchClause,
    inject_implicit_stage_labels: bool,
    binds: &[BindPlan],
    joins: &[crate::ast::JoinClause],
    schemas: &[WindowSchema],
    lets: &[crate::ast::LetDecl],
) -> MatchPlan {
    let (keys, key_map) = if let Some(ref km) = mc.key_mapping {
        // When key mapping is present, use logical key names as keys
        let logical_names: Vec<FieldRef> = km
            .iter()
            .map(|item| FieldRef::Simple(item.logical_name.clone()))
            .collect();
        // Deduplicate logical names (same logical name maps from multiple sources)
        let mut seen = std::collections::HashSet::new();
        let deduped: Vec<FieldRef> = logical_names
            .into_iter()
            .filter(|f| {
                if let FieldRef::Simple(name) = f {
                    seen.insert(name.clone())
                } else {
                    true
                }
            })
            .collect();
        let key_map_plans: Vec<KeyMapPlan> = km
            .iter()
            .filter_map(|item| {
                if let FieldRef::Qualified(alias, field) = &item.source_field {
                    Some(KeyMapPlan {
                        logical_name: item.logical_name.clone(),
                        source_alias: alias.clone(),
                        source_field: field.clone(),
                    })
                } else {
                    None
                }
            })
            .collect();
        (deduped, Some(key_map_plans))
    } else {
        (mc.keys.clone(), None)
    };

    let key_join = resolve_join_key(&keys, &mc.key_mapping, binds, joins, schemas);

    let event_steps: Vec<StepPlan> = if let Some(chain) = &mc.seq {
        // Chain rules: emit ordered use-steps into event_steps so the existing
        // ordered progression + fire-and-reset machinery drives execution.
        // Negation steps are excluded here (enforced via SeqPlan in L2).
        chain
            .steps
            .iter()
            .filter(|s| !s.neg)
            .map(|s| StepPlan {
                combine: Default::default(),
                branches: vec![compile_branch(
                    &s.branch,
                    inject_implicit_stage_labels,
                    lets,
                )],
            })
            .collect()
    } else {
        mc.on_event
            .iter()
            .map(|s| compile_step(s, inject_implicit_stage_labels, lets))
            .collect()
    };

    let resolve = mc.resolve.as_ref().map(|r| {
        compile_resolve(
            r,
            &mc.severities,
            &event_steps,
            inject_implicit_stage_labels,
            lets,
        )
    });

    MatchPlan {
        keys,
        key_exprs: Vec::new(), // 调用方（compile_regular_rule #83/#80 内联装配）填充
        key_map,
        key_join,
        window_spec: match mc.window_mode {
            WindowMode::Sliding => WindowSpec::Sliding(mc.duration),
            WindowMode::Fixed => WindowSpec::Fixed(mc.duration),
            WindowMode::Session(gap) => WindowSpec::Session(gap),
            WindowMode::Hop { size, slide } => WindowSpec::Hop { size, slide },
        },
        event_steps,
        close_steps: mc
            .on_close
            .as_ref()
            .map(|cb| {
                cb.steps
                    .iter()
                    .map(|s| compile_step(s, inject_implicit_stage_labels, lets))
                    .collect()
            })
            .unwrap_or_default(),
        close_mode: mc
            .on_close
            .as_ref()
            .map(|cb| cb.mode)
            .unwrap_or(CloseMode::Or),
        resolve,
        match_mode: mc.match_mode,
        seq: mc.seq.as_ref().map(|chain| SeqPlan {
            consec: chain.consec,
            skip: match chain.skip {
                SeqSkip::PastLast => SeqSkipPlan::PastLast,
                SeqSkip::ToNext => SeqSkipPlan::ToNext,
            },
            steps: chain
                .steps
                .iter()
                .map(|s| SeqStepPlan {
                    neg: s.neg,
                    within: s.within,
                    branch: compile_branch(&s.branch, inject_implicit_stage_labels, lets),
                })
                .collect(),
        }),
        tracked_bind_aliases: HashSet::new(),
        tracked_bind_fields: std::collections::HashMap::new(),
        field_modes: Default::default(),
        tracked_plain_fields: HashSet::new(),
        accu: mc.accu,
        needs_field_history: false, // set by the caller after binds/joins/yield are known
        trigger_event_needed: false, // set by the caller (compute_trigger_event_needed)
    }
}

/// Resolve a join-then-key (Path A) descriptor for a rule whose match key is a
/// single simple field absent from every driver bind window but present on a
/// snapshot join's right window. Mirrors checker K1b/K1c — compile only runs
/// after semantic checks pass, so `Some` here means the checker accepted it.
///
/// Conservative on unknowns: if any bind window schema can't be found (e.g. a
/// generated pipeline stage window), no join key is produced — the checker
/// rejects join keys in those stages anyway.
fn resolve_join_key(
    keys: &[FieldRef],
    key_mapping: &Option<Vec<crate::ast::KeyMapItem>>,
    binds: &[BindPlan],
    joins: &[crate::ast::JoinClause],
    schemas: &[WindowSchema],
) -> Option<JoinKeyPlan> {
    // v1 constraints (checker enforces; mirror keeps the invariant):
    // exactly one simple key, no key mapping.
    if key_mapping.is_some() {
        return None;
    }
    let [FieldRef::Simple(field)] = keys else {
        return None;
    };

    // Driver field present → ordinary key. Unknown bind schema → conservative
    // None (can't prove the field is absent from the driver).
    for bind in binds {
        let schema = schemas.iter().find(|s| s.name == bind.window)?;
        if schema.fields.iter().any(|f| f.name == *field) {
            return None;
        }
    }

    // Exactly one snapshot join whose target window provides the field.
    let mut found: Vec<(usize, &crate::ast::JoinClause)> = Vec::new();
    for (idx, join) in joins.iter().enumerate() {
        if join.mode != crate::ast::JoinMode::Snapshot {
            continue;
        }
        let Some(schema) = schemas.iter().find(|s| s.name == join.target_window) else {
            continue;
        };
        if schema.fields.iter().any(|f| f.name == *field) {
            found.push((idx, join));
        }
    }
    if found.len() != 1 {
        return None;
    }
    let (join_idx, join) = found[0];

    let cond = join
        .conditions
        .first()
        .expect("checker K1c guarantees exactly one condition for join-key joins");
    let left_field = cond.left.clone();
    let right_key_field = match &cond.right {
        FieldRef::Simple(f) | FieldRef::Qualified(_, f) | FieldRef::Bracketed(_, f) => f.clone(),
        // checker rejects nested join-condition paths — defensive: no silent
        // empty key field (an empty key_field would make every join miss).
        _ => return None,
    };
    Some(JoinKeyPlan {
        join_idx,
        right_window: join.target_window.clone(),
        left_field,
        right_key_field,
        right_field: field.clone(),
        key_name: field.clone(),
    })
}

fn compile_step(
    step: &crate::ast::MatchStep,
    inject_implicit_stage_labels: bool,
    lets: &[crate::ast::LetDecl],
) -> StepPlan {
    StepPlan {
        branches: step
            .branches
            .iter()
            .map(|b| compile_branch(b, inject_implicit_stage_labels, lets))
            .collect(),
        combine: step.combine,
    }
}

fn compile_branch(
    branch: &crate::ast::StepBranch,
    inject_implicit_stage_labels: bool,
    lets: &[crate::ast::LetDecl],
) -> BranchPlan {
    BranchPlan {
        label: branch.label.clone().or_else(|| {
            if inject_implicit_stage_labels {
                Some(measure_output_name(branch.pipe.measure).to_string())
            } else {
                None
            }
        }),
        source: branch.source.clone(),
        field: branch.field.clone(),
        guard: branch.guard.clone(),
        agg: AggPlan {
            transforms: branch.pipe.transforms.clone(),
            measure: branch.pipe.measure,
            cmp: branch.pipe.cmp,
            // 规则级 `let` 内联（issue #101，与 checker 同机制）：常量折叠为字面量；
            // external-pure 的 `let` 展开为 RHS（运行期槽位，#142）。未内联的引用
            // 会永不满足，因此两端必须用同一个内联入口。
            threshold: crate::ast::inline_threshold_lets(&branch.pipe.threshold, lets),
        },
    }
}

// ---------------------------------------------------------------------------
// Resolve（告警生命周期）
// ---------------------------------------------------------------------------

/// `resolve after ...` → [`ResolvePlan`]。`hysteresis` 形态在此展开为显式步骤。
fn compile_resolve(
    r: &crate::ast::ResolveClause,
    tiers: &[crate::ast::SeverityTier],
    event_steps: &[StepPlan],
    inject_implicit_stage_labels: bool,
    lets: &[crate::ast::LetDecl],
) -> ResolvePlan {
    let steps = if let Some(pct) = r.hysteresis_percent {
        vec![expand_hysteresis(event_steps, pct)]
    } else {
        r.steps
            .iter()
            .map(|s| compile_step(s, inject_implicit_stage_labels, lets))
            .collect()
    };
    ResolvePlan {
        after: r.after,
        hysteresis_percent: r.hysteresis_percent,
        steps,
        emit: r.emit,
        clock: r.clock,
        severities: compile_severities(tiers, event_steps),
    }
}

/// 把 `severity <name> when <label> ...` 解析到具体的 `on event` 步骤/分支。
///
/// checker 保证标签存在且唯一；这里对未命中标签做防御（`step_index = MAX`），
/// 运行时遇到越界索引一律视为“无分档”，不会 panic。
fn compile_severities(
    tiers: &[crate::ast::SeverityTier],
    event_steps: &[StepPlan],
) -> Vec<crate::plan::SeverityPlan> {
    tiers
        .iter()
        .map(|t| {
            let found = event_steps.iter().enumerate().find_map(|(si, step)| {
                step.branches
                    .iter()
                    .position(|b| b.label.as_deref() == Some(t.label.as_str()))
                    .map(|bi| (si, bi, step.branches[bi].agg.measure))
            });
            let (step_index, branch_index, measure) =
                found.unwrap_or((usize::MAX, usize::MAX, crate::ast::Measure::Count));
            crate::plan::SeverityPlan {
                name: t.name.clone(),
                level: crate::severity::severity_level(&t.name).unwrap_or(0),
                label: t.label.clone(),
                step_index,
                branch_index,
                measure,
                cmp: t.cmp,
                threshold: t.threshold,
            }
        })
        .collect()
}

/// `hysteresis <pct>%` 展开：镜像唯一 fire 步骤并翻转比较符 / 缩放阈值。
///
/// checker R4 保证：恰好一个 `on event` 步骤、单分支、无 `guard`、阈值为数值字面量。
fn expand_hysteresis(event_steps: &[StepPlan], pct: f64) -> StepPlan {
    let mut step = event_steps.first().cloned().unwrap_or_else(|| {
        debug_assert!(
            false,
            "checker R4 guarantees an on-event step for hysteresis"
        );
        StepPlan {
            branches: Vec::new(),
            combine: StepCombine::Or,
        }
    });
    let fraction = pct / 100.0;
    for branch in &mut step.branches {
        let (cmp, factor) = match branch.agg.cmp {
            // 上界条件：回落到 threshold*(1-h) 以下
            CmpOp::Gt => (CmpOp::Le, 1.0 - fraction),
            CmpOp::Ge => (CmpOp::Lt, 1.0 - fraction),
            // 下界条件：回升到 threshold*(1+h) 以上
            CmpOp::Lt => (CmpOp::Ge, 1.0 + fraction),
            CmpOp::Le => (CmpOp::Gt, 1.0 + fraction),
            // 相等类比较没有单调迟滞（checker R4 拒绝）。
            CmpOp::Eq | CmpOp::Ne => continue,
        };
        // 常量（含 `let TH = 8`）⇒ 编译期算出字面量，与引入动态阈值前逐字节一致；
        // external-pure 动态阈值 ⇒ 留成 `thr * factor` 表达式（运行期由槽位提供，
        // warp-fusion#144 点 3）。两者都不是则由 checker 拒绝。
        let scaled = match crate::const_fold::try_eval_expr_to_f64(&branch.agg.threshold) {
            Some(v) => Expr::Number(v * factor),
            None if crate::const_fold::is_dynamic_threshold(&branch.agg.threshold) => Expr::BinOp {
                op: BinOp::Mul,
                left: Box::new(branch.agg.threshold.clone()),
                right: Box::new(Expr::Number(factor)),
            },
            None => {
                debug_assert!(false, "checker R4 guarantees a scalable threshold");
                continue;
            }
        };
        branch.agg.cmp = cmp;
        branch.agg.threshold = scaled;
    }
    // 恢复条件是触发条件的**补**：`&&`（且）的补是 `||`（或），反之亦然。
    step.combine = match step.combine {
        StepCombine::And => StepCombine::Or,
        StepCombine::Or => StepCombine::And,
    };
    step
}
