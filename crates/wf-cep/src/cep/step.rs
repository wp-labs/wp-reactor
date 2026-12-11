use std::collections::{HashSet, VecDeque};
use std::sync::atomic::AtomicU64;

use wf_lang::ast::{BinOp, CmpOp, Expr, FieldSelector, Measure, StepCombine, Transform};
use wf_lang::plan::{AggPlan, StepPlan};

use super::eval::{cmp::numeric_cmp, eval_expr_ext, try_eval_expr_to_f64, try_eval_expr_to_value};
use super::key::ValueKey;
use super::state::{AliasState, BranchState, StepState};
use super::types::{EngineHashMap, FieldSource, RollingStats, StepProgress, Value, WindowLookup};
use crate::masks::GuardMasks;
use crate::value_extract::value_to_f64;

// ---------------------------------------------------------------------------
// Step evaluation
// ---------------------------------------------------------------------------

pub(super) struct StepEvaluationInput<'a, E: FieldSource> {
    pub alias: &'a str,
    pub event: &'a E,
    pub event_time_nanos: i64,
    pub windows: Option<&'a dyn WindowLookup>,
    pub progress: Option<StepProgressCapture<'a>>,
    /// Index of the step within `match_plan.event_steps` (for guard-mask lookup).
    pub step_index: usize,
    /// Row index within the current batch (for guard-mask lookup).
    pub row: usize,
    /// Precomputed columnar branch-guard masks, when the runtime supplied them.
    pub masks: Option<&'a GuardMasks>,
    /// 收集 collected_values（L3 序列函数经 ctx `_step_{i}_values` 读取）。
    /// gate = `plan.needs_field_history`（编译器：L3/close 非键读取/join/多
    /// bind 置 true；q6 等单 bind avg 规则为 false——每事件 push + StepData
    /// clone 是纯浪费，2026-08-23 F9）。
    pub collect_step_values: bool,
}

#[derive(Clone, Copy)]
pub(super) struct StepProgressCapture<'a> {
    pub rule_name: &'a str,
    pub scope_key: &'a [Value],
    pub machine_id: &'a str,
    pub step_index: usize,
}

/// Evaluate all branches in a step and optionally capture progress details.
pub(super) fn evaluate_step_with_progress<E: FieldSource>(
    input: StepEvaluationInput<'_, E>,
    step_plan: &StepPlan,
    step_state: &mut StepState,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> (Option<(usize, f64)>, Option<StepProgress>) {
    // `&&`（区间/多谓词）：所有分支同时满足才算本 step 满足。与 `||` 的
    // “首个满足即返回”不同，这里必须先把每个分支都累积/判定完（不能提前返回，
    // 否则后续分支漏掉本事件）。
    if step_plan.combine == StepCombine::And {
        return evaluate_and_step(input, step_plan, step_state, baselines);
    }
    let mut progress = None;
    let mut threshold_checked_branches = 0usize;
    for (branch_idx, branch) in step_plan.branches.iter().enumerate() {
        // Source must match alias
        if branch.source != input.alias {
            continue;
        }

        // Guard check
        if let Some(guard) = &branch.guard {
            let guard_ok = match input
                .masks
                .and_then(|m| m.event_value(input.step_index, branch_idx, input.row))
            {
                Some(ok) => ok,
                None => matches!(
                    eval_expr_ext(guard, input.event, input.windows, baselines),
                    Some(Value::Bool(true))
                ),
            };
            if !guard_ok {
                continue;
            }
        }

        // Extract field value (for aggregation)
        let field_value = extract_branch_field(input.event, &branch.field);

        let bs = &mut step_state.branch_states[branch_idx];

        // Apply transforms (Distinct dedup)
        if !apply_transforms(&branch.agg.transforms, &field_value, bs) {
            continue; // filtered out by transform (e.g. duplicate in distinct)
        }
        threshold_checked_branches += 1;

        record_evidence_time(bs, input.event_time_nanos);

        // Update measure accumulators
        update_measure(&branch.agg.measure, &field_value, bs);

        // Collect raw values for L3 functions（collect_set/list、first/last、
        // stddev/percentile）——仅在编译期判定需要时（L3 表达式 / close 非键
        // 读取 / join / 多 bind → needs_field_history=true）。q6 等规则跳过
        // 每事件 VecDeque push + StepData/MatchedContext 的 collected clone。
        if input.collect_step_values
            && let Some(val) = &field_value
        {
            bs.push_collected(val.clone());
        }

        // Check threshold
        let satisfied = check_threshold(&branch.agg, bs);
        let measure_val = if input.progress.is_some() || satisfied {
            compute_measure(&branch.agg.measure, bs)
        } else {
            0.0
        };

        if let Some(progress_capture) = input.progress {
            let branch_progress = StepProgress {
                rule_name: progress_capture.rule_name.to_string(),
                scope_key: progress_capture.scope_key.to_vec(),
                machine_id: progress_capture.machine_id.to_string(),
                step_index: progress_capture.step_index,
                branch_index: branch_idx,
                step_label: branch.label.clone(),
                branch_source: branch.source.clone(),
                threshold_checked_branches,
                measure_value: measure_val,
                cmp: cmp_symbol(branch.agg.cmp).to_string(),
                threshold: expr_debug_string(&branch.agg.threshold),
                satisfied,
                instances: 0,
            };
            if satisfied {
                return (Some((branch_idx, measure_val)), Some(branch_progress));
            }
            progress = Some(branch_progress);
        }
        if satisfied {
            return (Some((branch_idx, measure_val)), progress);
        }
    }
    (None, progress)
}

/// `&&` 步骤：所有分支同时满足才算满足。
///
/// 与 `||` 不同，这里**必须**把每个匹配当前 alias 的分支都累积再判定（不能
/// 首个满足就返回，否则后续分支漏掉本事件）。
///
/// 每个分支的满足判定始终基于**它自己的累积状态**：当前事件不喂这个分支（别名
/// 不匹配 / guard 为假 / `distinct` 去重）时，仍用已累积状态判定（语义是「窗口
/// 内所有谓词同时成立」，而不是「本事件同时喂满所有分支」）。返回首个满足分支
/// 的 (索引, 度量)，供 `StepData`/yield 使用（区间场景各分支度量相同）。
fn evaluate_and_step<E: FieldSource>(
    input: StepEvaluationInput<'_, E>,
    step_plan: &StepPlan,
    step_state: &mut StepState,
    baselines: &mut EngineHashMap<String, RollingStats>,
) -> (Option<(usize, f64)>, Option<StepProgress>) {
    let mut progress = None;
    let mut threshold_checked_branches = 0usize;
    let mut first_satisfied: Option<(usize, f64)> = None;
    let mut all_satisfied = true;

    for (branch_idx, branch) in step_plan.branches.iter().enumerate() {
        // 先尝试把本事件喂给这个分支（别名匹配 + guard 通过 + 未被 distinct 去重）。
        if branch.source == input.alias {
            let guard_ok = match &branch.guard {
                None => true,
                Some(guard) => match input
                    .masks
                    .and_then(|m| m.event_value(input.step_index, branch_idx, input.row))
                {
                    Some(ok) => ok,
                    None => matches!(
                        eval_expr_ext(guard, input.event, input.windows, baselines),
                        Some(Value::Bool(true))
                    ),
                },
            };
            if guard_ok {
                let field_value = extract_branch_field(input.event, &branch.field);
                let bs = &mut step_state.branch_states[branch_idx];
                if apply_transforms(&branch.agg.transforms, &field_value, bs) {
                    threshold_checked_branches += 1;
                    record_evidence_time(bs, input.event_time_nanos);
                    update_measure(&branch.agg.measure, &field_value, bs);
                    if input.collect_step_values
                        && let Some(val) = &field_value
                    {
                        bs.push_collected(val.clone());
                    }
                }
                // distinct 去重时本事件不累加，但下面的累积状态判定仍然适用。
            }
        }

        // 无论本事件是否喂到，都用累积状态判定（未喂时就是上一次的累积值）。
        let bs = &step_state.branch_states[branch_idx];
        let satisfied = check_threshold(&branch.agg, bs);
        let measure_val = if input.progress.is_some() || satisfied {
            compute_measure(&branch.agg.measure, bs)
        } else {
            0.0
        };
        if let Some(progress_capture) = input.progress {
            progress = Some(StepProgress {
                rule_name: progress_capture.rule_name.to_string(),
                scope_key: progress_capture.scope_key.to_vec(),
                machine_id: progress_capture.machine_id.to_string(),
                step_index: progress_capture.step_index,
                branch_index: branch_idx,
                step_label: branch.label.clone(),
                branch_source: branch.source.clone(),
                threshold_checked_branches,
                measure_value: measure_val,
                cmp: cmp_symbol(branch.agg.cmp).to_string(),
                threshold: expr_debug_string(&branch.agg.threshold),
                satisfied,
                instances: 0,
            });
        }
        if satisfied {
            if first_satisfied.is_none() {
                first_satisfied = Some((branch_idx, measure_val));
            }
        } else {
            all_satisfied = false;
        }
    }

    if all_satisfied {
        (first_satisfied, progress)
    } else {
        (None, progress)
    }
}

fn expr_debug_string(expr: &Expr) -> String {
    match expr {
        Expr::Number(value) => value.to_string(),
        Expr::StringLit(value) => format!("{value:?}"),
        Expr::Bool(value) => value.to_string(),
        Expr::Neg(inner) => format!("-{}", expr_debug_atom(inner)),
        Expr::Not(inner) => format!("not {}", expr_debug_atom(inner)),
        Expr::BinOp { op, left, right } if is_arithmetic(*op) => {
            format!(
                "{} {} {}",
                expr_debug_atom(left),
                binop_symbol(*op),
                expr_debug_atom(right)
            )
        }
        _ => format!("{expr:?}"),
    }
}

fn expr_debug_atom(expr: &Expr) -> String {
    match expr {
        Expr::Number(_) | Expr::StringLit(_) | Expr::Bool(_) | Expr::Neg(_) | Expr::Not(_) => {
            expr_debug_string(expr)
        }
        Expr::BinOp { .. } => format!("({})", expr_debug_string(expr)),
        _ => format!("{expr:?}"),
    }
}

fn is_arithmetic(op: BinOp) -> bool {
    matches!(
        op,
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod
    )
}

fn binop_symbol(op: BinOp) -> &'static str {
    match op {
        BinOp::Add => "+",
        BinOp::Sub => "-",
        BinOp::Mul => "*",
        BinOp::Div => "/",
        BinOp::Mod => "%",
        _ => "?",
    }
}

fn cmp_symbol(cmp: wf_lang::ast::CmpOp) -> &'static str {
    match cmp {
        wf_lang::ast::CmpOp::Eq => "==",
        wf_lang::ast::CmpOp::Ne => "!=",
        wf_lang::ast::CmpOp::Lt => "<",
        wf_lang::ast::CmpOp::Gt => ">",
        wf_lang::ast::CmpOp::Le => "<=",
        wf_lang::ast::CmpOp::Ge => ">=",
        _ => "?",
    }
}

pub(super) fn record_evidence_time(bs: &mut BranchState, event_time_nanos: i64) {
    match bs.event_first_time_nanos {
        Some(first) if first <= event_time_nanos => {}
        _ => bs.event_first_time_nanos = Some(event_time_nanos),
    }
    match bs.event_last_time_nanos {
        Some(last) if last >= event_time_nanos => {}
        _ => bs.event_last_time_nanos = Some(event_time_nanos),
    }
}

#[allow(dead_code)] // 保留旧签名（测试/兼容），生产走 `_with_modes`
pub(super) fn collect_event_fields<E: FieldSource>(
    event: &E,
    bs: &mut BranchState,
    tracked_fields: Option<&HashSet<String>>,
    tracked_plain_fields: &HashSet<String>,
    branch_field: Option<&FieldSelector>,
) {
    collect_event_fields_with_modes(
        event,
        bs,
        tracked_fields,
        tracked_plain_fields,
        branch_field,
        None,
    )
}

/// [`collect_event_fields`] 的字段模式版：`modes` = 该别名的
/// `alias → field → FieldMode`（缺省/未命中 = `Series`，保持旧行为）。
pub(super) fn collect_event_fields_with_modes<E: FieldSource>(
    event: &E,
    bs: &mut BranchState,
    tracked_fields: Option<&HashSet<String>>,
    tracked_plain_fields: &HashSet<String>,
    branch_field: Option<&FieldSelector>,
    modes: Option<&std::collections::HashMap<String, wf_lang::plan::FieldMode>>,
) {
    if let Some(fields) = tracked_fields {
        for field_name in fields {
            push_event_field_with_mode(event, bs, field_name, mode_of(modes, field_name));
        }
        // 无别名字段（`FieldRef::Simple`）走旧路径：可能被 L3 函数引用
        // （`first(x)`），保守维持 `Series`。
        for field_name in tracked_plain_fields {
            push_event_field_with_mode(event, bs, field_name, wf_lang::plan::FieldMode::Series);
        }
        if let Some(field_name) = selected_field_name(branch_field)
            && !fields.contains(field_name)
            && !tracked_plain_fields.contains(field_name)
        {
            push_event_field_with_mode(event, bs, field_name, mode_of(modes, field_name));
        }
    } else {
        // No tracked set: collect every non-null field. `field_names` covers the
        // whole schema/map; null/missing cells read `None` and are skipped, which
        // matches the eager path (batch_to_events drops nulls from the map).
        for field_name in event.field_names() {
            if let Some(value) = event.field_value(field_name) {
                bs.push_field_value_mode(field_name, value, mode_of(modes, field_name));
            }
        }
    }
}

fn mode_of(
    modes: Option<&std::collections::HashMap<String, wf_lang::plan::FieldMode>>,
    field_name: &str,
) -> wf_lang::plan::FieldMode {
    modes
        .and_then(|m| m.get(field_name))
        .copied()
        .unwrap_or(wf_lang::plan::FieldMode::Series)
}

#[allow(dead_code)]
fn push_event_field<E: FieldSource>(event: &E, bs: &mut BranchState, field_name: &str) {
    push_event_field_with_mode(event, bs, field_name, wf_lang::plan::FieldMode::Series);
}

fn push_event_field_with_mode<E: FieldSource>(
    event: &E,
    bs: &mut BranchState,
    field_name: &str,
    mode: wf_lang::plan::FieldMode,
) {
    if let Some(value) = event.field_value(field_name) {
        bs.push_field_value_mode(field_name, value, mode);
    }
}

fn selected_field_name(field: Option<&FieldSelector>) -> Option<&str> {
    match field {
        Some(FieldSelector::Dot(name)) | Some(FieldSelector::Bracket(name)) => Some(name.as_str()),
        _ => None,
    }
}

/// Maximum number of values retained per field in alias/branch field history.
///
/// `collect_alias_event` / `collect_event_fields` / `update_measure`
/// accumulate field values across matching events. Without a cap this grows
/// unboundedly on high-volume windows (e.g. 30k events × N fields), risking OOM.
/// We keep a recent sample per field, which:
/// - preserves yield field resolution (`e.dip` reads `.last()`, always present)
/// - keeps L3 collection functions such as `collect_set(e.event_id)` bounded.
///
/// `stat.count(window_event(alias))` counts all accepted alias events. Collection
/// functions over alias fields can therefore return fewer values than the count
/// for large windows or duplicate field values. 序列首值是窗内最早样本
/// （被裁剪丢弃的首值由 `PinnedFirst` 钉扎，warp-fusion#100），序列长度上界
/// 1025 = 首值 + 最多 1024 个最近样本。Close-step threshold evaluation
/// (count/sum/min/max/distinct) uses separate accumulators and is not affected by
/// this cap.
pub(super) const MAX_TRACKED_FIELD_VALUES: usize = 1024;

/// 每个字段历史序列的**字节**上限（`FieldMode::Series`）。
///
/// 条数上限（1024）无法约束大字段：`http_request_body` / `object` 类字段单值
/// 可达 KB~几十 KB，1024 条就可能是几十 MB/字段/实例。字节预算与条数上限
/// 同时生效，谁先到谁触发裁剪（至少保留 1 个值）。
pub(super) const MAX_TRACKED_FIELD_BYTES: usize = 64 * 1024;

/// Push `value` onto `values`, trimming to the most recent
/// `MAX_TRACKED_FIELD_VALUES` entries.
///
/// Returns the value dropped by this call (`None` when no trim happened).
/// 调用方必须把返回的首个被丢弃值交给 `PinnedFirst` 钉扎（warp-fusion#100），
/// 否则 `first()` 会随窗口增长漂移——工程上应调 `BranchState::push_collected` /
/// `push_field_value`（已封装钉扎），不要直接调本函数。
///
/// 环形维护（VecDeque push_back + pop_front 均 O(1)）：旧实现用 `Vec::drain(..1)`
/// 每次把剩余元素整体 memmove 左移（drain 后 len=1024，下一次 push 又触发 drain）——
/// 每 push 一次 O(1024) 搬运。q15 每事件 8 个 distinct branch 收集 → 每事件
/// 8×32KB memmove，占 q15 CPU 的 88%（macOS sample 2026-08-22 实测，q15 10M
/// EPS 37k 的主因）。
#[must_use = "被裁减掉的首值必须交给 PinnedFirst 钉扎（warp-fusion#100）"]
#[allow(dead_code)] // 现由 `push_collected`/`push_capped_field` 内联实现；保留给测试与外部复用
pub(super) fn push_capped(values: &mut VecDeque<Value>, value: Value) -> Option<Value> {
    values.push_back(value);
    if values.len() > MAX_TRACKED_FIELD_VALUES {
        return values.pop_front(); // O(1)：保留最近 MAX 个（与旧 drain 语义一致）
    }
    None
}

#[allow(dead_code)] // 保留旧签名（测试/兼容），生产走 `_with_modes`
pub(super) fn collect_alias_event<E: FieldSource>(
    event: &E,
    alias_state: &mut AliasState,
    tracked_fields: Option<&HashSet<String>>,
) {
    collect_alias_event_with_modes(event, alias_state, tracked_fields, None)
}

/// [`collect_alias_event`] 的字段模式版（见 [`collect_event_fields_with_modes`]）。
pub(super) fn collect_alias_event_with_modes<E: FieldSource>(
    event: &E,
    alias_state: &mut AliasState,
    tracked_fields: Option<&HashSet<String>>,
    modes: Option<&std::collections::HashMap<String, wf_lang::plan::FieldMode>>,
) {
    alias_state.count += 1;
    if let Some(fields) = tracked_fields {
        for field_name in fields {
            if let Some(value) = event.field_value(field_name.as_str()) {
                alias_state.push_field_value_mode(
                    field_name.as_str(),
                    value,
                    mode_of(modes, field_name),
                );
            }
        }
    } else {
        for field_name in event.field_names() {
            if let Some(value) = event.field_value(field_name) {
                alias_state.push_field_value_mode(field_name, value, mode_of(modes, field_name));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Branch field extraction
// ---------------------------------------------------------------------------

pub(super) fn extract_branch_field<E: FieldSource>(
    event: &E,
    field: &Option<FieldSelector>,
) -> Option<Value> {
    match field {
        Some(FieldSelector::Dot(name)) | Some(FieldSelector::Bracket(name)) => {
            event.field_value(name.as_str())
        }
        Some(_) => None,
        None => None,
    }
}

// ---------------------------------------------------------------------------
// Transform application
// ---------------------------------------------------------------------------

/// Apply transforms. Returns `false` if the event should be skipped
/// (e.g. duplicate value in a Distinct pipeline).
pub(super) fn apply_transforms(
    transforms: &[Transform],
    field_value: &Option<Value>,
    bs: &mut BranchState,
) -> bool {
    for t in transforms {
        if t == &Transform::Distinct {
            let key = match field_value {
                Some(v) => ValueKey::from_value(v),
                None => return false,
            };
            if !bs
                .distinct_set
                .get_or_insert_with(|| Box::new(crate::value::EngineHashSet::default()))
                .insert(key)
            {
                return false; // duplicate
            }
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Measure update & computation
// ---------------------------------------------------------------------------

pub(super) fn update_measure(measure: &Measure, field_value: &Option<Value>, bs: &mut BranchState) {
    let fval = field_value.as_ref().and_then(value_to_f64);

    match measure {
        Measure::Count => {
            bs.count += 1;
        }
        Measure::Sum => {
            if let Some(v) = fval {
                bs.sum += v;
            }
        }
        Measure::Avg => {
            if let Some(v) = fval {
                bs.avg_sum += v;
                bs.avg_count += 1;
            }
        }
        Measure::Min => {
            update_extreme(fval, field_value, &mut bs.min, &mut bs.min_val, true);
        }
        Measure::Max => {
            update_extreme(fval, field_value, &mut bs.max, &mut bs.max_val, false);
        }
        _ => {} // unknown measure — no-op
    }
}

/// Update numeric extreme + Value-based extreme in one shot.
fn update_extreme(
    fval: Option<f64>,
    field_value: &Option<Value>,
    num_acc: &mut f64,
    val_acc: &mut Option<Box<Value>>,
    is_min: bool,
) {
    if let Some(v) = fval
        && ((is_min && v < *num_acc) || (!is_min && v > *num_acc))
    {
        *num_acc = v;
    }
    if let Some(val) = field_value {
        let replace = match val_acc.as_deref() {
            None => true,
            Some(cur) => {
                let ord = value_ordering(val, cur);
                if is_min { ord.is_lt() } else { ord.is_gt() }
            }
        };
        if replace {
            *val_acc = Some(Box::new(val.clone()));
        }
    }
}

pub(super) fn compute_measure(measure: &Measure, bs: &BranchState) -> f64 {
    match measure {
        Measure::Count => bs.count as f64,
        Measure::Sum => bs.sum,
        Measure::Avg => {
            if bs.avg_count == 0 {
                0.0
            } else {
                bs.avg_sum / bs.avg_count as f64
            }
        }
        Measure::Min => bs.min,
        Measure::Max => bs.max,
        _ => 0.0, // unknown measure
    }
}

/// Unified threshold check for a branch's aggregation plan.
///
/// Strategy:
/// 1. Try `try_eval_expr_to_f64` on the threshold expression.
///    - If it succeeds AND the numeric measure value is usable → f64 compare.
/// 2. For min/max where the numeric path gives ±INF (non-numeric field)
///    OR the threshold is non-constant → fall back to Value-based comparison.
/// 3. If neither path resolves, the check returns `false` (not satisfied).
pub(super) fn check_threshold(agg: &AggPlan, bs: &BranchState) -> bool {
    check_threshold_with_slot(agg, bs, bs.threshold_slot.as_deref())
}

/// 同 [`check_threshold`]，但显式传入阈值槽位。
///
/// `resolve` 步骤复用**事件步的累加器**（不另建累加器，换 per-event 零成本），
/// 因此那里的 `bs.threshold_slot` 是**触发线**的槽位；恢复线必须按它自己的
/// 阈值表达式另查一个（warp-fusion#144 review 发现：否则恢复线会读到触发线的值）。
pub(super) fn check_threshold_with_slot(
    agg: &AggPlan,
    bs: &BranchState,
    slot: Option<&AtomicU64>,
) -> bool {
    let measure_f64 = compute_measure(&agg.measure, bs);

    // 动态阈值（docs/design/dynamic-thresholds.md）：槽位在实例创建时解析，
    // 这里只做一次 `relaxed` load——不经过 external()、不取锁、不分配。
    // 槽位未装配（hand-built plan / bootstrap 未跑）时退化成旧行为（恒不满足）。
    if let Some(slot) = slot {
        let threshold_f64 = crate::thresholds::load(slot);
        return match agg.measure {
            // 非数值字段的 min/max：数值累加器是 ±INF，与常量路径一样退回值比较。
            Measure::Min | Measure::Max if !measure_f64.is_finite() => {
                let threshold_val = Value::Float(threshold_f64);
                let binding = match agg.measure {
                    Measure::Min => bs.min_val.as_deref(),
                    _ => bs.max_val.as_deref(),
                };
                binding.is_some_and(|val| compare_value_threshold(agg.cmp, val, &threshold_val))
            }
            _ => numeric_cmp(agg.cmp, measure_f64, threshold_f64),
        };
    }

    // Fast path: threshold is a constant numeric expression
    if let Some(threshold_f64) = try_eval_expr_to_f64(&agg.threshold) {
        match agg.measure {
            Measure::Min | Measure::Max if !measure_f64.is_finite() => {
                // Numeric accumulator is ±INF → non-numeric field, fall through
                // to value-based path below
            }
            _ => return numeric_cmp(agg.cmp, measure_f64, threshold_f64),
        }
    }

    // Value-based path: needed for min/max on non-numeric fields,
    // or when threshold expression is non-constant.
    match agg.measure {
        Measure::Min => {
            if let (Some(val), Some(threshold_val)) = (
                bs.min_val.as_deref(),
                try_eval_expr_to_value(&agg.threshold),
            ) {
                compare_value_threshold(agg.cmp, val, &threshold_val)
            } else {
                false
            }
        }
        Measure::Max => {
            if let (Some(val), Some(threshold_val)) = (
                bs.max_val.as_deref(),
                try_eval_expr_to_value(&agg.threshold),
            ) {
                compare_value_threshold(agg.cmp, val, &threshold_val)
            } else {
                false
            }
        }
        _ => {
            // count/sum/avg with a non-constant threshold (e.g. field ref):
            // cannot evaluate — treat as unsatisfied rather than silently
            // comparing against 0.0
            //
            // WFL 侧已由 checker 在编译期拒绝这类阈值（warp-fusion#101，判据与
            // `wf_lang::const_fold` 共用）；这里是 hand-built `AggPlan` 的兜底语义。
            false
        }
    }
}

// ---------------------------------------------------------------------------
// Comparison
// ---------------------------------------------------------------------------

/// Ordering for Value (used by min/max on orderable fields).
/// Number/Int < Str < Bool < Array < Object for cross-type (shouldn't happen in practice).
///
/// 数值域统一：`Int` 与 `Float` 同序（`|i| < 2^53` 时同一逻辑值）；`Int` 对 `Int`
/// 走精确整数比较（见 [`Value::Int`] 文档）。
fn value_ordering(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Int(x), Value::Float(y)) => (*x as f64)
            .partial_cmp(y)
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::Float(x), Value::Int(y)) => x
            .partial_cmp(&(*y as f64))
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::Str(x), Value::Str(y)) => x.cmp(y),
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Array(x), Value::Array(y)) => x.len().cmp(&y.len()),
        (Value::Object(x), Value::Object(y)) => x.len().cmp(&y.len()),
        // Cross-type: Number/Int < Str < Bool < Array < Object
        (Value::Float(_) | Value::Int(_), _) => std::cmp::Ordering::Less,
        (_, Value::Float(_) | Value::Int(_)) => std::cmp::Ordering::Greater,
        (Value::Str(_), _) => std::cmp::Ordering::Less,
        (_, Value::Str(_)) => std::cmp::Ordering::Greater,
        (Value::Bool(_), _) => std::cmp::Ordering::Less,
        (_, Value::Bool(_)) => std::cmp::Ordering::Greater,
        (Value::Array(_), Value::Object(_)) => std::cmp::Ordering::Less,
        (Value::Object(_), Value::Array(_)) => std::cmp::Ordering::Greater,
    }
}

/// Compare a Value against a threshold Value using CmpOp.
/// Returns `false` for cross-type comparisons (e.g. Str vs Number)
/// to prevent false positives from the arbitrary cross-type ordering.
fn compare_value_threshold(cmp: CmpOp, val: &Value, threshold: &Value) -> bool {
    let same_type = matches!(
        (val, threshold),
        (
            Value::Float(_) | Value::Int(_),
            Value::Float(_) | Value::Int(_)
        ) | (Value::Str(_), Value::Str(_))
            | (Value::Bool(_), Value::Bool(_))
    );
    if !same_type {
        return false;
    }
    let ord = value_ordering(val, threshold);
    match cmp {
        CmpOp::Eq => ord.is_eq(),
        CmpOp::Ne => !ord.is_eq(),
        CmpOp::Lt => ord.is_lt(),
        CmpOp::Gt => ord.is_gt(),
        CmpOp::Le => ord.is_le(),
        CmpOp::Ge => ord.is_ge(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::super::state::{AliasState, BranchState};
    use super::super::types::Event;
    use super::super::types::Value;
    use super::*;

    fn event_with(field: &str, value: i64) -> Event {
        let mut fields = EngineHashMap::default();
        fields.insert(field.to_string().into(), Value::Float(value as f64));
        Event { fields }
    }

    #[test]
    fn collect_alias_event_caps_field_values_and_keeps_most_recent() {
        let mut state = AliasState::new();
        // Feed well past 2× the cap to force multiple trims.
        let over = MAX_TRACKED_FIELD_VALUES * 5;
        for i in 0..over as i64 {
            collect_alias_event(&event_with("dip", i), &mut state, None);
        }

        let values = state
            .field_values
            .as_deref()
            .and_then(|m| m.get("dip"))
            .expect("dip collected");
        assert_eq!(values.len(), MAX_TRACKED_FIELD_VALUES);
        // The retained window is the most recent entries; `.last()` is the latest event,
        // which is what yield field resolution (`e.dip`) reads.
        assert_eq!(values.back(), Some(&Value::Float((over - 1) as f64)));
        // count tracks every event regardless of the value cap.
        assert_eq!(state.count, over as u64);
    }

    #[test]
    fn collect_alias_event_caps_explicit_tracked_fields_and_keeps_most_recent() {
        let mut state = AliasState::new();
        let tracked = HashSet::from(["event_id".to_string()]);
        let over = MAX_TRACKED_FIELD_VALUES * 2 + 17;
        for i in 0..over as i64 {
            collect_alias_event(&event_with("event_id", i), &mut state, Some(&tracked));
        }

        let values = state
            .field_values
            .as_deref()
            .and_then(|m| m.get("event_id"))
            .expect("event_id collected");
        assert_eq!(values.len(), MAX_TRACKED_FIELD_VALUES);
        assert!(!values.contains(&Value::Float(0.0)));
        assert_eq!(values.back(), Some(&Value::Float((over - 1) as f64)));
        assert_eq!(state.count, over as u64);
    }

    #[test]
    fn collect_event_fields_caps_branch_field_values_and_keeps_most_recent() {
        // Close-step accumulation path: collect_event_fields feeds BranchState,
        // whose field_values are only consumed by yield/L3 (not threshold eval).
        // Same cap semantics as the alias path must hold.
        let mut bs = BranchState::new();
        let over = MAX_TRACKED_FIELD_VALUES * 5;
        for i in 0..over as i64 {
            collect_event_fields(
                &event_with("dport", i),
                &mut bs,
                None,
                &HashSet::new(),
                None,
            );
        }

        let values = bs
            .field_values
            .as_deref()
            .and_then(|m| m.get("dport"))
            .expect("dport collected");
        assert_eq!(values.len(), MAX_TRACKED_FIELD_VALUES);
        // `.last()` — the value yield field resolution reads — stays correct.
        assert_eq!(values.back(), Some(&Value::Float((over - 1) as f64)));
    }

    #[test]
    fn collect_event_fields_pins_first_value_for_series() {
        // warp-fusion#100：裁剪丢弃的最早样本必须钉扎，否则 `first()` 漂移。
        let mut bs = BranchState::new();
        let over = MAX_TRACKED_FIELD_VALUES * 2 + 3;
        for i in 0..over as i64 {
            collect_event_fields(
                &event_with("dport", i),
                &mut bs,
                None,
                &HashSet::new(),
                None,
            );
        }

        let series = bs.field_series();
        let values = series.get("dport").expect("dport series");
        // `[首值] ++ 最近 MAX 个`：长度上界 1025，首值 / 尾值均正确。
        assert_eq!(values.len(), MAX_TRACKED_FIELD_VALUES + 1);
        assert_eq!(values.first(), Some(&Value::Float(0.0)));
        assert_eq!(values.last(), Some(&Value::Float((over - 1) as f64)));
        // 原始环形队列仍只保留最近 MAX 个（内存上界不变）。
        assert_eq!(
            bs.field_values
                .as_deref()
                .and_then(|m| m.get("dport"))
                .map(|v| v.len()),
            Some(MAX_TRACKED_FIELD_VALUES)
        );
    }

    #[test]
    fn collect_alias_event_pins_first_value_for_series() {
        let mut state = AliasState::new();
        let over = MAX_TRACKED_FIELD_VALUES + 1;
        for i in 0..over as i64 {
            collect_alias_event(&event_with("event_id", i), &mut state, None);
        }

        let series = state.field_series();
        let values = series.get("event_id").expect("event_id series");
        assert_eq!(values.len(), MAX_TRACKED_FIELD_VALUES + 1);
        assert_eq!(values.first(), Some(&Value::Float(0.0)));
        assert_eq!(values.last(), Some(&Value::Float(over as f64 - 1.0)));
        // count 不受钉扎影响。
        assert_eq!(state.count, over as u64);
    }

    #[test]
    fn series_without_trim_is_unchanged_by_pinning() {
        // 未裁剪 → 无钉扎槽，序列与历史逐位一致（无额外首值 / 无重复）。
        let mut bs = BranchState::new();
        for i in 0..3i64 {
            bs.push_field_value("dport", Value::Float(i as f64));
            bs.push_collected(Value::Float(i as f64));
        }

        assert!(bs.pinned_first.is_none());
        assert_eq!(
            bs.field_series().get("dport").cloned(),
            Some(vec![0.0, 1.0, 2.0].into_iter().map(Value::Float).collect())
        );
        assert_eq!(
            bs.collected_series(),
            vec![0.0, 1.0, 2.0]
                .into_iter()
                .map(Value::Float)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn push_collected_pins_first_dropped_value() {
        let mut bs = BranchState::new();
        let over = MAX_TRACKED_FIELD_VALUES + 1;
        for i in 0..over as i64 {
            bs.push_collected(Value::Float(i as f64));
        }

        let series = bs.collected_series();
        assert_eq!(series.len(), MAX_TRACKED_FIELD_VALUES + 1);
        assert_eq!(series.first(), Some(&Value::Float(0.0)));
        assert_eq!(series.last(), Some(&Value::Float(over as f64 - 1.0)));
    }

    #[test]
    fn pinned_first_value_is_not_replaced_by_later_trims() {
        // 首次裁剪记录首值后，后续裁剪丢弃的值更晚，不得覆盖。
        let mut bs = BranchState::new();
        for i in 0..(MAX_TRACKED_FIELD_VALUES * 3) as i64 {
            bs.push_collected(Value::Float(i as f64));
        }

        assert_eq!(
            bs.collected_series().first(),
            Some(&Value::Float(0.0)),
            "首值必须始终是最早样本"
        );
    }

    #[test]
    fn collect_alias_event_tracks_only_requested_fields() {
        let mut state = AliasState::new();
        let mut fields = EngineHashMap::default();
        fields.insert("sip".into(), Value::Str("10.0.0.1".into()));
        fields.insert("dport".into(), Value::Float(443.0));
        let event = Event { fields };
        let tracked = HashSet::from(["sip".to_string()]);

        collect_alias_event(&event, &mut state, Some(&tracked));

        assert_eq!(state.count, 1);
        assert!(
            state
                .field_values
                .as_deref()
                .is_some_and(|m| m.contains_key("sip"))
        );
        assert!(
            !state
                .field_values
                .as_deref()
                .is_some_and(|m| m.contains_key("dport"))
        );
    }

    #[test]
    fn collect_event_fields_tracks_requested_fields_and_branch_field() {
        let mut bs = BranchState::new();
        let mut fields = EngineHashMap::default();
        fields.insert("sip".into(), Value::Str("10.0.0.1".into()));
        fields.insert("dport".into(), Value::Float(443.0));
        fields.insert("bytes".into(), Value::Float(100.0));
        let event = Event { fields };
        let tracked = HashSet::from(["sip".to_string()]);
        let branch_field = FieldSelector::Dot("dport".to_string());

        collect_event_fields(
            &event,
            &mut bs,
            Some(&tracked),
            &HashSet::new(),
            Some(&branch_field),
        );

        assert!(
            bs.field_values
                .as_deref()
                .is_some_and(|m| m.contains_key("sip"))
        );
        assert!(
            bs.field_values
                .as_deref()
                .is_some_and(|m| m.contains_key("dport"))
        );
        assert!(
            !bs.field_values
                .as_deref()
                .is_some_and(|m| m.contains_key("bytes"))
        );
    }

    #[test]
    fn collect_event_fields_tracks_plain_fields() {
        let mut bs = BranchState::new();
        let mut fields = EngineHashMap::default();
        fields.insert("sip".into(), Value::Str("10.0.0.1".into()));
        fields.insert("dport".into(), Value::Float(443.0));
        let event = Event { fields };
        let tracked_alias_fields = HashSet::from(["sip".to_string()]);
        let tracked_plain_fields = HashSet::from(["dport".to_string()]);

        collect_event_fields(
            &event,
            &mut bs,
            Some(&tracked_alias_fields),
            &tracked_plain_fields,
            None,
        );

        assert!(
            bs.field_values
                .as_deref()
                .is_some_and(|m| m.contains_key("sip"))
        );
        assert!(
            bs.field_values
                .as_deref()
                .is_some_and(|m| m.contains_key("dport"))
        );
    }

    #[test]
    fn update_measure_caps_collected_values_and_preserves_count() {
        let mut bs = BranchState::new();
        let over = MAX_TRACKED_FIELD_VALUES * 5;
        for i in 0..over as i64 {
            update_measure(&Measure::Count, &Some(Value::Float(i as f64)), &mut bs);
            // F9：collected_values 收集移到调用方（gate = needs_field_history），
            // update_measure 自身不再收集——测试补 push 以保持对 cap 的断言。
            // 走 `push_collected`（而非裸 `push_capped`）以免演示绕过首值钉扎的写法。
            bs.push_collected(Value::Float(i as f64));
        }

        assert_eq!(
            bs.collected_values.as_deref().map(|v| v.len()).unwrap_or(0),
            MAX_TRACKED_FIELD_VALUES
        );
        assert_eq!(
            bs.collected_values.as_deref().and_then(|v| v.back()),
            Some(&Value::Float((over - 1) as f64))
        );
        // Threshold accumulators still see every event; only the raw value list is capped.
        assert_eq!(bs.count, over as u64);
        // 裁剪丢弃的首值已被钉扎（同一序列的 first 语义来源）。
        assert_eq!(
            bs.collected_series().first(),
            Some(&Value::Float(0.0)),
            "collected_values 裁剪后的首项必须是钉扎的最早样本"
        );
    }

    #[test]
    fn push_capped_reports_dropped_head_and_keeps_bounded_tail() {
        // `push_capped` 的返回值是整套钉扎机制的根基：必须是本次被丢弃的首值，
        // 且只在真正发生裁剪时返回。
        let mut values: VecDeque<Value> = VecDeque::new();
        for i in 0..MAX_TRACKED_FIELD_VALUES as i64 {
            assert_eq!(
                push_capped(&mut values, Value::Float(i as f64)),
                None,
                "上限内不得报告丢弃（第 {i} 次）"
            );
        }
        assert_eq!(values.len(), MAX_TRACKED_FIELD_VALUES);
        assert_eq!(
            push_capped(&mut values, Value::Float(MAX_TRACKED_FIELD_VALUES as f64)),
            Some(Value::Float(0.0)),
            "首次裁剪报告最早样本"
        );
        assert_eq!(values.len(), MAX_TRACKED_FIELD_VALUES);
        assert_eq!(
            values.back(),
            Some(&Value::Float(MAX_TRACKED_FIELD_VALUES as f64))
        );
        assert_eq!(
            push_capped(
                &mut values,
                Value::Float(MAX_TRACKED_FIELD_VALUES as f64 + 1.0)
            ),
            Some(Value::Float(1.0)),
            "后续裁剪逐次报告当时的首项"
        );
    }

    #[test]
    fn field_pins_are_independent_per_field() {
        // 参差不齐的字段到达节奏：被裁剪的字段有独立钉扎，样本稀少的字段既无钉扎
        // 也不丢首值（`PinnedFirst.fields` 按字段名分槽，不是单一槽位）。
        let mut state = AliasState::new();
        let over = MAX_TRACKED_FIELD_VALUES * 2 + 7;
        for i in 0..over as i64 {
            state.push_field_value("event_id", Value::Float(i as f64));
            if i < 3 {
                state.push_field_value("rare", Value::Str(format!("rare-{i}").into()));
            }
        }

        let series = state.field_series();
        let dense = series.get("event_id").expect("event_id series");
        assert_eq!(dense.len(), MAX_TRACKED_FIELD_VALUES + 1);
        assert_eq!(dense.first(), Some(&Value::Float(0.0)));
        assert_eq!(dense.last(), Some(&Value::Float((over - 1) as f64)));

        let rare = series.get("rare").expect("rare series");
        assert_eq!(
            rare,
            &vec![
                Value::Str("rare-0".into()),
                Value::Str("rare-1".into()),
                Value::Str("rare-2".into()),
            ],
            "样本稀少的字段必须完整保留（无钉扎、无裁剪）"
        );

        let pins = state.pinned_first.as_deref().expect("稠密字段应产生钉扎槽");
        assert!(pins.fields.contains_key("event_id"));
        assert!(
            !pins.fields.contains_key("rare"),
            "未被裁剪的字段不得凭空产生钉扎值"
        );
    }

    #[test]
    fn distinct_transform_keeps_value_types_separate() {
        let mut bs = BranchState::new();

        assert!(apply_transforms(
            &[Transform::Distinct],
            &Some(Value::Float(1.0)),
            &mut bs
        ));
        assert!(apply_transforms(
            &[Transform::Distinct],
            &Some(Value::Str("1".into())),
            &mut bs
        ));
        assert!(!apply_transforms(
            &[Transform::Distinct],
            &Some(Value::Float(1.0)),
            &mut bs
        ));
    }

    #[test]
    fn distinct_transform_uses_canonical_float_keys() {
        let mut bs = BranchState::new();

        assert!(apply_transforms(
            &[Transform::Distinct],
            &Some(Value::Float(-0.0)),
            &mut bs
        ));
        assert!(!apply_transforms(
            &[Transform::Distinct],
            &Some(Value::Float(0.0)),
            &mut bs
        ));
        assert!(apply_transforms(
            &[Transform::Distinct],
            &Some(Value::Float(f64::NAN)),
            &mut bs
        ));
        assert!(!apply_transforms(
            &[Transform::Distinct],
            &Some(Value::Float(f64::from_bits(0x7ff8_0000_0000_0001))),
            &mut bs
        ));
    }
}
