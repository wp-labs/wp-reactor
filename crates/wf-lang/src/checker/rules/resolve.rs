//! `resolve` 子句语义校验（告警生命周期，见
//! `docs/design/alert-lifecycle-design.md` §6）：
//!
//! - R2 单 stage 规则；R3 `:fixed` 窗口；R4 `hysteresis` 形态与适用性；
//! - R5 与 `on event<accu>` 互斥；R6 步骤约束复用 close 步校验；
//! - R8 lint：`after` 小于窗口时长时提示。
//!
//! 恢复是 episode 的状态流转而非新检测事件，因此校验重点是"窗口必须有稳定
//! 节拍"（`:fixed`）与"迟滞形态必须可机械展开"（单分支 + 数值字面量阈值）。

use std::collections::HashSet;

use crate::ast::{CmpOp, MatchClause, ResolveClock, StepCombine, WindowMode};
use crate::checker::scope::Scope;
use crate::checker::{CheckError, Severity};

use super::steps;

pub(crate) fn check_resolve(
    match_clause: &MatchClause,
    scope: &Scope<'_>,
    lets: &[crate::ast::LetDecl],
    is_pipeline_stage: bool,
    rule_name: &str,
    errors: &mut Vec<CheckError>,
) {
    let Some(resolve) = &match_clause.resolve else {
        return;
    };

    // R2：`resolve` 只能在单 stage 规则上（stage 链的 episode 身份未定义）。
    if is_pipeline_stage {
        error(
            errors,
            rule_name,
            "`resolve` is only supported on single-stage rules (not inside `|>` pipelines)",
        );
    }

    // R3：close 节拍必须稳定。sliding 的实例周期随 fire 漂移、session 的 close
    // 本身就是"静默超时"、hop 是重叠桶——三者都不能作为恢复判定的节拍。
    if !matches!(match_clause.window_mode, WindowMode::Fixed) {
        error(
            errors,
            rule_name,
            "`resolve` requires a `:fixed` window (`match<key:<dur>:fixed>`); \
             sliding/session/hop close beats are not stable enough for recovery",
        );
    }

    // R5：`accu` 会在窗口内重复 fire，与状态流转冲突（且会把 per-fire 查找
    // 放大成 per-event，见设计文档 §10.2.4）。
    if match_clause.accu {
        error(
            errors,
            rule_name,
            "`resolve` is not supported together with `on event<accu>`",
        );
    }

    // R10：`emit`（默认 `once`）的语义落在**事件发射路径**上；带 `on close` /
    // `and close` 的规则命中记录由 close 路径在窗口收口时产出，生命周期状态无法
    // 在那里判定“本 episode 是否已发过”，所以该策略不生效（行为与引入前一致）。
    if match_clause.on_close.is_some() {
        warning(
            errors,
            rule_name,
            "`emit once|every` does not apply to rules with `on close` / `and close`: \
             their hits are emitted by the close path (one record per closed window)",
        );
    }

    // R11：`wall` 时钟按处理墙钟度量，不可确定性重放（replay / wfgen oracle 对拍）。
    if resolve.clock == ResolveClock::Wall {
        warning(
            errors,
            rule_name,
            "`resolve ... wall` measures `after` on the processing wall clock: recovery is \
             not deterministic and cannot be replayed/compared with wfgen oracle output",
        );
    }

    // R4：`hysteresis` 与显式步骤块互斥；二者至少存在一个。
    match (resolve.hysteresis_percent, resolve.steps.is_empty()) {
        (Some(_), false) => error(
            errors,
            rule_name,
            "`hysteresis` and an explicit `resolve { ... }` block are mutually exclusive",
        ),
        (Some(pct), true) => check_hysteresis_shape(match_clause, pct, lets, rule_name, errors),
        (None, true) => error(
            errors,
            rule_name,
            "`resolve` requires either `hysteresis <pct>%` or an explicit `{ ... }` step block",
        ),
        (None, false) => check_mirrors_event_steps(match_clause, rule_name, errors),
    }

    // R6：恢复条件步骤的 alias / 字段 / 度量约束与 `on close` 完全一致。
    // 标签用独立集合：resolve 标签不参与 on_event/close 的标签空间（它最后求值，
    // 也不被 yield 引用）。
    let mut labels_seen = HashSet::new();
    steps::check_match_steps(
        &resolve.steps,
        scope,
        rule_name,
        lets,
        errors,
        &mut labels_seen,
    );

    // R8：`after` 小于一个窗口时长 ≈ "首个不合格窗口即恢复"，通常不是本意。
    if resolve.after < match_clause.duration {
        warning(
            errors,
            rule_name,
            format!(
                "`resolve after {}s` is shorter than the window ({}s): the first non-qualifying \
                 window resolves immediately; consider `after` >= the window length",
                resolve.after.as_secs(),
                match_clause.duration.as_secs()
            ),
        );
    }

    // 运行时尚未消费 resolve（phase 2：wf-cep/wf-engine）。在此显式告警，
    // 避免用户以为写了 `resolve` 就会收到恢复通知。
    // —— Phase 2a/2b 已接入（wf-cep 输出 + wf-engine 契约列），此处告警已移除。
}

/// `hysteresis <pct>%` 的适用性：必须能机械展开成"翻转比较符 + 缩放阈值"。
///
/// 支持单 step 的**多谓词**（`&&` 区间 / `||` 分支）：checker 只要求每个分支
/// 无 guard、数值字面量阈值、单调比较符；编译期逐分支翻转并把组合方式取补
/// （`&&` ↔ `||`），即“区间 `lo <= x < hi` 的恢复是 `x < lo' || x >= hi'`”。
fn check_hysteresis_shape(
    match_clause: &MatchClause,
    pct: f64,
    lets: &[crate::ast::LetDecl],
    rule_name: &str,
    errors: &mut Vec<CheckError>,
) {
    if !(pct > 0.0 && pct < 100.0) {
        error(
            errors,
            rule_name,
            format!("`hysteresis` percentage must be in (0, 100), got `{pct}%`"),
        );
    }

    // 恰好一个 `on event` 步骤（多步骤是时序状态机，无法机械镜像）。
    let [step] = match_clause.on_event.as_slice() else {
        error(
            errors,
            rule_name,
            "`hysteresis` requires exactly one `on event` step; write an explicit resolve block \
             instead: `resolve after <dur> { <alias> | <measure> <cmp> <threshold>; }`",
        );
        return;
    };
    if step.branches.is_empty() {
        error(
            errors,
            rule_name,
            "`hysteresis` requires at least one predicate",
        );
        return;
    }

    for (idx, branch) in step.branches.iter().enumerate() {
        if branch.guard.is_some() {
            error(
                errors,
                rule_name,
                format!(
                    "`hysteresis` branch {} must not carry a `&&` guard (a guarded threshold has no \
                     monotone recovery); write an explicit resolve block",
                    idx + 1
                ),
            );
        }
        if !matches!(
            branch.pipe.cmp,
            CmpOp::Gt | CmpOp::Ge | CmpOp::Lt | CmpOp::Le
        ) {
            error(
                errors,
                rule_name,
                "`hysteresis` is not applicable to `==` / `!=` thresholds (no monotone recovery)",
            );
        }
        // 阈值必须能被机械缩放：常量（可折叠为数值）⇒ 编译期算出 `thr*(1±h)`；
        // external-pure 动态阈值 ⇒ 留成 `thr*(1±h)` 表达式，运行期由槽位提供
        // （warp-fusion#144 点 3）。先内联规则级 `let` 再判定，所以 `let TH = 8`
        // 与 `let th = to_int(external(..))` 两种写法都被正确分类。
        let inlined = crate::ast::inline_threshold_lets(&branch.pipe.threshold, lets);
        let numeric = crate::const_fold::try_eval_expr_to_f64(&inlined).is_some();
        let dynamic = crate::const_fold::is_dynamic_threshold(&inlined);
        if !numeric && !dynamic {
            error(
                errors,
                rule_name,
                "`hysteresis` requires a constant numeric threshold (e.g. `avg > 8`) or one \
                 bound to a rule-level `let` of `external(...)`; otherwise write an explicit \
                 `resolve { ... }` block",
            );
        }
    }
}

/// R6b：显式 `resolve { ... }` 步骤必须与 `on event` 步**结构镜像**。
///
/// 运行时把恢复条件直接作用在事件步的累积器上（不为它另建累加器，换 per-event
/// 零成本），因此两者必须同源同度量；**只有比较符与阈值可以不同**。
fn check_mirrors_event_steps(
    match_clause: &MatchClause,
    rule_name: &str,
    errors: &mut Vec<CheckError>,
) {
    let Some(resolve) = &match_clause.resolve else {
        return;
    };
    if resolve.steps.is_empty() {
        return; // hysteresis 形态（编译期生成，天然镜像）
    }
    if resolve.steps.len() != match_clause.on_event.len() {
        error(
            errors,
            rule_name,
            format!(
                "`resolve` must mirror the `on event` block structurally: got {} resolve step(s) for {} event step(s)",
                resolve.steps.len(),
                match_clause.on_event.len()
            ),
        );
        return;
    }
    for (step_idx, (rstep, estep)) in resolve
        .steps
        .iter()
        .zip(match_clause.on_event.iter())
        .enumerate()
    {
        if rstep.branches.len() != estep.branches.len() {
            error(
                errors,
                rule_name,
                format!(
                    "`resolve` step {} must have the same number of branches as the `on event` step ({} vs {})",
                    step_idx + 1,
                    rstep.branches.len(),
                    estep.branches.len()
                ),
            );
            continue;
        }
        for (branch_idx, (rb, eb)) in rstep.branches.iter().zip(estep.branches.iter()).enumerate() {
            let mirrored = rb.source == eb.source
                && rb.field == eb.field
                && rb.guard == eb.guard
                && rb.pipe.transforms == eb.pipe.transforms
                && rb.pipe.measure == eb.pipe.measure;
            if !mirrored {
                error(
                    errors,
                    rule_name,
                    format!(
                        "`resolve` step {} branch {} must mirror the `on event` step \
                         (same source/field/guard/transforms/measure); only the comparison \
                         and threshold may differ",
                        step_idx + 1,
                        branch_idx + 1
                    ),
                );
            }
        }
        // 多分支时提醒：恢复条件是触发的**补**（`&&` 的补是 `||`）。若两边组合
        // 方式相同，很可能忘了取补，恢复判定会变成“与触发同真”而不是“触发不成立”。
        if estep.branches.len() > 1 && rstep.combine == estep.combine {
            warning(
                errors,
                rule_name,
                format!(
                    "`resolve` step {} uses the same `{}` combination as the `on event` step; \
                     the recovery condition is the complement (the complement of `&&` is `||`) — \
                     double-check that this is intended",
                    step_idx + 1,
                    match estep.combine {
                        StepCombine::And => "&&",
                        StepCombine::Or => "||",
                    }
                ),
            );
        }
    }
}

/// `severity <name> when <label> <cmp> <n>` 校验（值分档）。
///
/// 约束：
/// - 必须伴随 `resolve`（分档是 episode 内的级别变化，不是新告警）；
/// - 只能是事件路径规则（带 `on close` / `and close` 的命中在 close 路径产出，
///   当前不上报升级）；
/// - `label` 必须是 `on event` 分支标签（唯一，已由步骤校验保证）；
/// - 档位名必须在产品词表内（`info < warning < critical`），且互不重复；阈值有限。
///
/// 档位的顺序由**全局词表**决定（不是声明顺序）；命中时取「满足的最高级别」。
pub(crate) fn check_severities(
    match_clause: &MatchClause,
    rule_name: &str,
    errors: &mut Vec<CheckError>,
) {
    let tiers = &match_clause.severities;
    if tiers.is_empty() {
        return;
    }
    if match_clause.resolve.is_none() {
        error(
            errors,
            rule_name,
            "`severity` requires a `resolve after ...` clause: value tiers are lifecycle \
             states of the same alert, not new detections",
        );
    }
    if match_clause.on_close.is_some() {
        error(
            errors,
            rule_name,
            "`severity` is not supported together with `on close` / `and close`: those rules \
             emit from the close path, where per-episode tier transitions are not tracked yet",
        );
    }

    let event_labels: HashSet<&str> = match_clause
        .on_event
        .iter()
        .flat_map(|s| s.branches.iter())
        .filter_map(|b| b.label.as_deref())
        .collect();

    let mut names_seen: HashSet<&str> = HashSet::new();
    for tier in tiers {
        if tier.name.is_empty() {
            error(errors, rule_name, "`severity` name must not be empty");
        } else if crate::severity::severity_level(&tier.name).is_none() {
            error(
                errors,
                rule_name,
                format!(
                    "unknown severity `{}`: allowed levels are {} (low → high)",
                    tier.name,
                    crate::severity::SEVERITY_SCALE.join(" < ")
                ),
            );
        }
        if !names_seen.insert(tier.name.as_str()) {
            error(
                errors,
                rule_name,
                format!("duplicate severity name `{}`", tier.name),
            );
        }
        if !event_labels.contains(tier.label.as_str()) {
            error(
                errors,
                rule_name,
                format!(
                    "`severity` label `{}` is not a labeled `on event` branch; add a label \
                     (`cpu: m.cpu | avg >= 80;`) and reference it",
                    tier.label
                ),
            );
        }
        if !tier.threshold.is_finite() {
            error(
                errors,
                rule_name,
                format!(
                    "`severity` threshold for `{}` must be a finite number",
                    tier.name
                ),
            );
        }
    }
}

fn error(errors: &mut Vec<CheckError>, rule_name: &str, message: impl Into<String>) {
    errors.push(CheckError {
        severity: Severity::Error,
        rule: Some(rule_name.to_string()),
        test: None,
        message: message.into(),
    });
}

fn warning(errors: &mut Vec<CheckError>, rule_name: &str, message: impl Into<String>) {
    errors.push(CheckError {
        severity: Severity::Warning,
        rule: Some(rule_name.to_string()),
        test: None,
        message: message.into(),
    });
}
