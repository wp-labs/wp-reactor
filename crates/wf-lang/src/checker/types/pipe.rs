use crate::ast::{Expr, FieldSelector, Measure, StepBranch, Transform};
use crate::explain::format_expr;
use crate::schema::BaseType;

use super::check_expr::{check_expr_type, check_guard_expr_type};
use super::infer::infer_type;
use super::{ValType, compatible, is_numeric, is_orderable};
use crate::checker::scope::Scope;
use crate::checker::{CheckError, Severity};

/// Type-check a match step branch's pipe chain.
pub(crate) fn check_pipe_chain(
    branch: &StepBranch,
    scope: &Scope<'_>,
    rule_name: &str,
    lets: &[crate::ast::LetDecl],
    errors: &mut Vec<CheckError>,
) {
    let has_field = branch.field.is_some();

    // Determine the field type if there is a field selector
    let field_val_type: Option<ValType> = branch.field.as_ref().and_then(|fs| {
        let field_name = match fs {
            FieldSelector::Dot(n) | FieldSelector::Bracket(n) => n.as_str(),
        };
        scope.get_field_type_for_alias(&branch.source, field_name)
    });

    // Check transforms
    for transform in &branch.pipe.transforms {
        match transform {
            Transform::Distinct => {
                // T3: distinct requires a column projection (field selector)
                if !has_field {
                    errors.push(CheckError {
                        severity: Severity::Error,
                        rule: Some(rule_name.to_string()),
                        test: None,
                        message: format!(
                            "distinct requires a field selector (column projection), but step source `{}` has none",
                            branch.source
                        ),
                    });
                }
            }
        }
    }

    // Check measure
    match branch.pipe.measure {
        Measure::Count => {
            // T4: count operates on a set level. If there's a field but no distinct, it's an error.
            if has_field && !branch.pipe.transforms.contains(&Transform::Distinct) {
                errors.push(CheckError {
                    severity: Severity::Error,
                    rule: Some(rule_name.to_string()),
                    test: None,
                    message: format!(
                        "count operates on sets; use `distinct | count` for column `{}`",
                        field_selector_name(branch.field.as_ref().unwrap())
                    ),
                });
            }
        }
        Measure::Sum | Measure::Avg => {
            // T1: field must be numeric
            if let Some(ref vt) = field_val_type
                && !is_numeric(vt)
            {
                errors.push(CheckError {
                    severity: Severity::Error,
                    rule: Some(rule_name.to_string()),
                    test: None,
                    message: format!(
                        "{}() requires a numeric field, `{}` is {:?}",
                        measure_name(branch.pipe.measure),
                        field_selector_name(branch.field.as_ref().unwrap()),
                        vt
                    ),
                });
            }
            if !has_field {
                errors.push(CheckError {
                    severity: Severity::Error,
                    rule: Some(rule_name.to_string()),
                    test: None,
                    message: format!(
                        "{}() requires a field selector",
                        measure_name(branch.pipe.measure)
                    ),
                });
            }
        }
        Measure::Min | Measure::Max => {
            // T2: field must be orderable
            if let Some(ref vt) = field_val_type
                && !is_orderable(vt)
            {
                errors.push(CheckError {
                    severity: Severity::Error,
                    rule: Some(rule_name.to_string()),
                    test: None,
                    message: format!(
                        "{}() requires an orderable field, `{}` is {:?}",
                        measure_name(branch.pipe.measure),
                        field_selector_name(branch.field.as_ref().unwrap()),
                        vt
                    ),
                });
            }
            if !has_field {
                errors.push(CheckError {
                    severity: Severity::Error,
                    rule: Some(rule_name.to_string()),
                    test: None,
                    message: format!(
                        "{}() requires a field selector",
                        measure_name(branch.pipe.measure)
                    ),
                });
            }
        }
    }

    // 阈值先内联规则级 `let`（与 events 条件同机制，issue #90）：
    // - 常量标量 `let THRESHOLD = 5` 内联后与手写字面量完全一致；
    // - external-pure 的 `let`（`to_int(external(..))`）展开为 RHS——阈值位置
    //   只允许经 `let` 绑定的动态值（docs/design/dynamic-thresholds.md §3.1）。
    let raw_threshold = &branch.pipe.threshold;
    let threshold = crate::ast::inline_threshold_lets(raw_threshold, lets);

    // Check threshold expression type
    check_expr_type(&threshold, scope, rule_name, errors);

    // F1（warp-fusion#101）：阈值必须是触发判定可求值的编译期常量，或
    // external-pure 的运行期槽位（#142 动态阈值）。判据与 wf-cep
    // `check_threshold` 共用 `wf_lang::const_fold`——两者都不成立时该分支恒判
    // 「不满足」，运行期没有任何信号。
    if let Some(message) = threshold_violation(raw_threshold, &threshold) {
        errors.push(CheckError {
            severity: Severity::Error,
            rule: Some(rule_name.to_string()),
            test: None,
            message,
        });
    }

    // T5: threshold type must be compatible with measure result type
    if let Some(result_type) = measure_result_type(branch.pipe.measure, &field_val_type)
        && let Some(threshold_type) = infer_type(&threshold, scope)
        && !compatible(&result_type, &threshold_type)
        && !(is_numeric(&result_type) && is_numeric(&threshold_type))
    {
        errors.push(CheckError {
            severity: Severity::Error,
            rule: Some(rule_name.to_string()),
            test: None,
            message: format!(
                "threshold type {:?} is not compatible with {}() result type {:?}",
                threshold_type,
                measure_name(branch.pipe.measure),
                result_type
            ),
        });
    }

    // Check guard expression if present
    if let Some(ref guard) = branch.guard {
        check_guard_expr_type(guard, scope, rule_name, errors);
    }
}

fn field_selector_name(fs: &FieldSelector) -> &str {
    match fs {
        FieldSelector::Dot(n) | FieldSelector::Bracket(n) => n.as_str(),
    }
}

/// 阈值合法性检查（warp-fusion#101 / #142），返回违规描述。
///
/// 两类错误分开报（docs/design/dynamic-thresholds.md §3.4）：
/// 1. 阈值位置内联了 `external()`：必须经规则级 `let` 绑定；
/// 2. 既不是可折叠常量、也不是 external-pure 的运行期槽位。
///
/// `raw` 是用户写的原表达式（用于区分“内联 external”），`inlined` 是内联 `let`
/// 之后的表达式（判据的实际输入，与编译器/运行期看到的一致）。
fn threshold_violation(raw: &Expr, inlined: &Expr) -> Option<String> {
    if crate::const_fold::contains_external_call(raw) {
        return Some(
            "dynamic thresholds must be bound to a rule-level `let` first:\n  \
             let th = to_int(external(\"service\", \"key\"))\nthen reference `th` in the threshold"
                .to_string(),
        );
    }
    if crate::const_fold::is_foldable_threshold(inlined)
        || crate::const_fold::is_dynamic_threshold(inlined)
    {
        return None;
    }
    match inlined {
        Expr::FuncCall { name, .. } => Some(format!(
            "{name}() is not allowed in threshold expressions; use it in score/entity/yield instead \
             (thresholds must be compile-time constants or a rule-level `let` bound to external(...))"
        )),
        // 字段引用与规则级 `let` 引用在此同形（都不参与逐事件求值），故不区分措辞。
        _ => Some(format!(
            "threshold `{}` cannot be evaluated by the trigger check; thresholds must be \
             compile-time constants (number / string literal, optionally negated or in \
             parentheses) or a rule-level `let` bound to external(...) — this branch would never trigger",
            format_expr(inlined)
        )),
    }
}

fn measure_name(m: Measure) -> &'static str {
    match m {
        Measure::Count => "count",
        Measure::Sum => "sum",
        Measure::Avg => "avg",
        Measure::Min => "min",
        Measure::Max => "max",
    }
}

/// Infer the result type of a measure given its field type.
fn measure_result_type(measure: Measure, field_val_type: &Option<ValType>) -> Option<ValType> {
    match measure {
        Measure::Count => Some(ValType::Base(BaseType::Digit)),
        Measure::Sum => field_val_type.clone(),
        Measure::Avg => Some(ValType::Base(BaseType::Float)),
        Measure::Min | Measure::Max => field_val_type.clone(),
    }
}
