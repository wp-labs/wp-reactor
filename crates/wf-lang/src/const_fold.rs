//! 阈值表达式的**常量折叠**——语言侧与求值侧共用的单一真源。
//!
//! 匹配步骤的触发判定（阈值比较）不参与逐事件求值：`wf-cep` 的 `check_threshold`
//! 只对阈值表达式做常量折叠，折叠不出结果即判为「不满足」（分支永不触发）。因此
//! 「阈值是否为编译期常量」的判定必须与这里的折叠规则**逐项一致**——历史上这段
//! 规则在 checker 里被重新推导过一遍，导致除零 / 模零这类退化常量在编译期被放行
//! 但运行期永不触发（warp-fusion#101）。
//!
//! 本模块只依赖 `wf_lang::ast::Expr`，`wf-cep` 的 `try_eval_expr_to_f64` /
//! `try_eval_expr_to_value` 直接委托到这里，避免两处规则漂移。

use crate::ast::{BinOp, Expr};

/// 把常量表达式折叠为 `f64`。
///
/// 支持：数字字面量、取负、以及算术算子（`+ - * / %`）作用于可折叠的子表达式。
/// 返回 `None` 表示**不可折叠**：非常量形态（字段引用、函数调用等），或退化常量
/// （除 / 模零、非算术算子）。
pub fn try_eval_expr_to_f64(expr: &Expr) -> Option<f64> {
    match expr {
        Expr::Number(n) => Some(*n),
        Expr::Neg(inner) => try_eval_expr_to_f64(inner).map(|v| -v),
        Expr::BinOp { op, left, right } => {
            let l = try_eval_expr_to_f64(left)?;
            let r = try_eval_expr_to_f64(right)?;
            fold_f64_binop(op, l, r)
        }
        _ => None,
    }
}

/// 常量折叠的 f64 算术（除/模零 → None; 非算术算子 → None）。
fn fold_f64_binop(op: &BinOp, l: f64, r: f64) -> Option<f64> {
    match op {
        BinOp::Add => Some(l + r),
        BinOp::Sub => Some(l - r),
        BinOp::Mul => Some(l * r),
        BinOp::Div => {
            if r == 0.0 {
                None
            } else {
                Some(l / r)
            }
        }
        BinOp::Mod => {
            if r == 0.0 {
                None
            } else {
                Some(l % r)
            }
        }
        _ => None,
    }
}

/// 阈值是否可被触发判定求值（"是否为编译期常量"的判定口径）。
///
/// 与 `wf-cep` 的 `try_eval_expr_to_value` 等价：字面量（数字 / 字符串 / 布尔）
/// 直接可求值，其余形态交给 [`try_eval_expr_to_f64`]。checker 用它拒绝不可求值的
/// 阈值（warp-fusion#101）。
pub fn is_foldable_threshold(expr: &Expr) -> bool {
    matches!(expr, Expr::Number(_) | Expr::StringLit(_) | Expr::Bool(_))
        || try_eval_expr_to_f64(expr).is_some()
}

// ---------------------------------------------------------------------------
// 动态阈值（external-pure）——设计见 docs/design/dynamic-thresholds.md
// ---------------------------------------------------------------------------

/// 一个 `external(service, args...)` 调用。
///
/// `args` 已归一化为字符串（与 `wf-runtime` 的 `value_to_str` 同口径），
/// 供 bootstrap 预取与槽位去重使用。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalCall {
    pub service: String,
    pub args: Vec<String>,
}

/// `external-pure`：阈值位置的动态表达式允许的**全部**成分。
///
/// 完整口径见设计文档 §3.3：字面量、`external()`、`to_int` / `to_float`、四则运算。
/// 字段引用 / 聚合 / 时间函数一律不允许——否则重放不可复现，且判定依赖事件本身。
pub fn is_external_pure(expr: &Expr) -> bool {
    match expr {
        Expr::Number(_) | Expr::StringLit(_) | Expr::Bool(_) => true,
        Expr::Neg(inner) => is_external_pure(inner),
        Expr::BinOp { op, left, right } => {
            matches!(
                op,
                BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod
            ) && is_external_pure(left)
                && is_external_pure(right)
        }
        Expr::FuncCall {
            qualifier: None,
            name,
            args,
        } => match name.as_str() {
            // 参数必须是常量（服务名 + 字面量 key）：槽位需要在 bootstrap 按
            // 文本去重，动态参数会让“同一表达式”指向不同 key。
            "external" => {
                args.len() >= 2
                    && matches!(args[0], Expr::StringLit(_))
                    && args[1..].iter().all(is_const_literal)
            }
            "to_int" | "to_float" => args.len() == 1 && is_external_pure(&args[0]),
            _ => false,
        },
        _ => false,
    }
}

fn is_const_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Number(_) | Expr::StringLit(_) | Expr::Bool(_))
        || try_eval_expr_to_f64(expr).is_some()
}

/// 表达式里是否出现 `external()` 调用（不论能否求值）。
///
/// checker 用它区分“阈值位置内联了 external()”与“阈值非常量”两类报错。
pub fn contains_external_call(expr: &Expr) -> bool {
    match expr {
        Expr::FuncCall {
            qualifier: None,
            name,
            args,
        } => name == "external" || args.iter().any(contains_external_call),
        Expr::FuncCall { args, .. } => args.iter().any(contains_external_call),
        Expr::BinOp { left, right, .. } => {
            contains_external_call(left) || contains_external_call(right)
        }
        Expr::Neg(inner) | Expr::Not(inner) => contains_external_call(inner),
        Expr::Array(items) => items.iter().any(contains_external_call),
        Expr::InList { expr, list, .. } => {
            contains_external_call(expr) || list.iter().any(contains_external_call)
        }
        Expr::IfThenElse {
            cond,
            then_expr,
            else_expr,
        } => {
            contains_external_call(cond)
                || contains_external_call(then_expr)
                || contains_external_call(else_expr)
        }
        _ => false,
    }
}

/// 收集表达式中的全部 external 调用（bootstrap 预取阈值用）。
pub fn collect_external_calls(expr: &Expr, out: &mut Vec<ExternalCall>) {
    match expr {
        Expr::FuncCall {
            qualifier: None,
            name,
            args,
        } if name == "external" => {
            if let Some(Expr::StringLit(service)) = args.first() {
                out.push(ExternalCall {
                    service: service.clone(),
                    args: args[1..]
                        .iter()
                        .filter_map(external_arg_to_string)
                        .collect(),
                });
            }
        }
        Expr::FuncCall { args, .. } => {
            for a in args {
                collect_external_calls(a, out);
            }
        }
        Expr::BinOp { left, right, .. } => {
            collect_external_calls(left, out);
            collect_external_calls(right, out);
        }
        Expr::Neg(inner) | Expr::Not(inner) => collect_external_calls(inner, out),
        Expr::Array(items) => {
            for i in items {
                collect_external_calls(i, out);
            }
        }
        Expr::InList { expr, list, .. } => {
            collect_external_calls(expr, out);
            for i in list {
                collect_external_calls(i, out);
            }
        }
        Expr::IfThenElse {
            cond,
            then_expr,
            else_expr,
        } => {
            collect_external_calls(cond, out);
            collect_external_calls(then_expr, out);
            collect_external_calls(else_expr, out);
        }
        _ => {}
    }
}

fn external_arg_to_string(expr: &Expr) -> Option<String> {
    match expr {
        Expr::StringLit(s) => Some(s.clone()),
        Expr::Number(n) => Some(n.to_string()),
        Expr::Bool(b) => Some(b.to_string()),
        _ => try_eval_expr_to_f64(expr).map(|n| n.to_string()),
    }
}

/// 求值 external-pure 表达式。
///
/// `lookup(service, args)` 负责把一次 external 调用变成**数值**（调用方决定字符串
/// 如何解析）。任一环节取不到值即返回 `None`——调用方（bootstrap）把它当作启动失败，
/// 不允许“空阈值”运行。
pub fn eval_external_pure(
    expr: &Expr,
    lookup: &mut dyn FnMut(&str, &[String]) -> Option<f64>,
) -> Option<f64> {
    match expr {
        Expr::Number(n) => Some(*n),
        // 字符串字面量只在标量转换位置有意义（`to_int("8")`）；直接参与算术的
        // 字符串在运行期也取不到数值，所以这里保持 `None`。
        Expr::StringLit(_) => None,
        Expr::Neg(inner) => eval_external_pure(inner, lookup).map(|v| -v),
        Expr::BinOp { op, left, right } => {
            let l = eval_external_pure(left, lookup)?;
            let r = eval_external_pure(right, lookup)?;
            fold_f64_binop(op, l, r)
        }
        Expr::FuncCall {
            qualifier: None,
            name,
            args,
        } => match name.as_str() {
            "external" => {
                let Expr::StringLit(service) = args.first()? else {
                    return None;
                };
                let call_args: Vec<String> = args[1..]
                    .iter()
                    .map(external_arg_to_string)
                    .collect::<Option<Vec<_>>>()?;
                lookup(service, &call_args)
            }
            // `to_int` 的语义与运行期一致：只接受**整值**，不静默截断 `8.5`；
            // 字符串字面量走 `parse_int_str` 同口径（运行期 `to_int("8")` 合法）。
            "to_int" => {
                let arg = args.first()?;
                let inner = match arg {
                    Expr::StringLit(s) => s.trim().parse::<f64>().ok()?,
                    _ => eval_external_pure(arg, lookup)?,
                };
                let min = -9_223_372_036_854_775_808.0_f64;
                let max_excl = 9_223_372_036_854_775_808.0_f64;
                (inner.is_finite() && inner.fract() == 0.0 && (min..max_excl).contains(&inner))
                    .then_some(inner)
            }
            "to_float" => {
                let arg = args.first()?;
                match arg {
                    Expr::StringLit(s) => s.trim().parse::<f64>().ok(),
                    _ => eval_external_pure(arg, lookup),
                }
            }
            _ => None,
        },
        _ => None,
    }
}

/// 动态阈值：**含 external 调用且整体 external-pure**的非常量表达式。
///
/// 注意与 [`is_external_pure`] 的区别：`1 / 0` 这类退化常量也是 external-pure
/// （只由字面量与算术构成），但它没有外部依赖、应该继续当作“不可求值的常量”报错，
/// 而不是变成一个永远等不到初值的槽位。
pub fn is_dynamic_threshold(expr: &Expr) -> bool {
    !is_foldable_threshold(expr) && contains_external_call(expr) && is_external_pure(expr)
}

/// 动态阈值的槽位标识。
///
/// 用 `Debug` 形态而不是展示格式化：它无歧义（不会因数字/字符串的展示差异把两个
/// 不同表达式折成同一个键），且仅作进程内索引，不构成对外契约。
pub fn threshold_slot_key(expr: &Expr) -> String {
    format!("{expr:?}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn num(n: f64) -> Expr {
        Expr::Number(n)
    }

    fn binop(op: BinOp, l: Expr, r: Expr) -> Expr {
        Expr::BinOp {
            op,
            left: Box::new(l),
            right: Box::new(r),
        }
    }

    #[test]
    fn folds_literals_negation_and_arithmetic() {
        assert_eq!(try_eval_expr_to_f64(&num(5.0)), Some(5.0));
        assert_eq!(
            try_eval_expr_to_f64(&Expr::Neg(Box::new(num(2.0)))),
            Some(-2.0)
        );
        assert_eq!(
            try_eval_expr_to_f64(&binop(BinOp::Add, num(1.0), num(2.0))),
            Some(3.0)
        );
        assert_eq!(
            try_eval_expr_to_f64(&binop(
                BinOp::Mul,
                binop(BinOp::Add, num(1.0), num(2.0)),
                Expr::Neg(Box::new(num(2.0)))
            )),
            Some(-6.0)
        );
    }

    #[test]
    fn rejects_degenerate_constants_and_non_constants() {
        // 除 / 模零：折叠不出结果 → 阈值永不满足（wf-cep sem_tests 同口径）。
        assert_eq!(
            try_eval_expr_to_f64(&binop(BinOp::Div, num(1.0), num(0.0))),
            None
        );
        assert_eq!(
            try_eval_expr_to_f64(&binop(BinOp::Mod, num(1.0), num(0.0))),
            None
        );
        // 非算术算子：Bool 结果不是阈值可用的标量折叠。
        assert_eq!(
            try_eval_expr_to_f64(&binop(BinOp::Eq, num(1.0), num(1.0))),
            None
        );
        // 字段引用 / 取负的非数字字面量。
        assert_eq!(
            try_eval_expr_to_f64(&Expr::Field(crate::ast::FieldRef::Simple("x".into()))),
            None
        );
        assert_eq!(
            try_eval_expr_to_f64(&Expr::Neg(Box::new(Expr::Bool(true)))),
            None
        );
    }

    #[test]
    fn foldable_threshold_covers_literals_and_folded_arithmetic() {
        assert!(is_foldable_threshold(&num(1.0)));
        assert!(is_foldable_threshold(&Expr::StringLit("a".into())));
        assert!(is_foldable_threshold(&Expr::Bool(true)));
        assert!(is_foldable_threshold(&Expr::Neg(Box::new(num(1.0)))));
        assert!(is_foldable_threshold(&binop(
            BinOp::Add,
            num(1.0),
            num(2.0)
        )));
        // 退化常量与非常量形态一律不可折叠。
        assert!(!is_foldable_threshold(&binop(
            BinOp::Div,
            num(1.0),
            num(0.0)
        )));
        assert!(!is_foldable_threshold(&Expr::Field(
            crate::ast::FieldRef::Simple("x".into())
        )));
        assert!(!is_foldable_threshold(&Expr::SystemVar(
            crate::ast::SystemVar::EmitTime
        )));
    }

    // ------------------------------------------------------------------
    // 动态阈值（external-pure）
    // ------------------------------------------------------------------

    fn ext(service: &str, key: &str) -> Expr {
        Expr::FuncCall {
            qualifier: None,
            name: "external".into(),
            args: vec![Expr::StringLit(service.into()), Expr::StringLit(key.into())],
        }
    }

    fn to_int(inner: Expr) -> Expr {
        Expr::FuncCall {
            qualifier: None,
            name: "to_int".into(),
            args: vec![inner],
        }
    }

    #[test]
    fn external_pure_accepts_the_documented_shapes() {
        assert!(is_external_pure(&ext("svc", "k")));
        assert!(is_external_pure(&to_int(ext("svc", "k"))));
        assert!(is_external_pure(&binop(
            BinOp::Add,
            to_int(ext("svc", "k")),
            num(1.0)
        )));
        assert!(is_external_pure(&Expr::Neg(Box::new(to_int(ext(
            "svc", "k"
        ))))));
    }

    #[test]
    fn external_pure_rejects_fields_aggregates_and_time_functions() {
        assert!(!is_external_pure(&Expr::Field(
            crate::ast::FieldRef::Simple("x".into())
        )));
        assert!(!is_external_pure(&Expr::FuncCall {
            qualifier: None,
            name: "avg".into(),
            args: vec![Expr::Field(crate::ast::FieldRef::Simple("x".into()))],
        }));
        assert!(!is_external_pure(&Expr::FuncCall {
            qualifier: None,
            name: "now_hour".into(),
            args: vec![],
        }));
        // external 的参数必须是常量（否则“同一表达式”会指向不同 key）。
        assert!(!is_external_pure(&Expr::FuncCall {
            qualifier: None,
            name: "external".into(),
            args: vec![
                Expr::StringLit("svc".into()),
                Expr::Field(crate::ast::FieldRef::Simple("k".into())),
            ],
        }));
        // 非算术算子（比较）也不是阈值可用的标量表达式。
        assert!(!is_external_pure(&binop(
            BinOp::Eq,
            to_int(ext("svc", "k")),
            num(1.0)
        )));
    }

    #[test]
    fn degenerate_constants_are_not_dynamic_thresholds() {
        // 1/0 也是 external-pure（纯字面量 + 算术），但没有外部依赖：
        // 它必须继续按“不可求值的常量”报错，而不是变成一个永远等不到初值的槽位。
        let degenerate = binop(BinOp::Div, num(1.0), num(0.0));
        assert!(is_external_pure(&degenerate));
        assert!(!is_dynamic_threshold(&degenerate));

        assert!(is_dynamic_threshold(&to_int(ext("svc", "k"))));
        // 常量不是动态阈值。
        assert!(!is_dynamic_threshold(&num(5.0)));
    }

    #[test]
    fn eval_external_pure_mirrors_runtime_scalar_semantics() {
        let mut lookup = |_s: &str, _a: &[String]| Some(8.0);
        assert_eq!(
            eval_external_pure(&to_int(ext("svc", "k")), &mut lookup),
            Some(8.0)
        );
        assert_eq!(
            eval_external_pure(
                &binop(BinOp::Mul, to_int(ext("svc", "k")), num(2.0)),
                &mut lookup
            ),
            Some(16.0)
        );

        // to_int 只接受整值（与运行期一致：不静默截断 8.5）。
        let mut frac = |_s: &str, _a: &[String]| Some(8.5);
        assert_eq!(
            eval_external_pure(&to_int(ext("svc", "k")), &mut frac),
            None
        );

        // 后端取不到值 → None（bootstrap 视为启动失败）。
        let mut missing = |_s: &str, _a: &[String]| None;
        assert_eq!(
            eval_external_pure(&to_int(ext("svc", "k")), &mut missing),
            None
        );
    }

    #[test]
    fn to_int_accepts_string_literals_like_the_runtime() {
        // 运行期 `to_int_value(Str)` 走 `parse_int_str`：`"8"` / `"8.0"` 可转换，
        // `"8.5"` 不可转换（不静默截断）。
        let call = |s: &str| Expr::FuncCall {
            qualifier: None,
            name: "to_int".into(),
            args: vec![Expr::StringLit(s.into())],
        };
        let mut lookup = |_s: &str, _a: &[String]| None;
        assert_eq!(eval_external_pure(&call("8"), &mut lookup), Some(8.0));
        assert_eq!(eval_external_pure(&call(" 8.0 "), &mut lookup), Some(8.0));
        assert_eq!(eval_external_pure(&call("8.5"), &mut lookup), None);
        assert_eq!(eval_external_pure(&call("oops"), &mut lookup), None);
    }

    #[test]
    fn collect_external_calls_reports_service_and_args() {
        let expr = binop(
            BinOp::Add,
            to_int(ext("svc", "k1")),
            to_int(ext("svc", "k2")),
        );
        let mut out = Vec::new();
        collect_external_calls(&expr, &mut out);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].service, "svc");
        assert_eq!(out[0].args, vec!["k1".to_string()]);
        assert_eq!(out[1].args, vec!["k2".to_string()]);
    }

    #[test]
    fn contains_external_call_detects_nested_usage() {
        assert!(contains_external_call(&to_int(ext("svc", "k"))));
        assert!(!contains_external_call(&binop(
            BinOp::Add,
            num(1.0),
            num(2.0)
        )));
    }
}
