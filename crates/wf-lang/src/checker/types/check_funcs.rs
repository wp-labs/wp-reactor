//! WFL 内建函数目录与编译期契约：函数名 → 参数/返回签名规则、调用点类型检查
//! （`check_func_call`）与特判（时间函数/聚合/窗口查询等）。

use crate::ast::{Expr, FieldRef, Measure};
use crate::schema::BaseType;

use super::infer::infer_type;
use super::{ValType, compatible, is_numeric, is_orderable, unify_array_element_type};
use crate::checker::scope::{Scope, StatLabelStage};
use crate::checker::{CheckError, Severity};

/// 统一样板：规则检查错误（severity=Error / rule=当前规则 / 无 test 归属）。
fn rule_error(rule_name: &str, message: impl Into<String>) -> CheckError {
    CheckError {
        severity: Severity::Error,
        rule: Some(rule_name.to_string()),
        test: None,
        message: message.into(),
    }
}

fn is_scalar_stringable_type(t: &ValType) -> bool {
    matches!(
        t,
        ValType::Base(
            BaseType::Chars
                | BaseType::Digit
                | BaseType::Float
                | BaseType::Bool
                | BaseType::Time
                | BaseType::Ip
                | BaseType::Hex
        ) | ValType::Bool
            | ValType::Numeric
    )
}

fn is_array_like(t: &ValType) -> bool {
    matches!(
        t,
        ValType::Array(_) | ValType::ArrayAny | ValType::EmptyArray
    )
}

fn check_join_values(
    name: &str,
    args: &[Expr],
    start: usize,
    scope: &Scope<'_>,
    rule_name: &str,
    errors: &mut Vec<CheckError>,
) {
    for (i, arg) in args.iter().enumerate().skip(start) {
        if let Some(t) = infer_type(arg, scope)
            && !is_scalar_stringable_type(&t)
        {
            errors.push(rule_error(
                rule_name,
                format!("{}() argument {} must be scalar, got {:?}", name, i + 1, t),
            ));
        }
    }
}

fn unify_mvappend_element_type(existing: &ValType, incoming: &ValType) -> Option<ValType> {
    match (existing, incoming) {
        (ValType::ArrayAny, _) | (_, ValType::ArrayAny) => Some(ValType::ArrayAny),
        (ValType::Base(left), ValType::Base(right)) => {
            unify_array_element_type(left, right).map(ValType::Base)
        }
        _ if compatible(existing, incoming) => Some(existing.clone()),
        _ => None,
    }
}

pub(super) struct FuncCheckCtx<'a, 'scope> {
    pub scope: &'a Scope<'scope>,
    pub rule_name: &'a str,
    pub allow_l3_funcs: bool,
    pub allow_mixed_coalesce: bool,
}

pub(crate) fn check_func_call(
    qualifier: Option<&str>,
    name: &str,
    args: &[Expr],
    ctx: FuncCheckCtx<'_, '_>,
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;
    let allow_l3_funcs = ctx.allow_l3_funcs;

    if qualifier == Some("stat") && matches!(name, "count" | "value") {
        check_stat_func(name, args, scope, rule_name, errors);
        return;
    }
    if qualifier.is_none() && is_stat_selector_name(name) {
        errors.push(rule_error(rule_name, format!("stat selector `{name}(...)` can only be used inside stat.count(...) or stat.value(...)")));
        return;
    }

    // `has(...)` 是**窗口方法调用**，必须带 window 限定名（`<window>.has(field)`）。
    // 无限定的 `has(...)` 在任何求值器里都没有实现——wf-cep 只在 `qualifier =
    // Some(window)` 时落到 `eval_window_has`（`wf-cep/cep/eval/mod.rs`），引擎分派表
    // 也没有 `has` 条目，两边都恒返回 `None`（静默失效；warp-fusion#101 同类）。
    if qualifier.is_none() && name == "has" {
        errors.push(rule_error(
            rule_name,
            "has() requires a window qualifier: write `<window>.has(field)` (unqualified has() is not implemented)"
                .to_string(),
        ));
        return;
    }

    if !allow_l3_funcs && super::is_l3_instance_func(name) {
        errors.push(rule_error(
            rule_name,
            format!(
                "{}() is not allowed in guard expressions; use it in score/entity/yield instead",
                name
            ),
        ));
        return;
    }

    // 内建函数按类别分派（2026-09-03 拆件）：分派集合与各 check_*_func 内
    // match 由同一类别表生成；新增内建函数须加入对应类别并保持集合同步。
    if matches!(
        name,
        "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "collect_set"
            | "collect_list"
            | "first"
            | "last"
            | "stddev"
            | "percentile"
    ) {
        check_agg_func(&ctx, name, args, errors);
    } else if matches!(
        name,
        "abs"
            | "ceil"
            | "floor"
            | "round"
            | "sqrt"
            | "exp"
            | "sign"
            | "trunc"
            | "is_finite"
            | "pow"
            | "log"
            | "clamp"
    ) {
        check_numeric_func(&ctx, name, args, errors);
    } else if matches!(
        name,
        "time_diff"
            | "time_bucket"
            | "bucket_end"
            | "phase_bucket"
            | "now"
            | "now_s"
            | "now_ms"
            | "now_us"
            | "now_ns"
            | "time_to_s"
            | "time_to_ms"
            | "strftime"
            | "strptime"
    ) {
        check_time_func(&ctx, name, args, errors);
    } else if matches!(
        name,
        "regex_match"
            | "cidr_match"
            | "count_char"
            | "contains"
            | "startswith"
            | "endswith"
            | "startswith_any"
            | "endswith_any"
            | "md5"
            | "sha1"
            | "sha256"
            | "hex"
            | "sha1_n"
            | "stable_id"
            | "join"
            | "join_by"
            | "substr"
            | "replace"
            | "replace_plain"
            | "trim"
            | "ltrim"
            | "rtrim"
            | "concat"
            | "indexof"
            | "lower"
            | "upper"
            | "len"
            | "to_int"
    ) {
        check_str_func(&ctx, name, args, errors);
    } else if matches!(
        name,
        "mvcount"
            | "mvjoin"
            | "split"
            | "mvdedup"
            | "mvsort"
            | "mvreverse"
            | "mvindex"
            | "mvappend"
    ) {
        check_mv_func(&ctx, name, args, errors);
    } else if matches!(
        name,
        "has"
            | "baseline"
            | "baseline_dev"
            | "coalesce"
            | "merge"
            | "isnull"
            | "isnotnull"
            | "is_blank"
            | "null_if_blank"
            | "default_if_blank"
    ) {
        check_misc_func(&ctx, name, args, errors);
    }
}
/// agg 类内建函数检查（2026-09-03 自 check_func_call 拆出；arm 原样搬移）。
fn check_agg_func(
    ctx: &FuncCheckCtx<'_, '_>,
    name: &str,
    args: &[Expr],
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;
    match name {
        "count" => {
            // T4: argument should be a set-level reference (bare alias), not a
            // field projection — including nested paths, which have no column
            // to count (they would silently omit at runtime).
            if let Some(Expr::Field(
                FieldRef::Qualified(..) | FieldRef::Bracketed(..) | FieldRef::Path { .. },
            )) = args.first()
            {
                errors.push(rule_error(
                    rule_name,
                    "count() expects a set-level argument (alias), not a field projection"
                        .to_string(),
                ));
            }
        }
        "sum" | "avg" => {
            // Nested paths are not aggregateable as flat columns → reject them
            // (consistent with first/last/collect_*, which also reject Path).
            if matches!(args.first(), Some(Expr::Field(FieldRef::Path { .. }))) {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "{}() argument must be a column projection (alias.field)",
                        name
                    ),
                ));
            }
            if let Some(Expr::Field(FieldRef::Simple(alias_name))) = args.first()
                && matches!(
                    scope.resolve_field_ref(&FieldRef::Simple(alias_name.clone())),
                    Ok(None)
                )
            {
                errors.push(rule_error(rule_name, format!("{}() requires a field projection like alias.field; set-level alias `{}` is not allowed", name, alias_name)));
            }
            // T1: field must be digit or float
            if let Some(arg) = args.first()
                && let Some(t) = infer_type(arg, scope)
                && !is_numeric(&t)
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires a numeric field, got {:?}", name, t),
                ));
            }
        }
        "min" | "max" => {
            // Nested paths are not aggregateable as flat columns → reject them.
            if matches!(args.first(), Some(Expr::Field(FieldRef::Path { .. }))) {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "{}() argument must be a column projection (alias.field)",
                        name
                    ),
                ));
            }
            if let Some(Expr::Field(FieldRef::Simple(alias_name))) = args.first()
                && matches!(
                    scope.resolve_field_ref(&FieldRef::Simple(alias_name.clone())),
                    Ok(None)
                )
            {
                errors.push(rule_error(rule_name, format!("{}() requires a field projection like alias.field; set-level alias `{}` is not allowed", name, alias_name)));
            }
            // T2: field must be orderable
            if let Some(arg) = args.first()
                && let Some(t) = infer_type(arg, scope)
                && !is_orderable(&t)
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires an orderable field, got {:?}", name, t),
                ));
            }
        }
        "collect_set" | "collect_list" => {
            // T22: argument must be Column projection (alias.field)
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 argument: alias.field", name),
                ));
            } else if !matches!(
                args[0],
                Expr::Field(FieldRef::Qualified(..)) | Expr::Field(FieldRef::Bracketed(..))
            ) {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "{}() argument must be a column projection (alias.field)",
                        name
                    ),
                ));
            }
        }
        "first" | "last" => {
            // T23: argument must be Column projection (alias.field)
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 argument: alias.field", name),
                ));
            } else if !matches!(
                args[0],
                Expr::Field(FieldRef::Qualified(..)) | Expr::Field(FieldRef::Bracketed(..))
            ) {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "{}() argument must be a column projection (alias.field)",
                        name
                    ),
                ));
            }
        }
        // L3 Statistical functions (M28.3)
        "stddev" => {
            // T24: field must be digit or float
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    "stddev() requires exactly 1 argument: alias.field".to_string(),
                ));
            } else if let Some(arg) = args.first() {
                if let Some(t) = infer_type(arg, scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("stddev() requires a numeric field, got {:?}", t),
                    ));
                }
                // Also check it's a column projection
                if !matches!(
                    args[0],
                    Expr::Field(FieldRef::Qualified(..)) | Expr::Field(FieldRef::Bracketed(..))
                ) {
                    errors.push(rule_error(
                        rule_name,
                        "stddev() argument must be a column projection (alias.field)".to_string(),
                    ));
                }
            }
        }
        "percentile" => {
            // T25: percentile(field, p) where field is numeric, p is 0-100
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "percentile() requires exactly 2 arguments: (field, p)".to_string(),
                ));
            } else {
                // First arg must be numeric column
                if let Some(t) = infer_type(&args[0], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("percentile() field must be numeric, got {:?}", t),
                    ));
                }
                if !matches!(
                    args[0],
                    Expr::Field(FieldRef::Qualified(..)) | Expr::Field(FieldRef::Bracketed(..))
                ) {
                    errors.push(rule_error(
                        rule_name,
                        "percentile() field must be a column projection (alias.field)".to_string(),
                    ));
                }
                // Second arg must be digit literal 0-100
                match &args[1] {
                    Expr::Number(p) if *p >= 0.0 && *p <= 100.0 => {} // OK
                    _ => {
                        errors.push(rule_error(
                            rule_name,
                            "percentile() p must be a number literal 0-100".to_string(),
                        ));
                    }
                }
            }
        }
        _ => {}
    }
}

/// numeric 类内建函数检查（2026-09-03 自 check_func_call 拆出；arm 原样搬移）。
fn check_numeric_func(
    ctx: &FuncCheckCtx<'_, '_>,
    name: &str,
    args: &[Expr],
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;
    match name {
        "abs" | "ceil" | "floor" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 numeric argument", name),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !is_numeric(&t)
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() argument must be numeric, got {:?}", name, t),
                ));
            }
        }
        "round" => {
            if args.len() != 1 && args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "round() requires 1 or 2 arguments: (value, [precision])".to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("round() first argument must be numeric, got {:?}", t),
                    ));
                }
                if args.len() == 2
                    && let Some(t) = infer_type(&args[1], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("round() second argument must be numeric, got {:?}", t),
                    ));
                }
            }
        }
        "sqrt" | "exp" | "sign" | "trunc" | "is_finite" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 numeric argument", name),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !is_numeric(&t)
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() argument must be numeric, got {:?}", name, t),
                ));
            }
        }
        "pow" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "pow() requires exactly 2 numeric arguments: (x, y)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !is_numeric(&t)
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("pow() argument {} must be numeric, got {:?}", i + 1, t),
                        ));
                    }
                }
            }
        }
        "log" => {
            if args.len() != 1 && args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "log() requires 1 or 2 numeric arguments: (x, [base])".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !is_numeric(&t)
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("log() argument {} must be numeric, got {:?}", i + 1, t),
                        ));
                    }
                }
            }
        }
        "clamp" => {
            if args.len() != 3 {
                errors.push(rule_error(
                    rule_name,
                    "clamp() requires exactly 3 numeric arguments: (x, min, max)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !is_numeric(&t)
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("clamp() argument {} must be numeric, got {:?}", i + 1, t),
                        ));
                    }
                }
            }
        }
        _ => {}
    }
}

/// time 类内建函数检查（2026-09-03 自 check_func_call 拆出；arm 原样搬移）。
fn check_time_func(
    ctx: &FuncCheckCtx<'_, '_>,
    name: &str,
    args: &[Expr],
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;
    match name {
        "time_diff" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "time_diff() requires exactly 2 arguments: (t1, t2)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Time))
                        && !is_numeric(&t)
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!(
                                "time_diff() argument {} must be time or numeric, got {:?}",
                                i + 1,
                                t
                            ),
                        ));
                    }
                }
            }
        }
        "time_bucket" | "bucket_end" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "{}() requires exactly 2 arguments: (time, interval_seconds)",
                        name
                    ),
                ));
            } else {
                // First argument must be time or numeric
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Time))
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "{}() first argument must be time or numeric, got {:?}",
                            name, t
                        ),
                    ));
                }
                // Second argument must be numeric (duration in seconds)
                if let Some(t) = infer_type(&args[1], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "{}() second argument must be numeric (interval seconds), got {:?}",
                            name, t
                        ),
                    ));
                }
            }
        }
        "phase_bucket" => {
            // 相位折叠：phase_bucket(t, period_s, bucket_s) → 周期内桶序号。
            // 折叠口径见 baseline-online-design.md §11.7（epoch mod period div bucket）。
            if args.len() != 3 {
                errors.push(rule_error(
                    rule_name,
                    "phase_bucket() requires exactly 3 arguments: (time, period_seconds, bucket_seconds)"
                        .to_string(),
                ));
            } else {
                // First argument must be time or numeric
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Time))
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "phase_bucket() first argument must be time or numeric, got {:?}",
                            t
                        ),
                    ));
                }
                // Second/third must be numeric (period/bucket in seconds)
                for (i, arg) in args.iter().enumerate().skip(1) {
                    if let Some(t) = infer_type(arg, scope)
                        && !is_numeric(&t)
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!(
                                "phase_bucket() argument {} must be numeric (seconds), got {:?}",
                                i + 1,
                                t
                            ),
                        ));
                    }
                }
            }
        }
        "now" | "now_s" | "now_ms" | "now_us" | "now_ns" if !args.is_empty() => {
            errors.push(rule_error(
                rule_name,
                format!("{}() requires no arguments", name),
            ));
        }
        "now" | "now_s" | "now_ms" | "now_us" | "now_ns" => {}
        "time_to_s" | "time_to_ms" => {
            // time 值 → 秒/毫秒 epoch（issue #69）：接受 time 或数值参数，返回 digit。
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 argument: (time)", name),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !compatible(&t, &ValType::Base(BaseType::Time))
                && !is_numeric(&t)
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() argument must be time or numeric, got {:?}", name, t),
                ));
            }
        }
        "strftime" => {
            if args.len() != 1 && args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "strftime() requires 1 or 2 arguments: (time[, format])".to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Time))
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "strftime() first argument must be time or numeric, got {:?}",
                            t
                        ),
                    ));
                }
                if args.len() == 2
                    && let Some(t) = infer_type(&args[1], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("strftime() second argument must be chars, got {:?}", t),
                    ));
                }
            }
        }
        "strptime" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "strptime() requires exactly 2 arguments: (text, format)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("strptime() argument {} must be chars, got {:?}", i + 1, t),
                        ));
                    }
                }
            }
        }
        _ => {}
    }
}

/// str 类内建函数检查（2026-09-03 自 check_func_call 拆出；arm 原样搬移）。
fn check_str_func(
    ctx: &FuncCheckCtx<'_, '_>,
    name: &str,
    args: &[Expr],
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;

    // 字符串族再分派（2026-09-03）：pattern/hash 族抽 check_pattern_func /
    // check_hash_func；文本核心 arm 留在下方 match。
    if matches!(
        name,
        "regex_match"
            | "cidr_match"
            | "contains"
            | "startswith"
            | "endswith"
            | "startswith_any"
            | "endswith_any"
    ) {
        check_pattern_func(ctx, name, args, errors);
        return;
    }
    if matches!(
        name,
        "md5" | "sha1" | "sha256" | "hex" | "sha1_n" | "stable_id"
    ) {
        check_hash_func(ctx, name, args, errors);
        return;
    }
    match name {
        "count_char" => {
            // count_char(text, ch)：统计 ch 在 text 中的出现次数（Flink q14 UDF 同款）。
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "count_char() requires exactly 2 arguments: (text, char)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("count_char() argument {} must be chars, got {:?}", i + 1, t),
                        ));
                    }
                }
            }
        }
        "join" => {
            if args.is_empty() {
                errors.push(rule_error(
                    rule_name,
                    "join() requires at least 1 argument".to_string(),
                ));
            } else {
                check_join_values("join", args, 0, scope, rule_name, errors);
            }
        }
        "join_by" => {
            if args.len() < 2 {
                errors.push(rule_error(
                    rule_name,
                    "join_by() requires at least 2 arguments: (separator, value, ...)".to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("join_by() separator must be chars, got {:?}", t),
                    ));
                }
                check_join_values("join_by", args, 1, scope, rule_name, errors);
            }
        }
        "substr" => {
            if args.len() != 2 && args.len() != 3 {
                errors.push(rule_error(
                    rule_name,
                    "substr() requires 2 or 3 arguments: (text, start, [length])".to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("substr() first argument must be chars, got {:?}", t),
                    ));
                }
                if let Some(t) = infer_type(&args[1], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("substr() second argument must be numeric, got {:?}", t),
                    ));
                }
                if args.len() == 3
                    && let Some(t) = infer_type(&args[2], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("substr() third argument must be numeric, got {:?}", t),
                    ));
                }
            }
        }
        "replace" => {
            if args.len() != 3 {
                errors.push(rule_error(
                    rule_name,
                    "replace() requires exactly 3 arguments: (text, pattern, replacement)"
                        .to_string(),
                ));
            } else {
                // text + replacement must be chars
                for (i, arg) in [0usize, 2usize].iter().copied().enumerate() {
                    if let Some(t) = infer_type(&args[arg], scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        let pos = if i == 0 { 1 } else { 3 };
                        errors.push(rule_error(
                            rule_name,
                            format!("replace() argument {} must be chars, got {:?}", pos, t),
                        ));
                    }
                }
                // pattern should be a valid regex string literal
                match &args[1] {
                    Expr::StringLit(pat) => {
                        if regex_syntax::Parser::new().parse(pat).is_err() {
                            errors.push(rule_error(
                                rule_name,
                                format!("replace() pattern \"{}\" is not valid regex", pat),
                            ));
                        }
                    }
                    _ => {
                        errors.push(rule_error(
                            rule_name,
                            "replace() second argument must be a string literal regex pattern"
                                .to_string(),
                        ));
                    }
                }
            }
        }
        "replace_plain" => {
            if args.len() != 3 {
                errors.push(rule_error(
                    rule_name,
                    "replace_plain() requires exactly 3 arguments: (text, from, to)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!(
                                "replace_plain() argument {} must be chars, got {:?}",
                                i + 1,
                                t
                            ),
                        ));
                    }
                }
            }
        }
        "trim" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    "trim() requires exactly 1 argument".to_string(),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !compatible(&t, &ValType::Base(BaseType::Chars))
            {
                errors.push(rule_error(
                    rule_name,
                    format!("trim() argument must be chars, got {:?}", t),
                ));
            }
        }
        "ltrim" | "rtrim" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 argument", name),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !compatible(&t, &ValType::Base(BaseType::Chars))
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() argument must be chars, got {:?}", name, t),
                ));
            }
        }
        "concat" if args.is_empty() => {
            errors.push(rule_error(
                rule_name,
                "concat() requires at least 1 argument".to_string(),
            ));
        }
        "concat" => {}
        "indexof" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "indexof() requires exactly 2 arguments: (text, needle)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("indexof() argument {} must be chars, got {:?}", i + 1, t),
                        ));
                    }
                }
            }
        }
        "lower" | "upper" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 argument", name),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !compatible(&t, &ValType::Base(BaseType::Chars))
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() argument must be chars, got {:?}", name, t),
                ));
            }
        }
        "len" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    "len() requires exactly 1 argument".to_string(),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !compatible(&t, &ValType::Base(BaseType::Chars))
            {
                errors.push(rule_error(
                    rule_name,
                    format!("len() argument must be chars, got {:?}", t),
                ));
            }
        }
        "to_int" => {
            // to_int(x)：数字字符串 → 精确整数；已是整数/整值浮点则取整数；
            // 空串、非数字、非整值（如 "6.5"）运行时得 null（返回 None）。
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    "to_int() requires exactly 1 argument".to_string(),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !(compatible(&t, &ValType::Base(BaseType::Chars))
                    || compatible(&t, &ValType::Base(BaseType::Digit))
                    || compatible(&t, &ValType::Base(BaseType::Float)))
            {
                errors.push(rule_error(
                    rule_name,
                    format!("to_int() argument must be chars or a number, got {:?}", t),
                ));
            }
        }
        // L3 Collection functions (M28.2)
        _ => {}
    }
}

/// pattern 类内建函数检查（2026-09-03 自 check_str_func 拆出；arm 原样搬移）。
fn check_pattern_func(
    ctx: &FuncCheckCtx<'_, '_>,
    name: &str,
    args: &[Expr],
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;
    match name {
        "regex_match" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "regex_match() requires exactly 2 arguments: (field, pattern)".to_string(),
                ));
            } else {
                // First argument should be Chars
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("regex_match() first argument must be chars, got {:?}", t),
                    ));
                }
                // Second argument should be a string literal (compile-time regex check)
                match &args[1] {
                    Expr::StringLit(pat) => {
                        if regex_syntax::Parser::new().parse(pat).is_err() {
                            errors.push(rule_error(
                                rule_name,
                                format!("regex_match() pattern \"{}\" is not valid regex", pat),
                            ));
                        }
                    }
                    _ => {
                        let detail = match &args[1] {
                            Expr::Field(FieldRef::Simple(n)) => format!(
                                " (reference to `{}` — declare a rule-level `let` with a string-literal pattern to reuse a regex)",
                                n
                            ),
                            _ => String::new(),
                        };
                        errors.push(rule_error(
                            rule_name,
                            format!(
                                "regex_match() second argument must be a string literal pattern{}",
                                detail
                            ),
                        ));
                    }
                }
            }
        }
        "cidr_match" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "cidr_match() requires exactly 2 arguments: (ip, subnet)".to_string(),
                ));
            } else {
                // First argument: IP 字段（Ip）或字符串（Chars）都可。
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                    && !matches!(t, ValType::Base(BaseType::Ip))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "cidr_match() first argument must be an IP or string field, got {:?}",
                            t
                        ),
                    ));
                }
                // Second argument: 字符串字面量，编译期校验 CIDR 合法性。
                match &args[1] {
                    Expr::StringLit(cidr) => {
                        if crate::cidr::Cidr::parse(cidr).is_none() {
                            errors.push(rule_error(rule_name, format!("cidr_match() subnet \"{}\" is not a valid CIDR (expect addr/prefix)", cidr)));
                        }
                    }
                    _ => {
                        errors.push(rule_error(
                            rule_name,
                            "cidr_match() second argument must be a string literal CIDR"
                                .to_string(),
                        ));
                    }
                }
            }
        }
        "contains" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "contains() requires exactly 2 arguments: (haystack, needle)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("contains() argument {} must be chars, got {:?}", i + 1, t),
                        ));
                    }
                }
            }
        }
        "startswith" | "endswith" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "{}() requires exactly 2 arguments: (text, prefix_or_suffix)",
                        name
                    ),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("{}() argument {} must be chars, got {:?}", name, i + 1, t),
                        ));
                    }
                }
            }
        }
        "startswith_any" | "endswith_any" => {
            if args.len() < 2 {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "{}() requires at least 2 arguments: (text, prefix_or_suffix, ...)",
                        name
                    ),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("{}() argument {} must be chars, got {:?}", name, i + 1, t),
                        ));
                    }
                }
            }
        }
        _ => {}
    }
}

/// hash 类内建函数检查（2026-09-03 自 check_str_func 拆出；arm 原样搬移）。
fn check_hash_func(
    ctx: &FuncCheckCtx<'_, '_>,
    name: &str,
    args: &[Expr],
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;
    match name {
        "md5" | "sha1" | "sha256" | "hex" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 argument", name),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !compatible(&t, &ValType::Base(BaseType::Chars))
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() argument must be chars, got {:?}", name, t),
                ));
            }
        }
        "sha1_n" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "sha1_n() requires exactly 2 arguments: (text, length)".to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("sha1_n() first argument must be chars, got {:?}", t),
                    ));
                }
                if let Some(t) = infer_type(&args[1], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("sha1_n() second argument must be numeric, got {:?}", t),
                    ));
                }
                match &args[1] {
                    Expr::Number(n)
                        if n.is_finite() && n.fract() == 0.0 && *n >= 1.0 && *n <= 40.0 => {}
                    Expr::Number(_) => errors.push(rule_error(
                        rule_name,
                        "sha1_n() length must be an integer from 1 to 40".to_string(),
                    )),
                    _ => {}
                }
            }
        }
        "stable_id" => {
            if args.len() < 2 {
                errors.push(rule_error(
                    rule_name,
                    "stable_id() requires at least 2 arguments: (prefix, value, ...)".to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("stable_id() prefix must be chars, got {:?}", t),
                    ));
                }
                for (i, arg) in args.iter().enumerate().skip(1) {
                    if let Some(t) = infer_type(arg, scope)
                        && !is_scalar_stringable_type(&t)
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("stable_id() argument {} must be scalar, got {:?}", i + 1, t),
                        ));
                    }
                }
            }
        }
        _ => {}
    }
}

/// mv 类内建函数检查（2026-09-03 自 check_func_call 拆出；arm 原样搬移）。
fn check_mv_func(
    ctx: &FuncCheckCtx<'_, '_>,
    name: &str,
    args: &[Expr],
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;
    match name {
        "mvcount" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    "mvcount() requires exactly 1 argument".to_string(),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !is_array_like(&t)
            {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "mvcount() argument must be an array expression, got {:?}",
                        t
                    ),
                ));
            }
        }
        "mvjoin" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "mvjoin() requires exactly 2 arguments: (array_expr, separator)".to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope)
                    && !is_array_like(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "mvjoin() first argument must be an array expression, got {:?}",
                            t
                        ),
                    ));
                }
                if let Some(t) = infer_type(&args[1], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "mvjoin() second argument must be chars separator, got {:?}",
                            t
                        ),
                    ));
                }
            }
        }
        "split" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "split() requires exactly 2 arguments: (text, separator)".to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("split() first argument must be chars, got {:?}", t),
                    ));
                }
                if let Some(t) = infer_type(&args[1], scope)
                    && !compatible(&t, &ValType::Base(BaseType::Chars))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("split() second argument must be chars, got {:?}", t),
                    ));
                }
            }
        }
        "mvdedup" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    "mvdedup() requires exactly 1 argument".to_string(),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !is_array_like(&t)
            {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "mvdedup() argument must be an array expression, got {:?}",
                        t
                    ),
                ));
            }
        }
        "mvsort" | "mvreverse" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 argument", name),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !is_array_like(&t)
            {
                errors.push(rule_error(
                    rule_name,
                    format!(
                        "{}() argument must be an array expression, got {:?}",
                        name, t
                    ),
                ));
            }
        }
        "mvindex" => {
            if args.len() != 2 && args.len() != 3 {
                errors.push(rule_error(
                    rule_name,
                    "mvindex() requires 2 or 3 arguments: (array_expr, index, [end_index])"
                        .to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[0], scope) {
                    if !is_array_like(&t) {
                        errors.push(rule_error(
                            rule_name,
                            format!(
                                "mvindex() first argument must be an array expression, got {:?}",
                                t
                            ),
                        ));
                    } else if args.len() == 2
                        && matches!(t, ValType::ArrayAny | ValType::EmptyArray)
                    {
                        errors.push(rule_error(rule_name, format!("mvindex() cannot infer scalar result type from {:?}; use a typed array or the 3-argument slice form", t)));
                    }
                }
                if let Some(t) = infer_type(&args[1], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "mvindex() second argument must be numeric index, got {:?}",
                            t
                        ),
                    ));
                }
                if args.len() == 3
                    && let Some(t) = infer_type(&args[2], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "mvindex() third argument must be numeric index, got {:?}",
                            t
                        ),
                    ));
                }
            }
        }
        "mvappend" => {
            if args.is_empty() {
                errors.push(rule_error(
                    rule_name,
                    "mvappend() requires at least 1 argument".to_string(),
                ));
            } else {
                let mut element_type: Option<ValType> = None;
                for (idx, arg) in args.iter().enumerate() {
                    let Some(inferred) = infer_type(arg, scope) else {
                        continue;
                    };
                    let arg_element_type = match inferred {
                        ValType::Array(bt) | ValType::Base(bt) => ValType::Base(bt),
                        ValType::ArrayAny => ValType::ArrayAny,
                        ValType::EmptyArray => continue,
                        ValType::Bool => ValType::Base(BaseType::Bool),
                        other => {
                            errors.push(rule_error(rule_name, format!("mvappend() argument {} must be scalar or array expression, got {:?}", idx + 1, other)));
                            continue;
                        }
                    };
                    if let Some(existing) = &element_type {
                        if let Some(unified) =
                            unify_mvappend_element_type(existing, &arg_element_type)
                        {
                            element_type = Some(unified);
                        } else {
                            errors.push(rule_error(
                                rule_name,
                                format!(
                                    "mvappend() argument {} type {:?} is not compatible with {:?}",
                                    idx + 1,
                                    arg_element_type,
                                    existing
                                ),
                            ));
                        }
                    } else {
                        element_type = Some(arg_element_type);
                    }
                }
            }
        }
        _ => {}
    }
}

/// misc 类内建函数检查（2026-09-03 自 check_func_call 拆出；arm 原样搬移）。
fn check_misc_func(
    ctx: &FuncCheckCtx<'_, '_>,
    name: &str,
    args: &[Expr],
    errors: &mut Vec<CheckError>,
) {
    let scope = ctx.scope;
    let rule_name = ctx.rule_name;
    let allow_mixed_coalesce = ctx.allow_mixed_coalesce;
    match name {
        "has" => {
            // T11-T13: window.has() checks
            if args.is_empty() || args.len() > 2 {
                errors.push(rule_error(
                    rule_name,
                    "has() expects 1 or 2 arguments".to_string(),
                ));
            }
            // T12: second argument must be a string literal
            if args.len() == 2 && !matches!(args[1], Expr::StringLit(_)) {
                errors.push(rule_error(
                    rule_name,
                    "has() second argument must be a string literal (field name)".to_string(),
                ));
            }
        }
        "baseline" => {
            // T26: baseline(expr, dur) or baseline(expr, dur, method)
            if args.len() != 2 && args.len() != 3 {
                errors.push(rule_error(
                    rule_name,
                    "baseline() requires 2 or 3 arguments: (expr, duration, [method])".to_string(),
                ));
            } else {
                // First argument must be numeric
                if let Some(t) = infer_type(&args[0], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!("baseline() first argument must be numeric, got {:?}", t),
                    ));
                }
                // Second argument must be a positive number (duration in seconds)
                match &args[1] {
                    Expr::Number(n) if *n > 0.0 => {} // OK
                    _ => {
                        errors.push(rule_error(
                            rule_name,
                            "baseline() second argument must be a positive duration".to_string(),
                        ));
                    }
                }
                // Third argument (if present) must be a string literal: "mean", "ewma", or "median"
                if args.len() == 3 {
                    match &args[2] {
                        Expr::StringLit(method) => {
                            let valid_methods = ["mean", "ewma", "median"];
                            if !valid_methods.contains(&method.as_str()) {
                                errors.push(rule_error(rule_name, format!("baseline() method must be one of: mean, ewma, median, got '{}'", method)));
                            }
                        }
                        _ => {
                            errors.push(rule_error(rule_name, "baseline() method must be a string literal: \"mean\", \"ewma\", or \"median\"".to_string()));
                        }
                    }
                }
            }
        }
        "baseline_dev" => {
            // 近端 B judge：baseline_dev(entity, metric, value[, event_time]) → z-score。
            // 参数 0/1 为隔离键字段（Chars/可转字符串），参数 2 数值；
            // 可选第 4 参为相位折桶用事件时间表达式（数值 / time 字段）。
            if !(3..=4).contains(&args.len()) {
                errors.push(rule_error(
                    rule_name,
                    "baseline_dev() requires 3 or 4 arguments: (entity, metric, value[, event_time])"
                        .to_string(),
                ));
            } else {
                if let Some(t) = infer_type(&args[2], scope)
                    && !is_numeric(&t)
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "baseline_dev() third argument (value) must be numeric, got {:?}",
                            t
                        ),
                    ));
                }
                if args.len() == 4
                    && let Some(t) = infer_type(&args[3], scope)
                    && !is_numeric(&t)
                    && !matches!(t, ValType::Base(BaseType::Time))
                {
                    errors.push(rule_error(
                        rule_name,
                        format!(
                            "baseline_dev() fourth argument (event_time) must be numeric or time, got {:?}",
                            t
                        ),
                    ));
                }
            }
        }
        "coalesce" => {
            if args.is_empty() {
                errors.push(rule_error(
                    rule_name,
                    "coalesce() requires at least 1 argument".to_string(),
                ));
            } else if !allow_mixed_coalesce {
                let mut first_type: Option<ValType> = None;
                for (idx, arg) in args.iter().enumerate() {
                    let Some(inferred) = infer_type(arg, scope) else {
                        continue;
                    };
                    if let Some(existing) = &first_type {
                        if !(compatible(existing, &inferred)
                            || is_numeric(existing) && is_numeric(&inferred))
                        {
                            errors.push(rule_error(
                                rule_name,
                                format!(
                                    "coalesce() argument {} type {:?} is not compatible with {:?}",
                                    idx + 1,
                                    inferred,
                                    existing
                                ),
                            ));
                        }
                    } else {
                        first_type = Some(inferred);
                    }
                }
            }
        }
        "merge" => {
            if args.is_empty() {
                errors.push(rule_error(
                    rule_name,
                    "merge() requires at least 1 argument".to_string(),
                ));
            } else {
                for (idx, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&ValType::Object, &t)
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!("merge() argument {} must be object, got {:?}", idx + 1, t),
                        ));
                    }
                }
            }
        }
        "isnull" | "isnotnull" if args.len() != 1 => {
            errors.push(rule_error(
                rule_name,
                format!("{}() requires exactly 1 argument", name),
            ));
        }
        "isnull" | "isnotnull" => {}
        "is_blank" | "null_if_blank" => {
            if args.len() != 1 {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() requires exactly 1 argument", name),
                ));
            } else if let Some(t) = infer_type(&args[0], scope)
                && !compatible(&t, &ValType::Base(BaseType::Chars))
            {
                errors.push(rule_error(
                    rule_name,
                    format!("{}() argument must be chars, got {:?}", name, t),
                ));
            }
        }
        "default_if_blank" => {
            if args.len() != 2 {
                errors.push(rule_error(
                    rule_name,
                    "default_if_blank() requires exactly 2 arguments: (text, default)".to_string(),
                ));
            } else {
                for (i, arg) in args.iter().enumerate() {
                    if let Some(t) = infer_type(arg, scope)
                        && !compatible(&t, &ValType::Base(BaseType::Chars))
                    {
                        errors.push(rule_error(
                            rule_name,
                            format!(
                                "default_if_blank() argument {} must be chars, got {:?}",
                                i + 1,
                                t
                            ),
                        ));
                    }
                }
            }
        }
        _ => {}
    }
}

fn is_stat_selector_name(name: &str) -> bool {
    matches!(
        name,
        "window_event" | "match_event" | "match_distinct" | "trigger" | "final"
    )
}

fn check_stat_func(
    name: &str,
    args: &[Expr],
    scope: &Scope<'_>,
    rule_name: &str,
    errors: &mut Vec<CheckError>,
) {
    if args.len() != 1 {
        errors.push(rule_error(
            rule_name,
            format!("stat.{name}() requires exactly 1 stat selector argument"),
        ));
        return;
    }

    let Some((selector, symbol)) = parse_stat_selector(&args[0], rule_name, errors) else {
        return;
    };

    match (name, selector) {
        ("count", "window_event")
            if !scope.aliases.contains_key(symbol)
                || scope.join_windows.iter().any(|alias| alias == &symbol) =>
        {
            errors.push(rule_error(rule_name, format!("stat.count(window_event({symbol})) references unknown event alias `{symbol}`")));
        }
        ("count", "window_event") => {}
        ("count", "match_event") => {
            check_label_stage(
                scope,
                rule_name,
                symbol,
                StatLabelStage::Event,
                "stat.count(match_event(...))",
                errors,
           );
        }
        ("count", "match_distinct") => {
            match scope.stat_labels.get(symbol) {
                Some(info) if info.stage != StatLabelStage::Event => errors.push(rule_error(rule_name, format!("stat.count(match_distinct({symbol})) requires step label `{symbol}` to come from on event"))),
                Some(info) if info.uses_distinct && matches!(info.measure, Measure::Count) => {}
                Some(info) if info.uses_distinct => errors.push(rule_error(rule_name, format!("stat.count(match_distinct({symbol})) requires step label `{symbol}` to use distinct | count"))),
                Some(_) => errors.push(rule_error(rule_name, format!("stat.count(match_distinct({symbol})) requires step label `{symbol}` to use distinct"))),
                None => errors.push(unknown_label_error(
                    rule_name,
                    symbol,
                    "stat.count(match_distinct(...))",
               )),
            }
        }
        ("value", "trigger") => {
            check_label_stage(
                scope,
                rule_name,
                symbol,
                StatLabelStage::Event,
                "stat.value(trigger(...))",
                errors,
           );
        }
        ("value", "final") => {
            check_label_stage(
                scope,
                rule_name,
                symbol,
                StatLabelStage::Close,
                "stat.value(final(...))",
                errors,
           );
        }
        ("count", _) => errors.push(rule_error(rule_name, format!("stat.count() accepts window_event(...), match_event(...), or match_distinct(...), got {selector}(...)"))),
        ("value", _) => errors.push(rule_error(rule_name, format!("stat.value() accepts trigger(...) or final(...), got {selector}(...)"))),
        _ => {}
    }

    if matches!((name, selector), ("count", "match_event"))
        && let Some(info) = scope.stat_labels.get(symbol)
        && !matches!(info.measure, Measure::Count)
    {
        errors.push(rule_error(
            rule_name,
            format!(
                "stat.count(match_event({symbol})) requires step label `{symbol}` to use count"
            ),
        ));
    }
}

fn parse_stat_selector<'a>(
    expr: &'a Expr,
    rule_name: &str,
    errors: &mut Vec<CheckError>,
) -> Option<(&'a str, &'a str)> {
    let Expr::FuncCall {
        qualifier: None,
        name,
        args,
    } = expr
    else {
        errors.push(rule_error(
            rule_name,
            "stat functions require a selector such as window_event(alias) or trigger(label)"
                .to_string(),
        ));
        return None;
    };

    if !is_stat_selector_name(name) {
        errors.push(rule_error(
            rule_name,
            format!("unknown stat selector `{name}(...)`"),
        ));
        return None;
    }

    if args.len() != 1 {
        errors.push(rule_error(
            rule_name,
            format!("stat selector `{name}(...)` requires exactly 1 symbol argument"),
        ));
        return None;
    }

    let Expr::Field(FieldRef::Simple(symbol)) = &args[0] else {
        errors.push(rule_error(
            rule_name,
            format!(
                "stat selector `{name}(...)` requires a static symbol argument, without quotes"
            ),
        ));
        return None;
    };

    Some((name.as_str(), symbol.as_str()))
}

fn check_label_stage(
    scope: &Scope<'_>,
    rule_name: &str,
    label: &str,
    expected_stage: StatLabelStage,
    context: &str,
    errors: &mut Vec<CheckError>,
) {
    match scope.stat_labels.get(label) {
        Some(info) if info.stage == expected_stage => {}
        Some(_) => errors.push(rule_error(
            rule_name,
            format!(
                "{context} requires step label `{label}` to come from {}",
                stat_label_stage_name(expected_stage)
            ),
        )),
        None => errors.push(unknown_label_error(rule_name, label, context)),
    }
}

fn stat_label_stage_name(stage: StatLabelStage) -> &'static str {
    match stage {
        StatLabelStage::Event => "on event",
        StatLabelStage::Close => "on close",
    }
}

fn unknown_label_error(rule_name: &str, label: &str, context: &str) -> CheckError {
    CheckError {
        severity: Severity::Error,
        rule: Some(rule_name.to_string()),
        test: None,
        message: format!("{context} references unknown step label `{label}`"),
    }
}
