//! match 主体/close/key 块与步骤收集（match_p 目录拆分）：on-event 三种形态
//! （有序/`seq`/`any`）、`close` 块、`key` 映射与 match 步骤 `;` 终结；分支/
//! pipe 见 [`branch`]，seq 子句族见 [`seq`]。对外入口 [`parse_on_event_body`] /
//! [`key_block`] / [`OnEventBody`] 由 match_p/mod.rs 消费。

use winnow::combinator::{alt, cut_err, delimited, opt, preceded};
use winnow::error::{StrContext, StrContextValue};
use winnow::prelude::*;
use winnow::token::literal;

use crate::ast::*;
use crate::parse_utils::{duration_value, ident, kw, number_literal, ws_skip};

use super::branch::parse_step_branches;
use super::seq::seq_block_body;
use super::window::field_ref;

/// match body 的解析结果：`on event` 三种形态（有序/`seq`/`any`）、close 块、
/// `resolve` 子句与匹配模式。`match_p/mod.rs` 直接按字段组装 [`MatchClause`]。
pub(super) struct MatchBody {
    pub on_event: Vec<MatchStep>,
    pub on_close: Option<CloseBlock>,
    pub resolve: Option<ResolveClause>,
    /// `severity <name> when <label> <cmp> <number>`（从低到高）。
    pub severities: Vec<SeverityTier>,
    pub seq: Option<SeqClause>,
    pub match_mode: MatchMode,
}

/// 解析 match body 的三种形态（accu 已消费）：
///   `on event { ... } [close] [resolve]`  — ordered (default, backward compat)
///   `on event seq [mods] { ... }`         — ordered + within/not/consec/skip
///   `on event any { ... }`               — unordered co-occurrence
pub(super) fn parse_on_event_body(input: &mut &str) -> ModalResult<MatchBody> {
    ws_skip.parse_next(input)?;

    if opt(kw("seq")).parse_next(input)?.is_some() {
        // `on event seq { ... }` — ordered + within/not/consec/skip
        let seq = cut_err(seq_block_body)
            .context(StrContext::Expected(StrContextValue::Description(
                "seq block body",
            )))
            .parse_next(input)?;
        Ok(MatchBody {
            on_event: Vec::new(),
            on_close: None,
            resolve: None,
            severities: Vec::new(),
            seq: Some(seq),
            match_mode: MatchMode::Seq,
        })
    } else if opt(kw("any")).parse_next(input)?.is_some() {
        // `on event any { ... }` — unordered co-occurrence
        let steps = parse_any_block(input)?;
        Ok(MatchBody {
            on_event: steps,
            on_close: None,
            resolve: None,
            severities: Vec::new(),
            seq: None,
            match_mode: MatchMode::Any,
        })
    } else {
        // bare `on event { ... } [close] [resolve]` — ordered (backward compat)
        parse_ordered_block(input)
    }
}

/// `any { steps }`（调用方已消费 `any`）——无序共现块。
fn parse_any_block(input: &mut &str) -> ModalResult<Vec<MatchStep>> {
    preceded(
        ws_skip,
        delimited(cut_err(literal("{")), match_steps, cut_err(literal("}"))),
    )
    .parse_next(input)
}

/// 裸 `{ ... } [close] [resolve]`（backward compat 有序）——块体 + 可选
/// on/and close + 可选 resolve。
fn parse_ordered_block(input: &mut &str) -> ModalResult<MatchBody> {
    let on_event = cut_err(on_event_block)
        .context(StrContext::Expected(StrContextValue::Description(
            "'on event' block",
        )))
        .parse_next(input)?;
    ws_skip.parse_next(input)?;
    let on_close = opt(close_block).parse_next(input)?;
    ws_skip.parse_next(input)?;
    let mut resolve = opt(resolve_block).parse_next(input)?;
    ws_skip.parse_next(input)?;
    // `severity <name> when ...`（可多条，从低到高）——值分档。
    let mut severities = Vec::new();
    loop {
        ws_skip.parse_next(input)?;
        match opt(severity_clause).parse_next(input)? {
            Some(tier) => severities.push(tier),
            None => break,
        }
    }
    ws_skip.parse_next(input)?;
    // `emit once | emit every`：只能与 `resolve` 同现（生命周期概念）。
    if let Some(emit) = opt(emit_clause).parse_next(input)? {
        match resolve.as_mut() {
            Some(r) => r.emit = emit,
            None => {
                let mut err = winnow::error::ContextError::<StrContext>::new();
                err.push(StrContext::Label("'emit' requires a 'resolve' clause"));
                return Err(winnow::error::ErrMode::Cut(err));
            }
        }
    }
    Ok(MatchBody {
        on_event,
        on_close,
        resolve,
        severities,
        seq: None,
        match_mode: MatchMode::Seq,
    })
}

/// `severity <name> when <label> <cmp> <number>` —— 值分档的一档（从低到高）。
///
/// `label` 引用 `on event` 分支标签，阈值只接受数值字面量（可负）。
fn severity_clause(input: &mut &str) -> ModalResult<SeverityTier> {
    kw("severity").parse_next(input)?;
    ws_skip.parse_next(input)?;
    let name = cut_err(ident)
        .context(StrContext::Expected(StrContextValue::Description(
            "severity name after `severity` (e.g. `warning`)",
        )))
        .parse_next(input)?
        .to_string();
    ws_skip.parse_next(input)?;
    cut_err(kw("when"))
        .context(StrContext::Expected(StrContextValue::Description(
            "`when` after `severity <name>`",
        )))
        .parse_next(input)?;
    ws_skip.parse_next(input)?;
    let label = cut_err(ident)
        .context(StrContext::Expected(StrContextValue::Description(
            "measure label after `when` (an `on event` branch label)",
        )))
        .parse_next(input)?
        .to_string();
    ws_skip.parse_next(input)?;
    let cmp = cut_err(super::branch::cmp_op_step)
        .context(StrContext::Expected(StrContextValue::Description(
            "comparison operator after the severity label",
        )))
        .parse_next(input)?;
    ws_skip.parse_next(input)?;
    let threshold = cut_err(signed_number)
        .context(StrContext::Expected(StrContextValue::Description(
            "numeric threshold after the comparison",
        )))
        .parse_next(input)?;
    Ok(SeverityTier {
        name,
        label,
        cmp,
        threshold,
    })
}

/// 可带负号的数值字面量（`-5` / `90` / `0.5`）。
fn signed_number(input: &mut &str) -> ModalResult<f64> {
    let neg = opt(literal("-")).parse_next(input)?.is_some();
    let n = number_literal.parse_next(input)?;
    Ok(if neg { -n } else { n })
}

/// `emit once | emit every` —— episode 内 firing 的发射策略。
fn emit_clause(input: &mut &str) -> ModalResult<FiringEmit> {
    kw("emit").parse_next(input)?;
    ws_skip.parse_next(input)?;
    alt((
        kw("once").value(FiringEmit::Once),
        kw("every").value(FiringEmit::Every),
    ))
    .context(StrContext::Expected(StrContextValue::Description(
        "'once' or 'every' after 'emit'",
    )))
    .parse_next(input)
}

/// 收集 `{ ... }` 内条目直到 `}`（`}` 由调用方消费）：条目为空或解析失败
/// 均报语法错误；条目错误带 `desc` 描述上下文。pub(super)：seq.rs 复用。
pub(super) fn collect_until_close<T>(
    input: &mut &str,
    desc: &'static str,
    item: fn(&mut &str) -> ModalResult<T>,
) -> ModalResult<Vec<T>> {
    let mut items = Vec::new();
    loop {
        ws_skip.parse_next(input)?;
        if input.starts_with('}') {
            break;
        }
        let parsed = cut_err(item)
            .context(StrContext::Expected(StrContextValue::Description(desc)))
            .parse_next(input)?;
        items.push(parsed);
    }
    if items.is_empty() {
        return Err(winnow::error::ErrMode::Cut(
            winnow::error::ContextError::new(),
        ));
    }
    Ok(items)
}

/// `key { logical = alias.field; ... }`
pub(super) fn key_block(input: &mut &str) -> ModalResult<Vec<KeyMapItem>> {
    kw("key").parse_next(input)?;
    ws_skip.parse_next(input)?;
    cut_err(literal("{")).parse_next(input)?;
    let items = collect_until_close(input, "key mapping item", parse_key_mapping_item)?;
    cut_err(literal("}")).parse_next(input)?;
    Ok(items)
}

/// `logical = alias.field ;` —— 单条 key 映射（含 ';' 终结符）。
fn parse_key_mapping_item(input: &mut &str) -> ModalResult<KeyMapItem> {
    (
        cut_err(ident),
        ws_skip,
        cut_err(literal("=")),
        ws_skip,
        cut_err(field_ref),
        ws_skip,
        cut_err(literal(";")).context(StrContext::Expected(StrContextValue::Description(
            "';' after key mapping item",
        ))),
    )
        .map(|(logical, _, _, _, source, _, _)| KeyMapItem {
            logical_name: logical.to_string(),
            source_field: source,
        })
        .parse_next(input)
}

fn on_event_block(input: &mut &str) -> ModalResult<Vec<MatchStep>> {
    delimited(cut_err(literal("{")), match_steps, cut_err(literal("}"))).parse_next(input)
}

fn close_block(input: &mut &str) -> ModalResult<CloseBlock> {
    // Try "and close" first (AND mode), then "on close" (OR mode)
    let mode = alt((
        (kw("and"), ws_skip, kw("close")).map(|_| CloseMode::And),
        (kw("on"), ws_skip, kw("close")).map(|_| CloseMode::Or),
    ))
    .parse_next(input)?;
    let steps = preceded(
        ws_skip,
        delimited(cut_err(literal("{")), match_steps, cut_err(literal("}"))),
    )
    .parse_next(input)?;
    Ok(CloseBlock { mode, steps })
}

fn match_steps(input: &mut &str) -> ModalResult<Vec<MatchStep>> {
    collect_until_close(input, "match step", match_step)
}

/// `resolve after <dur> (hysteresis <pct>% | { <steps> }) [event | wall]`
/// — 告警恢复条件。
///
/// `after` 默认按**事件时间**度量；尾部写 `wall` 改为**处理墙钟**
/// （`docs/design/alert-lifecycle-design.md` §16.2）。语义约束见 checker。
fn resolve_block(input: &mut &str) -> ModalResult<ResolveClause> {
    kw("resolve").parse_next(input)?;
    ws_skip.parse_next(input)?;
    cut_err(kw("after"))
        .context(StrContext::Expected(StrContextValue::Description(
            "'after' in `resolve after <dur>`",
        )))
        .parse_next(input)?;
    ws_skip.parse_next(input)?;
    let after = cut_err(duration_value)
        .context(StrContext::Expected(StrContextValue::Description(
            "duration after `resolve after`",
        )))
        .parse_next(input)?;
    ws_skip.parse_next(input)?;

    if let Some(hysteresis_percent) = opt(hysteresis_tail).parse_next(input)? {
        ws_skip.parse_next(input)?;
        let clock = opt(clock_tail).parse_next(input)?.unwrap_or_default();
        return Ok(ResolveClause {
            after,
            hysteresis_percent: Some(hysteresis_percent),
            steps: Vec::new(),
            clock,
            emit: FiringEmit::Once,
        });
    }

    let steps = preceded(
        ws_skip,
        delimited(cut_err(literal("{")), match_steps, cut_err(literal("}"))),
    )
    .context(StrContext::Expected(StrContextValue::Description(
        "'{ ... }' resolve steps (or `hysteresis <pct>%`)",
    )))
    .parse_next(input)?;
    ws_skip.parse_next(input)?;
    let clock = opt(clock_tail).parse_next(input)?.unwrap_or_default();
    Ok(ResolveClause {
        after,
        hysteresis_percent: None,
        steps,
        clock,
        emit: FiringEmit::Once,
    })
}

/// `event | wall` —— `after` 的时钟（缺省 `event`）。
fn clock_tail(input: &mut &str) -> ModalResult<ResolveClock> {
    alt((
        kw("event").value(ResolveClock::Event),
        kw("wall").value(ResolveClock::Wall),
    ))
    .parse_next(input)
}

/// `hysteresis <number> %` — 百分比迟滞（返回百分数，如 `10%` → 10.0）。
fn hysteresis_tail(input: &mut &str) -> ModalResult<f64> {
    kw("hysteresis").parse_next(input)?;
    ws_skip.parse_next(input)?;
    let pct = cut_err(number_literal)
        .context(StrContext::Expected(StrContextValue::Description(
            "percentage value after `hysteresis`",
        )))
        .parse_next(input)?;
    ws_skip.parse_next(input)?;
    cut_err(literal("%"))
        .context(StrContext::Expected(StrContextValue::Description(
            "'%' after hysteresis percentage",
        )))
        .parse_next(input)?;
    Ok(pct)
}

/// `step_branch { ("||" | "&&") step_branch } ";"`
fn match_step(input: &mut &str) -> ModalResult<MatchStep> {
    let (branches, combine) = parse_step_branches(input)?;

    ws_skip.parse_next(input)?;
    cut_err(literal(";"))
        .context(StrContext::Expected(StrContextValue::Description(
            "';' after match step",
        )))
        .parse_next(input)?;

    Ok(MatchStep { branches, combine })
}
#[cfg(test)]
mod tests {
    use super::super::branch::{parse_has_branch, pipe_chain};
    use super::super::match_clause_only;
    use super::super::seq::{parse_seq_steps, seq_step};
    use super::*;
    use winnow::Parser;

    fn match_only(input: &str) -> MatchClause {
        let mut s = input;
        match_clause_only
            .parse_next(&mut s)
            .unwrap_or_else(|e| panic!("match_clause_only failed for {input:?}: {e:?}"))
    }

    /// 断言 `match` 子句解析失败（与 `match_p::tests::clause_err` 同义，本模块本地版）。
    fn clause_err(input: &str) {
        let mut s = input;
        assert!(
            match_clause_only.parse_next(&mut s).is_err(),
            "expected match_clause_only error for {input:?}"
        );
    }

    #[test]
    fn has_branch_implicit_count() {
        let mut s = "a";
        let branch = parse_has_branch(&mut s).expect("has a");
        assert_eq!(branch.source, "a");
        assert!(branch.guard.is_none());
        assert!(matches!(
            branch.pipe,
            PipeChain {
                measure: Measure::Count,
                cmp: CmpOp::Ge,
                ..
            }
        ));

        let mut s = "a && x == 1";
        let branch = parse_has_branch(&mut s).expect("has a && guard");
        assert!(branch.guard.is_some());
    }

    #[test]
    fn match_body_bare_seq_any() {
        // bare on event（backward compat）
        let mc = match_only("match<a:5m> { on event { e | count >= 1; } }");
        assert_eq!(mc.keys, vec![FieldRef::Simple("a".into())]);
        assert_eq!(mc.duration, std::time::Duration::from_secs(300));
        assert!(matches!(mc.match_mode, MatchMode::Seq));
        assert_eq!(mc.on_event.len(), 1);
        assert!(mc.seq.is_none());

        // seq + consec + not has within
        let mc = match_only("match<:5m> { on event seq consec { not has b within 1s; } }");
        assert!(matches!(mc.match_mode, MatchMode::Seq));
        let seq = mc.seq.expect("seq");
        assert!(seq.consec);
        assert_eq!(seq.steps.len(), 1);
        assert!(seq.steps[0].neg);
        assert_eq!(seq.steps[0].within, Some(std::time::Duration::from_secs(1)));

        // any（无序共现）
        let mc = match_only("match<:5m> { on event any { e | count >= 1; } }");
        assert!(matches!(mc.match_mode, MatchMode::Any));
        assert_eq!(mc.on_event.len(), 1);
    }

    #[test]
    fn seq_skip_policy_default_and_explicit() {
        // skip 缺省 = past_last
        let mc = match_only("match<:5m> { on event seq { has a; } }");
        let seq = mc.seq.expect("seq");
        assert!(!seq.consec);
        assert!(matches!(seq.skip, SeqSkip::PastLast));

        // consec + skip = to_next
        let mc = match_only("match<:5m> { on event seq consec skip = to_next { has a; has b; } }");
        let seq = mc.seq.expect("seq");
        assert!(seq.consec);
        assert!(matches!(seq.skip, SeqSkip::ToNext));
        assert_eq!(seq.steps.len(), 2);
    }

    #[test]
    fn key_mapping_block_items() {
        let mc = match_only(
            "match<a:5m> { key { k1 = e.f; k2 = e.obj[0]; } on event { e | count >= 1; } }",
        );
        let items = mc.key_mapping.expect("key mapping");
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].logical_name, "k1");
        assert_eq!(
            items[0].source_field,
            FieldRef::Qualified("e".into(), "f".into())
        );
        assert!(matches!(items[1].source_field, FieldRef::Path { .. }));
    }

    fn pipe(input: &str) -> PipeChain {
        let mut s = input;
        pipe_chain
            .parse_next(&mut s)
            .unwrap_or_else(|e| panic!("pipe_chain failed for {input:?}: {e:?}"))
    }

    #[test]
    fn pipe_chain_transforms_and_measure_tail() {
        // 纯 measure 尾部
        let p = pipe("| count >= 2");
        assert!(p.transforms.is_empty());
        assert_eq!(p.measure, Measure::Count);
        assert_eq!(p.cmp, CmpOp::Ge);
        assert_eq!(p.threshold, Expr::Number(2.0));

        // distinct 变换（可重复）在前，measure 收尾
        let p = pipe("| distinct | distinct | sum != 1");
        assert_eq!(p.transforms, vec![Transform::Distinct, Transform::Distinct]);
        assert_eq!(p.measure, Measure::Sum);
        assert_eq!(p.cmp, CmpOp::Ne);

        // 其余 cmp 走 alt
        assert_eq!(pipe("| avg <= 0").cmp, CmpOp::Le);
        assert_eq!(pipe("| min > 5").measure, Measure::Min);
        assert_eq!(pipe("| max == 9").measure, Measure::Max);
    }

    #[test]
    fn pipe_chain_requires_measure_tail() {
        let mut s = "| distinct";
        assert!(pipe_chain.parse_next(&mut s).is_err(), "transform 不是结尾");
        let mut s = "| 5";
        assert!(pipe_chain.parse_next(&mut s).is_err(), "缺少 measure");
    }

    fn seq_s(input: &str) -> SeqStep {
        let mut s = input;
        seq_step
            .parse_next(&mut s)
            .unwrap_or_else(|e| panic!("seq_step failed for {input:?}: {e:?}"))
    }

    #[test]
    fn seq_step_has_neg_within_and_aggregate() {
        // not has + within
        let st = seq_s("not has b within 1s;");
        assert!(st.neg);
        assert_eq!(st.branch.source, "b");
        assert!(matches!(
            st.branch.pipe,
            PipeChain {
                measure: Measure::Count,
                ..
            }
        ));
        assert_eq!(st.within, Some(std::time::Duration::from_secs(1)));

        // 聚合步骤：label: source.field + pipe
        let st = seq_s("l: e.f | count >= 3;");
        assert!(!st.neg);
        assert_eq!(st.branch.label.as_deref(), Some("l"));
        assert_eq!(st.branch.source, "e");
        assert!(matches!(st.branch.field, Some(FieldSelector::Dot(ref f)) if f == "f"));
        assert!(st.within.is_none());

        // 缺 `;` 报错
        let mut s = "has b";
        assert!(seq_step.parse_next(&mut s).is_err());
    }

    #[test]
    fn close_block_and_and_or_modes() {
        let mut s = "on close { e | count >= 1; }";
        let cb = close_block.parse_next(&mut s).expect("on close block");
        assert!(matches!(cb.mode, CloseMode::Or));
        assert_eq!(cb.steps.len(), 1);

        let mut s = "and close { t: e.sip | distinct | count >= 1; }";
        let cb = close_block.parse_next(&mut s).expect("and close block");
        assert!(matches!(cb.mode, CloseMode::And));
        assert_eq!(cb.steps.len(), 1);
    }

    #[test]
    fn match_step_or_branches_and_guard() {
        // 两个 `||` 分支 + 字段选择器 + `&&` guard
        let mut s = "e.action && x == 1 | count > 2 || b[\"k\"] | sum >= 2;";
        let step = match_step
            .parse_next(&mut s)
            .expect("match_step with branches");
        assert_eq!(step.branches.len(), 2);
        let (b0, b1) = (&step.branches[0], &step.branches[1]);
        assert_eq!(b0.source, "e");
        assert!(matches!(b0.field, Some(FieldSelector::Dot(ref f)) if f == "action"));
        assert!(matches!(&b0.guard, Some(Expr::BinOp { op: BinOp::Eq, .. })));
        assert!(matches!(b1.field, Some(FieldSelector::Bracket(ref k)) if k == "k"));
        assert_eq!(b1.source, "b");
    }

    #[test]
    fn empty_braced_lists_are_errors() {
        // key / match / chain 三个收集列表均拒绝空体
        let mut s = "key { }";
        assert!(key_block.parse_next(&mut s).is_err());
        let mut s = "}";
        assert!(match_steps.parse_next(&mut s).is_err());
        let mut s = "}";
        assert!(parse_seq_steps.parse_next(&mut s).is_err());
    }

    #[test]
    fn match_step_three_or_branches() {
        // `||` 分支不限两个：三路分支列表 + `;` 终结
        let mut s = "a | count >= 1 || b | count >= 2 || c | sum >= 3;";
        let step = match_step.parse_next(&mut s).expect("three || branches");
        assert_eq!(step.branches.len(), 3);
        assert_eq!(step.branches[0].source, "a");
        assert_eq!(step.branches[2].source, "c");
        assert!(s.is_empty());
    }

    #[test]
    fn match_step_requires_semicolon() {
        let mut s = "a | count >= 1 || b | count >= 2";
        assert!(match_step.parse_next(&mut s).is_err());
    }

    // -----------------------------------------------------------------------
    // resolve（告警生命周期）
    // -----------------------------------------------------------------------

    #[test]
    fn resolve_after_explicit_steps() {
        let mc = match_only(
            "match<a:1m:fixed> { on event { e | count >= 3; } \
             resolve after 2m { e | count <= 1; } }",
        );
        let r = mc.resolve.expect("resolve clause");
        assert_eq!(r.after, std::time::Duration::from_secs(120));
        assert_eq!(r.hysteresis_percent, None);
        assert_eq!(r.steps.len(), 1);
        assert_eq!(r.steps[0].branches.len(), 1);
    }

    #[test]
    fn resolve_after_hysteresis_percent() {
        let mc = match_only(
            "match<a:1m:fixed> { on event { e | avg > 8; } resolve after 3m hysteresis 10% }",
        );
        let r = mc.resolve.expect("resolve clause");
        assert_eq!(r.after, std::time::Duration::from_secs(180));
        assert_eq!(r.hysteresis_percent, Some(10.0));
        assert!(r.steps.is_empty(), "hysteresis 形态无显式步骤");

        // 小数百分比
        let mc = match_only(
            "match<a:1m:fixed> { on event { e | avg > 8; } resolve after 3m hysteresis 2.5% }",
        );
        assert_eq!(mc.resolve.expect("resolve").hysteresis_percent, Some(2.5));
    }

    #[test]
    fn resolve_coexists_with_close_block() {
        let mc = match_only(
            "match<a:1m:fixed> { on event { e | count >= 1; } \
             and close { e | count >= 2; } resolve after 2m { e | count <= 1; } }",
        );
        assert!(mc.on_close.is_some(), "close 块仍正常解析");
        assert!(mc.resolve.is_some(), "resolve 与 close 共存");
    }

    #[test]
    fn resolve_absent_is_none() {
        let mc = match_only("match<a:1m:fixed> { on event { e | count >= 1; } }");
        assert!(mc.resolve.is_none(), "旧语法零影响");
        assert!(mc.severities.is_empty(), "无 severity 时为空");
    }

    #[test]
    fn severity_tiers_parse_in_order() {
        let mc = match_only(
            "match<a:1m:fixed> { on event { cpu: e | avg >= 80; } \
             resolve after 2m hysteresis 10% \
             severity warning when cpu >= 80 \
             severity critical when cpu >= 90 }",
        );
        assert_eq!(mc.severities.len(), 2);
        assert_eq!(mc.severities[0].name, "warning");
        assert_eq!(mc.severities[0].label, "cpu");
        assert_eq!(mc.severities[0].cmp, CmpOp::Ge);
        assert_eq!(mc.severities[0].threshold, 80.0);
        assert_eq!(mc.severities[1].name, "critical");
        assert_eq!(mc.severities[1].threshold, 90.0);
        assert!(mc.resolve.is_some());
    }

    #[test]
    fn severity_accepts_negative_threshold() {
        let mc = match_only(
            "match<a:1m:fixed> { on event { t: e | avg >= 0; } \
             resolve after 2m hysteresis 10% \
             severity cold when t < -5 }",
        );
        assert_eq!(mc.severities[0].threshold, -5.0);
        assert_eq!(mc.severities[0].cmp, CmpOp::Lt);
    }

    #[test]
    fn resolve_rejects_malformed() {
        // 缺 `after`
        clause_err(
            "match<a:1m:fixed> { on event { e | count >= 1; } resolve 2m { e | count <= 1; } }",
        );
        // 既无 hysteresis 也无步骤块
        clause_err("match<a:1m:fixed> { on event { e | count >= 1; } resolve after 2m }");
        // hysteresis 缺 `%`
        clause_err(
            "match<a:1m:fixed> { on event { e | count >= 1; } resolve after 2m hysteresis 10 }",
        );
        // 空步骤块
        clause_err("match<a:1m:fixed> { on event { e | count >= 1; } resolve after 2m { } }");
    }

    #[test]
    fn severity_supports_eq_ne_and_requires_when() {
        let mc = match_only(
            "match<a:1m:fixed> { on event { s: e | avg >= 0; } \
             resolve after 2m hysteresis 10% \
             severity critical when s == 9 }",
        );
        assert_eq!(mc.severities[0].cmp, CmpOp::Eq);
        let mc = match_only(
            "match<a:1m:fixed> { on event { s: e | avg >= 0; } \
             resolve after 2m hysteresis 10% \
             severity critical when s != 9 }",
        );
        assert_eq!(mc.severities[0].cmp, CmpOp::Ne);

        // 缺 `when` 是语法错误（不是静默忽略）。
        clause_err(
            "match<a:1m:fixed> { on event { s: e | avg >= 0; } \
             resolve after 2m hysteresis 10% severity critical s >= 9 }",
        );
    }
}
