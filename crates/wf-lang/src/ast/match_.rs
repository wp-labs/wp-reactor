use std::time::Duration;

use super::*;

// ---------------------------------------------------------------------------
// Match clause
// ---------------------------------------------------------------------------

/// Window mode: sliding (default), fixed (L3), session (L3), or hop (sliding
/// window, L3/HOP)。
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum WindowMode {
    Sliding,
    Fixed,
    Session(std::time::Duration), // gap duration
    /// HOP 滑动窗口: size 大小、slide 步长（size % slide == 0）。
    Hop {
        size: std::time::Duration,
        slide: std::time::Duration,
    },
}

/// Close block mode: OR (independent paths) or AND (both required).
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum CloseMode {
    /// `on close { ... }` — event path and close path fire independently.
    #[default]
    Or,
    /// `and close { ... }` — both event and close paths must satisfy.
    And,
}

/// A parsed close block with its mode and steps.
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct CloseBlock {
    pub mode: CloseMode,
    pub steps: Vec<MatchStep>,
}

/// `severity <name> when <label> <cmp> <number>` — 值分档（告警升级）的一档。
///
/// 档位的**顺序**由产品词表决定（当前 `info < warning < critical`，全局级别
/// 0/1/2），不是声明顺序；窗口命中时取「满足的最高级别」。`label` 必须是某个
/// `on event` 分支的标签，度量值取自该分支的聚合结果
/// （`avg` / `sum` / `count` / `min` / `max`）。
///
/// 分档不进入告警指纹：升级是**同一条 episode** 上的 `severity` 字段变化，
/// 配合 `resolve` 生命周期输出 `__wfu_severity` / `__wfu_alert_event`。
/// 见 `docs/design/alert-lifecycle-design.md` §16.5。
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct SeverityTier {
    /// 档位名（如 `warning` / `critical`）。
    pub name: String,
    /// 度量来源标签（`on event` 分支标签）。
    pub label: String,
    /// 与度量值比较的操作符。
    pub cmp: CmpOp,
    /// 阈值（数值字面量）。
    pub threshold: f64,
}

/// `resolve after <dur> [hysteresis <pct>% | { <steps> }]` — 告警恢复条件。
///
/// 恢复是 episode 的生命周期状态，不是新的检测事件：引擎在同一条告警身份上
/// 输出 `status = resolved`（见 `docs/design/alert-lifecycle-design.md` §5/§7）。
///
/// `hysteresis_percent` 与 `steps` **互斥**：前者是简单阈值守卫的百分比迟滞糖
/// （编译期展开为显式步骤），后者是任意恢复条件（语法同 `on close`）。
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct ResolveClause {
    /// 条件连续不成立的时长（事件时间）→ 输出 resolved。
    pub after: Duration,
    /// 百分比迟滞（如 `10%` 存 10.0）；仅对单分支 `measure cmp 数值字面量` 有效。
    pub hysteresis_percent: Option<f64>,
    /// 显式恢复条件步骤；`hysteresis_percent` 形态下为空。
    pub steps: Vec<MatchStep>,
    /// 恢复时长的时钟：`event`（默认，事件时间）/ `wall`（处理墙钟）。
    pub clock: ResolveClock,
    /// 一个 episode 内 firing 记录的发射策略（`emit once | emit every`）。
    pub emit: FiringEmit,
}

/// `resolve after <dur> ... [event | wall]`：`after` 用哪个时钟度量。
///
/// - `Event`（默认）：事件时间，确定性、可 replay/对拍；
/// - `Wall`：引擎处理墙钟。用于“指标已回落但实体随后停报”的场景——事件时间
///   不再前进，只有墙钟能看着它到点。代价：不可确定性重放（与 `scan_timeouts`
///   同源的非确定性，`match-expiry-semantics.md` §5）。
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum ResolveClock {
    #[default]
    Event,
    Wall,
}

/// `emit once | emit every` —— **一个 episode 内** firing 记录的发射次数。
///
/// 告警的语义是“一条告警开始/结束各一次”，因此默认 `Once`：稳态下每个窗口
/// 都重发一条 firing 是检测事实而不是告警事件，重复通知属于消费侧策略
/// （`repeat_interval`）。需要逐窗心跳语义的规则显式写 `emit every`。
/// 见 `docs/design/alert-lifecycle-design.md` §16.1。
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum FiringEmit {
    /// 每个 episode 只发一条 firing（episode 开始时）。
    #[default]
    Once,
    /// 每个命中窗口都发一条 firing（2.8.x 行为）。
    Every,
}

/// Ordering mode of an `on event` block.
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum MatchMode {
    /// Ordered (default): step i+1 evaluates only after step i completes.
    #[default]
    Seq,
    /// Unordered co-occurrence: all steps must be satisfied, order irrelevant.
    Any,
}

/// `match<keys:dur[:fixed]> { [key {...}] on event [seq|any] { ... } [on close|and close { ... }] [resolve after ...] }`
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct MatchClause {
    pub keys: Vec<FieldRef>,
    pub key_mapping: Option<Vec<KeyMapItem>>,
    pub duration: Duration,
    pub window_mode: WindowMode,
    pub on_event: Vec<MatchStep>,
    pub on_close: Option<CloseBlock>,
    /// `resolve after ...` — 告警恢复条件（生命周期）；`None` = 旧行为。
    pub resolve: Option<ResolveClause>,
    /// `severity <name> when ...` — 值分档（从低到高）；需要 `resolve`。
    pub severities: Vec<SeverityTier>,
    /// Ordering mode of the `on event` block. Default: `Seq`.
    pub match_mode: MatchMode,
    /// Ordered-sequence constraints (`on event seq { ... }`): `within` / `not` /
    /// `consec` / `skip` on the steps. When present, `on_event` is empty.
    pub seq: Option<SeqClause>,
    /// `on event<accu>` — within-window accumulation: after the block fires the
    /// count/evidence keep accumulating without reset, and each subsequent
    /// qualifying event re-fires with the running cumulative values, until the
    /// window expires. Orthogonal to `match_mode` / `seq`.
    pub accu: bool,
}

impl MatchClause {
    pub fn placeholder() -> Self {
        Self {
            keys: Vec::new(),
            key_mapping: None,
            duration: Duration::from_secs(1),
            window_mode: WindowMode::Sliding,
            on_event: Vec::new(),
            on_close: None,
            resolve: None,
            severities: Vec::new(),
            match_mode: MatchMode::Seq,
            seq: None,
            accu: false,
        }
    }
}

/// `on each alias [where expr]`
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct EachClause {
    pub alias: String,
    pub filter: Option<Expr>,
}

/// Explicit key mapping: `logical = alias.field`
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct KeyMapItem {
    pub logical_name: String,
    pub source_field: FieldRef,
}

/// One semicolon-terminated match step.
///
/// 步骤内多个分支默认用 `||` 组合（或：任一分支满足即满足）。用 `&&` 组合则
/// 变为**且**（所有分支同时满足才满足），用于表达区间/多谓词条件（见
/// [`StepCombine`] 与 `docs/design/alert-lifecycle-design.md` §16.4）。
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct MatchStep {
    pub branches: Vec<StepBranch>,
    /// 分支组合方式：`||`（默认，或）/ `&&`（且）。同一 step 内不允许混用。
    pub combine: StepCombine,
}

/// 一个 match step 内多个分支的组合方式。
///
/// - `Or`（默认）：`a | count >= 1 || b | count >= 1` —— 任一分支满足即满足；
/// - `And`：`m.cpu | avg >= 80 && m.cpu | avg < 90` —— **所有**分支同时满足
///   （区间/多谓词条件）。
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum StepCombine {
    #[default]
    Or,
    And,
}

/// `[label:] source[.field]["field"] [&& guard] pipe_chain`
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct StepBranch {
    pub label: Option<String>,
    pub source: String,
    pub field: Option<FieldSelector>,
    pub guard: Option<Expr>,
    pub pipe: PipeChain,
}

/// `{ | transform } | measure cmp threshold`
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct PipeChain {
    pub transforms: Vec<Transform>,
    pub measure: Measure,
    pub cmp: CmpOp,
    pub threshold: Expr,
}

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, ::jumo_derive::Jumo)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum Transform {
    Distinct,
}

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, ::jumo_derive::Jumo)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum Measure {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

// ---------------------------------------------------------------------------
// Chain clause — ordered sequence matching (L1/L2)
// ---------------------------------------------------------------------------

/// `chain [consec] [skip = past_last|to_next] { [not] step_body [within dur] ... }`
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct SeqClause {
    /// `consec` — strict adjacency (no other events between steps). Default: gap.
    pub consec: bool,
    /// After-match skip policy.
    pub skip: SeqSkip,
    /// Ordered sequence steps.
    pub steps: Vec<SeqStep>,
}

/// After-match skip policy.
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq)]
#[jumo(kind = "state", domain = "Lang", module = "Lang.LangMatch")]
pub enum SeqSkip {
    /// Reset all step state after firing (default).
    PastLast,
    /// Keep non-first steps for overlapping matches (L3).
    ToNext,
}

/// One ordered chain step: `[not] <body> [within dur]`.
#[non_exhaustive]
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Lang", module = "Lang.LangMatch")]
pub struct SeqStep {
    /// `not` negation prefix.
    pub neg: bool,
    /// Time gap relative to the previous step's completion.
    pub within: Option<Duration>,
    /// Step body. For `has <alias>` existential steps, `pipe` is synthesized `count >= 1`.
    pub branch: StepBranch,
}
