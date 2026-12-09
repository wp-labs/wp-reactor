use std::collections::HashSet;
use std::time::Duration;

use smol_str::SmolStr;

use super::key::{ScopeKey, extract_scope_key_from_row};
use crate::row_views::{JoinRow, TriggerEvent};
use wf_lang::ast::FieldRef;
use wf_lang::plan::KeyMapPlan;

// Value 层已下沉 wf-cep（P4-A 片 1）；此处别名重导出保持 engine 内路径不变。
pub use crate::value::{EngineHashMap, EngineHashSet, MACHINE_ID, Value};

// ---------------------------------------------------------------------------
// Public types — Event & Value
// ---------------------------------------------------------------------------

/// A thin event abstraction: named fields with heterogeneous values.
///
/// M14 works exclusively with this type. Arrow RecordBatch bridging (M16)
/// will provide a zero-copy adapter later.
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct Event {
    pub fields: EngineHashMap<SmolStr, Value>,
}

// ---------------------------------------------------------------------------
// FieldSource — the per-row event abstraction consumed by the state machine
// ---------------------------------------------------------------------------

/// A per-row source of named fields: either a materialized [`Event`] or a
/// columnar view over one Arrow row ([`crate::row_views::ColumnarEvent`]).
///
/// The match state machine consumes this instead of a concrete `&Event`, so hit
/// rows never need a per-row `HashMap` materialization on the deferred path
/// (P3 FieldView — see `docs/design/columnar-match-state-machine.md` §6).
pub trait FieldSource {
    /// Field value by name, or `None` when absent / null / fails extraction.
    /// Mirrors `Event.fields.get(name).cloned()` / `ColumnarEvent::field_value`.
    fn field_value(&self, name: &str) -> Option<Value>;

    /// Every field name this row's schema/map carries. Null cells are included;
    /// callers skip them via `field_value() == None`, which is byte-identical
    /// to `batch_to_events` (it drops null cells from the map).
    fn field_names(&self) -> Vec<&str>;

    /// Materialize a full owned [`Event`] for this row (emit-path trigger
    /// event and any concrete-`Event` fallback).
    fn to_event(&self) -> Event;

    /// `Str` field → its string, anything else (absent / non-str) → `""`.
    /// Mirrors `CepStateMachine::extract_event_str`.
    fn field_value_str(&self, name: &str) -> String {
        match self.field_value(name) {
            Some(Value::Str(s)) => s.to_string(),
            _ => String::new(),
        }
    }

    /// Build the rule's typed match scope key for this row, or `None` when a
    /// key field is missing / null (the event is skipped). Default: extract the
    /// key fields as owned [`Value`]s and convert (row-based path). Columnar
    /// sources override to read the native column straight into a [`ScopeKey`],
    /// skipping the intermediate `Value` / `Vec` (single-key string rules — the
    /// qradar hot path).
    fn extract_scope_key(
        &self,
        keys: &[FieldRef],
        key_map: Option<&[KeyMapPlan]>,
        alias: &str,
    ) -> Option<ScopeKey> {
        extract_scope_key_from_row(self, keys, key_map, alias)
    }
}

impl FieldSource for Event {
    fn field_value(&self, name: &str) -> Option<Value> {
        self.fields.get(name).cloned()
    }

    fn field_names(&self) -> Vec<&str> {
        self.fields.keys().map(|k| k.as_str()).collect()
    }

    fn to_event(&self) -> Event {
        self.clone()
    }
}

/// Hashable scalar key for join indexes. `Value` itself is not reliably
/// hashable (f64/recursive), so join lookups convert the key field to this
/// concrete scalar form. Object/array values map to `None` (rejected at
/// compile time — see checker join key constraint).
#[derive(Debug, Clone, PartialEq, Eq, Hash, ::jumo_derive::Jumo)]
#[jumo(kind = "state", domain = "Engine", module = "Engine.MatchEngine")]
pub enum JoinKey {
    Int(i64),
    Str(String),
    Bool(bool),
}

impl JoinKey {
    /// Convert a [`Value`] to a hashable scalar key, or `None` for structured
    /// (object/array) values.
    pub fn from_value(v: &Value) -> Option<JoinKey> {
        match v {
            Value::Float(n) => Some(JoinKey::Int(*n as i64)),
            // 精确整数：不经 f64（join 键 >2^53 不错配）。
            Value::Int(i) => Some(JoinKey::Int(*i)),
            Value::Str(s) => Some(JoinKey::Str(s.to_string())),
            Value::Bool(b) => Some(JoinKey::Bool(*b)),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Public types — result of advance()
// ---------------------------------------------------------------------------

/// Outcome of feeding one event into the state machine.
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "state", domain = "Engine", module = "Engine.MatchEngine")]
#[allow(clippy::large_enum_variant)] // MatchedContext 携带 step/时间元数据；Box 化会给热路径加分配
pub enum StepResult {
    /// Event was consumed but no step boundary was crossed.
    Accumulate,
    /// A step boundary was crossed (but more steps remain).
    Advance,
    /// All steps satisfied — the match is complete.
    Matched(MatchedContext),
}

/// Diagnostic progress produced while an event is evaluated against a step.
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct StepProgress {
    pub rule_name: String,
    pub scope_key: Vec<Value>,
    pub machine_id: String,
    pub step_index: usize,
    pub step_label: Option<String>,
    pub branch_index: usize,
    pub branch_source: String,
    pub threshold_checked_branches: usize,
    pub measure_value: f64,
    pub cmp: String,
    pub threshold: String,
    pub satisfied: bool,
    pub instances: usize,
}

/// Result of feeding one event with optional diagnostic progress.
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct StepOutcome {
    pub result: StepResult,
    pub progress: Option<StepProgress>,
}

/// Context returned when a full match fires.
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct MatchedContext {
    pub rule_name: String,
    pub scope_key: Vec<Value>,
    pub step_data: Vec<StepData>,
    pub bind_data: Vec<BindData>,
    pub event_time_nanos: i64,
    /// 窗口实例**候选事件**跨度起点（issue #82 方案 A）：实例内第一条被接受
    /// 事件的事件时间；fixed 窗口下 ≠ 桶起点（created_at）。yield 的
    /// `@event_first_time` 读取。
    pub event_first_time_nanos: i64,
    /// 窗口实例候选事件跨度终点（issue #82 方案 A）：实例内最后一条被接受
    /// 事件的事件时间（`last_event_nanos`）。yield 的 `@event_last_time` 读取。
    pub event_last_time_nanos: i64,
    /// 命中**证据**跨度起点（issue #82 方案 A）：构成这次 match 的证据事件
    /// （completed steps）首条事件时间。yield 的 `@evidence_start_time` 读取。
    pub evidence_first_time_nanos: i64,
    /// 命中证据跨度终点。yield 的 `@evidence_end_time` 读取。
    pub evidence_last_time_nanos: i64,
    /// 实例首次完整命中的引擎处理墙钟（issue #82）：accu 重复 fire 保持首次值；
    /// 新实例/新窗口 reset 后为 None；未命中的实例无值。yield 的
    /// `@first_match_time` 读取。
    pub first_match_time_nanos: Option<i64>,
    pub window_start_time_nanos: i64,
    pub window_end_time_nanos: i64,
    /// 告警生命周期 episode 起点（首个命中桶起点）。`Some` = 该规则启用了
    /// `resolve`，发射侧据此写 `__wfu_status` / `__wfu_episode_id` /
    /// `__wfu_episode_start_time`；`None` = 未启用生命周期（字段全部缺省）。
    pub episode_start_time_nanos: Option<i64>,
    /// 值分档：本次命中的当前档位。`None` = 未配置 `severity`（或分档标签无值）。
    /// 发射侧据此写 `__wfu_severity` / `__wfu_alert_value` / `__wfu_alert_event`。
    pub severity: Option<SeverityReading>,
    /// 本次命中触发了**升级**（同一条 episode 上档位提高）时的旧档位。
    /// `Some` → 发射侧写 `__wfu_alert_event = "escalate"` 与 `__wfu_prev_severity`。
    pub prev_severity: Option<SeverityReading>,
    /// 本次命中是否是升级事件。
    ///
    /// 不能仅用 `prev_severity.is_some()` 推断：首次命中时若没有任何档位满足，
    /// fire 行不带 severity，之后首次进入档位也算一次“升级”（旧档缺失）。
    pub escalated: bool,
    pub machine_id: String,
    /// The row that triggered this match (on-event fire). Owned trigger row
    /// (M3 §11.6): deferred-match fires carry a projected columnar snapshot
    /// (no per-fire `to_event()`), row-mode/fallback captures materialize an
    /// [`Event`]. Yield's scalar field reads resolve from it, so rules that
    /// don't need the full `field_values` history can skip collecting it.
    /// `None` for fires without a triggering event (close) — those keep
    /// reading from `field_values`.
    pub trigger_event: Option<TriggerEvent>,
}

/// Per-step snapshot captured when a step is satisfied.
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct StepData {
    pub satisfied_branch_index: usize,
    pub label: Option<String>,
    pub measure_value: f64,
    pub event_first_time_nanos: Option<i64>,
    pub event_last_time_nanos: Option<i64>,
    /// Collected values for L3 functions (collect_set/list, first/last, stddev/percentile)
    pub collected_values: Vec<Value>,
    /// All accepted field values seen for the satisfied branch, keyed by field name.
    pub field_values: EngineHashMap<String, Vec<Value>>,
}

/// Snapshot of all events accepted by a bound alias within the current instance.
#[derive(Debug, Clone, PartialEq, ::jumo_derive::Jumo)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct BindData {
    pub alias: String,
    pub count: u64,
    pub field_values: EngineHashMap<String, Vec<Value>>,
}

// ---------------------------------------------------------------------------
// Public types — close / timeout
// ---------------------------------------------------------------------------

/// Reason why a window instance was closed.
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq)]
#[jumo(kind = "state", domain = "Engine", module = "Engine.MatchEngine")]
pub enum CloseReason {
    Timeout,
    Flush,
    Eos,
}

impl CloseReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            CloseReason::Timeout => "timeout",
            CloseReason::Flush => "flush",
            CloseReason::Eos => "eos",
        }
    }
}

use wf_lang::ast::CloseMode;

/// episode 的恢复事件（窗口关闭时判定）。
///
/// `starts_at` = 首命中窗口起点（桶对齐），`ends_at` = 最后一次命中窗口末端
/// （不是 resolved 的发射时刻）——消费侧据此算真实持续时长。
/// 见 `docs/design/alert-lifecycle-design.md` §7.1/§7.3。
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct EpisodeResolution {
    pub starts_at: i64,
    pub ends_at: i64,
}

/// 一个值档的当前读数（值分档 / 告警升级）。
///
/// `level` 是**全局级别**（按产品词表映射，跨规则可比），仅用于比较；`name` 是
/// 写进契约的档位名；`value` 是判定该档的度量值（“告警得分”）。
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct SeverityReading {
    pub level: u8,
    pub name: String,
    pub value: f64,
}

/// Output produced when an instance is closed (by timeout, flush, or eos).
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct CloseOutput {
    pub rule_name: String,
    pub scope_key: Vec<Value>,
    pub close_reason: CloseReason,
    pub event_ok: bool,
    pub close_ok: bool,
    pub close_mode: CloseMode,
    pub event_emitted: bool,
    pub event_step_data: Vec<StepData>,
    pub close_step_data: Vec<StepData>,
    pub bind_data: Vec<BindData>,
    pub watermark_nanos: i64,
    pub machine_id: String,
    /// 窗口实例候选事件跨度起点（issue #82 方案 A）：`@event_first_time`。
    pub event_first_time_nanos: i64,
    /// 窗口实例候选事件跨度终点（issue #82 方案 A）：`@event_last_time`
    /// （= `last_event_nanos`）。
    pub event_last_time_nanos: i64,
    /// 命中证据跨度起点（issue #82 方案 A）：`@evidence_start_time`。
    pub evidence_first_time_nanos: i64,
    /// 命中证据跨度终点（issue #82 方案 A）：`@evidence_end_time`。
    pub evidence_last_time_nanos: i64,
    pub window_start_time_nanos: i64,
    pub window_end_time_nanos: i64,
    /// 实例首次完整命中（match 或 close）的引擎处理墙钟（issue #82）：
    /// accu 重复输出保持首次值；未命中实例为 None。
    pub first_match_time_nanos: Option<i64>,
    /// The timestamp of the last event processed by this instance.
    /// Used as the asof join time in the close path to avoid
    /// matching against right-table rows that appeared after the
    /// instance stopped receiving events.
    pub last_event_nanos: i64,
    /// stats last/top 行字段引用（2026-08-26 q18 close 内存）: Named 窄化下
    /// `build_stats_close_output` **不深拷贝行字段到 field_values**（每 CloseOutput
    /// 6 字段 Value/String/Vec × 千万级条 ≈ 5-6G 分配, allocator 保留致 RSS 虚高）
    /// ——改为携带 [`RowFields`] Arc 引用（零拷贝）, 装载侧
    /// `resolve_close_field` / `build_eval_context` 按需 `value_at` 读。
    /// `All` ctx（L3 函数 `_step_i_field_*`）仍每度量注入 field_values（不受影响）。
    /// None = 无行字段（CEP 路径/标量度量）。
    pub row_fields: Option<std::sync::Arc<crate::rows::RowFields>>,
    /// 行字段列名（与 `row_fields` 配套, 按此列序 `value_at`; None = 无）。
    pub row_field_names: Option<std::sync::Arc<Vec<String>>>,
    /// `Some` = 本次 close 是 episode 的**恢复事件**（不是告警命中）：条件已回落并
    /// 满足 `resolve after`，引擎在同一条告警身份上输出 resolved。`None` = 普通
    /// close（与引入生命周期前完全一致）。
    ///
    /// 恢复事件**不满足** [`crate::cep::close_is_qualified`]，因此不会被 conv
    /// 的 top/dedup 吞掉（`apply_conv_filtered` 会把 non-qualifying 原样附回）。
    pub resolved: Option<EpisodeResolution>,
    /// `Some` = 本次 close 输出的是一条约等于 firing 的记录，值是**所属 episode 的
    /// 起点**（首个命中窗口起点）——发射侧据此写 `__wfu_episode_id` /
    /// `__wfu_episode_start_time`。
    ///
    /// 只为**带 `on close` / `and close` 的 resolve 规则**填值：这类规则的命中由
    /// close 路径产出，事件路径不开 episode，若不在这里带上身份，firing 行就与
    /// resolved 无法配对（§16.1）。close-less 规则的 firing 走事件路径，这里恒为
    /// `None`。
    pub episode_start: Option<i64>,
    /// resolved 记录应携带的档位（episode 内**达到过的最高档**，值分档）。
    /// `None` = 规则未配置 `severity`（或从未命中过任何档）。
    pub severity: Option<SeverityReading>,
}

// ---------------------------------------------------------------------------
// WindowLookup trait — external window access for has() and join
// ---------------------------------------------------------------------------

/// Trait for accessing external window data at runtime.
/// Used by `window.has()` and join operations.
pub trait WindowLookup: Send + Sync {
    /// Get all distinct values for a field in a static window (for `has()`).
    fn snapshot_field_values(&self, window: &str, field: &str) -> Option<HashSet<String>>;

    /// Get a snapshot of a window as columnar [`JoinRow`]s (for join) — rows
    /// are read on demand, so no whole-window HashMap materialization.
    fn snapshot(&self, window: &str) -> Option<Vec<JoinRow>>;

    /// Get a snapshot with per-row timestamps (for asof join).
    ///
    /// Returns `None` if the window doesn't exist or doesn't support timestamps.
    /// Each entry is `(timestamp_nanos, row)`.
    fn snapshot_with_timestamps(&self, window: &str) -> Option<Vec<(i64, JoinRow)>> {
        let _ = window;
        None
    }

    /// Indexed join lookup: return rows of `window` whose `key_field` equals `key`.
    ///
    /// Default implementation falls back to a snapshot + linear filter
    /// (O(rows)); a window with a maintained hash index overrides this to O(1).
    fn join_lookup(&self, window: &str, key_field: &str, key: &Value) -> Option<Vec<JoinRow>> {
        let rows = self.snapshot(window)?;
        Some(
            rows.into_iter()
                .filter(|row| {
                    row.field_value(key_field)
                        .is_some_and(|v| crate::cep::values_equal(&v, key))
                })
                .collect(),
        )
    }

    /// Asof-join candidates: rows of `window` whose `key_field` equals `key`,
    /// each with its raw `Timestamp(Ns)` time (rows without a time value are
    /// skipped).
    ///
    /// Default implementation falls back to a full timestamped snapshot +
    /// linear key filter (O(rows)); a window with a maintained timestamped hash
    /// index overrides this to O(1), avoiding the full-window scan on every
    /// event (the Q22 asof-join hot path).
    fn asof_candidates(
        &self,
        window: &str,
        key_field: &str,
        key: &Value,
    ) -> Option<Vec<(i64, JoinRow)>> {
        let rows = self.snapshot_with_timestamps(window)?;
        Some(
            rows.into_iter()
                .filter(|(_, row)| {
                    row.field_value(key_field)
                        .is_some_and(|v| crate::cep::values_equal(&v, key))
                })
                .collect(),
        )
    }

    /// Asof fast path: return the single row of `window` whose `key_field`
    /// equals `key` and whose raw timestamp is the maximum within
    /// `[event_time - within, event_time]` — O(1) via the index's per-key
    /// `max_ts`, no candidate scan.
    ///
    /// See [`AsofLookup`] for the three outcomes. The default implementation is
    /// always [`AsofLookup::Fallback`].
    fn asof_lookup_max(
        &self,
        window: &str,
        key_field: &str,
        key: &Value,
        event_time_nanos: i64,
        within: Option<&Duration>,
    ) -> AsofLookup {
        let _ = (window, key_field, key, event_time_nanos, within);
        AsofLookup::Fallback
    }
}

/// Outcome of the asof-join O(1) fast path ([`WindowLookup::asof_lookup_max`]).
#[derive(Clone, ::jumo_derive::Jumo)]
#[jumo(kind = "state", domain = "Engine", module = "Engine.MatchEngine")]
pub enum AsofLookup {
    /// Fast-path hit: the unique row whose timestamp is the maximum within
    /// `[event_time - within, event_time]`.
    Hit(JoinRow),
    /// Definitively no match: the key's max timestamp is already older than the
    /// asof lower bound, so no row can satisfy the time window — the full scan
    /// would also return `None`. The caller should fail the join without a scan.
    Miss,
    /// The fast path cannot answer (max timestamp newer than `event_time`, no
    /// index, or a watermark cuts the window); fall back to `asof_candidates` +
    /// `find_asof_row`.
    Fallback,
}

// ---------------------------------------------------------------------------
// RollingStats — baseline deviation tracking
// ---------------------------------------------------------------------------

/// Cumulative statistics tracker for `baseline()` function.
/// Supports three methods: mean (standard deviation), ewma (exponential weighted), median.
#[derive(Debug, Clone, ::jumo_derive::Jumo)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct RollingStats {
    count: u64,
    sum: f64,
    sum_sq: f64,
    method: String,
    // EWMA specific
    ewma: f64,
    ewma_alpha: f64, // smoothing factor (default 0.3)
    // Median specific
    values: Vec<f64>, // stores recent values for median calculation
}

impl Default for RollingStats {
    fn default() -> Self {
        Self::new()
    }
}

impl RollingStats {
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self {
            count: 0,
            sum: 0.0,
            sum_sq: 0.0,
            method: "mean".to_string(),
            ewma: 0.0,
            ewma_alpha: 0.3,
            values: Vec::new(),
        }
    }

    pub fn new_with_method(method: &str) -> Self {
        Self {
            count: 0,
            sum: 0.0,
            sum_sq: 0.0,
            method: method.to_string(),
            ewma: 0.0,
            ewma_alpha: 0.3,
            values: Vec::new(),
        }
    }

    pub fn update(&mut self, value: f64) {
        self.count += 1;
        self.sum += value;
        self.sum_sq += value * value;

        // Update method-specific accumulators
        match self.method.as_str() {
            "ewma" => {
                if self.count == 1 {
                    self.ewma = value;
                } else {
                    self.ewma = self.ewma_alpha * value + (1.0 - self.ewma_alpha) * self.ewma;
                }
            }
            "median" => {
                self.values.push(value);
                // Keep only last 1000 values to bound memory
                if self.values.len() > 1000 {
                    self.values.remove(0);
                }
            }
            _ => {} // "mean" uses sum/count only
        }
    }

    fn mean(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum / self.count as f64
        }
    }

    fn stddev(&self) -> f64 {
        if self.count < 2 {
            return 0.0;
        }
        let n = self.count as f64;
        let variance = (self.sum_sq / n) - (self.mean() * self.mean());
        if variance < 0.0 { 0.0 } else { variance.sqrt() }
    }

    fn median(&self) -> f64 {
        if self.values.is_empty() {
            return 0.0;
        }
        // Filter out NaN values to avoid panic in partial_cmp
        let mut sorted: Vec<f64> = self
            .values
            .iter()
            .copied()
            .filter(|v| !v.is_nan())
            .collect();
        if sorted.is_empty() {
            return 0.0;
        }
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let mid = sorted.len() / 2;
        if sorted.len().is_multiple_of(2) {
            (sorted[mid - 1] + sorted[mid]) / 2.0
        } else {
            sorted[mid]
        }
    }

    fn ewma(&self) -> f64 {
        if self.count == 0 { 0.0 } else { self.ewma }
    }

    /// Calculate deviation based on method.
    /// Returns z-score for mean, relative deviation for ewma/median.
    pub fn deviation(&self, value: f64) -> f64 {
        match self.method.as_str() {
            "ewma" => {
                let baseline = self.ewma();
                if baseline == 0.0 {
                    0.0
                } else {
                    (value - baseline) / baseline.abs()
                }
            }
            "median" => {
                let baseline = self.median();
                if baseline == 0.0 {
                    0.0
                } else {
                    (value - baseline) / baseline.abs()
                }
            }
            _ => {
                // default "mean" - use standard z-score
                let std = self.stddev();
                if std == 0.0 {
                    0.0
                } else {
                    (value - self.mean()) / std
                }
            }
        }
    }
}
