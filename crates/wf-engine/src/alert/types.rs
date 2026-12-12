use std::fmt;
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use chrono::{DateTime, NaiveDateTime};
use orion_error::conversion::{SourceErr, SourceRawErr, ToStructError};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use wf_lang::{BaseType, FieldType};
use wp_model_core::model::{
    DataRecord, DataType, DateTimeValue, Field, FieldStorage, HexT, Value as ModelValue,
    types::value::ObjectValue,
};

use crate::error::{CoreReason, CoreResult};
use crate::match_engine::CloseReason;
use crate::match_engine::EngineHashMap;
use crate::match_engine::Value;
use crate::time::{normalize_epoch_timestamp_float_nanos, normalize_epoch_timestamp_int_nanos};

pub use wf_lang::wfu_meta::WFU_PREFIX;
// 其余 WFU_* 为 crate 内契约（本文件构造元数据列 + alert 测试导入）；
// 对外仅经 alert/mod.rs 的 `pub use types::{AlertOrigin, OutputRecord, WFU_PREFIX, ...}` 收敛。
pub(crate) use wf_lang::wfu_meta::{
    WFU_ALERT_EVENT, WFU_ALERT_VALUE, WFU_CLOSE_REASON, WFU_EMIT_TIME, WFU_ENTITY_ID,
    WFU_ENTITY_TYPE, WFU_EPISODE_END_TIME, WFU_EPISODE_ID, WFU_EPISODE_START_TIME, WFU_FIRED_AT,
    WFU_ID, WFU_ORIGIN, WFU_PREV_SEVERITY, WFU_RULE_NAME, WFU_SCORE, WFU_SEVERITY,
    WFU_SEVERITY_LEVEL, WFU_STATUS, WFU_SUMMARY,
};

/// 告警生命周期状态。`Firing` 是缺省（未启用 `resolve` 的规则恒为 `Firing`）。
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[jumo(kind = "state", domain = "Engine", module = "Engine.AlertOutput")]
pub enum AlertStatus {
    #[default]
    Firing,
    Resolved,
}

impl AlertStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            AlertStatus::Firing => "firing",
            AlertStatus::Resolved => "resolved",
        }
    }
}

/// 生命周期契约字段。**启用 `resolve` 的规则**的告警记录都携带 episode 身份：
/// firing 带 `status` / `episode_id` / `episode_start`（`episode_end` 为空：不猜未来，
/// 见 D2），resolved 再加 `episode_end`。未声明 `resolve` 的规则字段全部缺省，
/// 输出与引入前逐字节一致。
///
/// 时间用已格式化的 ISO UTC（与 `fired_at` 同形），避免在 `to_data_record` /
/// 列式路径再引入时间格式化依赖。
///
/// 见 `docs/design/alert-lifecycle-design.md` §8。
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq, Default, Serialize)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.AlertOutput")]
pub struct AlertLifecycle {
    pub status: AlertStatus,
    /// 16 hex；(rule, scope_key, starts_at) 的内容哈希。
    pub episode_id: Option<Arc<str>>,
    /// ISO UTC：首命中窗口起点。
    pub episode_start: Option<Arc<str>>,
    /// ISO UTC：最后一次命中窗口末端（不是 resolved 发射时刻）。
    pub episode_end: Option<Arc<str>>,
    /// 值分档（`severity`）；`None` = 未配置分档（该规则输出与引入前一致）。
    pub severity: Option<AlertSeverity>,
}

/// 一个告警记录的值分档信息。
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq, Serialize)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.AlertOutput")]
pub struct AlertSeverity {
    /// 档位名（`info` / `warning` / `critical`）。
    pub name: Arc<str>,
    /// 全局级别（`info=0 < warning=1 < critical=2`），跨规则可比。
    pub level: u8,
    /// 升级前的档位名（仅 `escalate`）。
    pub prev: Option<Arc<str>>,
    /// 生命周期事件类型。
    pub event: AlertEvent,
    /// “告警得分” —— 判定本档的度量值。
    pub value: Option<f64>,
}

/// 单条告警记录在生命周期中的事件类型。
#[derive(::jumo_derive::Jumo, Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "lowercase")]
#[jumo(kind = "state", domain = "Engine", module = "Engine.AlertOutput")]
pub enum AlertEvent {
    /// 首次 firing。
    #[default]
    Fire,
    /// 同一 episode 上档位提高。
    Escalate,
    /// episode 结束。
    Resolve,
}

impl AlertEvent {
    pub fn as_str(self) -> &'static str {
        match self {
            AlertEvent::Fire => "fire",
            AlertEvent::Escalate => "escalate",
            AlertEvent::Resolve => "resolve",
        }
    }
}

/// `AlertSeverity` 的构造辅助：从 CEP 的档位读数转为契约结构。
impl AlertSeverity {
    pub fn new(
        name: impl Into<Arc<str>>,
        level: u8,
        prev: Option<impl Into<Arc<str>>>,
        event: AlertEvent,
        value: Option<f64>,
    ) -> Self {
        Self {
            name: name.into(),
            level,
            prev: prev.map(Into::into),
            event,
            value,
        }
    }
}

impl AlertLifecycle {
    /// 构造一次 `firing`（episode 首条告警）。
    pub fn firing(episode_id: Arc<str>, episode_start: Arc<str>) -> Self {
        Self {
            status: AlertStatus::Firing,
            episode_id: Some(episode_id),
            episode_start: Some(episode_start),
            episode_end: None,
            severity: None,
        }
    }

    /// 构造一次 `resolved` 事件。
    pub fn resolved(episode_id: Arc<str>, episode_start: Arc<str>, episode_end: Arc<str>) -> Self {
        Self {
            status: AlertStatus::Resolved,
            episode_id: Some(episode_id),
            episode_start: Some(episode_start),
            episode_end: Some(episode_end),
            severity: None,
        }
    }

    /// 附加值分档（链式；`None` 表示未配置分档）。
    pub fn with_severity(mut self, severity: Option<AlertSeverity>) -> Self {
        self.severity = severity;
        self
    }

    /// 是否携带 episode 身份（= 该规则启用了 `resolve`）。
    ///
    /// 契约字段的写入以它为门：未启用生命周期的记录保持旧形状。
    pub fn has_episode(&self) -> bool {
        self.episode_id.is_some()
    }

    /// 是否携带值分档（= 该规则配置了 `severity`）。
    pub fn has_severity(&self) -> bool {
        self.severity.is_some()
    }
}

/// Which path produced this alert.
#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq, Eq)]
#[jumo(kind = "state", domain = "Engine", module = "Engine.AlertOutput")]
pub enum AlertOrigin {
    Event,
    Close {
        reason: CloseReason,
    },
    /// Deferred join 到期触发（join-family P3：`emit at` 挂起实例在 watermark 到期时输出）。
    Deferred,
}

impl AlertOrigin {
    /// Canonical string form: `"event"`, `"close:timeout"`, `"close:flush"`, `"close:eos"`.
    pub fn as_str(&self) -> &'static str {
        match self {
            AlertOrigin::Event => "event",
            AlertOrigin::Deferred => "deferred",
            AlertOrigin::Close { reason } => match reason {
                CloseReason::Timeout => "close:timeout",
                CloseReason::Flush => "close:flush",
                CloseReason::Eos => "close:eos",
            },
        }
    }

    pub fn close_reason(&self) -> Option<CloseReason> {
        match self {
            AlertOrigin::Event | AlertOrigin::Deferred => None,
            AlertOrigin::Close { reason } => Some(*reason),
        }
    }
}

impl fmt::Display for AlertOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for AlertOrigin {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for AlertOrigin {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "event" => Ok(AlertOrigin::Event),
            "close:timeout" => Ok(AlertOrigin::Close {
                reason: CloseReason::Timeout,
            }),
            "close:flush" => Ok(AlertOrigin::Close {
                reason: CloseReason::Flush,
            }),
            "close:eos" => Ok(AlertOrigin::Close {
                reason: CloseReason::Eos,
            }),
            "deferred" => Ok(AlertOrigin::Deferred),
            other => Err(serde::de::Error::custom(format!(
                "unknown AlertOrigin: {other}"
            ))),
        }
    }
}

/// An output record produced by [`RuleExecutor`](crate::match_engine::RuleExecutor)
/// when the CEP state machine signals a match or close.
///
/// Plan-constant strings (`rule_name` / `entity_type` / `summary` on the
/// `on each` path / `yield_target` / `scope_key` on the `on each` path) and
/// the typed yield field list are shared via `Arc` — producing a record
/// clones references, not heap strings.
#[derive(::jumo_derive::Jumo, Debug, Clone, serde::Serialize)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.AlertOutput")]
pub struct OutputRecord {
    /// SHA-256 content hash (16 hex).
    pub wfx_id: String,
    /// Name of the rule that fired.
    pub rule_name: Arc<str>,
    /// Score in `[0, 100]`, clamped.
    pub score: f64,
    /// Entity type from `EntityPlan` (e.g. `"ip"`).
    pub entity_type: Arc<str>,
    /// Entity id evaluated from `entity_id_expr`.
    pub entity_id: String,
    /// Which path produced this alert.
    pub origin: AlertOrigin,
    /// ISO 8601 UTC timestamp (`SystemTime`-based, no chrono).
    pub fired_at: String,
    /// ISO 8601 UTC timestamp when the engine emitted the record.
    /// `Arc<str>`: batch-level shared (rule_task caches the wall clock per
    /// batch), so all events in a batch share one allocation.
    pub emit_time: Arc<str>,
    /// Matched rows — always `vec![]` for L1 (placeholder for M25 join).
    #[serde(skip)]
    pub matched_rows: Vec<RecordBatch>,
    /// Human-readable summary of the alert.
    pub summary: Arc<str>,
    /// Yield target window name, used for sink routing.
    #[serde(skip)]
    pub yield_target: Arc<str>,
    /// Evaluated `yield (...)` fields, used by internal pipeline stages.
    #[serde(skip)]
    pub yield_fields: Vec<(Arc<str>, Value)>,
    /// Resolved types for `yield_fields`, aligned by field name when available.
    #[serde(skip)]
    pub yield_field_types: Arc<[(Arc<str>, FieldType)]>,
    /// Event-time for this output (nanos since epoch), used by internal windows.
    #[serde(skip)]
    pub event_time_nanos: i64,
    /// Machine identifier extracted from matched event (metrics-only, not yielded).
    #[serde(skip)]
    pub machine_id: Arc<str>,
    /// State-machine scope key, formatted as `k1=v1,k2=v2` (metrics-only).
    #[serde(skip)]
    pub scope_key: Arc<str>,
    /// 生命周期契约（状态 + episode 身份/时间）。未启用 `resolve` 的规则恒为
    /// [`AlertLifecycle::default`]（firing），输出形状与引入前完全一致。
    /// 契约走 `to_data_record` / 列批（非本结构的 serde），故不序列化。
    #[serde(skip)]
    pub lifecycle: AlertLifecycle,
}

impl OutputRecord {
    pub fn to_data_record(&self) -> CoreResult<DataRecord> {
        let mut record = DataRecord::default();

        // The system fields are distinct compile-time constants and yield
        // fields are rejected below when they use the reserved `__wfu_`
        // prefix, so the only duplicate check that can ever fire is
        // yield-vs-yield — handled with a short linear scan below. (This used
        // to be a `HashSet<String>` that allocated and SipHashed every field
        // of every emitted record, which profiled hot at ~3M records/s.)
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_ID,
            ModelValue::from(self.wfx_id.as_str()),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_RULE_NAME,
            ModelValue::from(&*self.rule_name),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Float,
            WFU_SCORE,
            ModelValue::from(self.score),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_ENTITY_TYPE,
            ModelValue::from(&*self.entity_type),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_ENTITY_ID,
            ModelValue::from(self.entity_id.as_str()),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_ORIGIN,
            ModelValue::from(self.origin.as_str()),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_CLOSE_REASON,
            ModelValue::from(
                self.origin
                    .close_reason()
                    .map_or("", |reason| reason.as_str()),
            ),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_FIRED_AT,
            ModelValue::from(self.fired_at.as_str()),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_EMIT_TIME,
            ModelValue::from(&*self.emit_time),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            WFU_SUMMARY,
            ModelValue::from(&*self.summary),
        )));

        for (idx, (name, value)) in self.yield_fields.iter().enumerate() {
            if name.starts_with(WFU_PREFIX) {
                return CoreReason::DataFormat
                    .to_err()
                    .with_detail(format!(
                        "yield field {name:?} uses reserved prefix {WFU_PREFIX}"
                    ))
                    .err();
            }
            if self.yield_fields[..idx]
                .iter()
                .any(|(prev, _)| prev == name)
            {
                return CoreReason::DataFormat
                    .to_err()
                    .with_detail(format!("duplicate exported field {name:?}"))
                    .err();
            }
            let field_type = self
                .yield_field_types
                .iter()
                .find_map(|(field_name, field_type)| (field_name == name).then_some(field_type));
            let (meta, model_value) = export_yield_value(value, field_type)?;
            record.push(FieldStorage::from_owned(Field::new(
                meta,
                name.as_ref(),
                model_value,
            )));
        }

        // 生命周期：携 episode 身份的记录（= 启用 `resolve` 的规则）带
        // status / episode_id / episode_start；resolved 额外带 episode_end。
        // 位置在 yield 字段**之后**，与 `AlertColumnBatch::iter_data_records` 的
        // 列序一致（两条路径的输出必须逐字段可对齐）。
        if self.lifecycle.has_episode() {
            record.push(FieldStorage::from_owned(Field::new(
                DataType::Chars,
                WFU_STATUS,
                ModelValue::from(self.lifecycle.status.as_str()),
            )));
            if let Some(id) = &self.lifecycle.episode_id {
                record.push(FieldStorage::from_owned(Field::new(
                    DataType::Chars,
                    WFU_EPISODE_ID,
                    ModelValue::from(&**id),
                )));
            }
            if let Some(start) = &self.lifecycle.episode_start {
                record.push(FieldStorage::from_owned(Field::new(
                    DataType::Chars,
                    WFU_EPISODE_START_TIME,
                    ModelValue::from(&**start),
                )));
            }
            if let Some(end) = &self.lifecycle.episode_end {
                record.push(FieldStorage::from_owned(Field::new(
                    DataType::Chars,
                    WFU_EPISODE_END_TIME,
                    ModelValue::from(&**end),
                )));
            }
        }

        // 值分档（仅配置了 `severity` 的规则）：与列式路径同序
        // severity / prev_severity / alert_event / alert_value。
        if let Some(sev) = &self.lifecycle.severity {
            record.push(FieldStorage::from_owned(Field::new(
                DataType::Chars,
                WFU_SEVERITY,
                ModelValue::from(&*sev.name),
            )));
            record.push(FieldStorage::from_owned(Field::new(
                DataType::Int,
                WFU_SEVERITY_LEVEL,
                ModelValue::from(sev.level as i64),
            )));
            if let Some(prev) = &sev.prev {
                record.push(FieldStorage::from_owned(Field::new(
                    DataType::Chars,
                    WFU_PREV_SEVERITY,
                    ModelValue::from(&**prev),
                )));
            }
            record.push(FieldStorage::from_owned(Field::new(
                DataType::Chars,
                WFU_ALERT_EVENT,
                ModelValue::from(sev.event.as_str()),
            )));
            if let Some(value) = sev.value {
                record.push(FieldStorage::from_owned(Field::new(
                    DataType::Float,
                    WFU_ALERT_VALUE,
                    ModelValue::from(value),
                )));
            }
        }

        Ok(record)
    }
}

pub fn data_record_to_json_string(record: &DataRecord) -> CoreResult<String> {
    let mut obj = serde_json::Map::new();
    for field in &record.items {
        if field.get_meta() == &DataType::Ignore {
            continue;
        }
        obj.insert(
            field.get_name().to_string(),
            model_value_to_json(field.get_value()),
        );
    }
    serde_json::to_string(&serde_json::Value::Object(obj))
        .source_err(CoreReason::DataFormat, "serialize alert record to json")
}

pub(crate) fn export_yield_value(
    value: &Value,
    field_type: Option<&FieldType>,
) -> CoreResult<(DataType, ModelValue)> {
    match field_type {
        Some(FieldType::ArrayAny) => export_array_value(value, "auto"),
        Some(FieldType::Array(base_type)) => export_typed_array_value(value, base_type),
        Some(FieldType::Object) => export_object_value(value),
        Some(FieldType::Base(base_type)) => export_typed_value(base_type, value),
        None => export_untyped_value(value),
    }
}

/// Like [`export_yield_value`] for the common numeric fast lane (Q1 entity==yield
/// `id=b.auction`), taking the raw `f64` instead of constructing a [`Value`]
/// per cell. Byte-identical to the `Value::Float(f64)` path. Falls back to the
/// `Value` path for non-numeric target types (Time / Ip / Hex), and rejects
/// non-finite numbers exactly like the `Value` path.
pub(crate) fn export_yield_f64(
    n: f64,
    field_type: Option<&FieldType>,
) -> CoreResult<(DataType, ModelValue)> {
    match field_type {
        Some(FieldType::Base(BaseType::Digit)) if n.is_finite() && n.fract() == 0.0 => {
            Ok((DataType::Int, ModelValue::from(n as i64)))
        }
        Some(FieldType::Base(BaseType::Float)) if n.is_finite() => {
            Ok((DataType::Float, ModelValue::from(n)))
        }
        // Chars / untyped from a number render the f64 Display form, same as
        // `export_untyped_value` / `export_typed_value(Chars, Number)`.
        Some(FieldType::Base(BaseType::Chars)) => {
            Ok((DataType::Chars, ModelValue::from(n.to_string().as_str())))
        }
        // 未声明类型：与 `export_untyped_value` 走**同一**口径（见
        // `untyped_numeric_export`）——列式 f64 快车道与行式 `Value` 路径必须
        // 产出同一模型类型。
        None if n.is_finite() => Ok(untyped_numeric_export(n)),
        // Any other target (Time / Ip / Hex / non-finite / array / object) —
        // fall back to the Value path for byte-identical handling.
        _ => export_yield_value(&Value::Float(n), field_type),
    }
}

fn export_typed_value(base_type: &BaseType, value: &Value) -> CoreResult<(DataType, ModelValue)> {
    match base_type {
        BaseType::Digit => match value {
            Value::Float(n) if n.is_finite() && n.fract() == 0.0 => {
                Ok((DataType::Int, ModelValue::from(*n as i64)))
            }
            // 精确整数：不经 f64（>2^53 保持精确 Int）。
            Value::Int(i) => Ok((DataType::Int, ModelValue::from(*i))),
            _ => CoreReason::DataFormat
                .to_err()
                .with_detail("digit field requires an integer-compatible number")
                .err(),
        },
        BaseType::Float => match value {
            Value::Float(n) if n.is_finite() => Ok((DataType::Float, ModelValue::from(*n))),
            Value::Int(i) => Ok((DataType::Float, ModelValue::from(*i as f64))),
            _ => CoreReason::DataFormat
                .to_err()
                .with_detail("float field requires a finite number")
                .err(),
        },
        BaseType::Bool => match value {
            Value::Bool(b) => Ok((DataType::Bool, ModelValue::from(*b))),
            _ => CoreReason::DataFormat
                .to_err()
                .with_detail("bool field requires a boolean")
                .err(),
        },
        BaseType::Chars => match value {
            // Already a string: take the bytes directly — saves one `String`
            // allocation per cell and is byte-identical to
            // `render_value_as_string`.
            Value::Str(s) => Ok((DataType::Chars, ModelValue::from(s.as_str()))),
            _ => Ok((
                DataType::Chars,
                ModelValue::from(render_value_as_string(value)?.as_str()),
            )),
        },
        BaseType::Time => {
            let dt = parse_time_value(value)?;
            Ok((DataType::Time, ModelValue::from(dt)))
        }
        BaseType::Ip => {
            let ip = parse_ip_value(value)?;
            Ok((DataType::IP, ModelValue::from(ip)))
        }
        BaseType::Hex => {
            let hex = parse_hex_value(value)?;
            Ok((DataType::Hex, ModelValue::from(hex)))
        }
    }
}

/// f64 精确整数域上界（2^53）——数值与 `wf_cep::value::F64_EXACT_INT_LIMIT` 同源
/// （单一常量，避免两条路径判界漂移）。
const UNTYPED_DIGIT_THRESHOLD: f64 = wf_cep::value::TWO_POW_53;

/// **未声明类型**的数值导出（唯一口径，行式 `Value` 路径与列式 f64 快车道共用）。
///
/// 取舍（2026-09-18 第 2 步）：`|v| < 2^53` 时 f64 能精确表达该整数，沿用既有
/// `Float`（零兼容破坏）；`|v| >= 2^53` 起 f64 会把它量化（epoch-ns ≈1.77e18
/// 的 ulp ≈256ns），必须用 `Int` 承载才不丢精度。两条执行路径（行式/列式）与
/// 三种载体（`Int` / 整值 `Float` / 量化后的 f64）在同一逻辑值上必须得出一致结果。
///
/// 注：声明了 `digit` 的目标不受影响（`export_typed_value` 恒为 `Int`）。
fn untyped_numeric_export(n: f64) -> (DataType, ModelValue) {
    let representable_as_i64 = n.abs() <= i64::MAX as f64;
    if n.fract() == 0.0 && n.abs() >= UNTYPED_DIGIT_THRESHOLD && representable_as_i64 {
        (DataType::Int, ModelValue::from(n as i64))
    } else {
        (DataType::Float, ModelValue::from(n))
    }
}

/// [`untyped_numeric_export`] 的精确整数入口（不经 f64，`>2^53` 逐位保真）。
fn untyped_int_export(i: i64) -> (DataType, ModelValue) {
    if i.unsigned_abs() >= wf_cep::value::F64_EXACT_INT_LIMIT {
        (DataType::Int, ModelValue::from(i))
    } else {
        (DataType::Float, ModelValue::from(i as f64))
    }
}

fn export_untyped_value(value: &Value) -> CoreResult<(DataType, ModelValue)> {
    match value {
        Value::Float(n) if n.is_finite() => Ok(untyped_numeric_export(*n)),
        Value::Int(i) => Ok(untyped_int_export(*i)),
        Value::Bool(b) => Ok((DataType::Bool, ModelValue::from(*b))),
        Value::Str(s) => Ok((DataType::Chars, ModelValue::from(s.as_str()))),
        Value::Array(_) => export_array_value(value, "auto"),
        Value::Object(_) => export_object_value(value),
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("unsupported untyped yield value")
            .err(),
    }
}

fn render_value_as_string(value: &Value) -> CoreResult<String> {
    match value {
        Value::Str(s) => Ok(s.to_string()),
        Value::Float(n) => Ok(n.to_string()),
        Value::Int(i) => Ok(i.to_string()),
        Value::Bool(b) => Ok(b.to_string()),
        Value::Array(_) | Value::Object(_) => structured_json_string(value),
        // `#[non_exhaustive]`：未来变体默认按不支持的导出处理（不静默丢值）。
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("unsupported value variant")
            .err(),
    }
}

fn export_array_value(value: &Value, item_type: &str) -> CoreResult<(DataType, ModelValue)> {
    match value {
        Value::Array(items) => Ok((
            DataType::Array(item_type.into()),
            ModelValue::Array(
                items
                    .iter()
                    .map(rule_value_to_array_item_storage)
                    .collect::<CoreResult<Vec<_>>>()?,
            ),
        )),
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("array export expects an array value")
            .err(),
    }
}

fn export_typed_array_value(
    value: &Value,
    base_type: &BaseType,
) -> CoreResult<(DataType, ModelValue)> {
    match value {
        Value::Array(items) => Ok((
            DataType::Array(base_type.as_str().into()),
            ModelValue::Array(
                items
                    .iter()
                    .map(|item| rule_value_to_typed_field_storage("item", base_type, item))
                    .collect::<CoreResult<Vec<_>>>()?,
            ),
        )),
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("array export expects an array value")
            .err(),
    }
}

fn export_object_value(value: &Value) -> CoreResult<(DataType, ModelValue)> {
    match value {
        Value::Object(items) => Ok((DataType::Obj, ModelValue::Obj(rule_object_to_model(items)?))),
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("object export expects an object value")
            .err(),
    }
}

fn structured_json_string(value: &Value) -> CoreResult<String> {
    match value {
        Value::Array(_) | Value::Object(_) => serde_json::to_string(&rule_value_to_json(value)?)
            .source_err(CoreReason::DataFormat, "serialize structured yield value"),
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("structured string rendering expects an array or object value")
            .err(),
    }
}

fn rule_value_to_named_field_storage(name: &str, value: &Value) -> CoreResult<FieldStorage> {
    let (meta, model_value) = rule_value_to_model_value(value)?;
    Ok(FieldStorage::from_owned(Field::new(
        meta,
        name,
        model_value,
    )))
}

fn rule_value_to_array_item_storage(value: &Value) -> CoreResult<FieldStorage> {
    rule_value_to_named_field_storage("item", value)
}

fn rule_value_to_typed_field_storage(
    name: &str,
    base_type: &BaseType,
    value: &Value,
) -> CoreResult<FieldStorage> {
    let (meta, model_value) = export_typed_array_item_value(base_type, value)?;
    Ok(FieldStorage::from_owned(Field::new(
        meta,
        name,
        model_value,
    )))
}

fn export_typed_array_item_value(
    base_type: &BaseType,
    value: &Value,
) -> CoreResult<(DataType, ModelValue)> {
    match base_type {
        BaseType::Chars => match value {
            Value::Str(s) => Ok((DataType::Chars, ModelValue::from(s.as_str()))),
            _ => CoreReason::DataFormat
                .to_err()
                .with_detail("array/chars field requires string elements")
                .err(),
        },
        _ => export_typed_value(base_type, value),
    }
}

fn rule_value_to_model_value(value: &Value) -> CoreResult<(DataType, ModelValue)> {
    match value {
        Value::Float(n) if n.is_finite() && n.fract() == 0.0 => {
            Ok((DataType::Int, ModelValue::from(*n as i64)))
        }
        // 精确整数：不经 f64（>2^53 保持精确 Int）。
        Value::Int(i) => Ok((DataType::Int, ModelValue::from(*i))),
        Value::Float(n) if n.is_finite() => Ok((DataType::Float, ModelValue::from(*n))),
        Value::Str(s) => Ok((DataType::Chars, ModelValue::from(s.as_str()))),
        Value::Bool(b) => Ok((DataType::Bool, ModelValue::from(*b))),
        Value::Array(items) => Ok((
            DataType::Array("auto".into()),
            ModelValue::Array(
                items
                    .iter()
                    .map(rule_value_to_array_item_storage)
                    .collect::<CoreResult<Vec<_>>>()?,
            ),
        )),
        Value::Object(items) => Ok((DataType::Obj, ModelValue::Obj(rule_object_to_model(items)?))),
        Value::Float(_) => CoreReason::DataFormat
            .to_err()
            .with_detail("structured numeric value must be finite")
            .err(),
        // `#[non_exhaustive]`：未来变体默认不支持（不静默丢值）。
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("unsupported value variant")
            .err(),
    }
}

fn rule_object_to_model(
    items: &EngineHashMap<smol_str::SmolStr, Value>,
) -> CoreResult<ObjectValue> {
    let mut object = ObjectValue::new();
    for (key, value) in items {
        object.insert(key.as_str(), rule_value_to_named_field_storage(key, value)?);
    }
    Ok(object)
}

fn rule_value_to_json(value: &Value) -> CoreResult<serde_json::Value> {
    match value {
        Value::Float(n) if n.is_finite() => Ok(serde_json::Value::from(*n)),
        Value::Int(i) => Ok(serde_json::Value::from(*i)),
        Value::Float(_) => CoreReason::DataFormat
            .to_err()
            .with_detail("structured numeric value must be finite")
            .err(),
        Value::Str(s) => Ok(serde_json::Value::from(s.as_str())),
        Value::Bool(b) => Ok(serde_json::Value::from(*b)),
        Value::Array(items) => Ok(serde_json::Value::Array(
            items
                .iter()
                .map(rule_value_to_json)
                .collect::<CoreResult<Vec<_>>>()?,
        )),
        Value::Object(items) => {
            let mut object = serde_json::Map::new();
            let mut keys: Vec<_> = items.keys().collect();
            keys.sort();
            for key in keys {
                if let Some(value) = items.get(key) {
                    object.insert(key.to_string(), rule_value_to_json(value)?);
                }
            }
            Ok(serde_json::Value::Object(object))
        }
        // `#[non_exhaustive]`：未来变体默认不支持。
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("unsupported value variant")
            .err(),
    }
}

fn model_value_to_json(value: &ModelValue) -> serde_json::Value {
    match value {
        ModelValue::Null => serde_json::Value::Null,
        ModelValue::Bool(v) => serde_json::Value::from(*v),
        ModelValue::Chars(v) => serde_json::Value::from(v.to_string()),
        ModelValue::Float(v) => serde_json::Value::from(*v),
        ModelValue::Int(v) => serde_json::Value::from(*v),
        ModelValue::Obj(v) => serde_json::Value::Object(
            v.iter()
                .map(|(key, field)| (key.to_string(), model_value_to_json(field.get_value())))
                .collect(),
        ),
        ModelValue::Array(items) => serde_json::Value::Array(
            items
                .iter()
                .map(|field| model_value_to_json(field.get_value()))
                .collect(),
        ),
        other => serde_json::Value::from(other.to_string()),
    }
}

fn parse_time_value(value: &Value) -> CoreResult<DateTimeValue> {
    match value {
        Value::Float(n) if n.is_finite() && n.fract() == 0.0 => {
            let nanos = normalize_epoch_timestamp_float_nanos(*n).ok_or_else(|| {
                orion_error::StructError::from(CoreReason::DataFormat)
                    .with_detail("time field requires a finite epoch timestamp")
            })?;
            Ok(DateTimeValue::from_naive(
                DateTime::from_timestamp_nanos(nanos).naive_utc(),
            ))
        }
        // 精确整数 epoch：整数通道归一化（无 f64 量化）。
        Value::Int(i) => {
            let nanos = normalize_epoch_timestamp_int_nanos(*i).ok_or_else(|| {
                orion_error::StructError::from(CoreReason::DataFormat)
                    .with_detail("time field requires a valid epoch timestamp")
            })?;
            Ok(DateTimeValue::from_naive(
                DateTime::from_timestamp_nanos(nanos).naive_utc(),
            ))
        }
        Value::Str(text) => parse_time_text(text),
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("time field requires RFC3339 text or an epoch timestamp number")
            .err(),
    }
}

fn parse_time_text(text: &str) -> CoreResult<DateTimeValue> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
        // 告警字面量沿用旧口径：归一到 UTC 墙钟（比对按墙钟进行）。
        return Ok(DateTimeValue::from_naive(dt.naive_utc()));
    }

    for fmt in [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(text, fmt) {
            return Ok(DateTimeValue::from_naive(dt));
        }
    }

    CoreReason::DataFormat
        .to_err()
        .with_detail(format!("invalid time literal {text:?}"))
        .err()
}

fn parse_ip_value(value: &Value) -> CoreResult<IpAddr> {
    match value {
        Value::Str(text) => IpAddr::from_str(text).source_raw_err(
            CoreReason::DataFormat,
            format!("invalid ip literal {text:?}"),
        ),
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("ip field requires string input")
            .err(),
    }
}

fn parse_hex_value(value: &Value) -> CoreResult<HexT> {
    match value {
        Value::Float(n) if n.is_finite() && n.fract() == 0.0 && *n >= 0.0 => Ok(HexT(*n as u128)),
        Value::Int(i) if *i >= 0 => Ok(HexT(*i as u128)),
        Value::Str(text) => {
            let normalized = text
                .strip_prefix("0x")
                .or_else(|| text.strip_prefix("0X"))
                .unwrap_or(text);
            let parsed = u128::from_str_radix(normalized, 16).source_raw_err(
                CoreReason::DataFormat,
                format!("invalid hex literal {text:?}"),
            )?;
            Ok(HexT(parsed))
        }
        _ => CoreReason::DataFormat
            .to_err()
            .with_detail("hex field requires hex string or non-negative integer")
            .err(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn to_data_record_exports_prefixed_system_fields_and_yield_values() {
        let output = OutputRecord {
            wfx_id: "id-1".into(),
            rule_name: "rule-a".into(),
            score: 70.5,
            entity_type: "ip".into(),
            entity_id: "1.1.1.1".into(),
            origin: AlertOrigin::Close {
                reason: CloseReason::Timeout,
            },
            fired_at: "2026-03-11T00:00:00.000Z".into(),
            emit_time: "2026-03-11T00:00:01.000Z".into(),
            matched_rows: vec![],
            summary: "demo".into(),
            yield_target: "out".into(),
            yield_fields: vec![
                ("count".into(), Value::Float(3.0)),
                (
                    "items".into(),
                    Value::Array(vec![Value::Str("a".into()), Value::Str("b".into())]),
                ),
                (
                    "risk_context".into(),
                    Value::Object(
                        [
                            ("score".into(), Value::Float(70.5)),
                            (
                                "tags".into(),
                                Value::Array(vec![
                                    Value::Str("bruteforce".into()),
                                    Value::Str("ssh".into()),
                                ]),
                            ),
                        ]
                        .into_iter()
                        .collect(),
                    ),
                ),
            ],
            yield_field_types: std::sync::Arc::from(vec![
                ("count".into(), FieldType::Base(BaseType::Digit)),
                ("items".into(), FieldType::Array(BaseType::Chars)),
                ("risk_context".into(), FieldType::Object),
            ]),
            event_time_nanos: 0,
            machine_id: Arc::from(""),
            scope_key: "".into(),
            lifecycle: Default::default(),
        };

        let record = output.to_data_record().expect("record");
        assert_eq!(
            record.get_value(WFU_RULE_NAME),
            Some(&ModelValue::from("rule-a"))
        );
        assert_eq!(
            record.get_value(WFU_CLOSE_REASON),
            Some(&ModelValue::from("timeout"))
        );
        assert_eq!(record.get_value("count"), Some(&ModelValue::from(3_i64)));
        assert!(matches!(
            record.get_value("items"),
            Some(ModelValue::Array(_))
        ));
        assert!(matches!(
            record.get_value("risk_context"),
            Some(ModelValue::Obj(_))
        ));

        let json = data_record_to_json_string(&record).expect("json");
        let json: serde_json::Value = serde_json::from_str(&json).expect("json value");
        assert_eq!(json["__wfu_rule_name"], "rule-a");
        assert_eq!(json["items"], serde_json::json!(["a", "b"]));
        assert_eq!(json["risk_context"]["score"], 70.5);
        assert_eq!(
            json["risk_context"]["tags"],
            serde_json::json!(["bruteforce", "ssh"])
        );
    }

    #[test]
    fn to_data_record_rejects_reserved_prefix_in_yield_fields() {
        let output = OutputRecord {
            wfx_id: "id-1".into(),
            rule_name: "rule-a".into(),
            score: 1.0,
            entity_type: "ip".into(),
            entity_id: "1.1.1.1".into(),
            origin: AlertOrigin::Event,
            fired_at: "2026-03-11T00:00:00.000Z".into(),
            emit_time: "2026-03-11T00:00:01.000Z".into(),
            matched_rows: vec![],
            summary: "demo".into(),
            yield_target: "out".into(),
            yield_fields: vec![(
                std::sync::Arc::from(format!("{WFU_PREFIX}bad").as_str()),
                Value::Str("x".into()),
            )],
            yield_field_types: Vec::new().into(),
            event_time_nanos: 0,
            machine_id: Arc::from(""),
            scope_key: "".into(),
            lifecycle: Default::default(),
        };

        let err = output
            .to_data_record()
            .expect_err("reserved prefix should fail");
        assert!(err.to_string().contains(WFU_PREFIX));
    }

    #[test]
    fn to_data_record_rejects_duplicate_yield_fields() {
        let output = OutputRecord {
            wfx_id: "id-1".into(),
            rule_name: "rule-a".into(),
            score: 1.0,
            entity_type: "ip".into(),
            entity_id: "1.1.1.1".into(),
            origin: AlertOrigin::Event,
            fired_at: "2026-03-11T00:00:00.000Z".into(),
            emit_time: "2026-03-11T00:00:01.000Z".into(),
            matched_rows: vec![],
            summary: "demo".into(),
            yield_target: "out".into(),
            yield_fields: vec![
                ("count".into(), Value::Float(1.0)),
                ("other".into(), Value::Float(2.0)),
                ("count".into(), Value::Float(3.0)),
            ],
            yield_field_types: Vec::new().into(),
            event_time_nanos: 0,
            machine_id: Arc::from(""),
            scope_key: "".into(),
            lifecycle: Default::default(),
        };

        let err = output
            .to_data_record()
            .expect_err("duplicate yield field should fail");
        assert!(err.to_string().contains("duplicate exported field"));
    }

    #[test]
    fn parse_time_value_accepts_epoch_milliseconds() {
        let dt = parse_time_value(&Value::Float(1_710_115_200_123.0)).expect("time");
        assert_eq!(
            dt,
            DateTimeValue::from_naive(
                DateTime::from_timestamp_millis(1_710_115_200_123)
                    .expect("millis")
                    .naive_utc()
            )
        );
    }

    #[test]
    fn data_record_json_keeps_non_json_chars_as_strings() {
        let mut record = DataRecord::default();
        let push = |record: &mut DataRecord, name: &str, value: &str| {
            record.push(FieldStorage::from_owned(Field::new(
                DataType::Chars,
                name,
                ModelValue::from(value),
            )));
        };
        push(&mut record, "text", "{not-json}");
        push(&mut record, "json_array_text", "[]");
        push(&mut record, "json_object_text", r#"{"raw":true}"#);
        push(&mut record, "plain_array_text", "[not-json]");

        let json = data_record_to_json_string(&record).expect("json");
        let json: serde_json::Value = serde_json::from_str(&json).expect("json value");

        assert_eq!(json["text"], "{not-json}");
        assert_eq!(json["json_array_text"], "[]");
        assert_eq!(json["json_object_text"], r#"{"raw":true}"#);
        assert_eq!(json["plain_array_text"], "[not-json]");
    }

    #[test]
    fn data_record_to_json_string_skips_ignore_fields() {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Ignore,
            "__wfu_rule_name",
            ModelValue::from("rule-a"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "message",
            ModelValue::from("hello"),
        )));

        let json = data_record_to_json_string(&record).expect("json");
        let json: serde_json::Value = serde_json::from_str(&json).expect("json value");

        assert!(json.get("__wfu_rule_name").is_none());
        assert_eq!(json["message"], "hello");
    }

    #[test]
    fn structured_object_string_rendering_sorts_keys() {
        let value = Value::Object(
            [
                ("z".into(), Value::Str("last".into())),
                ("a".into(), Value::Str("first".into())),
            ]
            .into_iter()
            .collect(),
        );

        let rendered = structured_json_string(&value).expect("json string");
        assert_eq!(rendered, r#"{"a":"first","z":"last"}"#);
    }

    #[test]
    fn to_data_record_rejects_typed_array_element_mismatch() {
        let output = OutputRecord {
            wfx_id: "id-1".into(),
            rule_name: "rule-a".into(),
            score: 1.0,
            entity_type: "ip".into(),
            entity_id: "1.1.1.1".into(),
            origin: AlertOrigin::Event,
            fired_at: "2026-03-11T00:00:00.000Z".into(),
            emit_time: "2026-03-11T00:00:01.000Z".into(),
            matched_rows: vec![],
            summary: "demo".into(),
            yield_target: "out".into(),
            yield_fields: vec![(
                "scores".into(),
                Value::Array(vec![Value::Float(1.0), Value::Str("high".into())]),
            )],
            yield_field_types: std::sync::Arc::from(vec![(
                "scores".into(),
                FieldType::Array(BaseType::Float),
            )]),
            event_time_nanos: 0,
            machine_id: Arc::from(""),
            scope_key: "".into(),
            lifecycle: Default::default(),
        };

        let err = output
            .to_data_record()
            .expect_err("typed array element mismatch should fail");
        assert!(err.to_string().contains("float field requires"));
    }

    #[test]
    fn to_data_record_rejects_array_chars_non_string_element() {
        let output = OutputRecord {
            wfx_id: "id-1".into(),
            rule_name: "rule-a".into(),
            score: 1.0,
            entity_type: "ip".into(),
            entity_id: "1.1.1.1".into(),
            origin: AlertOrigin::Event,
            fired_at: "2026-03-11T00:00:00.000Z".into(),
            emit_time: "2026-03-11T00:00:01.000Z".into(),
            matched_rows: vec![],
            summary: "demo".into(),
            yield_target: "out".into(),
            yield_fields: vec![(
                "tags".into(),
                Value::Array(vec![Value::Str("ssh".into()), Value::Float(22.0)]),
            )],
            yield_field_types: std::sync::Arc::from(vec![(
                "tags".into(),
                FieldType::Array(BaseType::Chars),
            )]),
            event_time_nanos: 0,
            machine_id: Arc::from(""),
            scope_key: "".into(),
            lifecycle: Default::default(),
        };

        let err = output
            .to_data_record()
            .expect_err("array/chars should reject non-string elements");
        assert!(err.to_string().contains("array/chars"));
    }

    #[test]
    fn to_data_record_rejects_non_finite_number_inside_structured_value() {
        let output = OutputRecord {
            wfx_id: "id-1".into(),
            rule_name: "rule-a".into(),
            score: 1.0,
            entity_type: "ip".into(),
            entity_id: "1.1.1.1".into(),
            origin: AlertOrigin::Event,
            fired_at: "2026-03-11T00:00:00.000Z".into(),
            emit_time: "2026-03-11T00:00:01.000Z".into(),
            matched_rows: vec![],
            summary: "demo".into(),
            yield_target: "out".into(),
            yield_fields: vec![(
                "risk_context".into(),
                Value::Object(
                    [("score".into(), Value::Float(f64::NAN))]
                        .into_iter()
                        .collect(),
                ),
            )],
            yield_field_types: std::sync::Arc::from(vec![(
                "risk_context".into(),
                FieldType::Object,
            )]),
            event_time_nanos: 0,
            machine_id: Arc::from(""),
            scope_key: "".into(),
            lifecycle: Default::default(),
        };

        let err = output
            .to_data_record()
            .expect_err("non-finite structured number should fail");
        assert!(
            err.to_string()
                .contains("structured numeric value must be finite")
        );
    }

    #[test]
    fn to_data_record_preserves_ip_time_and_hex_types() {
        let output = OutputRecord {
            wfx_id: "id-1".into(),
            rule_name: "rule-a".into(),
            score: 1.0,
            entity_type: "ip".into(),
            entity_id: "1.1.1.1".into(),
            origin: AlertOrigin::Event,
            fired_at: "2026-03-11T00:00:00.000Z".into(),
            emit_time: "2026-03-11T00:00:01.000Z".into(),
            matched_rows: vec![],
            summary: "demo".into(),
            yield_target: "out".into(),
            yield_fields: vec![
                ("src_ip".into(), Value::Str("192.168.0.1".into())),
                (
                    "seen_at".into(),
                    Value::Float(1_710_115_200_000_000_000_f64),
                ),
                ("sha".into(), Value::Str("0xFF".into())),
            ],
            yield_field_types: std::sync::Arc::from(vec![
                ("src_ip".into(), FieldType::Base(BaseType::Ip)),
                ("seen_at".into(), FieldType::Base(BaseType::Time)),
                ("sha".into(), FieldType::Base(BaseType::Hex)),
            ]),
            event_time_nanos: 0,
            machine_id: Arc::from(""),
            scope_key: "".into(),
            lifecycle: Default::default(),
        };

        let record = output.to_data_record().expect("record");
        assert_eq!(
            record.field("src_ip").expect("ip").get_meta(),
            &DataType::IP
        );
        assert_eq!(
            record.field("seen_at").expect("time").get_meta(),
            &DataType::Time
        );
        assert_eq!(record.field("sha").expect("hex").get_meta(), &DataType::Hex);
    }
}
