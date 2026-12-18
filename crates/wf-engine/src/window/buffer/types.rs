use std::collections::HashSet;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::match_engine::{Event, batch_to_events, batch_to_events_filtered};

/// Result of a watermark-aware append.
#[derive(::jumo_derive::Jumo)]
#[jumo(kind = "state", domain = "Engine", module = "Engine.WindowManager")]
pub enum AppendOutcome {
    Appended,
    DroppedLate,
}

/// Parameters for constructing a [`Window`](super::Window).
#[derive(::jumo_derive::Jumo)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.WindowManager")]
pub struct WindowParams {
    pub name: String,
    pub schema: SchemaRef,
    /// Index of the time column in the schema, `None` for output windows.
    pub time_col_index: Option<usize>,
    /// Retention duration from the `.wfs` file.
    pub over: Duration,
    /// Optional whitelist of fields to materialize into per-event
    /// `HashMap<String, Value>` (wp-lang `field_usage`). `None` = all fields.
    /// Rules that wholesale-scan events keep `None`; everything else only
    /// materializes the fields rules actually read — the dominant peak RSS
    /// win on wide windows.
    pub materialize_fields: Option<Arc<HashSet<String>>>,
    /// L2 deferred materialization: every bound rule has a columnar bind filter,
    /// so rule tasks materialize only the rows their filter accepts (instead of
    /// the whole batch in `route_parse`).
    pub defer_materialization: bool,
}

#[derive(::jumo_derive::Jumo)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.WindowManager")]
pub(in crate::window) struct TimedBatch {
    pub(super) batch: Arc<RecordBatch>,
    /// `(min, max)` event time in nanoseconds, or `None` when the batch
    /// carries no valid event timestamp (no time column, non-timestamp
    /// column, or an all-null time column). `None` is explicit so a legitimate
    /// timestamp value of `i64::MAX` is never mistaken for "missing time".
    pub(super) event_time_range: Option<(i64, i64)>,
    /// Wall-clock ingestion timestamp used as an expiration fallback when a
    /// batch carries no valid event timestamp (`event_time_range.is_none()`).
    pub(super) ingested_at: Instant,
    pub(super) row_count: usize,
    pub(super) byte_size: usize,
    /// 本批**实际引用**的 Arrow 缓冲字节（[`allocated_bytes`](super::allocated_bytes)：
    /// 按缓冲去重后累加引用长度，含 null bitmap / offsets）——与 `byte_size`
    /// （`content_bytes` 逻辑内容口径）并行保存，供驱逐时扣减窗口的
    /// `current_alloc_bytes`。只用于可观测性，不参与预算判定。
    ///
    /// 注意**不可**用 `RecordBatch::get_array_memory_size()`：IPC 解码批次各列是
    /// 同一帧体的零拷贝切片，按列累加会重复计整块分配（实测把 content 1.58GB 的
    /// 窗口报成 17.97GB，甚至超过进程 peak_commit）。
    pub(super) alloc_size: usize,
    /// Monotonically increasing sequence number assigned on append.
    pub(super) seq: u64,
    /// Precomputed columnar shard partition of this batch's rows, produced in
    /// the parallel parse stage and stored once so every sharded rule task
    /// pulls *only* its own row subset on the single-writer critical path
    /// (P2: zero re-partition). `Some` only for deferred-materialization
    /// windows with a sharded (key-partitioned) subscription; the outer Vec
    /// is indexed by shard, each inner Vec the absolute batch-row indices that
    /// shard owns. `None` for unsharded windows / non-deferred batches — the
    /// pull path processes the whole batch.
    pub(super) shard_rows: Option<Arc<Vec<Vec<u32>>>>,
    /// Lazily parsed full events, shared by all consuming rules via `Arc`.
    ///
    /// Previously every rule parsed the batch independently (`batch_to_events`
    /// per rule), materializing the same `Value`s N times — the dominant RSS
    /// on object-heavy windows (wp-reactor#19). Parsing once here and sharing
    /// the `Arc` drops that to one copy for all rules.
    pub(super) parsed_events: OnceLock<Arc<Vec<Arc<Event>>>>,
}

impl TimedBatch {
    /// Maximum event timestamp, or `None` when this batch carries no valid
    /// event timestamp.
    pub(super) fn max_event_time(&self) -> Option<i64> {
        self.event_time_range.map(|(_, max)| max)
    }

    /// Whether a live retention/lookback frontier at `retention_ns` requires
    /// keeping this batch. Timeless batches are retained fail-safe while any
    /// pin is live (they cannot be ordered against the frontier).
    pub(super) fn retained_by_pin(&self, retention_ns: i64) -> bool {
        match self.event_time_range {
            None => true,
            Some((_, max)) => max >= retention_ns,
        }
    }

    /// Full parsed events for this batch, parsed once and shared.
    ///
    /// `materialize` optionally restricts the field set per event (from
    /// `WindowParams::materialize_fields`); `None` materializes every schema
    /// field. The set is fixed per window, so the `OnceLock` cache stays
    /// consistent.
    pub(super) fn events(&self, materialize: Option<&HashSet<String>>) -> Arc<Vec<Arc<Event>>> {
        self.parsed_events
            .get_or_init(|| {
                let events = match materialize {
                    Some(fields) => batch_to_events_filtered(&self.batch, fields),
                    None => batch_to_events(&self.batch),
                };
                Arc::new(events.into_iter().map(Arc::new).collect())
            })
            .clone()
    }
}
