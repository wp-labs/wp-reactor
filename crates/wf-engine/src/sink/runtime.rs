use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use orion_error::conversion::{SourceErr, ToStructError};
use tokio::sync::Mutex;
use wildmatch::WildMatch;
use wp_connector_api::{SinkHandle, SinkSpec as ResolvedSinkSpec};
use wp_model_core::model::{DataRecord, DataType};
use wp_sink_filter::SinkFilter;

use crate::alert::{AlertColumnBatch, WFU_PREFIX};
use crate::error::{CoreReason, CoreResult};

#[derive(Clone, ::jumo_derive::Jumo)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.SinkDispatch")]
pub struct WfMetaDisableMatcher {
    patterns: Vec<WildMatch>,
}

impl WfMetaDisableMatcher {
    pub fn new(patterns: &[String]) -> Self {
        Self {
            patterns: patterns
                .iter()
                .map(|pattern| WildMatch::new(pattern))
                .collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }

    pub fn matches(&self, name: &str) -> bool {
        name.starts_with(WFU_PREFIX) && self.patterns.iter().any(|pattern| pattern.matches(name))
    }
}

impl std::fmt::Debug for WfMetaDisableMatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WfMetaDisableMatcher")
            .field("patterns", &self.patterns.len())
            .finish()
    }
}

/// Runtime state for a single sink instance.
///
/// Wraps a `SinkHandle` (from wp-connector-api) with metadata and provides
/// convenience methods for sending alert JSON data and lifecycle management.
#[derive(::jumo_derive::Jumo)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.SinkDispatch")]
pub struct SinkRuntime {
    pub name: String,
    pub spec: ResolvedSinkSpec,
    /// One handle per sink writer for parallel-capable sinks; a single shared
    /// handle for sinks that must serialize writes (e.g. file append). Workers
    /// index into this list, so each parallel writer owns its own connection
    /// and external I/O is no longer serialized behind one global mutex.
    pub handles: Vec<Mutex<SinkHandle>>,
    /// Number of consumer workers that still use each handle. Independent
    /// handles start at 1; a shared handle starts at the configured worker
    /// count. `stop_worker` stops the underlying sink only when its last
    /// consumer exits, so one finishing worker cannot close a shared handle
    /// (e.g. file append) while its peers are still draining.
    pub live_workers: Vec<AtomicUsize>,
    pub tags: Vec<String>,
    pub output_fields: Option<Vec<String>>,
    pub wf_meta_disable: Vec<String>,
    pub wf_meta_disable_matcher: WfMetaDisableMatcher,
    /// Max parallel writers (1..=10, from the sink group's `parallel`). The
    /// runtime spawns this many consumers per sink to parallelize the alert
    /// delivery fan-out.
    pub parallel: usize,
    /// Payload-blind contract: this sink discards payloads without reading
    /// them (blackhole / discarding sinks). Columnar batches are confirmed
    /// without materializing rows — the Flink discarding-sink equivalent.
    /// Derived from the connector kind until wp-connector-api grows a
    /// capability query.
    pub payload_blind: bool,
    /// Compiled sink filter. Records that fail it are dropped **before**
    /// `output_fields` projection and `wf_meta_disable`, so a filter can match
    /// `__wfu_status` / any field the sink's projection would have removed.
    pub filter: Option<Arc<SinkFilter>>,
    /// Expected filter outcome: deliver when `filter.matches(record) == filter_expect`.
    pub filter_expect: bool,
}

impl SinkRuntime {
    /// Whether this record should be delivered to this sink.
    ///
    /// Evaluated on the record as produced by the rule, before any projection
    /// or `wf_meta_disable`, so filters may reference `__wfu_*` fields that the
    /// sink's `fields` list does not output.
    #[inline]
    fn accepts(&self, data: &DataRecord) -> bool {
        match &self.filter {
            Some(filter) => filter.deliver(data, self.filter_expect),
            None => true,
        }
    }

    /// Send raw string payloads via `AsyncRawDataSink::sink_str`.
    ///
    /// A configured sink filter cannot be evaluated against an opaque string,
    /// so this path refuses to run instead of silently bypassing the filter
    /// (which would leak `resolved` records into the `firing` sink).
    pub async fn send_str(&self, data: &str) -> CoreResult<()> {
        if self.filter.is_some() {
            return CoreReason::Sink
                .to_err()
                .with_detail(format!(
                    "sink {:?} has a filter configured but raw string payloads cannot be filtered",
                    self.name
                ))
                .err();
        }
        let mut handle = self.handles[0].lock().await;
        handle.sink.sink_str(data).await.source_err(
            CoreReason::Sink,
            format!("sink {:?} send string", self.name),
        )
    }

    /// Send structured records via `AsyncRecordSink::sink_record`.
    pub async fn send_record(&self, data: &DataRecord) -> CoreResult<()> {
        if !self.accepts(data) {
            return Ok(());
        }
        let projected;
        let filtered;
        let data = if let Some(fields) = &self.output_fields {
            projected = project_record(data, fields)?;
            &projected
        } else {
            data
        };
        let data = if self.wf_meta_disable_matcher.is_empty() {
            data
        } else {
            filtered = mark_wf_meta_fields_ignored(data, &self.wf_meta_disable_matcher);
            &filtered
        };
        let mut handle = self.handles[0].lock().await;
        handle.sink.sink_record(data).await.source_err(
            CoreReason::Sink,
            format!("sink {:?} send record", self.name),
        )
    }

    /// Send a batch of structured records via `AsyncRecordSink::sink_records`.
    ///
    /// The sink filter runs per record first (dropping non-matching records);
    /// projection / wf_meta_disable are then applied to what survives, and the
    /// batch is handed to the sink once — amortizing the per-record write for
    /// file sinks and matching the wp-motor batch delivery model.
    ///
    /// An empty batch is not sent at all: after filtering there is nothing to
    /// write, and touching the sink would create empty files / spurious
    /// commits.
    pub async fn send_records(&self, records: &[Arc<DataRecord>]) -> CoreResult<()> {
        self.send_records_on(0, records).await
    }

    /// Send a batch of structured records using the handle owned by `worker`.
    ///
    /// Alert consumers pass their worker index so parallel sinks perform
    /// external I/O concurrently instead of queueing on one mutex.
    pub async fn send_records_on(
        &self,
        worker: usize,
        records: &[Arc<DataRecord>],
    ) -> CoreResult<()> {
        let mut batch: Vec<Arc<DataRecord>> = Vec::with_capacity(records.len());
        for record in records {
            if !self.accepts(record) {
                continue;
            }
            // Only materialize a new record when projection / wf_meta
            // filtering actually applies; the passthrough case shares the
            // caller's Arc. The previous unconditional `data.clone()` made
            // every dispatch deep-copy every record inside the serialized
            // sink-handle section — a hidden bottleneck once the DataRecord
            // conversion moved onto the sink consumers (3.4).
            let mut data: Arc<DataRecord> = Arc::clone(record);
            if let Some(fields) = &self.output_fields {
                data = Arc::new(project_record(record, fields)?);
            }
            if !self.wf_meta_disable_matcher.is_empty() {
                data = Arc::new(mark_wf_meta_fields_ignored(
                    &data,
                    &self.wf_meta_disable_matcher,
                ));
            }
            batch.push(data);
        }
        if batch.is_empty() {
            return Ok(());
        }
        let mut handle = self.worker_handle(worker).lock().await;
        handle.sink.sink_records(batch).await.source_err(
            CoreReason::Sink,
            format!("sink {:?} send records", self.name),
        )
    }

    /// Send a columnar batch. Payload-blind sinks confirm without touching
    /// the payload; row-oriented sinks reconstruct `DataRecord`s via the
    /// column batch's row view (same field order as `to_data_record`) and
    /// take the existing [`Self::send_records`] path.
    pub async fn send_column_batch(&self, batch: &AlertColumnBatch) -> CoreResult<()> {
        self.send_column_batch_on(0, batch).await
    }

    /// Send a columnar batch using the handle owned by `worker`.
    pub async fn send_column_batch_on(
        &self,
        worker: usize,
        batch: &AlertColumnBatch,
    ) -> CoreResult<()> {
        if self.payload_blind {
            return Ok(());
        }
        let records: Vec<Arc<DataRecord>> = batch
            .iter_data_records()
            .collect::<CoreResult<Vec<_>>>()?
            .into_iter()
            .map(Arc::new)
            .collect();
        self.send_records_on(worker, &records).await
    }

    /// Select the handle for a given consumer worker.
    ///
    /// Parallel-capable sinks have one handle per worker; serial sinks keep a
    /// single shared handle that every worker contends on.
    #[inline]
    fn worker_handle_index(&self, worker: usize) -> usize {
        if self.handles.len() <= 1 {
            0
        } else {
            worker % self.handles.len()
        }
    }

    #[inline]
    fn worker_handle(&self, worker: usize) -> &Mutex<SinkHandle> {
        &self.handles[self.worker_handle_index(worker)]
    }

    /// Gracefully stop every sink handle (used by dispatcher shutdown).
    pub async fn stop(&self) -> CoreResult<()> {
        let mut first_err = None;
        for handle in &self.handles {
            let mut handle = handle.lock().await;
            if let Err(e) = handle
                .sink
                .stop()
                .await
                .source_err(CoreReason::Sink, format!("sink {:?} stop", self.name))
                && first_err.is_none()
            {
                first_err = Some(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Gracefully stop the handle owned by a consumer worker.
    ///
    /// Consumers call this when their channel drains. Independent handles are
    /// stopped immediately (each worker owns one); a shared serial handle is
    /// stopped only after its last consumer exits, so a finishing worker cannot
    /// close the sink while its peers are still flushing.
    pub async fn stop_worker(&self, worker: usize) -> CoreResult<()> {
        let index = self.worker_handle_index(worker);
        let remaining = self.live_workers[index]
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .unwrap_or(0);
        if remaining > 1 {
            return Ok(());
        }
        let mut handle = self.handles[index].lock().await;
        handle
            .sink
            .stop()
            .await
            .source_err(CoreReason::Sink, format!("sink {:?} stop", self.name))
    }
}

impl std::fmt::Debug for SinkRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinkRuntime")
            .field("name", &self.name)
            .field("spec", &self.spec)
            .field("tags", &self.tags)
            .field("output_fields", &self.output_fields)
            .field("wf_meta_disable", &self.wf_meta_disable)
            .field("filter", &self.filter.is_some())
            .field("filter_expect", &self.filter_expect)
            .field("handles", &self.handles.len())
            .finish_non_exhaustive()
    }
}

fn project_record(data: &DataRecord, fields: &[String]) -> CoreResult<DataRecord> {
    let mut record = DataRecord::default();
    for name in fields {
        let Some(field) = data.field(name) else {
            return CoreReason::Sink
                .to_err()
                .with_detail(format!("sink requested missing output field {:?}", name))
                .err();
        };
        record.push(field.clone());
    }
    Ok(record)
}

fn mark_wf_meta_fields_ignored(data: &DataRecord, matcher: &WfMetaDisableMatcher) -> DataRecord {
    let mut record = data.clone();
    for field in record.items.iter_mut() {
        let name = field.get_name();
        if matcher.matches(name) {
            field.as_field_mut().meta = DataType::Ignore;
        }
    }
    record
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::task::{Context, Poll, Waker};
    use wp_connector_api::{AsyncCtrl, AsyncRawDataSink, AsyncRecordSink, SinkResult};
    use wp_model_core::model::{DataType, Field, FieldStorage, Value};

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut cx = Context::from_waker(Waker::noop());
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut cx) {
                Poll::Ready(value) => return value,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    #[derive(Clone, Default)]
    struct CaptureSink {
        record: Arc<StdMutex<Option<DataRecord>>>,
        /// How many `sink_record` / `sink_records` calls reached the sink.
        calls: Arc<AtomicUsize>,
    }

    impl CaptureSink {
        fn new() -> (Self, Arc<StdMutex<Option<DataRecord>>>, Arc<AtomicUsize>) {
            let record = Arc::new(StdMutex::new(None));
            let calls = Arc::new(AtomicUsize::new(0));
            (
                Self {
                    record: Arc::clone(&record),
                    calls: Arc::clone(&calls),
                },
                record,
                calls,
            )
        }
    }

    #[async_trait::async_trait]
    impl AsyncCtrl for CaptureSink {
        async fn stop(&mut self) -> SinkResult<()> {
            Ok(())
        }

        async fn reconnect(&mut self) -> SinkResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl AsyncRawDataSink for CaptureSink {
        async fn sink_str(&mut self, _data: &str) -> SinkResult<()> {
            Ok(())
        }

        async fn sink_bytes(&mut self, _data: &[u8]) -> SinkResult<()> {
            Ok(())
        }

        async fn sink_str_batch(&mut self, _data: Vec<&str>) -> SinkResult<()> {
            Ok(())
        }

        async fn sink_bytes_batch(&mut self, _data: Vec<&[u8]>) -> SinkResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl AsyncRecordSink for CaptureSink {
        async fn sink_record(&mut self, data: &DataRecord) -> SinkResult<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            *self.record.lock().unwrap() = Some(data.clone());
            Ok(())
        }

        async fn sink_records(&mut self, data: Vec<Arc<DataRecord>>) -> SinkResult<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            *self.record.lock().unwrap() = data.first().map(|record| record.as_ref().clone());
            Ok(())
        }
    }

    fn capture_runtime(
        captured: Arc<StdMutex<Option<DataRecord>>>,
        output_fields: Option<Vec<String>>,
        wf_meta_disable: Vec<String>,
    ) -> SinkRuntime {
        let sink = CaptureSink {
            record: captured,
            calls: Default::default(),
        };
        capture_runtime_with(sink, output_fields, wf_meta_disable, None, true)
    }

    fn capture_runtime_with(
        sink: CaptureSink,
        output_fields: Option<Vec<String>>,
        wf_meta_disable: Vec<String>,
        filter: Option<SinkFilter>,
        filter_expect: bool,
    ) -> SinkRuntime {
        SinkRuntime {
            name: "capture".to_string(),
            spec: ResolvedSinkSpec {
                group: "test".to_string(),
                name: "capture".to_string(),
                kind: "capture".to_string(),
                connector_id: "capture".to_string(),
                params: Default::default(),
                filter: None,
            },
            handles: vec![Mutex::new(SinkHandle::new(Box::new(sink)))],
            live_workers: vec![AtomicUsize::new(1)],
            tags: Vec::new(),
            output_fields,
            wf_meta_disable: wf_meta_disable.clone(),
            wf_meta_disable_matcher: WfMetaDisableMatcher::new(&wf_meta_disable),
            parallel: 1,
            payload_blind: false,
            filter: filter.map(Arc::new),
            filter_expect,
        }
    }

    fn record_with_status(status: &str) -> DataRecord {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_status",
            Value::from(status),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "message",
            Value::from("cpu high"),
        )));
        record
    }

    fn sample_wf_meta_record() -> DataRecord {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_rule_name",
            Value::from("r1"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_score",
            Value::from("80"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "message",
            Value::from("hello"),
        )));
        record
    }

    #[test]
    fn project_record_filters_and_reorders_fields() {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "a",
            Value::from("va"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "b",
            Value::from("vb"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "c",
            Value::from("vc"),
        )));

        let projected = project_record(&record, &["c".to_string(), "a".to_string()]).unwrap();

        assert_eq!(projected.items.len(), 2);
        assert_eq!(projected.items[0].get_name(), "c");
        assert_eq!(projected.items[1].get_name(), "a");
    }

    #[test]
    fn project_record_rejects_missing_field() {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "a",
            Value::from("va"),
        )));

        let err = project_record(&record, &["missing".to_string()]).unwrap_err();
        assert!(err.to_string().contains("missing output field"));
    }

    #[test]
    fn mark_wf_meta_fields_ignored_marks_configured_reserved_prefix_fields() {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_rule_name",
            Value::from("r1"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "message",
            Value::from("hello"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_score",
            Value::from("80"),
        )));

        let matcher = WfMetaDisableMatcher::new(&["__wfu_rule_name".to_string()]);
        let marked = mark_wf_meta_fields_ignored(&record, &matcher);

        assert_eq!(marked.items.len(), 3);
        assert_eq!(marked.items[0].get_name(), "__wfu_rule_name");
        assert_eq!(marked.items[0].get_meta(), &DataType::Ignore);
        assert_eq!(marked.items[1].get_name(), "message");
        assert_eq!(marked.items[1].get_meta(), &DataType::Chars);
        assert_eq!(marked.items[2].get_name(), "__wfu_score");
        assert_eq!(marked.items[2].get_meta(), &DataType::Chars);
    }

    #[test]
    fn mark_wf_meta_fields_ignored_runs_after_projection() {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_rule_name",
            Value::from("r1"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "message",
            Value::from("hello"),
        )));

        let projected = project_record(
            &record,
            &["__wfu_rule_name".to_string(), "message".to_string()],
        )
        .unwrap();
        let matcher = WfMetaDisableMatcher::new(&["__wfu_rule_name".to_string()]);
        let marked = mark_wf_meta_fields_ignored(&projected, &matcher);

        assert_eq!(marked.items.len(), 2);
        assert_eq!(marked.items[0].get_name(), "__wfu_rule_name");
        assert_eq!(marked.items[0].get_meta(), &DataType::Ignore);
        assert_eq!(marked.items[1].get_name(), "message");
    }

    #[test]
    fn mark_wf_meta_fields_ignored_supports_all_wfu_wildcard() {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_rule_name",
            Value::from("r1"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_score",
            Value::from("80"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "message",
            Value::from("hello"),
        )));

        let matcher = WfMetaDisableMatcher::new(&["__wfu_*".to_string()]);
        let marked = mark_wf_meta_fields_ignored(&record, &matcher);

        assert_eq!(marked.items.len(), 3);
        assert_eq!(marked.items[0].get_meta(), &DataType::Ignore);
        assert_eq!(marked.items[1].get_meta(), &DataType::Ignore);
        assert_eq!(marked.items[2].get_meta(), &DataType::Chars);
    }

    #[test]
    fn mark_wf_meta_fields_ignored_supports_partial_wfu_wildcard() {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_rule_name",
            Value::from("r1"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "__wfu_score",
            Value::from("80"),
        )));
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "message",
            Value::from("hello"),
        )));

        let matcher = WfMetaDisableMatcher::new(&["__wfu_rule_*".to_string()]);
        let marked = mark_wf_meta_fields_ignored(&record, &matcher);

        assert_eq!(marked.items.len(), 3);
        assert_eq!(marked.items[0].get_meta(), &DataType::Ignore);
        assert_eq!(marked.items[1].get_meta(), &DataType::Chars);
        assert_eq!(marked.items[2].get_meta(), &DataType::Chars);
    }

    #[test]
    fn mark_wf_meta_fields_ignored_does_not_mark_business_fields() {
        let mut record = DataRecord::default();
        record.push(FieldStorage::from_owned(Field::new(
            DataType::Chars,
            "message",
            Value::from("hello"),
        )));

        let matcher = WfMetaDisableMatcher::new(&["message".to_string()]);
        let marked = mark_wf_meta_fields_ignored(&record, &matcher);

        assert_eq!(marked.items.len(), 1);
        assert_eq!(marked.items[0].get_name(), "message");
        assert_eq!(marked.items[0].get_meta(), &DataType::Chars);
    }

    #[test]
    fn send_record_applies_wf_meta_disable_wildmatch_before_sending() {
        let captured = Arc::new(StdMutex::new(None));
        let runtime = capture_runtime(Arc::clone(&captured), None, vec!["__wfu_*".to_string()]);

        block_on(runtime.send_record(&sample_wf_meta_record())).unwrap();

        let sent = captured.lock().unwrap().clone().expect("record captured");
        assert_eq!(
            sent.field("__wfu_rule_name").unwrap().get_meta(),
            &DataType::Ignore
        );
        assert_eq!(
            sent.field("__wfu_score").unwrap().get_meta(),
            &DataType::Ignore
        );
        assert_eq!(sent.field("message").unwrap().get_meta(), &DataType::Chars);
    }

    #[test]
    fn send_record_applies_wf_meta_disable_after_output_projection() {
        let captured = Arc::new(StdMutex::new(None));
        let runtime = capture_runtime(
            Arc::clone(&captured),
            Some(vec!["__wfu_rule_name".to_string(), "message".to_string()]),
            vec!["__wfu_rule_*".to_string()],
        );

        block_on(runtime.send_record(&sample_wf_meta_record())).unwrap();

        let sent = captured.lock().unwrap().clone().expect("record captured");
        assert_eq!(sent.items.len(), 2);
        assert!(sent.field("__wfu_score").is_none());
        assert_eq!(
            sent.field("__wfu_rule_name").unwrap().get_meta(),
            &DataType::Ignore
        );
        assert_eq!(sent.field("message").unwrap().get_meta(), &DataType::Chars);
    }

    // -----------------------------------------------------------------------
    // Sink filter (B9: firing / resolved routing)
    // -----------------------------------------------------------------------

    fn resolved_filter() -> SinkFilter {
        SinkFilter::parse("$__wfu_status == chars(resolved)").unwrap()
    }

    #[test]
    fn send_record_drops_records_that_fail_the_filter() {
        let (sink, captured, calls) = CaptureSink::new();
        let runtime = capture_runtime_with(sink, None, Vec::new(), Some(resolved_filter()), true);

        block_on(runtime.send_record(&record_with_status("firing"))).unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "firing must not reach the sink"
        );
        assert!(captured.lock().unwrap().is_none());

        block_on(runtime.send_record(&record_with_status("resolved"))).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(captured.lock().unwrap().is_some());
    }

    #[test]
    fn filter_expect_false_inverts_the_filter() {
        let (sink, _captured, calls) = CaptureSink::new();
        let runtime = capture_runtime_with(sink, None, Vec::new(), Some(resolved_filter()), false);

        block_on(runtime.send_record(&record_with_status("firing"))).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        block_on(runtime.send_record(&record_with_status("resolved"))).unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "resolved is dropped when inverted"
        );
    }

    #[test]
    fn filter_runs_before_output_projection() {
        // `__wfu_status` is filter-only metadata: it is not in `fields`, so if
        // the filter ran after projection it would see a missing field and
        // drop the record.
        let (sink, captured, calls) = CaptureSink::new();
        let runtime = capture_runtime_with(
            sink,
            Some(vec!["message".to_string()]),
            Vec::new(),
            Some(resolved_filter()),
            true,
        );

        block_on(runtime.send_record(&record_with_status("resolved"))).unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let sent = captured.lock().unwrap().clone().expect("record captured");
        assert_eq!(sent.items.len(), 1);
        assert_eq!(sent.items[0].get_name(), "message");
    }

    #[test]
    fn send_records_filters_per_record() {
        let (sink, captured, calls) = CaptureSink::new();
        let runtime = capture_runtime_with(sink, None, Vec::new(), Some(resolved_filter()), true);

        let records = vec![
            Arc::new(record_with_status("firing")),
            Arc::new(record_with_status("resolved")),
            Arc::new(record_with_status("firing")),
        ];
        block_on(runtime.send_records(&records)).unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let sent = captured.lock().unwrap().clone().expect("record captured");
        assert_eq!(
            sent.field("message").unwrap().get_meta(),
            &DataType::Chars,
            "the single surviving record is the resolved one"
        );
    }

    #[test]
    fn send_records_skips_the_sink_when_every_record_is_filtered_out() {
        let (sink, captured, calls) = CaptureSink::new();
        let runtime = capture_runtime_with(sink, None, Vec::new(), Some(resolved_filter()), true);

        let records = vec![
            Arc::new(record_with_status("firing")),
            Arc::new(record_with_status("firing")),
        ];
        block_on(runtime.send_records(&records)).unwrap();

        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "empty batch must not touch the sink"
        );
        assert!(captured.lock().unwrap().is_none());
    }

    #[test]
    fn no_filter_delivers_everything() {
        let (sink, _captured, calls) = CaptureSink::new();
        let runtime = capture_runtime_with(sink, None, Vec::new(), None, true);

        block_on(runtime.send_record(&record_with_status("firing"))).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// Sink that blocks until all expected concurrent callers reach the
    /// barrier — proves `sink_records().await` runs concurrently across
    /// per-worker handles (a shared mutex would deadlock until the timeout).
    struct BarrierSink {
        barrier: Arc<tokio::sync::Barrier>,
    }

    #[async_trait::async_trait]
    impl AsyncCtrl for BarrierSink {
        async fn stop(&mut self) -> SinkResult<()> {
            Ok(())
        }

        async fn reconnect(&mut self) -> SinkResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl AsyncRawDataSink for BarrierSink {
        async fn sink_str(&mut self, _data: &str) -> SinkResult<()> {
            Ok(())
        }

        async fn sink_bytes(&mut self, _data: &[u8]) -> SinkResult<()> {
            Ok(())
        }

        async fn sink_str_batch(&mut self, _data: Vec<&str>) -> SinkResult<()> {
            Ok(())
        }

        async fn sink_bytes_batch(&mut self, _data: Vec<&[u8]>) -> SinkResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl AsyncRecordSink for BarrierSink {
        async fn sink_record(&mut self, _data: &DataRecord) -> SinkResult<()> {
            self.barrier.wait().await;
            Ok(())
        }

        async fn sink_records(&mut self, _data: Vec<Arc<DataRecord>>) -> SinkResult<()> {
            self.barrier.wait().await;
            Ok(())
        }
    }

    struct CountingStopSink {
        stops: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl AsyncCtrl for CountingStopSink {
        async fn stop(&mut self) -> SinkResult<()> {
            self.stops.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn reconnect(&mut self) -> SinkResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl AsyncRawDataSink for CountingStopSink {
        async fn sink_str(&mut self, _data: &str) -> SinkResult<()> {
            Ok(())
        }
        async fn sink_bytes(&mut self, _data: &[u8]) -> SinkResult<()> {
            Ok(())
        }
        async fn sink_str_batch(&mut self, _data: Vec<&str>) -> SinkResult<()> {
            Ok(())
        }
        async fn sink_bytes_batch(&mut self, _data: Vec<&[u8]>) -> SinkResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl AsyncRecordSink for CountingStopSink {
        async fn sink_record(&mut self, _data: &DataRecord) -> SinkResult<()> {
            Ok(())
        }
        async fn sink_records(&mut self, _data: Vec<Arc<DataRecord>>) -> SinkResult<()> {
            Ok(())
        }
    }

    fn stop_runtime(
        handles: usize,
        live_workers: Vec<usize>,
        stops: &Arc<AtomicUsize>,
    ) -> SinkRuntime {
        SinkRuntime {
            name: "stop".to_string(),
            spec: ResolvedSinkSpec {
                group: "test".to_string(),
                name: "stop".to_string(),
                kind: "file".to_string(),
                connector_id: "file".to_string(),
                params: Default::default(),
                filter: None,
            },
            handles: (0..handles)
                .map(|_| {
                    Mutex::new(SinkHandle::new(Box::new(CountingStopSink {
                        stops: Arc::clone(stops),
                    })))
                })
                .collect(),
            live_workers: live_workers.into_iter().map(AtomicUsize::new).collect(),
            tags: Vec::new(),
            output_fields: None,
            wf_meta_disable: Vec::new(),
            wf_meta_disable_matcher: WfMetaDisableMatcher::new(&[]),
            parallel: handles,
            payload_blind: false,
            filter: None,
            filter_expect: true,
        }
    }

    #[tokio::test]
    async fn shared_handle_stops_only_after_last_worker() {
        let stops = Arc::new(AtomicUsize::new(0));
        let runtime = stop_runtime(1, vec![2], &stops);
        runtime.stop_worker(0).await.unwrap();
        assert_eq!(
            stops.load(Ordering::SeqCst),
            0,
            "first worker must not stop shared handle"
        );
        runtime.stop_worker(1).await.unwrap();
        assert_eq!(
            stops.load(Ordering::SeqCst),
            1,
            "last worker stops shared handle"
        );
    }

    #[tokio::test]
    async fn parallel_handles_stop_independently_and_stop_stops_all() {
        let stops = Arc::new(AtomicUsize::new(0));
        let runtime = stop_runtime(2, vec![1, 1], &stops);
        runtime.stop_worker(0).await.unwrap();
        assert_eq!(stops.load(Ordering::SeqCst), 1);
        runtime.stop_worker(1).await.unwrap();
        assert_eq!(stops.load(Ordering::SeqCst), 2);
        runtime.stop().await.unwrap();
        assert_eq!(stops.load(Ordering::SeqCst), 4, "stop() stops every handle");
    }

    #[tokio::test]
    async fn parallel_handles_run_external_io_concurrently() {
        const WORKERS: usize = 4;
        let barrier = Arc::new(tokio::sync::Barrier::new(WORKERS));
        let handles = (0..WORKERS)
            .map(|_| {
                Mutex::new(SinkHandle::new(Box::new(BarrierSink {
                    barrier: Arc::clone(&barrier),
                })))
            })
            .collect();
        let runtime = Arc::new(SinkRuntime {
            name: "parallel".to_string(),
            spec: ResolvedSinkSpec {
                group: "test".to_string(),
                name: "parallel".to_string(),
                kind: "tcp".to_string(),
                connector_id: "tcp".to_string(),
                params: Default::default(),
                filter: None,
            },
            handles,
            live_workers: (0..WORKERS).map(|_| AtomicUsize::new(1)).collect(),
            tags: Vec::new(),
            output_fields: None,
            wf_meta_disable: Vec::new(),
            wf_meta_disable_matcher: WfMetaDisableMatcher::new(&[]),
            parallel: WORKERS,
            payload_blind: false,
            filter: None,
            filter_expect: true,
        });
        let record = Arc::new(record_with_status("firing"));
        let mut tasks = Vec::new();
        for worker in 0..WORKERS {
            let runtime = Arc::clone(&runtime);
            let record = Arc::clone(&record);
            tasks.push(tokio::spawn(async move {
                runtime.send_records_on(worker, &[record]).await
            }));
        }
        for task in tasks {
            tokio::time::timeout(std::time::Duration::from_secs(2), task)
                .await
                .expect("parallel workers must not serialize on one handle mutex")
                .expect("join")
                .expect("send");
        }
    }

    #[test]
    fn send_str_refuses_to_bypass_a_configured_filter() {
        let (sink, _captured, calls) = CaptureSink::new();
        let runtime = capture_runtime_with(sink, None, Vec::new(), Some(resolved_filter()), true);

        let err = block_on(runtime.send_str("{\"raw\":true}")).unwrap_err();
        assert!(err.to_string().contains("cannot be filtered"), "got: {err}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
