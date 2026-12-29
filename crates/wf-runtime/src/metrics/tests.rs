use super::*;

#[test]
fn run_summary_table_includes_totals_when_provided() {
    let mut summary = RunSummary::default();
    summary.observe(IntervalRates {
        row_s: 100.0,
        late_s: 2.0,
        rules_s: 10.0,
        sm_s: 1.5,
        out_s: 4.0,
        memory_bytes: 1024,
    });
    let table = summary
        .table(Some(TotalCounts {
            rows: 500,
            late: 10,
            rules: 50,
            out: 20,
            sm_delta: -3,
        }))
        .expect("summary table should render");
    assert!(table.contains("| avg     |"));
    assert!(table.contains("| max     |"));
    assert!(table.contains("| total   | rows"));
    assert!(table.contains("| count   |        500"));
    assert!(table.contains("        -3"));
}

// -- percentile -----------------------------------------------------------

#[test]
fn percentile_p50_returns_median() {
    let hist = Histogram::from_seconds_bounds(&[0.001, 0.005, 0.01]);
    hist.observe_duration(Duration::from_micros(500)); // 0.0005s → bucket 0
    hist.observe_duration(Duration::from_micros(3000)); // 0.003s  → bucket 1
    let snap = hist.snapshot();
    let p50 = percentile(&snap, 0.50);
    assert!(p50 > 0.0001 && p50 < 0.005);
}

#[test]
fn percentile_p99_returns_high_end() {
    let hist = Histogram::from_seconds_bounds(&[0.001, 0.005, 0.01]);
    // 85 fast, 15 slow → p99 should reach the slow bucket
    for _ in 0..85 {
        hist.observe_duration(Duration::from_micros(500));
    }
    for _ in 0..15 {
        hist.observe_duration(Duration::from_millis(10));
    }
    let snap = hist.snapshot();
    let p99 = percentile(&snap, 0.99);
    assert!(p99 >= 0.005); // 15% in top bucket pulls p99 up
}

#[test]
fn percentile_empty_returns_zero() {
    let hist = Histogram::from_seconds_bounds(&[0.001]);
    let snap = hist.snapshot();
    assert_eq!(percentile(&snap, 0.50), 0.0);
    assert_eq!(percentile(&snap, 0.99), 0.0);
}

// -- snapshot cumulative counters ----------------------------------------

#[test]
fn snapshot_keeps_cumulative_counters_and_gauges() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    metrics.inc_receiver_connection();
    metrics.inc_receiver_connection();
    metrics.inc_rule_match("r1");
    assert_eq!(metrics.snapshot().receiver_connections, 2);
    assert_eq!(metrics.snapshot().receiver_connections, 2);
}

#[test]
fn snapshot_window_append_keeps_cumulative() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    metrics.add_window_append("w1", 100);
    metrics.add_window_append("w1", 200);
    assert_eq!(metrics.snapshot().window_append.get("w1"), Some(&300));
    assert_eq!(metrics.snapshot().window_append.get("w1"), Some(&300));
}

#[test]
fn snapshot_stats_over_limit_keeps_cumulative() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    // 多次上报累加（stats close 每窗 delta）。
    metrics.inc_rule_stats_over_limit("r1", 3);
    metrics.inc_rule_stats_over_limit("r1", 2);
    let snap = metrics.snapshot();
    assert_eq!(snap.rule_stats_over_limit.get("r1"), Some(&5));
    // 0 增量 no-op。
    metrics.inc_rule_stats_over_limit("r1", 0);
    // 导出记录带 `stats_over_limit_total` 名。
    let records = snap.to_records();
    assert!(records.iter().any(|r| {
        r.name == "stats_over_limit_total"
            && r.label.as_deref() == Some("r1")
            && r.value == MetricValue::Int(5)
    }));
    assert_eq!(metrics.snapshot().rule_stats_over_limit.get("r1"), Some(&5));
}

// -- per-window route counters --------------------------------------------

#[test]
fn add_route_report_tracks_per_window_append() {
    use wf_engine::window::WindowRouteOutcome;
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["win_a".to_string()],
        &[],
        BTreeMap::new(),
    );
    let report = RouteReport {
        delivered: 1,
        dropped_late: 0,
        skipped_non_local: 0,
        per_window: vec![WindowRouteOutcome {
            window_name: "win_a".into(),
            rows: 42,
            late: false,
        }],
    };
    metrics.add_route_report(&report);
    assert_eq!(metrics.snapshot().window_append.get("win_a"), Some(&42));
}

#[test]
fn add_route_report_tracks_per_window_late() {
    use wf_engine::window::WindowRouteOutcome;
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["win_a".to_string()],
        &[],
        BTreeMap::new(),
    );
    let report = RouteReport {
        delivered: 0,
        dropped_late: 1,
        skipped_non_local: 0,
        per_window: vec![WindowRouteOutcome {
            window_name: "win_a".into(),
            rows: 10,
            late: true,
        }],
    };
    metrics.add_route_report(&report);
    assert_eq!(metrics.snapshot().window_late.get("win_a"), Some(&10));
}

// -- per-window evict counters --------------------------------------------

#[test]
fn add_evict_report_tracks_per_window_eviction() {
    use wf_engine::window::WindowEvictCount;
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["win_a".to_string()],
        &[],
        BTreeMap::new(),
    );
    let report = EvictReport {
        windows_scanned: 1,
        batches_time_evicted: 2,
        batches_ingest_fallback_evicted: 1,
        batches_stateless_reclaimed: 3,
        batches_memory_evicted: 1,
        per_window_evicted: vec![WindowEvictCount {
            window_name: "win_a".into(),
            time_evicted: 2,
            ingest_fallback_evicted: 1,
            stateless_reclaimed: 3,
        }],
        lookback_truncations: vec![],
        memory_pressure: false,
    };
    metrics.add_evict_report(&report);
    let snap = metrics.snapshot();
    assert_eq!(snap.window_evict.get("win_a"), Some(&6));
    assert_eq!(snap.evictor_time_evicted, 2);
    assert_eq!(snap.evictor_ingest_fallback_evicted, 1);
    assert_eq!(snap.evictor_stateless_reclaimed, 3);
}

#[test]
fn add_evict_report_tracks_lookback_truncation() {
    use wf_engine::window::LookbackTruncation;
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["win_a".to_string()],
        &[],
        BTreeMap::new(),
    );
    let report = EvictReport {
        windows_scanned: 1,
        batches_time_evicted: 0,
        batches_ingest_fallback_evicted: 0,
        batches_stateless_reclaimed: 0,
        batches_memory_evicted: 1,
        per_window_evicted: vec![],
        lookback_truncations: vec![LookbackTruncation {
            window_name: "win_a".into(),
            rules: vec!["r1".into()],
            batches: 1,
            rows: 10,
            bytes: 128,
        }],
        memory_pressure: true,
    };
    metrics.add_evict_report(&report);
    assert_eq!(
        metrics.snapshot().window_lookup_truncated.get("win_a"),
        Some(&1)
    );
}

// -- channel backpressure -------------------------------------------------

#[test]
fn alert_channel_depth_reads_current() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    metrics.set_alert_channel_depth(3);
    assert_eq!(metrics.snapshot().alert_channel_depth, 3);
    metrics.set_alert_channel_depth(0);
    assert_eq!(metrics.snapshot().alert_channel_depth, 0);
}

#[test]
fn alert_channel_full_increments() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    metrics.inc_alert_channel_full();
    metrics.inc_alert_channel_full();
    assert_eq!(metrics.snapshot().alert_channel_full, 2);
    assert_eq!(metrics.snapshot().alert_channel_full, 2);
}

// -- E2E latency ----------------------------------------------------------

#[test]
fn observe_event_e2e_latency_records() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    metrics.observe_event_e2e_latency(Duration::from_secs(1));
    let snap = metrics.snapshot();
    // Should have one observation in the 1s bucket
    let total: u64 = snap.event_e2e_latency.bucket_counts.iter().sum();
    assert_eq!(total, 1);
}

// -- to_records -----------------------------------------------------------

#[test]
fn to_records_produces_expected_structure() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    metrics.inc_rule_match("r1");
    metrics.add_window_append("w1", 100);
    let snap = metrics.snapshot();
    let records = snap.to_records();
    assert!(!records.is_empty());
    // Each record should have stage, name, value fields
    let pid = std::process::id().to_string();
    for r in &records {
        assert!(!r.stage.is_empty());
        assert!(!r.name.is_empty());
        assert_eq!(r.instance, pid);
    }
}

#[test]
fn receiver_source_machine_rows() {
    let m = RuntimeMetrics::new(&[], &[], &["s1".to_string()], BTreeMap::new());
    m.add_receiver_source_machine_rows("s1", "10.0.0.1", 100);
    m.add_receiver_source_machine_rows("s1", "10.0.0.1", 50);
    let snap = m.snapshot();
    assert_eq!(
        snap.receiver_source_machine_rows
            .get("s1")
            .unwrap()
            .get("10.0.0.1"),
        Some(&150)
    );
    assert_eq!(
        m.snapshot()
            .receiver_source_machine_rows
            .get("s1")
            .unwrap()
            .get("10.0.0.1"),
        Some(&150)
    );
    // empty machine_id is skipped
    m.add_receiver_source_machine_rows("s1", "", 100);
    assert_eq!(
        m.snapshot()
            .receiver_source_machine_rows
            .get("s1")
            .unwrap()
            .get("10.0.0.1"),
        Some(&150)
    );
    assert!(
        m.snapshot()
            .receiver_source_machine_rows
            .get("s1")
            .unwrap()
            .get("")
            .is_none()
    );
}

#[test]
fn receiver_window_miss_metrics_are_grouped_by_source_and_reason() {
    let m = RuntimeMetrics::new(&[], &[], &["s1".to_string()], BTreeMap::new());
    m.add_receiver_window_miss("s1", "unknown_stream_schema", 2);
    m.add_receiver_window_miss("s1", "missing_stream_tag_field", 1);

    let records = m.snapshot().to_records();
    let value_for = |reason: &str| -> u64 {
        records
            .iter()
            .find(|record| {
                record.name == "window_miss_total"
                    && record.label.as_deref() == Some("s1")
                    && record.extra_label("reason") == Some(reason)
            })
            .and_then(|record| record.value.as_u64())
            .unwrap_or(0)
    };

    assert_eq!(value_for("unknown_stream_schema"), 2);
    assert_eq!(value_for("missing_stream_tag_field"), 1);
    let snap2 = m.snapshot();
    assert_eq!(
        snap2
            .receiver_window_misses
            .get("s1")
            .and_then(|r| r.get("unknown_stream_schema")),
        Some(&2)
    );
    assert_eq!(
        snap2
            .receiver_window_misses
            .get("s1")
            .and_then(|r| r.get("missing_stream_tag_field")),
        Some(&1)
    );
}

#[test]
fn alert_emitted_detail() {
    let m = RuntimeMetrics::new(&["r1".to_string()], &[], &[], BTreeMap::new());
    m.inc_alert_emitted("r1", "10.0.0.1", "sip=10.0.0.1");
    m.inc_alert_emitted("r1", "10.0.0.1", "sip=10.0.0.1");
    let snap = m.snapshot();
    let detail = snap
        .alert_emitted_detail
        .get("r1")
        .unwrap()
        .get("10.0.0.1")
        .unwrap();
    assert_eq!(detail.get("sip=10.0.0.1"), Some(&2));
    assert_eq!(
        m.snapshot()
            .alert_emitted_detail
            .get("r1")
            .unwrap()
            .get("10.0.0.1")
            .unwrap()
            .get("sip=10.0.0.1"),
        Some(&2)
    );
    // empty machine_id → "-"
    m.inc_alert_emitted("r1", "", "key=val");
    assert!(
        m.snapshot()
            .alert_emitted_detail
            .get("r1")
            .unwrap()
            .contains_key("-")
    );
}

#[test]
fn alert_counters() {
    let m = RuntimeMetrics::new(&["r1".to_string()], &[], &[], BTreeMap::new());
    m.inc_sink_dispatch_failed();
    m.inc_sink_dispatch_failed();
    assert_eq!(m.snapshot().alert_sink_dispatch_failed, 2);
    assert_eq!(m.snapshot().alert_sink_dispatch_failed, 2);
    // plain emitted_total when no detail
    m.inc_alert_emitted("r1", "", "");
    let records = m.snapshot().to_records();
    let emitted: Vec<_> = records
        .iter()
        .filter(|r| r.name == "emitted_total")
        .collect();
    assert_eq!(emitted.len(), 1);
}

#[test]
fn rule_instances_gauge_sums_deltas_across_shards() {
    let m = RuntimeMetrics::new(&["r1".to_string()], &[], &[], BTreeMap::new());
    // Two shards report their live counts as deltas (P2b): 3 + 2 = 5.
    m.adjust_rule_instances("r1", 3);
    m.adjust_rule_instances("r1", 2);
    assert_eq!(m.snapshot().rule_instances["r1"], 5);
    // Shard1's count drops to 1 → delta -2.
    m.adjust_rule_instances("r1", -2);
    assert_eq!(m.snapshot().rule_instances["r1"], 3);
    // Shutdown reconcile: both drain to 0.
    m.adjust_rule_instances("r1", -3);
    assert_eq!(m.snapshot().rule_instances["r1"], 0);
    // Overshoot below zero clamps to zero (gauge never goes negative).
    m.adjust_rule_instances("r1", -5);
    assert_eq!(m.snapshot().rule_instances["r1"], 0);
}

#[test]
fn rule_memory_bytes_gauge_sums_deltas_and_is_exported() {
    let m = RuntimeMetrics::new(&["r1".to_string()], &[], &[], BTreeMap::new());
    // 内存可增可减：两 shard 增量 3.5M + 1.5M → 5M；回落 −3M → 2M；收口归零。
    m.adjust_rule_memory_bytes("r1", 3_500_000);
    m.adjust_rule_memory_bytes("r1", 1_500_000);
    assert_eq!(m.snapshot().rule_memory_bytes["r1"], 5_000_000);
    m.adjust_rule_memory_bytes("r1", -3_000_000);
    assert_eq!(m.snapshot().rule_memory_bytes["r1"], 2_000_000);
    m.adjust_rule_memory_bytes("r1", -2_000_000);
    assert_eq!(m.snapshot().rule_memory_bytes["r1"], 0);
    // 负值钳 0（gauge 恒非负，同实例计数）。
    m.adjust_rule_memory_bytes("r1", -5);
    assert_eq!(m.snapshot().rule_memory_bytes["r1"], 0);
    // 内部记录：stage=rule name=memory_bytes label=r1；导出时 label 落成 rule_name。
    let recs = m.snapshot().to_records();
    assert!(recs.iter().any(|r| {
        r.stage == "rule" && r.name == "memory_bytes" && r.label.as_deref() == Some("r1")
    }));
}

/// `window.allocated_bytes` / `mailbox_inflight_bytes` 指标必须被导出（2026-08-25
/// 在途量分账）。
///
/// 为何需要：这两个 gauge 是内存分账的账目项；若采样或记录名静默失效，分账脚本
/// 会读到 0 并把该阶段"误判为已排除"——本 session 正因分析脚本键名写错，白白
/// 得出过一次「parse 预算 = 0」的错结论。
/// （原 `parse.inflight_bytes` / `parse.budget_bytes` 已随 parse 池与
/// `PrereadBudget` 移除而删除——decode-route-merge 2026-08-31，在途背压由
/// per-window `mailbox_inflight_bytes` 承担。）
#[test]
fn window_memory_accounting_gauges_are_exported() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    let recs = metrics.snapshot().to_records();
    let has = |recs: &Vec<MetricsRecord>, stage: &str, name: &str, label: &str| -> bool {
        recs.iter()
            .any(|r| r.stage == stage && r.name == name && r.label.as_deref() == Some(label))
    };
    assert!(
        has(&recs, "window", "memory_bytes", "w1"),
        "content 口径（驱逐/mailbox 预算）必须导出"
    );
    assert!(
        has(&recs, "window", "allocated_bytes", "w1"),
        "实际引用字节口径必须导出（与 content 交叉校验，防止'低估'类误判）"
    );
    assert!(
        has(&recs, "window", "mailbox_inflight_bytes", "w1"),
        "mailbox 在途必须导出（该阶段的排除结论依赖它）"
    );
    assert!(
        has(&recs, "window", "mailbox_budget_bytes", "w1"),
        "mailbox 预算容量必须导出（已用/容量成对才可判断是否为约束）"
    );
}

#[test]
fn rule_runtime_stats_match_metrics_snapshot() {
    let metrics = RuntimeMetrics::new(&["r1".to_string()], &[], &[], BTreeMap::new());
    metrics.inc_rule_match("r1");
    metrics.inc_rule_match("r1");
    metrics.inc_alert_emitted_total("r1");
    let snap = metrics.snapshot();
    assert_eq!(snap.rule_matches.get("r1"), Some(&2));
    assert_eq!(snap.alert_emitted.get("r1"), Some(&1));
    let stats = metrics.rule_runtime_stats();
    assert_eq!(stats["r1"].matches_total, 2);
    assert_eq!(stats["r1"].emitted_total, 1);
    let snap2 = metrics.snapshot();
    assert_eq!(snap2.rule_matches.get("r1"), Some(&2));
    assert_eq!(metrics.rule_runtime_stats()["r1"].matches_total, 2);
}

#[test]
fn to_data_record_wraps_counter_past_i64_max() {
    let record = MetricsRecord {
        stage: "receiver".into(),
        name: "rows_total".into(),
        value: MetricValue::Int(i64::MAX as u64 + 1),
        kind: MetricKind::Counter,
        label: None,
        instance: "1".into(),
        labels: Vec::new(),
    };
    assert_eq!(record.kind, MetricKind::Counter);
    let data = record.to_data_record(1);
    let values = data
        .field("values")
        .map(|f| f.get_value().clone())
        .expect("values field");
    assert_eq!(values, wp_model_core::model::Value::from(0_i64));
    assert_eq!(
        data.field("type").map(|f| f.get_value().to_string()),
        Some("counter".to_string())
    );
}

#[test]
fn to_data_record_saturates_gauge_past_i64_max() {
    let record = MetricsRecord {
        stage: "window".into(),
        name: "memory_bytes".into(),
        value: MetricValue::Int(i64::MAX as u64 + 1),
        kind: MetricKind::Gauge,
        label: Some("w1".into()),
        instance: "1".into(),
        labels: Vec::new(),
    };
    assert_eq!(record.kind, MetricKind::Gauge);
    let data = record.to_data_record(1);
    let values = data
        .field("values")
        .map(|f| f.get_value().clone())
        .expect("values field");
    assert_eq!(values, wp_model_core::model::Value::from(i64::MAX));
    assert_eq!(
        data.field("type").map(|f| f.get_value().to_string()),
        Some("gauge".to_string())
    );
}

#[test]
fn snapshot_records_declare_counter_and_gauge_kinds() {
    let metrics = RuntimeMetrics::new(
        &["r1".to_string()],
        &["w1".to_string()],
        &[],
        BTreeMap::new(),
    );
    metrics.inc_rule_match("r1");
    let records = metrics.snapshot().to_records();
    let kind_of = |stage: &str, name: &str| {
        records
            .iter()
            .find(|record| record.stage == stage && record.name == name)
            .map(|record| record.kind)
    };

    assert_eq!(kind_of("receiver", "rows_total"), None);
    assert_eq!(
        kind_of("receiver", "connections_total"),
        Some(MetricKind::Counter)
    );
    assert_eq!(kind_of("rule", "matches_total"), Some(MetricKind::Counter));
    assert_eq!(kind_of("rule", "instances"), Some(MetricKind::Gauge));
    assert_eq!(kind_of("rule", "memory_bytes"), Some(MetricKind::Gauge));
    assert_eq!(kind_of("alert", "append_nanos"), Some(MetricKind::Counter));
    assert_eq!(kind_of("alert", "channel_depth"), Some(MetricKind::Gauge));
    assert_eq!(kind_of("window", "memory_bytes"), Some(MetricKind::Gauge));
    assert_eq!(kind_of("window", "append_total"), Some(MetricKind::Counter));
    assert_eq!(
        kind_of("receiver", "decode_seconds_p50"),
        Some(MetricKind::Gauge)
    );
}
