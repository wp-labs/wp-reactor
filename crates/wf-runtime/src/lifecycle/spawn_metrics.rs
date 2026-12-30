//! 监控指标任务组构造（2026-09-03 自 spawn.rs 拆出）：`spawn_metrics_task` 按配置
//! 拉起 metrics 上报任务，`run_monitor_consumer` 消费监控帧并转发到 sink dispatcher，
//! `MetricsRecord::to_data_record` 转 DataRecord。生命周期编排见 `lifecycle/mod.rs`。

use super::*;
use crate::metrics::MonSend;

pub(crate) async fn spawn_metrics_task(
    config: &FusionConfig,
    router: &Arc<Router>,
    cancel: CancellationToken,
    metrics: Option<Arc<RuntimeMetrics>>,
    dispatcher: Option<Arc<SinkDispatcher>>,
) -> RuntimeResult<TaskGroup> {
    let mut group = TaskGroup::new("metrics");
    if !config.metrics.enabled {
        return Ok(group);
    }
    let Some(metrics) = metrics else {
        return Ok(group);
    };
    let router_clone = Arc::clone(router);
    let metrics_config = config.metrics.clone();

    // Create monitor channel if dispatcher is available
    let mon_send = spawn_monitor_channel(&dispatcher);

    group.push(tokio::spawn(async move {
        run_metrics_task(metrics, metrics_config, router_clone, cancel, mon_send)
            .await
            .source_err(RuntimeReason::system_error(), "run metrics task")?;
        Ok(())
    }));
    Ok(group)
}

/// dispatcher 配置了 monitor sink 时建立 64 槽监控通道并拉起消费者，供
/// metrics 任务转发监控帧；否则返回 `None`。
fn spawn_monitor_channel(dispatcher: &Option<Arc<SinkDispatcher>>) -> Option<MonSend> {
    let dispatcher = dispatcher.as_ref()?;
    if !dispatcher.has_monitor_sinks() {
        return None;
    }
    let (tx, rx) = mpsc::channel::<Vec<MetricsRecord>>(64);
    let dispatcher = Arc::clone(dispatcher);
    tokio::spawn(async move {
        run_monitor_consumer(rx, dispatcher).await;
    });
    Some(tx)
}

async fn run_monitor_consumer(mut rx: MonRecv, dispatcher: Arc<SinkDispatcher>) {
    while let Some(records) = rx.recv().await {
        dispatch_monitor_batch(&dispatcher, records).await;
    }
    // Monitor channel closed: this consumer exits, but the monitor sinks are
    // stopped by `Reactor::wait` after the final metrics export (the shutdown
    // flush emits land after the metrics task's last tick, so stopping the
    // sinks here would drop the tail-of-stream counters from metrics.ndjson).
}

pub(crate) async fn dispatch_monitor_batch(
    dispatcher: &SinkDispatcher,
    records: Vec<MetricsRecord>,
) {
    let ts_ms = chrono::Utc::now().timestamp_millis();
    for record in records {
        let data = record.to_data_record(ts_ms);
        dispatcher.dispatch_to_monitor(&data).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::{MetricKind, MetricValue};

    fn empty_dispatcher() -> Arc<SinkDispatcher> {
        // 无路由/默认/error/monitor sink 的裸 dispatcher：monitor 派发为 noop。
        Arc::new(SinkDispatcher::new(vec![], vec![], vec![], vec![]))
    }

    #[test]
    fn monitor_channel_absent_without_monitor_sinks() {
        // None dispatcher 与未配置 monitor sink 的 dispatcher 都不建监控通道。
        assert!(spawn_monitor_channel(&None).is_none());
        assert!(spawn_monitor_channel(&Some(empty_dispatcher())).is_none());
    }

    #[tokio::test]
    async fn monitor_consumer_drains_batches_until_channel_closes() {
        let dispatcher = empty_dispatcher();
        let (tx, rx) = mpsc::channel::<Vec<MetricsRecord>>(4);
        let d = Arc::clone(&dispatcher);
        let consumer = tokio::spawn(async move {
            run_monitor_consumer(rx, d).await;
        });
        tx.send(vec![MetricsRecord {
            stage: "receiver".to_string(),
            ..MetricsRecord::default()
        }])
        .await
        .expect("send batch");
        tx.send(vec![MetricsRecord::default()])
            .await
            .expect("send batch");
        drop(tx);
        // 通道关闭后消费者逐条转发完毕并退出（空 monitor sink 为 noop，不 panic）。
        consumer.await.expect("consumer joins cleanly");
    }

    #[test]
    fn empty_record_still_emits_standard_metric_fields() {
        let record = MetricsRecord::default();
        let data = record.to_data_record(1797991205000);
        assert_eq!(
            data.field("__name__").map(|f| f.get_value().to_string()),
            Some("wf__".to_string())
        );
        assert_eq!(
            data.field("values").map(|f| f.get_value().to_string()),
            Some("0".to_string())
        );
        assert_eq!(
            data.field("ts").map(|f| f.get_value().to_string()),
            Some("1797991205000".to_string())
        );
        assert_eq!(
            data.field("instance").map(|f| f.get_value().to_string()),
            Some(std::process::id().to_string())
        );
        assert_eq!(
            data.field("type").map(|f| f.get_value().to_string()),
            Some("gauge".to_string())
        );
        assert!(data.field("stage").is_none());
        assert!(data.field("time").is_none());
    }

    #[test]
    fn data_record_uses_standard_fields_and_process_id() {
        let record = MetricsRecord {
            stage: "receiver".to_string(),
            name: "rows_total".to_string(),
            value: MetricValue::Int(300),
            kind: MetricKind::Counter,
            label: Some("source-a".to_string()),
            instance: "23456".to_string(),
            labels: vec![
                ("source_type".to_string(), "kafka".to_string()),
                ("machine".to_string(), "node-a".to_string()),
            ],
        };
        let data = record.to_data_record(1797991205000);
        assert_eq!(
            data.field("__name__").map(|f| f.get_value().to_string()),
            Some("wf_receiver_rows_total".to_string())
        );
        assert_eq!(
            data.field("values").map(|f| f.get_value().to_string()),
            Some("300".to_string())
        );
        assert_eq!(
            data.field("ts").map(|f| f.get_value().to_string()),
            Some("1797991205000".to_string())
        );
        assert_eq!(
            data.field("instance").map(|f| f.get_value().to_string()),
            Some("23456".to_string())
        );
        assert_eq!(
            data.field("source_name").map(|f| f.get_value().to_string()),
            Some("source-a".to_string())
        );
        assert_eq!(
            data.field("source_type").map(|f| f.get_value().to_string()),
            Some("kafka".to_string())
        );
        assert_eq!(
            data.field("type").map(|f| f.get_value().to_string()),
            Some("counter".to_string())
        );
        assert!(data.field("stage").is_none());
        assert!(data.field("name").is_none());
        assert!(data.field("label").is_none());
        assert!(data.field("time").is_none());
    }
}
