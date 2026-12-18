use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio_util::sync::CancellationToken;

use wf_engine::window::{Evictor, LookbackTruncation, Router};

use crate::metrics::RuntimeMetrics;

/// WARN 文案（含受影响规则名）——单独抽出便于单测覆盖。
fn lookback_truncation_warning(truncation: &LookbackTruncation) -> String {
    let rules = if truncation.rules.is_empty() {
        "<unknown>".to_string()
    } else {
        truncation.rules.join(", ")
    };
    format!(
        "window `{}` lookback history truncated under global max_total_bytes pressure: dropped {} batch(es) / {} row(s) / {} byte(s) still within `over`; affected rule(s): {}",
        truncation.window_name, truncation.batches, truncation.rows, truncation.bytes, rules
    )
}

/// Run the evictor periodically until cancelled.
#[tracing::instrument(name = "evictor", skip_all)]
pub(crate) async fn run_evictor(
    evictor: Evictor,
    router: Arc<Router>,
    interval: Duration,
    cancel: CancellationToken,
    metrics: Option<Arc<RuntimeMetrics>>,
) {
    // Use interval_at with an initial delay equal to the interval period.
    // tokio::time::interval() fires its first tick immediately, which can
    // race with freshly appended data and evict it before engine tasks read it.
    let start = tokio::time::Instant::now() + interval;
    let mut tick = tokio::time::interval_at(start, interval);
    loop {
        tokio::select! {
            _ = tick.tick() => {
                let now_nanos = now_epoch_nanos();
                let report = evictor.run_once(router.registry(), now_nanos);
                if let Some(metrics) = &metrics {
                    metrics.add_evict_report(&report);
                }
                for truncation in &report.lookback_truncations {
                    log::warn!("{}", lookback_truncation_warning(truncation));
                }
                if report.batches_phase1_evicted() > 0
                    || report.batches_memory_evicted > 0
                    || !report.lookback_truncations.is_empty()
                {
                    wf_debug!(res,
                        scanned = report.windows_scanned,
                        time_evicted = report.batches_time_evicted,
                        ingest_fallback_evicted = report.batches_ingest_fallback_evicted,
                        stateless_reclaimed = report.batches_stateless_reclaimed,
                        memory_evicted = report.batches_memory_evicted,
                        "evictor sweep"
                    );
                }
            }
            _ = cancel.cancelled() => break,
        }
    }
}

fn now_epoch_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookback_truncation_warning_includes_affected_rule_names() {
        let truncation = LookbackTruncation {
            window_name: "lookback_win".into(),
            rules: vec!["rule_inner".into(), "rule_has".into()],
            batches: 2,
            rows: 10,
            bytes: 4096,
        };
        let warning = lookback_truncation_warning(&truncation);
        assert!(warning.contains("lookback_win"));
        assert!(warning.contains("rule_inner, rule_has"));
        assert!(warning.contains("2 batch(es)"));
    }

    #[test]
    fn lookback_truncation_warning_falls_back_when_rules_empty() {
        let truncation = LookbackTruncation {
            window_name: "w".into(),
            rules: vec![],
            batches: 1,
            rows: 1,
            bytes: 1,
        };
        assert!(lookback_truncation_warning(&truncation).contains("<unknown>"));
    }
}
