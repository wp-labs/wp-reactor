use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::Window;
use super::types::TimedBatch;

/// Breakdown of batches reclaimed by one Phase-1 eviction sweep, by reason.
///
/// Kept distinct so [`crate::window::EvictReport`] and metrics never report
/// ingestion-time fallback expiry or `over=0` ack-floor reclamation as pure
/// event-time expiry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct EvictExpiredCounts {
    /// Batches whose valid event-time max was below the watermark cutoff.
    pub(crate) event_time: usize,
    /// Timeless batches (`event_time_range` is `None`, e.g. all-null time
    /// column) reclaimed by the wall-clock `ingested_at + over` fallback.
    pub(crate) ingest_fallback: usize,
    /// Already-acked batches of a stateless (`over == 0`) consumed window.
    pub(crate) stateless: usize,
}

impl EvictExpiredCounts {
    pub(crate) fn total(&self) -> usize {
        self.event_time + self.ingest_fallback + self.stateless
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvictReason {
    EventTime,
    IngestFallback,
    Stateless,
}

impl Window {
    /// Remove front batches whose max event time is older than `now_nanos - over`.
    ///
    /// This is purely event-time based: it does **not** gate on the consumption
    /// floor (`WindowProgress::min_acked`). A slow rule that has not yet read an
    /// expired batch will see it evicted and observe a pull `gap_detected` on its
    /// next `read_since` / `read_since_with_shard`; it then resumes from the
    /// window's new `oldest_seq`, skipping the gap. This trades a slow rule's
    /// completeness for system-wide window boundedness — one slow rule must not
    /// pin every window's eviction and drag the whole engine down.
    ///
    /// D4（2026-08-25 扩展）：**保留 pin 同样约束时间驱逐**（`retention_floor_ns`）
    /// ——deferred join 的挂起实例需要 `[lo, hi]` 内的右窗行，`over` 只是内存保留
    /// 参数，绝不能因调小 over 删掉评估还要用的行（100M q4 over=1h 精确 /
    /// over=30m 欠发 6-9k 的根因，2026-08-25）。`pinned && retained_by_pin(
    /// retention_ns)` 的批（可能含挂起实例需要的行，或无有效事件时间的
    /// fail-safe 批）保留；只删整体在 pin 之前的批。与 `evict_oldest_acked`
    /// 的 D4 检查逐分支一致。
    ///
    /// For unpinned windows with `time_col_index.is_some()` and `over > 0`, a
    /// front batch lacking any valid event timestamp (`event_time_range` is
    /// `None`, e.g. all-null time column) falls back to ingestion-time expiry
    /// (`ingested_at + over`) so it neither stalls reclamation forever nor
    /// head-of-line blocks valid batches behind it.
    ///
    /// No-op for windows without a time column or with `over == Duration::ZERO`
    /// when there are no registered pull consumers (`acked_floor == u64::MAX`).
    ///
    /// This unfettered variant is used when the window has no pull consumers
    /// (push mode — the data was already broadcast before landing in the log);
    /// pull windows use [`Self::evict_expired_acked`] so a lagging rule task
    /// never loses unread batches.
    pub fn evict_expired(&self, now_nanos: i64) {
        self.evict_expired_impl(now_nanos, u64::MAX, Instant::now());
    }

    /// Time eviction gated on the consumption floor: only front batches whose
    /// `seq` is below `acked_floor` (every registered pull consumer has already
    /// read them) are dropped, even when their event time is expired. A
    /// lagging rule task therefore never observes a cursor gap from the
    /// time-eviction sweep; its unread expired batches stay until it catches
    /// up (the memory-pressure phase then reclaims them once acked). With no
    /// pull consumers the floor is `u64::MAX` and behaviour matches
    /// [`Self::evict_expired`] exactly.
    ///
    /// Additionally, for consumed stateless streaming windows (`over == 0`,
    /// `acked_floor < u64::MAX`, and no lookback/D4 retention pin), every
    /// front batch already acked by all live consumers (`seq < acked_floor`)
    /// is reclaimed silently in Phase 1 instead of accumulating until
    /// `max_window_bytes` triggers memory-eviction WARN spam.
    pub fn evict_expired_acked(&self, now_nanos: i64, acked_floor: u64) {
        self.evict_expired_impl(now_nanos, acked_floor, Instant::now());
    }

    /// Internal variant accepting an explicit `now_instant` so [`crate::window::Evictor`]
    /// captures one clock reading per sweep and tests can advance ingestion time
    /// deterministically without sleeping. Returns the per-reason eviction
    /// breakdown for reporting.
    pub(crate) fn evict_expired_acked_at(
        &self,
        now_nanos: i64,
        acked_floor: u64,
        now_instant: Instant,
    ) -> EvictExpiredCounts {
        self.evict_expired_impl(now_nanos, acked_floor, now_instant)
    }

    fn evict_expired_impl(
        &self,
        now_nanos: i64,
        acked_floor: u64,
        now_instant: Instant,
    ) -> EvictExpiredCounts {
        // 无状态流式窗（`over == 0`）：只要存在已注册的活消费者（`acked_floor != u64::MAX`）
        // 且无回看/D4 保留 pin，已全量 ack 的前置批次不再有任意读者会回看，Phase 1 直接静音
        // 回收，避免堆满 `max_window_bytes` 后触发内存驱逐 WARN 刷屏。
        // 无消费者输出窗（`acked_floor == u64::MAX`）与 pinned/lookback 窗保持不驱逐。
        if self.over == Duration::ZERO {
            if acked_floor == u64::MAX {
                return EvictExpiredCounts::default();
            }
            // D4：保留 pin（deferred join 评估前沿 / issue #35 lookback 保护）
            // 挡住定期驱逐——`i64::MAX` = 无 pin。
            if self.retention_floor_ns() != i64::MAX {
                return EvictExpiredCounts::default();
            }
            return self
                .evict_front_while(|tb| (tb.seq < acked_floor).then_some(EvictReason::Stateless));
        }

        // `over > 0` 但无时间列（仅 Rust API 直接构造场景；`.wfs` 已强制要求 `time` 列）：
        // 保持原有 no-op 契约。
        if self.time_col_index.is_none() {
            return EvictExpiredCounts::default();
        }

        // D4：保留 pin（deferred join 评估前沿 / issue #35 lookback 保护）同样挡住
        // 定期驱逐——`i64::MAX` = 无 pin。
        let retention_ns = self.retention_floor_ns();
        let pinned = retention_ns != i64::MAX;

        let over_nanos = self.over.as_nanos() as i64;
        // Saturating: an uninitialized event-time watermark (i64::MIN, e.g.
        // windows appended without `append_with_watermark`) must not panic and
        // must not evict valid-timestamp batches (no valid batch time < i64::MIN).
        let cutoff = now_nanos.saturating_sub(over_nanos);

        self.evict_front_while(|tb| {
            if tb.seq >= acked_floor || (pinned && tb.retained_by_pin(retention_ns)) {
                return None;
            }
            match tb.event_time_range {
                // 声明了时间列但该批所有行时间值为空（`None`）：事件时间水位线
                // 无法用于判定，未 pin 且已 ack 时按摄入时间兜底过期。
                None => (now_instant.saturating_duration_since(tb.ingested_at) >= self.over)
                    .then_some(EvictReason::IngestFallback),
                Some((_, max)) => (max < cutoff).then_some(EvictReason::EventTime),
            }
        })
    }

    fn evict_front_while<F>(&self, mut predicate: F) -> EvictExpiredCounts
    where
        F: FnMut(&TimedBatch) -> Option<EvictReason>,
    {
        let mut counts = EvictExpiredCounts::default();
        let mut evicted = false;
        {
            let mut log = self.log.write().expect("window log lock poisoned");
            loop {
                let reason = {
                    let Some((_, tb)) = log.first_key_value() else {
                        break;
                    };
                    predicate(tb)
                };
                let Some(reason) = reason else {
                    break;
                };
                let (_, tb) = log
                    .pop_first()
                    .expect("front vanished between check and remove");
                let byte_size = tb.byte_size;
                let row_count = tb.row_count;
                let alloc_size = tb.alloc_size;
                self.remove_batch_from_index(&tb);
                // Dropping the owned `TimedBatch` destroys the Arrow batch and
                // parsed events eagerly — no deferred (epoch-GC) reclamation.
                drop(tb);
                self.current_bytes.fetch_sub(byte_size, Ordering::Relaxed);
                self.current_alloc_bytes
                    .fetch_sub(alloc_size, Ordering::Relaxed);
                self.total_rows.fetch_sub(row_count, Ordering::Relaxed);
                self.batch_count.fetch_sub(1, Ordering::Relaxed);
                match reason {
                    EvictReason::EventTime => counts.event_time += 1,
                    EvictReason::IngestFallback => counts.ingest_fallback += 1,
                    EvictReason::Stateless => counts.stateless += 1,
                }
                evicted = true;
            }
        }
        // Content changed (batches removed): bump the generation so has() /
        // snapshot caches keyed to it invalidate. (append_inner bumps it for
        // append + its own eviction; the evictor sweeps must do the same or a
        // cached distinct-value set goes stale after time eviction.)
        if evicted {
            self.generation.fetch_add(1, Ordering::Relaxed);
        }
        counts
    }

    /// Pop the oldest (front) batch, returning its byte size.
    ///
    /// Returns `None` if the window is empty.
    pub fn evict_oldest(&self) -> Option<usize> {
        let mut log = self.log.write().expect("window log lock poisoned");
        let (_, tb) = log.pop_first()?;
        let byte_size = tb.byte_size;
        let row_count = tb.row_count;
        let alloc_size = tb.alloc_size;
        self.remove_batch_from_index(&tb);
        drop(tb);
        self.current_bytes.fetch_sub(byte_size, Ordering::Relaxed);
        self.current_alloc_bytes
            .fetch_sub(alloc_size, Ordering::Relaxed);
        self.total_rows.fetch_sub(row_count, Ordering::Relaxed);
        self.batch_count.fetch_sub(1, Ordering::Relaxed);
        // Content changed: invalidate has()/snapshot caches (see evict_expired).
        self.generation.fetch_add(1, Ordering::Relaxed);
        Some(byte_size)
    }

    /// Whether the oldest batch is currently held by a D4 retention pin (its
    /// event-time range may contain rows a join-target reader still needs).
    ///
    /// The global evictor consults this **before** selecting a window for
    /// memory reclaim: a pinned front batch would make `evict_oldest_acked`
    /// return `None`, and silently breaking out of the sweep there (instead of
    /// signalling memory pressure) would let the engine keep appending past the
    /// global cap — the OOM risk D4's "exceed the budget rather than lose data"
    /// contract is supposed to prevent (2026-08-24 review fix).
    pub fn front_pinned_by_retention(&self) -> bool {
        let retention_ns = self.retention_floor_ns();
        if retention_ns == i64::MAX {
            return false;
        }
        let log = self.log.read().expect("window log lock poisoned");
        match log.first_key_value() {
            Some((_, tb)) => tb.retained_by_pin(retention_ns),
            None => false,
        }
    }

    /// Sequence number of the oldest (front) batch, or `None` if the window
    /// is empty. The evictor's memory-pressure phase uses this to decide
    /// whether the front batch is safe to drop (its `seq` is below the
    /// consumption floor, so every live consumer has already read it).
    pub fn oldest_seq(&self) -> Option<u64> {
        let log = self.log.read().expect("window log lock poisoned");
        log.first_key_value().map(|(_, tb)| tb.seq)
    }

    /// Pop the oldest (front) batch **only if** its `seq` is below the
    /// consumption floor `acked_floor` — i.e. every live consumer has
    /// already acked past it. Returns the reclaimed byte size, or `None`
    /// when the window is empty or its oldest batch is still unacked.
    ///
    /// This is the floor-respecting counterpart of [`Window::evict_oldest`].
    /// The old lossy memory backstop dropped the front unconditionally, which
    /// silently discarded pull-mode batches a slow rule had not yet read —
    /// the q3 pull regression. With this variant the evictor can never lose
    /// unread pull data; when nothing is safe to drop it reports
    /// `memory_pressure` and the actor applies backpressure instead.
    ///
    /// D4: the same guarantee is extended to **join-target** readers, which own
    /// no consumer slot — a batch at or after the window's retention frontier
    /// ([`Window::retention_floor_ns`]) is kept too, so the global memory cap
    /// cannot silently truncate a deferred join's input.
    pub fn evict_oldest_acked(&self, acked_floor: u64) -> Option<usize> {
        let retention_ns = self.retention_floor_ns();
        let pinned = retention_ns != i64::MAX;
        let mut log = self.log.write().expect("window log lock poisoned");
        let removable = {
            let (_, tb) = log.first_key_value()?;
            tb.seq < acked_floor && !(pinned && tb.retained_by_pin(retention_ns))
        };
        if !removable {
            return None;
        }
        let (_, tb) = log
            .pop_first()
            .expect("front vanished between check and remove");
        let byte_size = tb.byte_size;
        let row_count = tb.row_count;
        let alloc_size = tb.alloc_size;
        self.remove_batch_from_index(&tb);
        drop(tb);
        self.current_bytes.fetch_sub(byte_size, Ordering::Relaxed);
        self.current_alloc_bytes
            .fetch_sub(alloc_size, Ordering::Relaxed);
        self.total_rows.fetch_sub(row_count, Ordering::Relaxed);
        self.batch_count.fetch_sub(1, Ordering::Relaxed);
        // Content changed: invalidate has()/snapshot caches (see evict_expired).
        self.generation.fetch_add(1, Ordering::Relaxed);
        Some(byte_size)
    }

    /// Whether the front batch can be forcibly dropped under global memory
    /// pressure: it is acked, held back **only** by the lookback floor
    /// (`watermark - over`), and not required by an explicit D4 retention pin.
    pub fn can_force_truncate_lookback(&self, acked_floor: u64) -> bool {
        if !self.lookback_protected() {
            return false;
        }
        self.lookback_front_truncatable(acked_floor).is_some()
    }

    fn lookback_front_truncatable(&self, acked_floor: u64) -> Option<(usize, usize)> {
        let lookback_ns = self.lookback_floor_ns();
        if lookback_ns == i64::MAX {
            return None;
        }
        let explicit_ns = self.explicit_retention_floor_ns();
        let explicit_pinned = explicit_ns != i64::MAX;
        let log = self.log.read().expect("window log lock poisoned");
        let (_, tb) = log.first_key_value()?;
        if tb.seq >= acked_floor {
            return None;
        }
        if explicit_pinned && tb.retained_by_pin(explicit_ns) {
            return None;
        }
        // Truncation means dropping a batch the lookback horizon still covers.
        // A timeless batch (`None`) is not below the horizon, matching the
        // pre-Option `i64::MAX < lookback_ns == false` behavior.
        if tb.max_event_time().is_some_and(|m| m < lookback_ns) {
            return None;
        }
        Some((tb.byte_size, tb.row_count))
    }

    /// Force-drop the front batch when it is acked and protected only by the
    /// sliding lookback floor (extreme global memory pressure / `force_release`).
    /// Returns `(bytes, rows)` reclaimed.
    ///
    /// Explicit D4 pins (deferred/snapshot/asof joins) and unacked pull batches
    /// are still respected; only the `over`-horizon lookback guarantee is relaxed,
    /// and the caller must surface the truncation (metric + WARN).
    pub fn evict_oldest_lookback_truncated(&self, acked_floor: u64) -> Option<(usize, usize)> {
        // Lock order: read progress/atomics BEFORE taking the log lock (never
        // hold the log lock while acquiring the progress lock).
        let lookback_ns = self.lookback_floor_ns();
        if lookback_ns == i64::MAX {
            return None;
        }
        let explicit_ns = self.explicit_retention_floor_ns();
        let explicit_pinned = explicit_ns != i64::MAX;
        let mut log = self.log.write().expect("window log lock poisoned");
        let (byte_size, row_count) = {
            let (_, tb) = log.first_key_value()?;
            if tb.seq >= acked_floor {
                return None;
            }
            if explicit_pinned && tb.retained_by_pin(explicit_ns) {
                return None;
            }
            if tb.max_event_time().is_some_and(|m| m < lookback_ns) {
                return None;
            }
            (tb.byte_size, tb.row_count)
        };
        let (_, tb) = log
            .pop_first()
            .expect("front vanished between check and remove");
        let alloc_size = tb.alloc_size;
        self.remove_batch_from_index(&tb);
        drop(tb);
        self.current_bytes.fetch_sub(byte_size, Ordering::Relaxed);
        self.current_alloc_bytes
            .fetch_sub(alloc_size, Ordering::Relaxed);
        self.total_rows.fetch_sub(row_count, Ordering::Relaxed);
        self.batch_count.fetch_sub(1, Ordering::Relaxed);
        self.generation.fetch_add(1, Ordering::Relaxed);
        Some((byte_size, row_count))
    }
}
