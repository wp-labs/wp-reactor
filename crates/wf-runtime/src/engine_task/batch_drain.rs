//! 批量模式关机排空屏障（issue #140 B11）。
//!
//! ## 问题
//!
//! batch 模式在输入源回放完成后**同时** cancel 所有 rule task，每个任务只做一次
//! 收口 pull。`上游规则 --yield--> 中间窗 --bind--> 下游规则` 的链路上，下游
//! 可能在上游 `flush_pipes`（把中间行写进目标窗口）之前就 pull 完并退出——
//! 表现为「中间窗 → 下游规则」在 batch 下**静默 0 行**，而 daemon 连续轮询时正常。
//!
//! 实测（`wf-examples/core/intermediate_window`）：
//!
//! ```text
//! .675589 <forward_metrics> read_since(src_events) cursor=0 → 1 batch   ← 上游开始拉
//! .675593 <cpu_high>        rule task shutdown complete                 ← 下游已退出
//! .675743 <forward_metrics> rule output emitted target=mid_events       ← 上游才 relay
//! ```
//!
//! ## 方案
//!
//! 关机时按**链路深度**跑若干轮，每轮结束所有参与者会合一次：
//!
//! ```text
//! round 1: 上游 pull + relay（写中间窗）
//! round 2: 下游 pull（读到上一轮的 relay）+ 自身 relay
//! ...
//! round N: 最后一跳消费完 → 各自 flush 收口
//! ```
//!
//! 轮数与拓扑顺序无关（不需要算 DAG 的拓扑序，只需要最长链长度），因此实现简单、
//! 结果确定（不依赖墙钟/睡眠）；daemon 模式不创建本屏障，行为完全不变。
//!
//! ## 参与者注册
//!
//! 任务在 spawn 前调用 [`BatchDrain::add`]，全部 spawn 完调用 [`BatchDrain::seal`]
//! 封口；提前退出的任务调用 [`BatchDrain::leave`] 把自己的名额撤销，避免其他
//! 参与者永远等不到会合。

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

/// 单次会合的兜底超时：参与者异常（panic/残留）时不让关机永久挂住。
const MEET_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Default)]
struct BarrierState {
    /// 已注册的参与者数（`seal` 后不再变化）。
    expected: usize,
    /// 本轮已到达人数。
    arrived: usize,
    /// 已完成轮次。
    generation: usize,
}

/// 批量模式关机排空屏障（见模块文档）。
pub(crate) struct BatchDrain {
    /// 关机时要跑的轮数 = 最长中间窗链路长度（无中间窗时为 1）。
    rounds: usize,
    state: Mutex<BarrierState>,
    notify: Notify,
    sealed: AtomicBool,
    left: AtomicUsize,
    /// 会合超时后置位：后续轮次直接通过，避免每轮都等满超时（关机降级，
    /// 不再拼正确性——此时已有任务异常）。
    poisoned: AtomicBool,
}

impl BatchDrain {
    /// 新建屏障；`rounds` 至少为 1。
    pub(crate) fn new(rounds: usize) -> Arc<Self> {
        Arc::new(Self {
            rounds: rounds.max(1),
            state: Mutex::new(BarrierState::default()),
            notify: Notify::new(),
            sealed: AtomicBool::new(false),
            left: AtomicUsize::new(0),
            poisoned: AtomicBool::new(false),
        })
    }

    /// 关机轮数。
    pub(crate) fn rounds(&self) -> usize {
        self.rounds
    }

    /// 注册一个参与者（必须在 [`seal`](Self::seal) 之前调用）。
    pub(crate) fn add(&self) {
        self.state.lock().unwrap().expected += 1;
    }

    /// 封口：之后登记的参与者不再计入（所有任务已 spawn）。
    pub(crate) fn seal(&self) {
        self.sealed.store(true, Ordering::Release);
        // 封口后若已有人等在会合点（理论上不会），补一次唤醒。
        self.notify.notify_waiters();
    }

    /// 当前注册的参与者数（诊断用；单测断言）。
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn participants(&self) -> usize {
        self.state.lock().unwrap().expected
    }

    /// 测试专用：模拟一次会合超时后的降级状态。
    #[cfg(test)]
    pub(crate) fn poison(&self) {
        self.poisoned.store(true, Ordering::Release);
    }

    /// 提前退出：撤销自己的名额，避免其他参与者永久等待。
    pub(crate) fn leave(&self) {
        let mut st = self.state.lock().unwrap();
        if st.expected > 0 {
            st.expected -= 1;
        }
        self.left.fetch_add(1, Ordering::Relaxed);
        // 名额减少后可能已经凑齐本轮。
        if st.arrived >= st.expected {
            st.arrived = 0;
            st.generation += 1;
            drop(st);
            self.notify.notify_waiters();
        }
    }

    /// 一次会合：等本轮所有存活参与者到齐。
    pub(crate) async fn meet(&self) {
        if self.poisoned.load(Ordering::Acquire) {
            return;
        }
        {
            let st = self.state.lock().unwrap();
            // 只剩自己（或没人注册）——直接通过。
            if st.expected <= 1 {
                return;
            }
        }
        if tokio::time::timeout(MEET_TIMEOUT, self.meet_inner())
            .await
            .is_err()
        {
            // 降级：标记失效，后续轮次不再等待（否则 rounds × 10s）。
            self.poisoned.store(true, Ordering::Release);
            log::warn!(
                "batch drain barrier timed out after {:?} — continuing shutdown without waiting",
                MEET_TIMEOUT
            );
        }
    }

    async fn meet_inner(&self) {
        let my_generation = {
            let mut st = self.state.lock().unwrap();
            let g = st.generation;
            st.arrived += 1;
            if st.arrived >= st.expected {
                st.arrived = 0;
                st.generation += 1;
                drop(st);
                self.notify.notify_waiters();
                return;
            }
            g
        };
        loop {
            // 先注册唤醒再检查状态，避免「检查通过但通知已发生」的丢失唤醒。
            let mut notified = std::pin::pin!(self.notify.notified());
            notified.as_mut().enable();
            if self.state.lock().unwrap().generation > my_generation {
                return;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn meets_when_all_participants_arrive() {
        let drain = BatchDrain::new(2);
        drain.add();
        drain.add();
        drain.seal();
        assert_eq!(drain.participants(), 2);

        let d2 = Arc::clone(&drain);
        let h = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            d2.meet().await;
        });
        // 第一个到达者等待第二个 → 会合后两边都返回。
        drain.meet().await;
        h.await.unwrap();
    }

    #[tokio::test]
    async fn single_participant_does_not_block() {
        let drain = BatchDrain::new(1);
        drain.add();
        drain.seal();
        tokio::time::timeout(Duration::from_millis(200), drain.meet())
            .await
            .expect("单人参与者必须立即通过");
    }

    #[tokio::test]
    async fn leave_releases_waiting_participants() {
        // 3 个注册，其中一个中途退出（leave）——剩下两个必须能会合，不挂死。
        let drain = BatchDrain::new(2);
        drain.add();
        drain.add();
        drain.add();
        drain.seal();

        let d2 = Arc::clone(&drain);
        let waiter = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            d2.meet().await;
        });
        let d3 = Arc::clone(&drain);
        let leaver = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            d3.leave();
        });
        tokio::time::timeout(Duration::from_millis(500), async {
            drain.meet().await;
            waiter.await.unwrap();
            leaver.await.unwrap();
        })
        .await
        .expect("leave 后剩余参与者必须完成会合");
    }

    #[tokio::test]
    async fn poisoned_barrier_passes_immediately() {
        // 一次会合超时后（已有任务异常），后续轮次不得再等满超时——否则关机
        // 时长会被放大成 rounds × MEET_TIMEOUT。
        let drain = BatchDrain::new(3);
        drain.add();
        drain.add();
        drain.seal();
        drain.poison();
        tokio::time::timeout(Duration::from_millis(100), async {
            for _ in 0..3 {
                drain.meet().await;
            }
        })
        .await
        .expect("降级后每次 meet 必须立即返回");
    }

    #[tokio::test]
    async fn rounds_are_reported_and_at_least_one() {
        assert_eq!(BatchDrain::new(0).rounds(), 1);
        assert_eq!(BatchDrain::new(3).rounds(), 3);
    }
}
