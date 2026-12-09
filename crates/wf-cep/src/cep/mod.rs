// 文件组织（hub）：`CepStateMachine` 结构面/构造/共享簿记留在本文件，事件
// 推进编排在 `advance.rs`，单窗实例推进在 `window.rs`，到期收口在 `expiry.rs`；
// 叶子实现在 close/conv/eval/key/limits/seq/state/step/types。
mod advance;
mod close;
mod conv;
pub mod eval; // 2026-09-04 P4-B1：engine 剩码经 shim 跨 crate 消费

mod expiry;
mod join_then_key;
pub mod key; // 同上

mod limits;
mod seq;
mod state;
mod step;
mod types;
mod window;

// Re-export public types
pub use limits::SharedLimits;
pub use types::{
    AsofLookup, BindData, CloseOutput, CloseReason, EpisodeResolution, Event, FieldSource, JoinKey,
    MACHINE_ID, MatchedContext, SeverityReading, StepData, StepOutcome, StepProgress, StepResult,
    Value, WindowLookup,
};
pub use types::{EngineHashMap, EngineHashSet};

// Re-export pub(crate) items
pub use eval::eval_expr;
pub use eval::values_equal;
// 数值比较/相等基元：跨 crate 唯一实现（step / columnar_eval / contract 复用）。
pub use eval::cmp::{compare_values, numeric_cmp, numeric_cmp_binop, numeric_eq, numeric_ne};
pub use key::{ScopeKey, field_ref_name};
#[allow(unused_imports)] // key.rs 内部用全限定路径；重导出由 executor::eval 等模块消费
pub use key::{
    eval_field_value, eval_field_value_src, extract_key_simple, extract_scope_key_from_row,
    extract_scope_key_mixed, push_i64_exact_decimal, scope_key_from_values, scope_key_shard_index,
    value_to_string,
};

pub use conv::apply_conv;
pub use join_then_key::precompute_join_then_keys;

pub use eval::eval_expr_ext;

// Test-only re-exports: the `tests` sibling module sits outside `match_engine`,
// so private submodules (close/key/state/types) are not directly reachable.
// Benchmarks measure the production hot path without widening production APIs.
// engine 剩测/bench（close_bench 等）跨 crate 消费——常驻 pub（doc hidden 语义）。
pub use key::ValueKey;
pub use state::StepState;
pub use types::RollingStats;

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use smol_str::SmolStr;
use wf_lang::ast::{CloseMode, ResolveClock};
use wf_lang::plan::{ConvPlan, JoinKeyPlan, LimitsPlan, MatchPlan, RateSpec, WindowSpec};

pub use close::accumulate_close_steps;
use key::InstanceKey;
use seq::SeqRuntime;
use state::Instance;

// ---------------------------------------------------------------------------
// CepStateMachine — public API
// ---------------------------------------------------------------------------

/// Runtime CEP state machine that drives `match<key:dur>` execution.
///
/// Consumes a [`MatchPlan`] (produced by the M13 compiler) and processes
/// events one-at-a-time via [`advance`](Self::advance). Maintains per-key
/// state machine instances that advance through sequential steps with
/// OR-branch semantics and aggregation pipelines.
#[derive(::jumo_derive::Jumo)]
#[jumo(kind = "struct", domain = "Engine", module = "Engine.MatchEngine")]
pub struct CepStateMachine {
    rule_name: String,
    plan: MatchPlan,
    instances: EngineHashMap<InstanceKey, Instance>,
    time_field: Option<String>,
    watermark_nanos: i64,
    limits: Option<LimitsPlan>,
    /// Set to true when `FailRule` limit is exceeded — all future events are
    /// rejected until the machine is reset.
    failed: bool,
    emit_count: u64,
    emit_window_start: i64,
    /// Shared rate-limit / budget atomics across the rule's shards (P2b).
    ///
    /// `Some` only when the machine is a shard of a sharded rule with limits;
    /// the per-machine `emit_count`/`estimated_memory_bytes` fields are then
    /// unused in favor of the shared atomics.
    shared: Option<std::sync::Arc<SharedLimits>>,
    /// When true, close output bypasses inline conv/throttle and is emitted raw
    /// to the conv aggregation window (P2c). Only set on shards of a conv rule.
    raw_conv_mode: bool,
    /// Expiry candidates ordered by `(expire_time, instance_key)`.
    ///
    /// Stale candidates are filtered out when popped by checking the current
    /// instance state in `self.instances`.
    expiry_heap: BinaryHeap<Reverse<(i64, InstanceKey)>>,
    /// Keys with a pending expiry candidate. Prevents per-event/reset
    /// `push_expiry_candidate` from stacking duplicate heap entries (the
    /// dominant leak on high-fire rules like pass-through count).
    pending_expiry: EngineHashSet<InstanceKey>,
    /// 告警生命周期状态（`(rule, scope_key)` 粒度），仅在 `plan.resolve.is_some()`
    /// 时非空。状态**只在窗口关闭时**读写，不进入 per-event 热路径；key 复用
    /// typed [`ScopeKey`]（不存 `Vec<Value>`，参见 `Instance` 上的内存教训）。
    episodes: EngineHashMap<ScopeKey, Episode>,
    /// 因 `max_instances` 上限被拒收的新 episode 数（不伪造 resolved）。
    episodes_dropped: u64,
    /// Cached estimated memory across active instances.
    ///
    /// This keeps `limits.max_memory` checks O(1) for the common path instead
    /// of re-summing every instance for every incoming event.
    estimated_memory_bytes: usize,
    /// Whether per-event instance state can grow (distinct set / field history /
    /// seq negation). `false` = instance memory only changes on insert/remove
    /// (both accounted exactly), so the per-event `max_memory` enforcement check
    /// can be skipped for non-new events (2026-08-31: qradar/真实规则全部带
    /// limits，逐事件检查是纯浪费——摊还到新实例准入 + 可增长规则)。
    memory_grows_per_event: bool,
    /// Chain semantics (`within` / `not` / `consec`) precomputed from the plan.
    seq_meta: Option<SeqRuntime>,
    /// 引擎处理墙钟（issue #82，`@first_match_time`）：由驱动方（rule_task 每批/
    /// 每次扫收口前）通过 [`Self::set_processing_wall`] 注入，首次命中实例时记入
    /// `Instance::first_hit_wall_nanos`。None = 未注入（单测/测试驱动）→
    /// `@first_match_time` 无值，与 `@emit_time` 未提供时行为一致。
    processing_wall_nanos: Option<i64>,
    /// 本机被 `max_instances` 拒收的新 key 数（无共享时使用；有共享时计在
    /// [`SharedLimits`] 上）。
    rejected: u64,
}

/// 规则实例状态是否**每事件增长**（`estimated_memory_bytes` 只在 insert/remove
/// 精确记账，增长类状态靠周期 recalibrate 修正后由逐事件检查执行驱逐）：
/// - 多步 AND/Any：`completed_steps` 随步骤完成累积；
/// - close 步骤（baselines 等累积状态）；
/// - `accu`（跨发射累积）；
/// - 字段历史（`needs_field_history` → collected_values / alias_state 写入）；
/// - 序列否定（`seq` 否定窗口累积命中）；
/// - Distinct 度量（`distinct_set` 无上限累积）。
///
/// 纯单步 count/sum/min/max/avg 单 bind 规则（无上述任何来源）：实例内存只在
/// insert/remove 变化 → 逐事件 `max_memory` 检查纯冗余（2026-08-31 摊还；
/// qradar c/g/s 家族与真实单步计数规则命中此路径）。
fn plan_memory_grows_per_event(plan: &MatchPlan) -> bool {
    if plan.needs_field_history
        || plan.seq.is_some()
        || plan.accu
        || plan.event_steps.len() > 1
        || !plan.close_steps.is_empty()
    {
        return true;
    }
    plan.event_steps.iter().any(|step| {
        step.branches.iter().any(|b| {
            b.agg
                .transforms
                .iter()
                .any(|t| matches!(t, wf_lang::ast::Transform::Distinct))
        })
    })
}

/// 一条告警的生命周期状态（`(rule, scope_key)` 粒度）。
///
/// 只记录恢复判定必需的状态；`episode_id`（内容哈希）与 `last_score` 由发射侧
/// （wf-engine）按 `(rule, scope_key, starts_at)` 生成/回填，避免 wf-cep
/// 反向依赖告警输出格式。见 `docs/design/alert-lifecycle-design.md` §7.1。
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Episode {
    /// 首命中窗口起点（桶对齐）。
    starts_at: i64,
    /// 最后一次命中窗口末端（事件时间；resolved 的 `ends_at`）。
    last_firing_at: i64,
    /// 首次判定“条件不成立”时置为 `last_firing_at`；再次命中时清空。
    /// （`clock event` 用，事件时间。）
    false_since: Option<i64>,
    /// `clock wall` 用：首次判定“条件不成立”时的**处理墙钟**。
    /// 墙钟扫描据此在没有后续事件时也能到点恢复。
    false_since_wall: Option<i64>,
    /// 本 episode 是否已发过 firing 记录（`emit once` 的去重账）。
    /// 只在实际发射后置位（被限速/上限抑制的命中不占用这个额度）。
    firing_emitted: bool,
    /// 本 episode **达到过的最高档**（值分档，M12）：旧档与它比较决定是否升级。
    /// 升级不改变 episode 身份，也不降档（安全优先）。
    severity: Option<SeverityReading>,
    /// 命中的实例所属 machine（墙钟恢复时没有实例可借，回填到输出）。
    machine_id: SmolStr,
}

/// 命中（fire）时建立/刷新 episode，返回 `true` = 本 episode 是新开场的。
///
/// 调用方据此实现 `emit once`（“每个 episode 只发一条 firing”）：episode 在**首个
/// 命中桶**就建立，所以新开场 == 还没发过 firing。被 `max_instances` 拒收时返回
/// `false` 且不建表项（调用方按“无 episode”发射）。
///
/// `count_drop`：是否把本次拒收计入 `episodes_dropped`。只在**事件路径的首次
/// 命中**计（那里是 episode 的自然起点）；close 路径的补建不计，免得一次拒收
/// 被记成两次。
#[allow(clippy::too_many_arguments)] // 共用辅助：事件路径经 `AdvanceView` 拆借，无法从 `self` 取
pub(super) fn touch_episode(
    episodes: &mut EngineHashMap<ScopeKey, Episode>,
    max_instances: Option<usize>,
    shared: &Option<std::sync::Arc<SharedLimits>>,
    dropped: &mut u64,
    scope: &ScopeKey,
    window_start: i64,
    window_end: i64,
    machine_id: &str,
    count_drop: bool,
) -> bool {
    if let Some(ep) = episodes.get_mut(scope) {
        ep.last_firing_at = window_end;
        ep.false_since = None;
        ep.false_since_wall = None;
        return false;
    }
    // 新 episode：`max_instances` 上限走**跳分片共享账本**（CAS 精确，否则每
    // shard 各占 `max` → N 倍）；无分片时用本机 episode 数。无上限时也要镜像
    // 计数，保证 resolved / 丢弃时的 release 平衡。
    match max_instances {
        Some(max) => {
            let allowed = match shared {
                Some(shared) => shared.try_reserve_episode(max),
                None => episodes.len() < max,
            };
            if !allowed {
                if count_drop {
                    *dropped += 1;
                }
                return false;
            }
        }
        None => {
            if let Some(shared) = shared {
                shared.add_episode();
            }
        }
    }
    episodes.insert(
        scope.clone(),
        Episode {
            starts_at: window_start,
            last_firing_at: window_end,
            false_since: None,
            false_since_wall: None,
            firing_emitted: false,
            severity: None,
            machine_id: SmolStr::new(machine_id),
        },
    );
    true
}

/// 按 `severity` 档位从步骤累积器求当前档位（**满足的最高级别**）。
///
/// 级别由产品词表映射（`info < warning < critical`），与声明顺序无关。
/// 未配置分档 / 标签未解析 / 索引越界 → `None`（不发假档位）。
pub(super) fn severity_from_states(
    tiers: &[wf_lang::plan::SeverityPlan],
    states: &[StepState],
) -> Option<SeverityReading> {
    let mut best: Option<SeverityReading> = None;
    for tier in tiers {
        let Some(step_state) = states.get(tier.step_index) else {
            continue;
        };
        let Some(branch_state) = step_state.branch_states.get(tier.branch_index) else {
            continue;
        };
        // 无数据的分支不能参与分档（Min/Max 的初始哨兵是 ±INF，Avg/Count 是 0，
        // 直接比较会产出假档位）。标签正常情况下就在触发分支上，这里只是防御
        // 多分支 `||` 规则里“标签分支本次没被喂”的情况。
        let value = match tier.measure {
            wf_lang::ast::Measure::Count if branch_state.count == 0 => continue,
            wf_lang::ast::Measure::Avg if branch_state.avg_count == 0 => continue,
            wf_lang::ast::Measure::Min if !branch_state.min.is_finite() => continue,
            wf_lang::ast::Measure::Max if !branch_state.max.is_finite() => continue,
            wf_lang::ast::Measure::Sum if branch_state.event_first_time_nanos.is_none() => continue,
            _ => step::compute_measure(&tier.measure, branch_state),
        };
        if numeric_cmp(tier.cmp, value, tier.threshold)
            && best
                .as_ref()
                .is_none_or(|current| tier.level > current.level)
        {
            best = Some(SeverityReading {
                level: tier.level,
                name: tier.name.clone(),
                value,
            });
        }
    }
    best
}

impl CepStateMachine {
    /// Create a new state machine for the given rule + plan.
    pub fn new(rule_name: String, plan: MatchPlan, time_field: Option<String>) -> Self {
        let seq_meta = plan
            .seq
            .as_ref()
            .map(|c| SeqRuntime::build(&c.steps, c.consec));
        let memory_grows_per_event = plan_memory_grows_per_event(&plan);
        Self {
            rule_name,
            plan,
            instances: EngineHashMap::default(),
            pending_expiry: EngineHashSet::default(),
            episodes: EngineHashMap::default(),
            episodes_dropped: 0,
            time_field,
            watermark_nanos: 0,
            limits: None,
            failed: false,
            emit_count: 0,
            emit_window_start: 0,
            shared: None,
            raw_conv_mode: false,
            expiry_heap: BinaryHeap::new(),
            estimated_memory_bytes: 0,
            rejected: 0,
            memory_grows_per_event,
            seq_meta,
            processing_wall_nanos: None,
        }
    }

    /// Create a new state machine with limits enforcement.
    pub fn with_limits(
        rule_name: String,
        plan: MatchPlan,
        time_field: Option<String>,
        limits: Option<LimitsPlan>,
    ) -> Self {
        let seq_meta = plan
            .seq
            .as_ref()
            .map(|c| SeqRuntime::build(&c.steps, c.consec));
        let memory_grows_per_event = plan_memory_grows_per_event(&plan);
        Self {
            rule_name,
            plan,
            instances: EngineHashMap::default(),
            pending_expiry: EngineHashSet::default(),
            episodes: EngineHashMap::default(),
            episodes_dropped: 0,
            time_field,
            watermark_nanos: 0,
            limits,
            failed: false,
            emit_count: 0,
            emit_window_start: 0,
            shared: None,
            raw_conv_mode: false,
            expiry_heap: BinaryHeap::new(),
            estimated_memory_bytes: 0,
            rejected: 0,
            memory_grows_per_event,
            seq_meta,
            processing_wall_nanos: None,
        }
    }

    /// Create a shard of a sharded rule with limits enforcement that shares
    /// rate-limit / budget atomics across all shards (P2b).
    pub fn with_limits_shared(
        rule_name: String,
        plan: MatchPlan,
        time_field: Option<String>,
        limits: Option<LimitsPlan>,
        shared: std::sync::Arc<SharedLimits>,
    ) -> Self {
        let seq_meta = plan
            .seq
            .as_ref()
            .map(|c| SeqRuntime::build(&c.steps, c.consec));
        let memory_grows_per_event = plan_memory_grows_per_event(&plan);
        Self {
            rule_name,
            plan,
            instances: EngineHashMap::default(),
            pending_expiry: EngineHashSet::default(),
            episodes: EngineHashMap::default(),
            episodes_dropped: 0,
            time_field,
            watermark_nanos: 0,
            limits,
            failed: false,
            emit_count: 0,
            emit_window_start: 0,
            shared: Some(shared),
            raw_conv_mode: false,
            expiry_heap: BinaryHeap::new(),
            estimated_memory_bytes: 0,
            rejected: 0,
            memory_grows_per_event,
            seq_meta,
            processing_wall_nanos: None,
        }
    }

    /// 设置引擎处理墙钟（issue #82，`@first_match_time` 语义）——每次驱动批次/
    /// 扫收口前由驱动方（rule_task）调用，供实例首次完整命中时记录处理时钟。
    pub fn set_processing_wall(&mut self, wall_nanos: i64) {
        self.processing_wall_nanos = Some(wall_nanos);
    }

    /// Switch this shard to raw-conv mode (P2c): close output is emitted raw to
    /// the conv aggregation window instead of inline conv/throttle.
    pub fn set_raw_conv_mode(&mut self) {
        self.raw_conv_mode = true;
    }

    /// Whether this shard emits raw closes for the conv aggregation window.
    pub fn raw_conv_mode(&self) -> bool {
        self.raw_conv_mode
    }

    /// Returns the rule name this state machine was created for.
    pub fn rule_name(&self) -> &str {
        &self.rule_name
    }

    /// Extract event time from the event using the configured time_field.
    fn extract_event_time(&self, event: &Event) -> i64 {
        self.time_field
            .as_ref()
            .and_then(|tf| event.fields.get(tf.as_str()))
            .and_then(|v| match v {
                Value::Float(n) => Some(*n as i64),
                // 精确整数（epoch-ns 超出 f64 精确域）直接返回，不经 f64。
                Value::Int(i) => Some(*i),
                _ => None,
            })
            .unwrap_or(0)
    }

    /// Extract event time from the configured time field.
    ///
    /// Returns 0 if the field is absent or non-numeric.
    pub fn event_time_nanos(&self, event: &Event) -> i64 {
        self.extract_event_time(event)
    }

    /// The configured event-time field name, if any.
    pub fn time_field(&self) -> Option<&str> {
        self.time_field.as_deref()
    }

    /// Extract a string field from an event source, returning empty string if
    /// not found. Generic over [`FieldSource`] so the columnar path reads it
    /// straight from the batch.
    pub fn extract_event_str<E: FieldSource>(event: &E, field: &str) -> String {
        event.field_value_str(field)
    }

    /// Number of active per-key instances.
    pub fn instance_count(&self) -> usize {
        self.instances.len()
    }

    /// 当前打开的 episode 数（告警生命周期跟踪；诊断/指标用）。
    pub fn episode_count(&self) -> usize {
        self.episodes.len()
    }

    /// 因 `max_instances` 上限被丢弃的新 episode 数。
    ///
    /// 丢弃时**不伪造** resolved（那会是假“已恢复”），由消费侧 watchdog 兜底；
    /// 见设计文档 §7.8 / §10.2.3。
    pub fn episodes_dropped(&self) -> u64 {
        self.episodes_dropped
    }

    /// 收尾：丢弃全部 open episode（**不输出任何记录**），返回丢弃条数。
    ///
    /// 停机 / EOS / reload 的语义是「这里不再有数据了」，**不是**「指标已经回落」；
    /// 在这里合成 `resolved` 会把「关闭」报成「恢复」（issue #140 B10：宁可少报，
    /// 也别错报）。所以这里只清表 + 释放跨分片 episode 账本，剩下的恢复通知由
    /// 消费侧 watchdog 兜底（设计文档 §7.8 / §11）。
    ///
    /// 返回值为废弃的 episode 数，供运行时打日志/指标（不是 resolved 条数）。
    pub fn discard_open_episodes(&mut self) -> usize {
        let n = self.episodes.len();
        if n == 0 {
            return 0;
        }
        self.episodes.clear();
        // 共享账本必须同步释放，否则下游分片会以为槽位仍被占用，后续 episode
        // 全部被拒（跨分片计数泄漏）。
        if let Some(shared) = &self.shared {
            for _ in 0..n {
                shared.release_episode();
            }
        }
        n
    }

    /// 窗口关闭时推进 episode 状态；`Some` = 应输出 resolved。
    ///
    /// episode 的常规起点是**事件路径的首个命中桶**（§16.1）；带 `on close` /
    /// `and close` 的规则命中由 close 路径产出、事件路径不开场，因此在 `qualified`
    /// 这里**补建**（不重复计拒收）。
    ///
    /// - `qualified`：本窗口条件成立（事件路径 fire 或 close 命中，**包含**被限速
    ///   抑制的命中——限速影响发射，不影响“条件成立”）；
    /// - `resolve_holds`：恢复门槛已满足（`resolve` 步骤对事件累积器求值）；
    ///   两者都不成立时处于迟滞死区（如 fire `>8`、resolve `<7.2` 而值=7.5），
    ///   既不刷新也不恢复；
    /// - 条件回落：以首个满足恢复门槛的窗口起算 `false_since = last_firing_at`
    ///   （事件时间连续不成立 `after` 才恢复，不用墙钟）；
    /// - 返回 `(starts_at, ends_at)`，`ends_at` 取**最后一次命中窗口末端**。
    ///
    /// 仅 `plan.resolve.is_some()` 生效；未启用生命周期的规则此函数立即返回 `None`，
    /// close 路径行为与引入前完全一致。
    fn update_episode_on_close(
        &mut self,
        scope: &ScopeKey,
        window_start: i64,
        window_end: i64,
        qualified: bool,
        resolve_holds: bool,
        machine_id: &str,
    ) -> Option<EpisodeResolution> {
        let resolve = self.plan.resolve.as_ref()?;
        let after_nanos = resolve.after.as_nanos() as i64;
        let wall_clock = resolve.clock == ResolveClock::Wall;

        if qualified {
            // 命中：事件路径已开场的只刷新；close 路径首次命中的在这里补建。
            // 带 close 块的规则事件路径**不**建 episode（只在 close 路径建），
            // 所以拒收计数在这里记一次；无 close 块的规则在事件路径记，
            // 这里不再重复计。
            touch_episode(
                &mut self.episodes,
                self.limits.as_ref().and_then(|l| l.max_instances),
                &self.shared,
                &mut self.episodes_dropped,
                scope,
                window_start,
                window_end,
                machine_id,
                !self.plan.close_steps.is_empty(),
            );
            return None;
        }

        if !resolve_holds {
            // 迟滞死区：既不刷新也不恢复（保留既有 false_since）。
            return None;
        }

        if wall_clock {
            // `clock wall`：以**处理墙钟**起算。未注入墙钟（replay / 单测直接驱动
            // 事件时间）时不做恢复判定，保证确定性路径不受影响。
            let now_wall = self.processing_wall_nanos?;
            let (starts_at, last_firing_at, since) = {
                let ep = self.episodes.get_mut(scope)?;
                let since = *ep.false_since_wall.get_or_insert(now_wall);
                (ep.starts_at, ep.last_firing_at, since)
            };
            if now_wall.saturating_sub(since) >= after_nanos {
                return self.close_episode(scope, starts_at, last_firing_at);
            }
            return None;
        }

        let (starts_at, last_firing_at, false_since) = {
            let ep = self.episodes.get_mut(scope)?;
            let fs = *ep.false_since.get_or_insert(ep.last_firing_at);
            (ep.starts_at, ep.last_firing_at, fs)
        };
        if window_end.saturating_sub(false_since) >= after_nanos {
            return self.close_episode(scope, starts_at, last_firing_at);
        }
        None
    }

    /// 关闭一个 episode（移表 + 释放跳分片账本），返回 resolved 边界。
    fn close_episode(
        &mut self,
        scope: &ScopeKey,
        starts_at: i64,
        last_firing_at: i64,
    ) -> Option<EpisodeResolution> {
        self.episodes.remove(scope)?;
        if let Some(shared) = &self.shared {
            shared.release_episode();
        }
        Some(EpisodeResolution {
            starts_at,
            ends_at: last_firing_at,
        })
    }

    /// `clock wall` 的墙钟扫描：对已经“回落超时”的 open episode 输出 resolved。
    ///
    /// 覆盖“指标回落之后实体停报”的场景——事件时间不再前进，窗口不再收口，
    /// 只有墙钟能把它看到点。**只处理 `clock wall` 的规则**（事件时间规则完全不受
    /// 影响）；起算点是首个“条件不成立”窗口收口时的处理墙钟，所以“从未观察到回落”
    /// 的告警不会被误报为恢复（§7.6 / #140 B10 的取舍）。
    ///
    /// 回收时没有实例，`scope_key` 由 typed key 重建、`machine_id` 用 episode 记录
    /// 的值，事件/证据时间跨度回填为 episode 边界。
    pub fn scan_wall_resolved(&mut self, now_wall_nanos: i64) -> Vec<CloseOutput> {
        let Some(resolve) = self.plan.resolve.as_ref() else {
            return Vec::new();
        };
        if resolve.clock != ResolveClock::Wall || self.episodes.is_empty() {
            return Vec::new();
        }
        let after_nanos = resolve.after.as_nanos() as i64;
        let due: Vec<ScopeKey> = self
            .episodes
            .iter()
            .filter(|(_, ep)| {
                ep.false_since_wall
                    .is_some_and(|t| now_wall_nanos.saturating_sub(t) >= after_nanos)
            })
            .map(|(scope, _)| scope.clone())
            .collect();
        if due.is_empty() {
            return Vec::new();
        }
        let rule_name = self.rule_name.clone();
        let close_mode = self.plan.close_mode;
        let watermark_nanos = self.watermark_nanos;
        let mut out = Vec::with_capacity(due.len());
        for scope in due {
            let Some(ep) = self.episodes.get(&scope) else {
                continue;
            };
            let (starts_at, ends_at, machine_id, severity) = (
                ep.starts_at,
                ep.last_firing_at,
                ep.machine_id.clone(),
                ep.severity.clone(),
            );
            if self.close_episode(&scope, starts_at, ends_at).is_none() {
                continue;
            }
            out.push(CloseOutput {
                rule_name: rule_name.clone(),
                scope_key: InstanceKey::sliding(&scope).scope_key_values(),
                close_reason: CloseReason::Timeout,
                event_ok: false,
                close_ok: false,
                close_mode,
                event_emitted: false,
                event_step_data: Vec::new(),
                close_step_data: Vec::new(),
                bind_data: Vec::new(),
                watermark_nanos,
                machine_id: machine_id.to_string(),
                event_first_time_nanos: starts_at,
                event_last_time_nanos: ends_at,
                evidence_first_time_nanos: starts_at,
                evidence_last_time_nanos: ends_at,
                window_start_time_nanos: starts_at,
                window_end_time_nanos: ends_at,
                first_match_time_nanos: None,
                last_event_nanos: ends_at,
                row_fields: None,
                row_field_names: None,
                resolved: Some(EpisodeResolution { starts_at, ends_at }),
                // resolved 事件的身份由 `resolved` 携带，不再重复标 firing。
                episode_start: None,
                severity,
            });
        }
        out
    }

    /// 跨分片累计拒收数（诊断/外部查询用；**不要**用它做分片增量上报——
    /// 每个 shard 读到的是同一个总量，按增量相加会变成 N 倍）。
    pub fn instance_rejections(&self) -> u64 {
        self.shared
            .as_ref()
            .map(|s| s.rejected())
            .unwrap_or(self.rejected)
    }

    /// 本机（本 shard）累计拒收数 —— 指标按 shard 报增量时用这个，各分片相加恰好等于总量。
    pub fn local_rejections(&self) -> u64 {
        self.rejected
    }

    /// 记一次新实例拒收（`max_instances` / `max_memory` 生效时）。
    ///
    /// 本地计数（指标上报）与共享计数（跨分片诊断）**都要**加：只加共享会让
    /// 每个 shard 都报同一个 delta（N 倍多计）；只加本地则拿不到跨分片总量。
    pub(crate) fn record_instance_rejection(&mut self) {
        self.rejected = self.rejected.saturating_add(1);
        if let Some(shared) = &self.shared {
            shared.inc_rejected();
        }
    }

    /// Estimated live-instance memory across all shards of this rule (the
    /// `limits.max_memory` accounting value). Sharded rules report the shared
    /// cross-shard total; unsharded rules the local estimate.
    ///
    /// Exported by the runtime as `rule.memory_bytes` so `max_memory` can be
    /// calibrated from measurement instead of guesswork. Only maintained when
    /// the rule configures `max_memory`（先设宽上限跑真实负载读峰值，再收紧）。
    pub fn rule_memory_bytes(&self) -> usize {
        self.shared
            .as_ref()
            .map(|s| s.memory_bytes())
            .unwrap_or(self.estimated_memory_bytes)
    }

    /// Borrow the underlying plan.
    pub fn plan(&self) -> &MatchPlan {
        &self.plan
    }

    /// Current watermark (nanoseconds since epoch).
    pub fn watermark_nanos(&self) -> i64 {
        self.watermark_nanos
    }

    fn remove_instance(&mut self, key: &InstanceKey) -> Option<Instance> {
        let instance = self.instances.remove(key)?;
        if self.tracks_memory_bytes() {
            self.estimated_memory_bytes = self
                .estimated_memory_bytes
                .saturating_sub(instance.base_cost);
            if let Some(shared) = &self.shared {
                shared.sub_memory(instance.base_cost);
            }
        }
        Some(instance)
    }

    /// Release this machine's shared instance slot after a *permanent* remove
    /// (close / expiry / eviction). The get-or-create remove in the advance
    /// path is temporary (re-inserted) and must NOT release — it never calls
    /// this.
    fn release_shared_instance(&self) {
        if let Some(shared) = &self.shared {
            shared.release_instance();
        }
    }

    /// Whether the per-instance memory accounting cache is maintained.
    ///
    /// 2026-11 改造：改为**始终**维护。此前只在配了 `limits.max_memory` 时记账，
    /// 导致 `rule.memory_bytes` 对绝大多数规则恒为 0 —— 线上 OOM 复盘时
    /// 「实例状态到底占多少」完全不可观测，只能靠 perf 反推。
    /// 每事件开销仍受 `plan_memory_grows_per_event` 摊还门控约束。
    fn tracks_memory_bytes(&self) -> bool {
        true
    }

    /// Recompute the exact per-instance memory estimate across all active
    /// instances.
    ///
    /// `insert/remove_instance` track only the fixed per-instance `base_cost`
    /// (O(1)), so the running estimate drifts below true usage as instances
    /// accumulate state (field_values, distinct_set, …). Calling this
    /// periodically (e.g. per timeout scan) re-anchors it to the exact sum.
    ///
    /// Skips the O(instances) sweep when the running estimate is already at or
    /// above `max_memory_bytes`: the exact value can only be larger (instances
    /// accumulate state, never shrink), so it cannot flip the throttle decision
    /// — the rule is already over budget and `Throttle`/`DropOldest` engage.
    /// Without this, a high-instance rule spends ~a second per `scan_timeouts`
    /// tick walking millions of instances (`estimated_bytes`), during which the
    /// rule task is not draining pushes — the 30 rule channels fill, the window
    /// broadcast blocks, the window byte budget exhausts, and the pipeline
    /// stalls (q5 100M: `budget starved` / freeze).
    pub fn recalibrate_memory(&mut self) {
        if !self.tracks_memory_bytes() {
            return;
        }
        let Some(limit) = self
            .limits
            .as_ref()
            .and_then(|limits| limits.max_memory_bytes)
        else {
            return;
        };
        let cur = self
            .shared
            .as_ref()
            .map(|s| s.memory_bytes())
            .unwrap_or(self.estimated_memory_bytes);
        if cur >= limit {
            return;
        }
        let exact: usize = self
            .instances
            .values()
            .map(|instance| instance.estimated_bytes())
            .sum();
        // P2b: adjust the shared total by this shard's recalibration delta, then
        // re-anchor the local cache.
        if let Some(shared) = &self.shared {
            shared.recalibrate_memory(self.estimated_memory_bytes, exact);
        }
        self.estimated_memory_bytes = exact;
    }

    /// Test-only estimate hook（2026-09-04 P4-B1：engine 剩测跨 crate 消费，常驻）。
    pub fn estimated_memory_bytes_for_test(&self) -> usize {
        self.estimated_memory_bytes
    }

    fn expire_time_for(window_spec: &WindowSpec, instance: &Instance) -> i64 {
        match window_spec {
            WindowSpec::Session(d) => instance.last_event_nanos + d.as_nanos() as i64,
            WindowSpec::Sliding(d) | WindowSpec::Fixed(d) => {
                instance.created_at + d.as_nanos() as i64
            }
            WindowSpec::Hop { size, .. } => instance.created_at + size.as_nanos() as i64,
        }
    }
}

/// Merge two per-window outcomes for HOP fan-out: the higher-priority result
/// wins (Matched > Advance > Accumulate); the first window's progress is kept.
fn merge_step_outcome(a: StepOutcome, b: StepOutcome) -> StepOutcome {
    let rank = |r: &StepResult| match r {
        StepResult::Matched(_) => 2,
        StepResult::Advance => 1,
        StepResult::Accumulate => 0,
    };
    if rank(&b.result) > rank(&a.result) {
        b
    } else {
        a
    }
}

fn should_track_bind_alias(plan: &MatchPlan, _alias: &str) -> bool {
    // Collect the per-field value *history* only when the rule needs it (close
    // steps, multi-bind, joins, or L3 series in yield/score/entity). A
    // single-bind on-event rule whose yield reads scalar fields resolves them
    // from the triggering event (`MatchedContext::trigger_event`) instead, so
    // skipping collection here avoids the per-instance field_values allocation
    // under churn that drove RSS unbounded on sustained inject.
    plan.needs_field_history
}

/// Resolve a join-then-key (Path A) scope key for one event: look the event's
/// join-left value up in the joined window, re-verify candidates with
/// `values_equal` (the index key truncates f64 — a fractional driver value
/// would otherwise false-match a truncated row), and read the key field off
/// the first matching row. `None` on any miss (no lookup, missing left field,
/// join miss, key absent) — the caller skips the event.
///
/// Shared by the per-event advance path and the batch pre-resolution helper
/// (`precompute_join_then_keys` in wf-runtime), which calls the same lookup so
/// both produce byte-identical scope keys.
fn resolve_key_join_scope_key<E: FieldSource>(
    kjp: &JoinKeyPlan,
    event: &E,
    windows: Option<&dyn WindowLookup>,
) -> Option<Vec<Value>> {
    let Some(windows) = windows else {
        return None; // no lookup → join miss
    };
    let Some(left_val) = event.field_value(field_ref_name(&kjp.left_field)) else {
        return None; // missing join-left key → skip
    };
    let Some(rows) = windows.join_lookup(&kjp.right_window, &kjp.right_key_field, &left_val) else {
        return None; // window not found → skip
    };
    let Some(row) = rows.iter().find(|r| {
        r.field_value(&kjp.right_key_field)
            .is_some_and(|rv| values_equal(&left_val, &rv))
    }) else {
        return None; // join miss → skip
    };
    let Some(key_val) = row.field_value(&kjp.right_field) else {
        return None; // key absent on joined row → skip
    };
    Some(vec![key_val])
}

fn step_outcome(result: StepResult, progress: Option<StepProgress>) -> StepOutcome {
    StepOutcome { result, progress }
}

// ---------------------------------------------------------------------------
// Conv helper — filter-then-transform
// ---------------------------------------------------------------------------

/// Filter close outputs to only qualifying entries, then apply conv.
///
/// Non-qualifying outputs (`!event_ok || !close_ok`) are separated first so
/// that `top`/`dedup`/`where` operate only on entries that would produce
/// alerts. The non-qualifying outputs are appended back (unchanged) so that
/// callers that iterate the full batch and call `execute_close` still see
/// them (they'll be harmlessly discarded by the `event_ok && close_ok`
/// check inside `execute_close`).
fn apply_conv_filtered(
    outputs: Vec<CloseOutput>,
    conv_plan: Option<&ConvPlan>,
    keys: &[wf_lang::ast::FieldRef],
) -> Vec<CloseOutput> {
    let conv = match conv_plan {
        Some(plan) => plan,
        None => return outputs,
    };

    let (qualifying, non_qualifying): (Vec<_>, Vec<_>) =
        outputs.into_iter().partition(close_is_qualified);

    if qualifying.is_empty() {
        return non_qualifying;
    }

    let mut result = conv::apply_conv(conv, keys, qualifying);
    result.extend(non_qualifying);
    result
}

/// Whether a close output qualifies to produce an alert.
///
/// Exposed for the P2c conv stage: shards emit raw closes and the conv stage
/// filters to qualifying ones before applying conv / emitting.
pub fn close_is_qualified(close: &CloseOutput) -> bool {
    match close.close_mode {
        CloseMode::And => close.event_ok && close.close_ok,
        CloseMode::Or => close.close_ok && !close.close_step_data.is_empty(),
    }
}

/// 本次 close 是否应产出记录：普通命中**或** episode 恢复事件。
///
/// 恢复事件不满足 [`close_is_qualified`]，但同样要落到 sink（`__wfu_status =
/// resolved`）；运行时所有“按 close 过滤产出”的位置都应用本函数而非
/// `close_is_qualified`。
pub fn close_produces_output(close: &CloseOutput) -> bool {
    close.resolved.is_some() || close_is_qualified(close)
}

// ---------------------------------------------------------------------------
// Rate-limit / fail helpers (free functions)
//
// These take disjoint field refs (`&self.shared`, `&mut self.emit_count`, …)
// instead of `&mut self`, because the advance body holds `let plan = &self.plan`
// for its whole extent — a `&mut self` method call would conflict with that
// immutable borrow of `self`.
// ---------------------------------------------------------------------------

/// Returns `true` if this emit is within the rate budget.
///
/// Uses the shared throttle atomics when the machine is a shard of a sharded
/// rule (P2b), otherwise the legacy per-machine sliding window.
fn throttle_allows(
    shared: &Option<std::sync::Arc<SharedLimits>>,
    emit_count: &mut u64,
    emit_window_start: &mut i64,
    now_nanos: i64,
    rate: &RateSpec,
) -> bool {
    match shared {
        Some(shared) => shared.try_acquire_throttle(now_nanos, rate),
        None => {
            let window = rate.per.as_nanos() as i64;
            if now_nanos - *emit_window_start >= window {
                *emit_count = 0;
                *emit_window_start = now_nanos;
            }
            if *emit_count >= rate.count {
                return false;
            }
            *emit_count += 1;
            true
        }
    }
}

/// Latch the rule as failed (`FailRule`); propagates to shared state.
fn fail_rule(failed: &mut bool, shared: &Option<std::sync::Arc<SharedLimits>>) {
    *failed = true;
    if let Some(shared) = shared {
        shared.fail();
    }
}

#[cfg(test)]
mod tests;
