//! 告警生命周期（`resolve`）close 路径开销微基准。
//!
//! 量化"窗口关闭时推进 episode 状态"的每 close 增量：
//! - `plain`   ：`resolve: None`（与引入生命周期前一致；close 走 skip 快速路径）
//! - `resolve` ：已开 episode 的 key（生产路径会求值 close + 恢复条件 + 状态机）
//!
//! 运行：
//!   cargo test --release -p wf-engine close_bench_resolve -- --ignored --nocapture
//!
//! 设计文档 §10.4：本基准对应"每 close 增量应远低于 1µs"的验收线。

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use wf_lang::ast::{CloseMode, CmpOp, Expr, FieldRef, MatchMode, Measure};
use wf_lang::plan::{AggPlan, BranchPlan, MatchPlan, ResolvePlan, StepPlan, WindowSpec};

use crate::match_engine::cep::{CepStateMachine, Event, Value};

/// 活跃 key 数（= episode 数与 close 次数）。
const KEYS: usize = 100_000;
const NS: i64 = 1_000_000_000;
const BUCKET_NS: i64 = 60 * NS;

fn branch(measure: Measure, cmp: CmpOp, threshold: f64) -> BranchPlan {
    BranchPlan {
        label: None,
        source: "e".to_string(),
        field: None,
        guard: None,
        agg: AggPlan {
            transforms: vec![],
            measure,
            cmp,
            threshold: Expr::Number(threshold),
        },
    }
}

/// 固定 1m 桶；命中 `count >= 2`；恢复门槛 `count <= 1`（1 条事件的安静桶即满足）。
fn plan(with_resolve: bool, after: Duration) -> MatchPlan {
    MatchPlan {
        keys: vec![FieldRef::Simple("sip".into())],
        key_exprs: Vec::new(),
        key_map: None,
        key_join: None,
        window_spec: WindowSpec::Fixed(Duration::from_secs(60)),
        event_steps: vec![StepPlan {
            combine: Default::default(),
            branches: vec![branch(Measure::Count, CmpOp::Ge, 2.0)],
        }],
        close_steps: vec![],
        close_mode: CloseMode::Or,
        resolve: with_resolve.then(|| ResolvePlan {
            after,
            hysteresis_percent: None,
            steps: vec![StepPlan {
                combine: Default::default(),
                branches: vec![branch(Measure::Count, CmpOp::Le, 1.0)],
            }],
            emit: wf_lang::ast::FiringEmit::Once,
            clock: Default::default(),
            severities: Vec::new(),
        }),
        tracked_bind_aliases: HashSet::new(),
        tracked_bind_fields: HashMap::new(),
        field_modes: Default::default(),
        tracked_plain_fields: HashSet::new(),
        match_mode: MatchMode::Seq,
        seq: None,
        accu: false,
        needs_field_history: false,
        trigger_event_needed: false,
    }
}

fn key_event(i: usize) -> Event {
    Event {
        fields: [(
            "sip",
            Value::Str(format!("10.{}.{}.{}", i >> 16, (i >> 8) & 0xff, i & 0xff).into()),
        )]
        .into_iter()
        .map(|(k, v)| (k.into(), v))
        .collect(),
    }
}

/// 桶 0：每个 key 注入 2 条事件（命中 → resolve 模式下建立 episode），然后收口。
fn setup(with_resolve: bool, after: Duration) -> CepStateMachine {
    let mut sm = CepStateMachine::new("bench_resolve".into(), plan(with_resolve, after), None);
    for i in 0..KEYS {
        let ev = key_event(i);
        let _ = sm.advance_at("e", &ev, 1);
        let _ = sm.advance_at("e", &ev, 2);
    }
    let closed = sm.scan_expired_at_skip_non_alerting_unbounded(BUCKET_NS + 1);
    assert!(closed.is_empty(), "命中桶不产 close 记录");
    if with_resolve {
        assert_eq!(sm.episode_count(), KEYS, "命中桶应全部建立 episode");
    }
    sm
}

/// 桶 1：每个 key 注入 1 条事件（不命中），返回收口耗时（ns/close）。
fn close_quiet_bucket(sm: &mut CepStateMachine) -> (f64, usize) {
    let t0 = BUCKET_NS + 1;
    for i in 0..KEYS {
        let _ = sm.advance_at("e", &key_event(i), t0 + (i as i64 % 1000));
    }
    let start = Instant::now();
    let outs = sm.scan_expired_at_skip_non_alerting_unbounded(2 * BUCKET_NS + 1);
    let per_close = start.elapsed().as_nanos() as f64 / KEYS as f64;
    (per_close, outs.len())
}

fn bench(after: Duration, label: &str) {
    let mut plain = setup(false, after);
    let mut with = setup(true, after);

    let (plain_ns, plain_outs) = close_quiet_bucket(&mut plain);
    let (with_ns, with_outs) = close_quiet_bucket(&mut with);

    eprintln!(
        "[resolve-bench] {label:<14} keys={KEYS:>7}  plain={plain_ns:>7.1} ns/close  \
         resolve={with_ns:>7.1} ns/close  delta={:>7.1} ns/close  \
         (outs plain={plain_outs} resolve={with_outs})",
        with_ns - plain_ns
    );

    assert_eq!(plain_outs, 0, "plain：close 走 skip 快速路径");
    if after == Duration::ZERO {
        assert_eq!(
            with_outs, KEYS,
            "after=0：安静桶立即恢复，每个 key 一条 resolved"
        );
        assert_eq!(with.episode_count(), 0, "resolved 后 episode 关闭");
    } else {
        assert_eq!(with_outs, 0, "after 未到：不产出 resolved");
        assert_eq!(with.episode_count(), KEYS, "episode 保持打开");
    }
}

#[test]
#[ignore = "microbench; run with --release --ignored --nocapture"]
fn close_bench_resolve() {
    // 稳态：安静桶不恢复（after 远大于窗口）——episode 只刷新 false_since。
    bench(Duration::from_secs(3600), "steady");
    // 恢复路径：after=0，安静桶立即产出 resolved（含 episode 移除 + 输出）。
    bench(Duration::ZERO, "resolve-now");
}
