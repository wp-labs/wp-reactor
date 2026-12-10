//! 阈值判定的成本对照（warp-fusion#142，docs/design/dynamic-thresholds.md §2.1）。
//!
//! 第一版 bench 把三种写法都塞进 `CepStateMachine::advance_at`，结果三行数字一样
//! —— 因为**"按需求值"在当前代码里根本不存在**：`check_threshold` 只对阈值做常量
//! 折叠，折叠失败即 `false`，表达式从来不求值（wf-cep/src/cep/step.rs）。所以那一档
//! 测到的是"立刻返回 false"的兜底。
//!
//! 因此这里改成**分项测量**，每一项都是一个可以直接对照的决策依据：
//!
//!   A. `advance_at` 基线 vs 槽位：整条每事件路径上，槽位带来多少增量？
//!   B. 单次"读阈值"：槽位（atomic load）vs 按需求值（分发 + 解析）。
//!      后者含两档：mock handler（下界）与 cache 命中形态（近似 wp_knowledge facade：
//!      全局锁 + 字符串克隆 + 分配）。
//!
//! 运行（release，否则数据无意义）：
//!   cargo test --release -p wf-cep --test threshold_cost_bench -- --ignored --nocapture

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use wf_cep::cep::{CepStateMachine, Event, Value};
use wf_cep::external::{ExternalCallHandler, dispatch_external_call, set_external_handler};
use wf_cep::thresholds;
use wf_lang::ast::{CmpOp, Expr, FieldRef, Measure, StepCombine};
use wf_lang::plan::{AggPlan, BranchPlan, MatchPlan, StepPlan, WindowSpec};

/// 阈值取 1e18：累加追不上，永不触发 → 只测"累加 + 判定"，不含 emit 构造成本。
const HUGE: f64 = 1e18;
const THRESHOLD_TEXT: &str = "1000000000000000000";

fn dynamic_threshold(service: &str) -> Expr {
    Expr::FuncCall {
        qualifier: None,
        name: "to_int".into(),
        args: vec![Expr::FuncCall {
            qualifier: None,
            name: "external".into(),
            args: vec![Expr::StringLit(service.into()), Expr::StringLit("k".into())],
        }],
    }
}

fn plan(threshold: Expr) -> MatchPlan {
    MatchPlan {
        keys: vec![FieldRef::Simple("sip".into())],
        window_spec: WindowSpec::Fixed(Duration::from_secs(3_600)),
        event_steps: vec![StepPlan {
            branches: vec![BranchPlan {
                label: None,
                source: "e".into(),
                field: Some(wf_lang::ast::FieldSelector::Dot("v".into())),
                guard: None,
                agg: AggPlan {
                    transforms: vec![],
                    measure: Measure::Sum,
                    cmp: CmpOp::Gt,
                    threshold,
                },
            }],
            combine: StepCombine::Or,
        }],
        ..Default::default()
    }
}

fn sample_event() -> Event {
    // `Event::fields` 的键类型是 SmolStr（引擎侧紧凑键）。
    Event {
        fields: vec![
            ("sip".into(), Value::Str("10.0.0.1".into())),
            ("v".into(), Value::Float(1.0)),
        ]
        .into_iter()
        .collect(),
    }
}

/// 单一 handler，内部切换两档，避免踩 `set_external_handler` 的 `OnceLock`
/// 语义（第二次安装会被静默忽略 —— 第一版 bench 就因此把两档测成了同一行）。
struct BenchHandler {
    /// true = 近似 facade 命中路径；false = 只返回预置值（下界）。
    facade_like: std::sync::atomic::AtomicBool,
    cache: RwLock<HashMap<String, String>>,
}

impl BenchHandler {
    fn new() -> Self {
        let mut cache = HashMap::new();
        cache.insert(
            "svc_threshold_bench|k".to_string(),
            THRESHOLD_TEXT.to_string(),
        );
        Self {
            facade_like: std::sync::atomic::AtomicBool::new(false),
            cache: RwLock::new(cache),
        }
    }

    fn set_facade_like(&self, on: bool) {
        self.facade_like.store(on, Ordering::Relaxed);
    }
}

impl ExternalCallHandler for BenchHandler {
    fn call(&self, service: &str, args: &[Value]) -> Option<Value> {
        if !self.facade_like.load(Ordering::Relaxed) {
            // 下界：只有一次 `Value::Str` 构造（≈ 后端直出）。
            return Some(Value::Str(THRESHOLD_TEXT.into()));
        }
        // 近似 `facade::external_value` 命中路径：
        // 参数转字符串 → 拼 key → 全局读锁 → `peek().cloned()` → 返回前再 clone
        // → 转 `Value`。不含 Redis RTT；TTL 到期那一次 miss 另计。
        let arg = match args.first()? {
            Value::Str(s) => s.to_string(),
            _ => return None,
        };
        let key = format!("{service}|{arg}");
        let cached = {
            let guard = self.cache.read().ok()?;
            guard.get(&key)?.clone()
        };
        let out = cached.clone();
        Some(Value::Str(out.into()))
    }
}

/// 闭包**返回被测操作的值**：`black_box(op())` 既阻止优化器消除，也不触发
/// `clippy::unit_arg`（与 `wf-cep/src/baseline_bench.rs` 同款约定）。
fn measure_ns<T>(mut op: impl FnMut() -> T) -> f64 {
    op(); // warmup
    let start = Instant::now();
    let mut ops = 0u64;
    loop {
        for _ in 0..1024 {
            std::hint::black_box(op());
            ops += 1;
        }
        if start.elapsed() >= Duration::from_millis(400) {
            break;
        }
    }
    start.elapsed().as_secs_f64() * 1e9 / ops as f64
}

/// "按需求值"一次阈值：分发到 external + 把返回的字符串解析成 f64（≈ `to_int`）。
fn read_external_threshold(service: &str) -> Option<f64> {
    let arg = Value::Str("k".into());
    match dispatch_external_call(service, &[arg])? {
        Value::Str(s) => s.trim().parse::<f64>().ok(),
        Value::Float(f) => Some(f),
        Value::Int(i) => Some(i as f64),
        _ => None,
    }
}

#[test]
#[ignore = "release-only benchmark: cargo test --release -p wf-cep --test threshold_cost_bench -- --ignored --nocapture"]
fn threshold_paths_cost() {
    let ev = sample_event();

    // ---- A. 每事件路径：常量阈值 vs 槽位 ----
    let advance_const = {
        let mut sm = CepStateMachine::new("bench_const".into(), plan(Expr::Number(HUGE)), None);
        measure_ns(|| sm.advance_at("e", &ev, 1_000_000_000))
    };
    let advance_slot = {
        let expr = dynamic_threshold("svc_threshold_bench");
        thresholds::register(&expr, HUGE);
        let mut sm = CepStateMachine::new("bench_slot".into(), plan(expr), None);
        measure_ns(|| sm.advance_at("e", &ev, 1_000_000_000))
    };

    // ---- B. 单次"读阈值" ----
    let slot = Arc::new(AtomicU64::new(HUGE.to_bits()));
    let read_slot = {
        let slot = slot.clone();
        measure_ns(|| f64::from_bits(slot.load(Ordering::Relaxed)) > 1.0)
    };

    let handler = Arc::new(BenchHandler::new());
    set_external_handler(handler.clone());

    handler.set_facade_like(false);
    let read_mock = measure_ns(|| read_external_threshold("svc_threshold_bench"));

    handler.set_facade_like(true);
    let read_cache = measure_ns(|| read_external_threshold("svc_threshold_bench"));
    handler.set_facade_like(false);

    println!("\n==== A. 每事件路径（advance_at，含累加+判定，不含 emit） ====");
    println!("{:<28} {:>12}", "path", "ns/event");
    println!("{:<28} {:>12.2}", "const threshold", advance_const);
    println!("{:<28} {:>12.2}", "slot threshold", advance_slot);
    println!(
        "{:<28} {:>+12.2}",
        "slot delta",
        advance_slot - advance_const
    );

    println!("\n==== B. 单次“读阈值”（槽位 vs 按需求值） ====");
    println!("{:<28} {:>12} {:>10}", "path", "ns/read", "vs slot");
    for (name, ns) in [
        ("slot (atomic load)", read_slot),
        ("external(mock)", read_mock),
        ("external(cache~)", read_cache),
    ] {
        println!("{:<28} {:>12.2} {:>10.1}x", name, ns, ns / read_slot);
    }
    println!(
        "\n注：external(cache~) 近似 wp_knowledge facade 的**命中**路径（全局锁 + 字符串克隆 + 分配），\n\
         不含 Redis RTT；TTL 到期那一次 miss（同步往返）另计。\n"
    );

    // 硬断言：槽位不得在整条每事件路径上带来可测增量（否则本设计失去意义）。
    assert!(
        advance_slot < advance_const * 1.10,
        "槽位路径不应显著慢于常量路径：const={advance_const:.2} slot={advance_slot:.2}"
    );
    // 硬断言：读槽位必须远快于按需求值（这是本设计的核心论点）。
    assert!(
        read_slot * 10.0 < read_mock.min(read_cache),
        "槽位应比按需求值快一个数量级以上：slot={read_slot:.2} mock={read_mock:.2} cache={read_cache:.2}"
    );
}
