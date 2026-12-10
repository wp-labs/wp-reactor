//! P0 验收硬指标：**动态阈值的判定路径不调用 `external()`**
//! （`docs/design/dynamic-thresholds.md` §2.1）。
//!
//! 单独一个集成测试二进制：`external::set_external_handler` 是进程级 `OnceLock`，
//! 放在 lib 测试里会与其它用例互相干扰（先装者赢）。

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use wf_cep::cep::{CepStateMachine, Event, StepResult, Value};
use wf_cep::external::{ExternalCallHandler, set_external_handler};
use wf_cep::thresholds;
use wf_lang::ast::{CmpOp, Expr, FieldRef, Measure, StepCombine};
use wf_lang::plan::{AggPlan, BranchPlan, MatchPlan, StepPlan, WindowSpec};

const NS: i64 = 1_000_000_000;

struct CountingHandler {
    calls: Arc<AtomicUsize>,
}

impl ExternalCallHandler for CountingHandler {
    fn call(&self, _service: &str, _args: &[Value]) -> Option<Value> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Some(Value::Str("5".into()))
    }
}

fn dynamic_threshold() -> Expr {
    Expr::FuncCall {
        qualifier: None,
        name: "to_int".into(),
        args: vec![Expr::FuncCall {
            qualifier: None,
            name: "external".into(),
            args: vec![
                Expr::StringLit("svc_integration_no_external".into()),
                Expr::StringLit("k".into()),
            ],
        }],
    }
}

fn plan(threshold: Expr) -> MatchPlan {
    MatchPlan {
        keys: vec![FieldRef::Simple("sip".into())],
        window_spec: WindowSpec::Fixed(Duration::from_secs(60)),
        event_steps: vec![StepPlan {
            branches: vec![BranchPlan {
                label: None,
                source: "e".into(),
                field: Some(wf_lang::ast::FieldSelector::Dot("v".into())),
                guard: None,
                agg: AggPlan {
                    transforms: vec![],
                    measure: Measure::Sum,
                    cmp: CmpOp::Ge,
                    threshold,
                },
            }],
            combine: StepCombine::Or,
        }],
        ..Default::default()
    }
}

fn event(sip: &str, v: f64) -> Event {
    Event {
        fields: vec![
            ("sip".into(), Value::Str(sip.into())),
            ("v".into(), Value::Float(v)),
        ]
        .into_iter()
        .collect(),
    }
}

#[test]
fn evaluation_path_never_calls_external() {
    let calls = Arc::new(AtomicUsize::new(0));
    set_external_handler(Arc::new(CountingHandler {
        calls: calls.clone(),
    }));

    // ① 未登记槽位：沿用引入动态阈值前的语义（恒不满足），且不得去后端取值。
    let mut sm = CepStateMachine::new("r_no_external_a".into(), plan(dynamic_threshold()), None);
    for i in 0..1_000 {
        let _ = sm.advance_at("e", &event("10.0.0.1", 100.0), (i + 1) * NS);
    }
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "判定路径不得调用 external()（未登记时也一样）"
    );

    // ② 登记槽位后：判定按槽位值生效，调用次数仍然为 0。
    let expr = dynamic_threshold();
    thresholds::register(&expr, 5.0);
    let mut sm = CepStateMachine::new("r_no_external_b".into(), plan(expr), None);
    let mut fired = 0usize;
    for i in 0..1_000 {
        if matches!(
            sm.advance_at("e", &event("10.0.0.2", 1.0), (i + 1) * NS),
            StepResult::Matched(_)
        ) {
            fired += 1;
        }
    }
    assert!(fired > 0, "槽位值 5 应能被 sum 触发");
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "判定路径只读槽位，绝不经过 external() 运行时"
    );
}
