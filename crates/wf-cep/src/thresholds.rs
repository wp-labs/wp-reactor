//! 运行期阈值槽位（dynamic thresholds，warp-fusion#142）。
//!
//! 设计见 `docs/design/dynamic-thresholds.md`：
//!
//! - **判定侧只读槽位**：`check_threshold` 每事件每分支只做一次 `relaxed` load，
//!   不经过 `external()`、不取锁、不分配；
//! - **值由外部写入**：P0 由 bootstrap 首刷（`wf-runtime`），P1 起由后台刷新任务
//!   周期性覆盖；
//! - **按表达式去重**：同一阈值表达式（跨规则、跨分支）共享一个槽位，9 条规则
//!   引用同一个 key 只占 1 个槽。
//!
//! 注册表是**进程级**的：与 `external::set_external_handler` / `baseline` 同一种
//! 「全局一次装配」模式，装配点在 bootstrap。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use wf_lang::ast::Expr;

fn registry() -> &'static Mutex<HashMap<String, Arc<AtomicU64>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<String, Arc<AtomicU64>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 登记（或取回）阈值表达式对应的槽位，并写入初始值。
///
/// 返回共享的槽位句柄：调用方（bootstrap 首刷 / P1 刷新任务）此后通过
/// [`store`] 或直接 `store` bits 更新它。
pub fn register(expr: &Expr, value: f64) -> Arc<AtomicU64> {
    let key = wf_lang::const_fold::threshold_slot_key(expr);
    let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
    let slot = map
        .entry(key)
        .or_insert_with(|| Arc::new(AtomicU64::new(0)))
        .clone();
    slot.store(value.to_bits(), Ordering::Release);
    slot
}

/// 取回已登记的槽位；未登记（或该阈值是编译期常量）返回 `None`。
pub fn lookup(expr: &Expr) -> Option<Arc<AtomicU64>> {
    let key = wf_lang::const_fold::threshold_slot_key(expr);
    // 锁中毒不能让槽位静默消失（那会把一个本应生效的阈值变成“恒不满足”），
    // 因此与 `register` 一样取内值。
    let map = registry().lock().unwrap_or_else(|e| e.into_inner());
    map.get(&key).cloned()
}

/// 写入新值（P1 刷新任务的入口）。未登记返回 `false`。
///
/// 写侧用 `Release`（与设计 §4 一致）：单槽 `f64` bits 本身不会撕裂，
/// `Release` 为将来按组合并/双缓冲留出正确的发布语义，成本可忽略。
pub fn store(expr: &Expr, value: f64) -> bool {
    match lookup(expr) {
        Some(slot) => {
            slot.store(value.to_bits(), Ordering::Release);
            true
        }
        None => false,
    }
}

/// 读槽位当前值（判定侧唯一入口）。
#[inline]
pub fn load(slot: &AtomicU64) -> f64 {
    f64::from_bits(slot.load(Ordering::Relaxed))
}

/// 清空注册表：**仅供进程内测试隔离**，生产路径不调用。
#[doc(hidden)]
pub fn reset_for_test() {
    registry().lock().unwrap_or_else(|e| e.into_inner()).clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use wf_lang::ast::{Expr, FieldRef};

    fn external_threshold(service: &str, key: &str) -> Expr {
        Expr::FuncCall {
            qualifier: None,
            name: "to_int".into(),
            args: vec![Expr::FuncCall {
                qualifier: None,
                name: "external".into(),
                args: vec![Expr::StringLit(service.into()), Expr::StringLit(key.into())],
            }],
        }
    }

    /// 测试进程内共享一个注册表：本文件的用例只用各自独有的 key，避免互相覆盖。
    #[test]
    fn register_then_lookup_returns_shared_slot() {
        let expr = external_threshold("svc_reg", "k1");
        let slot = register(&expr, 81.0);
        let again = lookup(&expr).expect("registered");
        assert_eq!(load(&slot), 81.0);
        assert_eq!(load(&again), 81.0);

        store(&expr, 42.0);
        assert_eq!(load(&slot), 42.0, "同一表达式共享同一个槽位");
    }

    #[test]
    fn lookup_unknown_expression_is_none() {
        let expr = external_threshold("svc_reg", "never-registered");
        assert!(lookup(&expr).is_none());
        assert!(!store(&expr, 1.0));
    }

    #[test]
    fn distinct_expressions_do_not_share_slots() {
        let a = external_threshold("svc_reg", "a");
        let b = external_threshold("svc_reg", "b");
        let sa = register(&a, 10.0);
        let sb = register(&b, 20.0);
        assert_eq!(load(&sa), 10.0);
        assert_eq!(load(&sb), 20.0);
    }

    #[test]
    fn slot_is_reusable_by_value_for_hand_built_plans() {
        // 判定侧只认 `Expr`；非 external-pure 的表达式同样可以登记（hand-built
        // plan 的测试与将来的 per-rule 覆盖都走这条路）。
        let expr = Expr::Field(FieldRef::Simple("th".into()));
        let slot = register(&expr, 5.0);
        assert_eq!(load(&slot), 5.0);
    }
}
