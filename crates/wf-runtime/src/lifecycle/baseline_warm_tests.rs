//! warm_baseline_history（近端 B 启动装载）单测：正常装载 / 缺列报错 /
//! 空键行跳过 / BOM 容错。store 为 crate 全局共享，用例用独立实体键防并行污染。

use super::*;

fn case_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("wf_baseline_ut_{}_{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn write_csv(dir: &std::path::Path, content: &str) -> String {
    let rel = "history.csv";
    std::fs::write(dir.join(rel), content).expect("write csv");
    rel.to_string()
}

fn header() -> &'static str {
    "entity,metric,win_start,win_end,n,sum,sum_sq\n"
}

#[test]
fn warm_loads_rows_into_store() {
    let dir = case_dir("ok");
    let mut content = String::new();
    content.push_str(header());
    content.push_str("t_ok_a,qps,0,60000000000,2.0,20.0,210.0\n");
    content.push_str("t_ok_a,qps,60000000000,120000000000,3.0,30.0,300.0\n");
    content.push_str("t_ok_b,qps,0,60000000000,1.0,10.0,100.0\n");
    let rel = write_csv(&dir, &content);

    let r = warm_baseline_history(Some(&rel), 8, true, None, 1e-9, &dir);
    assert!(r.is_ok(), "warm 应成功: {r:?}");
    let st = wf_engine::baseline::store();
    assert_eq!(st.window_count("t_ok_a", "qps"), 2);
    assert_eq!(st.window_count("t_ok_b", "qps"), 1);
    // 数值落账：两窗均值同 10 → μ 与衰减模式无关（decay 语义由 wf-cep 单测覆盖）
    let (_, mu, _) = st.summary("t_ok_a", "qps").expect("summary");
    assert!((mu - 10.0).abs() < 1e-9, "μ 应为 10.0, 实际 {mu}");
}

#[test]
fn warm_missing_required_column_errors() {
    let dir = case_dir("missing");
    let content = "entity,metric,win_start,win_end,n,sum\nsvc_a,qps,0,1,1.0,2.0\n";
    let rel = write_csv(&dir, content);
    assert!(
        warm_baseline_history(Some(&rel), 8, true, None, 1e-9, &dir).is_err(),
        "缺 sum_sq 列应报错（防静默空历史）"
    );
}

#[test]
fn warm_skips_empty_key_rows_and_accepts_bom() {
    let dir = case_dir("empty_bom");
    let content = format!(
        "\u{feff}{header}t_emp_a,qps,0,60000000000,2.0,20.0,210.0\n,,1,2,1.0,1.0,1.0\n",
        header = header()
    );
    let rel = write_csv(&dir, &content);
    assert!(warm_baseline_history(Some(&rel), 8, true, None, 1e-9, &dir).is_ok());
    let st = wf_engine::baseline::store();
    assert_eq!(st.window_count("t_emp_a", "qps"), 1, "BOM 头仍应解析");
    assert_eq!(st.window_count("", ""), 0, "空键行应跳过");
}

#[test]
fn warm_none_path_is_noop() {
    assert!(warm_baseline_history(None, 8, true, None, 1e-9, Path::new(".")).is_ok());
}

// ---- resolve_baseline_phase（相位配置校验，纯函数，无全局副作用） -----------

fn hd(secs: u64) -> wf_config::HumanDuration {
    wf_config::HumanDuration::from(std::time::Duration::from_secs(secs))
}

#[test]
fn resolve_phase_valid_pair_produces_phase() {
    let p = resolve_baseline_phase(&Some(hd(240)), &Some(hd(15))).expect("合法成对应成功");
    let ph = p.expect("应产出 Some(Phase)");
    assert_eq!(ph.period_nanos, 240_000_000_000);
    assert_eq!(ph.bucket_nanos, 15_000_000_000);
}

#[test]
fn resolve_phase_both_none_is_none() {
    assert!(
        resolve_baseline_phase(&None, &None)
            .expect("全缺省应成功")
            .is_none(),
        "两字段都缺 → 相位关闭"
    );
}

#[test]
fn resolve_phase_requires_pair() {
    assert!(
        resolve_baseline_phase(&Some(hd(240)), &None).is_err(),
        "只给 period 应报错（防半配置静默关相位）"
    );
    assert!(
        resolve_baseline_phase(&None, &Some(hd(15))).is_err(),
        "只给 bucket 应报错"
    );
}

#[test]
fn resolve_phase_rejects_bucket_gt_period_or_zero() {
    assert!(
        resolve_baseline_phase(&Some(hd(15)), &Some(hd(60))).is_err(),
        "bucket>period 应报错（桶会超出周期）"
    );
    assert!(
        resolve_baseline_phase(&Some(hd(60)), &Some(hd(0))).is_err(),
        "bucket=0 应报错（除零）"
    );
}

#[test]
fn resolve_phase_allows_period_equals_bucket() {
    let p = resolve_baseline_phase(&Some(hd(60)), &Some(hd(60))).expect("period==bucket 合法");
    let ph = p.expect("单格周期");
    assert_eq!(ph.period_nanos, ph.bucket_nanos);
}

#[test]
fn resolve_sigma_floor_accepts_positive_and_rejects_invalid() {
    assert!((resolve_baseline_sigma_floor(0.5).expect("positive ok") - 0.5).abs() < 1e-12);
    assert!(resolve_baseline_sigma_floor(0.0).is_err());
    assert!(resolve_baseline_sigma_floor(-1.0).is_err());
    assert!(resolve_baseline_sigma_floor(f64::NAN).is_err());
    assert!(resolve_baseline_sigma_floor(f64::INFINITY).is_err());
}
