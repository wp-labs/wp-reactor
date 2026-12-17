use std::path::{Path, PathBuf};

use crate::error::{ConfigReason, ConfigResult};
use orion_error::conversion::SourceRawErr;
use serde::{Deserialize, Serialize};

use crate::types::HumanDuration;

#[derive(::jumo_derive::Jumo, Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
#[jumo(kind = "struct", domain = "Config", module = "Config.FusionConfig")]
pub struct RuntimeConfig {
    /// **Deprecated, ignored**（decode-route-merge 2026-08-31）：parse worker
    /// 池已移除，route 并入源任务内联执行（design: decode-route-merge-design.md）。
    /// 字段仅为旧 conf 兼容保留（serde alias 语义：读取不报错，引擎不再使用）。
    #[serde(default = "default_parse_parallelism")]
    pub parse_parallelism: usize,
    /// Number of shard workers per shardable rule (P2a). `1` = single worker
    /// (no sharding); `>1` partitions each rule's match key across this many
    /// shard workers. Note: rule tasks still run concurrently across the tokio
    /// runtime regardless of this value — this knob only splits **one rule's**
    /// key space. Defaults to `1` (sharding is an expert opt-in: measured
    /// negative for cheap-rule × large-rule-set workloads, qradar_pk 148k →
    /// 49k EPS at shards=10).
    ///
    /// **无状态 each 规则（无 match key）**：不分 key，整批 round-robin 轮转
    /// 给 N 个 worker（每批整批进一个 shard，批内顺序保持，字节一致）。此时
    /// 分片的实际收益是**输出链（告警构建）并行**——求值本就无状态可整批轮
    /// 转，重成本在 emit 构建（q1 实测：full 档 6.5M → 22.7M EPS，增量
    /// +115.6 → +1.6 ns/事件）。对这种形态，`rule_shards` 是隐式的「输出
    /// 并行」旋钮（「分片」的命名只对 match/stats 的 key 分片直观）。
    #[serde(default = "default_rule_shards", alias = "rule_parallelism")]
    pub rule_shards: usize,
    /// **Deprecated, ignored**: use `rule_shards`. Kept so old configs still
    /// load; config validation emits a migration warning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor_parallelism: Option<usize>,
    /// Single rule execution timeout.
    pub rule_exec_timeout: HumanDuration,
    /// Optional engine-side ingest rate cap (events/sec). When set, the source
    /// task token-buckets decoded batches so the engine never ingests faster
    /// than this — bounding the allocation-throughput-driven RSS peak even when
    /// a client sends flat-out (learned from warp-parse DynamicRateLimiter).
    /// `None` = unlimited.
    #[serde(default)]
    pub max_ingest_rate: Option<usize>,
    /// **Deprecated, ignored**（decode-route-merge 2026-08-31）：parse 池与
    /// `PrereadBudget` 随 route 内联一并移除；在途背压由 per-window
    /// `window_buffer_bytes` mailbox 预算承担。字段仅为旧 conf 兼容保留。
    #[serde(default = "default_parse_buffer_bytes")]
    pub parse_buffer_bytes: usize,
    /// Byte budget per window actor channel (subscription model): a batch
    /// holds permits from source-task dispatch (`dispatch_parsed`) until the
    /// window actor appends (or drops) it, so per-window in-flight residency
    /// is bounded in bytes. Since the parse-pool removal
    /// (decode-route-merge-design.md) this is the **only** ingest backpressure
    /// — it propagates from the window actor up to the source task and its
    /// TCP read. Defaults to 64 MiB; values below 4 MiB are clamped up.
    #[serde(default = "default_window_buffer_bytes")]
    pub window_buffer_bytes: usize,
    /// Glob pattern for Window Schema (.wfs) files, relative to config dir.
    pub schemas: String,
    /// Glob pattern for WFL rule (.wfl) files, relative to config dir.
    pub rules: String,
    /// 近端 B（baseline-online-design §11）：启动时从该 CSV 装载共享
    /// BaselineStore（每键 K 窗，见 `baseline_history_k`）。CSV 头：
    /// `entity,metric,win_start,win_end,n,sum,sum_sq`（win_* 为 epoch 纳秒整数）。
    /// None = 不 warm（judge 规则对无历史键返回 None/不告警）。
    #[serde(default)]
    pub baseline_history: Option<String>,
    /// 近端 B：每键保留的最近窗口数（默认 8）。
    #[serde(default = "default_baseline_k")]
    pub baseline_history_k: usize,
    /// 近端 B：半衰期加权合并（§5.3，默认 true；false = 等权，对拍用）。
    #[serde(default = "default_true")]
    pub baseline_history_decay: bool,
    /// 近端 B：相位同窗（2026-09-08，默认关）。与 `baseline_history_k/decay` 配合：
    /// 两字段**成对设置**才开启 `phase(ts)=(ts mod period) div bucket`（epoch 折叠）；
    /// 开启后 store 按键分相位桶、`baseline_dev` 只与事件时间的同相位历史比较。
    /// 示例：`"7d"` / `"5m"`（生产）；测试可用小周期（如 `"60s"`/`"15s"`）。
    #[serde(default)]
    pub baseline_history_phase_period: Option<HumanDuration>,
    /// 近端 B 相位桶宽（须 ≤ period 且 >0；与 `baseline_history_phase_period` 成对）。
    #[serde(default)]
    pub baseline_history_phase_bucket: Option<HumanDuration>,
    /// 近端 B：零方差突增时的最小标准差下界（默认 1e-9；须有限且 >0）。
    /// 历史基线 σ≈0 且 `value != μ` 时用 `(value - μ) / sigma_floor` 作为偏离，
    /// 避免将稀疏零基线突增静默判为 0 偏离（issue #33）。
    #[serde(default = "default_baseline_sigma_floor")]
    pub baseline_history_sigma_floor: f64,
    /// 运行期阈值快照（`docs/design/dynamic-thresholds.md` §6）：
    /// `{"<service>|<arg>": <number>}`。给出时**不再**访问后端，全部动态阈值都从
    /// 文件取；缺 key 即启动失败（不做静默回退，否则对拍会“看起来通过”）。
    /// None = 启动时从后端首刷一次。
    #[serde(default)]
    pub thresholds_snapshot: Option<String>,
    /// 运行期阈值后台刷新间隔（P1）。daemon 模式下按该周期（带 ±10% 抖动）
    /// 异步刷新已登记的动态阈值槽位；设置了 `thresholds_snapshot` 时忽略
    /// （离线确定性回放禁止后台刷新）；batch/replay 不启动定时器。
    #[serde(default)]
    pub thresholds_refresh: Option<HumanDuration>,
}

impl Eq for RuntimeConfig {}

fn default_parse_parallelism() -> usize {
    1
}

fn default_parse_buffer_bytes() -> usize {
    128 * 1024 * 1024
}

fn default_window_buffer_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_rule_shards() -> usize {
    1
}

fn default_baseline_k() -> usize {
    8
}

fn default_baseline_sigma_floor() -> f64 {
    1e-9
}

fn default_true() -> bool {
    true
}

/// Warnings for deprecated `[runtime]` keys that are still accepted for
/// backward compatibility.
pub fn runtime_deprecated_warnings(runtime: &RuntimeConfig) -> Vec<String> {
    let mut warnings = Vec::new();
    if let Some(value) = runtime.executor_parallelism {
        warnings.push(format!(
            "[runtime] `executor_parallelism = {value}` is deprecated and ignored; use `rule_shards` instead"
        ));
    }
    warnings
}

/// Validate a raw `[runtime]` TOML table without requiring the full config
/// (used by `wfadm check` on partial-scope projects). Missing required fields
/// are filled with placeholders so only key/value validity is checked.
/// Returns deprecation warnings; unknown keys and invalid values are errors.
pub fn validate_runtime_table(runtime: &toml::Value) -> ConfigResult<Vec<String>> {
    let Some(table) = runtime.as_table() else {
        return ConfigReason::Validation.fail("[runtime] must be a TOML table");
    };
    let mut probe = table.clone();
    for (key, placeholder) in [
        ("rule_exec_timeout", "30s"),
        ("schemas", "schemas/*.wfs"),
        ("rules", "rules/*.wfl"),
    ] {
        if !probe.contains_key(key) {
            probe.insert(
                key.to_string(),
                toml::Value::String(placeholder.to_string()),
            );
        }
    }
    let text = toml::to_string(&toml::Value::Table(probe))
        .source_raw_err(ConfigReason::Parse, "serialize [runtime] for validation")?;
    let cfg: RuntimeConfig = match toml::from_str(&text) {
        Ok(cfg) => cfg,
        Err(e) => return ConfigReason::Validation.fail(format!("invalid [runtime] config: {e}")),
    };
    Ok(runtime_deprecated_warnings(&cfg))
}

/// Expand a glob `pattern` relative to `base_dir` and return matched paths
/// sorted alphabetically. Returns an error if the pattern matches nothing.
pub fn resolve_glob(pattern: &str, base_dir: &Path) -> ConfigResult<Vec<PathBuf>> {
    let full_pattern = base_dir.join(pattern);
    let pattern_str = full_pattern.to_string_lossy();

    let mut paths: Vec<PathBuf> = glob::glob(&pattern_str)
        .source_raw_err(
            ConfigReason::Path,
            format!("read glob pattern {pattern_str:?}"),
        )?
        .filter_map(|entry| entry.ok())
        .collect();

    if paths.is_empty() {
        return ConfigReason::Path.fail(format!(
            "glob pattern '{}' (resolved to '{}') matched no files",
            pattern, pattern_str,
        ));
    }

    paths.sort();
    Ok(paths)
}
