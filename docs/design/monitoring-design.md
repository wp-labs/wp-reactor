# WarpFusion 数据监控方案

## 架构设计

参考 [wp-motor](https://github.com/wp-labs/wp-motor) 的 monitor sink 模式：**指标即数据**，走通用 Sink 管线，不做专用输出通道。

```
                              ┌──────────┐
Receiver ──► Router ──► Window │ 指标采集  │
                              └────┬─────┘
                                   │
                         AtomicU64 inc/observe
                            （热路径，零改动）
                                   │
                    run_metrics_task() 定时循环
                         report_interval
                                   │
                       snapshot() 累计读取
                                   │
                        to_data_records()
                          → Vec<Record>
                                   │
                          MonSend channel
                                   │
                    ┌──────────────┴──────────────┐
                    │      Monitor Sink Group     │
                    │  (sinks/infra.d/monitor/)   │
                    └──────────────┬──────────────┘
                                   │
                        SinkDispatcher (fan-out)
                                   │
                    ┌──────────────┼──────────────┐
                    ▼              ▼              ▼
               file/json      prometheus      arrow-ipc
               (本地文件)     (VM/Prom)       (实时大盘)
```

### 核心理念

| | 当前 | 目标 |
|---|---|---|
| 指标输出 | 手写 Prometheus TCP + 日志 | 走通用 Sink 管线 |
| 加接收端 | 改代码 | 改 TOML 配置 |
| 输出格式 | 仅 Prometheus text | 任意 sink backend |
| 数据流 | 指标专用通道 | 与告警走同一套框架 |

### 为什么不用独立的 Prometheus 端点

独立端点的问题是"写死"——只能出 Prometheus 格式，只能被 scrape。走 Sink 管线后：

```toml
# 同一份指标数据，配置决定去哪
[sink_group]
name = "monitor"

# 接收端 1：本地文件（JSON 格式，方便调试）
[[sink_group.sinks]]
connect = "file_json_sink"
params.file = "out/metrics.ndjson"

# 接收端 2：VictoriaMetrics（Prometheus 兼容）
[[sink_group.sinks]]
connect = "prometheus_sink"
params.endpoint = "http://vm:8428/write"

# 接收端 3：Arrow IPC → 实时大盘
[[sink_group.sinks]]
connect = "arrow_ipc_sink"
params.addr = "dashboard:9800"

# 接收端 4：Kafka → 离线分析
[[sink_group.sinks]]
connect = "kafka_sink"
params.topic = "wf_metrics"
```

改一行配置就多一个接收端，不需要改代码。

---

## 现状

内置了一套 hand-rolled 指标系统（`wf-runtime/src/metrics/`——hub `mod.rs` + `counters.rs`（RuntimeMetrics impl）/ `records.rs`（MetricsSnapshot::to_records）子模块；目录化前为单文件 `metrics.rs`，1103 行），已覆盖 40+ 指标：

### 已有指标

**Receiver（接入层）**
| 指标 | 类型 | 说明 |
|------|------|------|
| `receiver_connections_total` | counter | TCP 连接数 |
| `receiver_frames_total` | counter | IPC 帧数 |
| `receiver_rows_total` | counter | 事件行数 |
| `receiver_decode_errors_total` | counter | 解码失败 |
| `receiver_read_errors_total` | counter | 读取失败 |
| `receiver_decode_seconds` | histogram | 解码延迟 |

**Router（路由层）**
| 指标 | 类型 | 说明 |
|------|------|------|
| `router_route_calls_total` | counter | 路由调用次数 |
| `router_delivered_total` | counter | 成功投递 |
| `router_dropped_late_total` | counter | 迟到丢弃 |
| `router_skipped_non_local_total` | counter | 非本地跳过 |
| `router_route_errors_total` | counter | 路由失败 |

**Rule（规则引擎）** — per-rule
| 指标 | 类型 | 说明 |
|------|------|------|
| `rule_events_total` | counter | 送入状态机的事件数 |
| `rule_matches_total` | counter | 命中次数 |
| `rule_instances` | gauge | 活跃实例数 |
| `rule_cursor_gap_total` | counter | cursor gap（驱逐导致） |
| `rule_scan_timeout_seconds` | histogram | 超时扫描耗时 |
| `rule_flush_seconds` | histogram | 关闭冲刷耗时 |

**Alert（告警）** — per-rule
| 指标 | 类型 | 说明 |
|------|------|------|
| `alert_emitted_total` | counter | 告警产出数 |
| `alert_channel_send_failed_total` | counter | 通道发送失败 |
| `alert_append_failed_total` | counter | record→列 append（`AlertColumnBuilder::append_record`）失败（旧名 serialize_failed_total） |
| `alert_append_nanos` | counter | record→列 append 耗时（worker 侧输出构建段; 与 sink 侧序列化区分，旧名 serialize_nanos） |
| `alert_dispatch_total` | counter | 分发到 sink 数 |
| `alert_dispatch_seconds` | histogram | 分发延迟 |

**Evictor（驱逐）**
| 指标 | 类型 | 说明 |
|------|------|------|
| `evictor_sweeps_total` | counter | 驱逐周期数 |
| `evictor_time_evicted_total` | counter | 事件时间过期驱逐数（不含摄入时间兜底与 `over=0` ack 回收） |
| `evictor_ingest_fallback_evicted_total` | counter | 无有效事件时间批次的摄入时间兜底驱逐数 |
| `evictor_stateless_reclaimed_total` | counter | `over=0` 已消费窗的 Phase 1 静默回收数 |
| `evictor_memory_evicted_total` | counter | 内存驱逐数 |

**Window（窗口）** — per-window
| 指标 | 类型 | 说明 |
|------|------|------|
| `window_memory_bytes` | gauge | 内存占用 |
| `window_rows` | gauge | 存储行数 |
| `window_batches` | gauge | batch 数量 |
| `window_missing_time_total` | counter | 声明了 `time` 列但批次无有效时间戳的次数 |

---

## 缺口分析

```
Receiver ──► Router ──► Window ──► StateMachine ──► Alert ──► Sink
   ✅          ✅         ⚠️           ❌            ⚠️        ✅
  解码/帧    路由/丢弃  仅总量      无延迟观测    仅总量    分发/耗时
```

### 缺口 1：延迟黑洞

事件从进入窗口到告警产出，中间的链路完全不可见：

| 指标 | 说明 |
|------|------|
| `wf_window_append_seconds` | 事件追加到窗口 buffer 耗时 |
| `wf_sm_advance_seconds` | 状态机 advance（NFA 步进 + join）耗时 |
| `wf_sm_match_seconds` | 命中后 execute_match（entity/yield/conv）耗时 |
| `wf_event_e2e_latency_seconds` | 事件时间戳 → 告警产出，端到端延迟 |

### 缺口 2：通道背压

Rule task → Alert task 之间是 `mpsc::channel(64)`，只有失败计数，不知道当前队列堆积了多少：

| 指标 | 类型 | 说明 |
|------|------|------|
| `wf_alert_channel_depth` | gauge | 当前队列深度 |
| `wf_alert_channel_full_total` | counter | 队列满次数 |

### 缺口 3：窗口流入/流出

Per-window 只有 gauges（总量），没有速率：

| 指标 | 类型 | 说明 |
|------|------|------|
| `wf_window_append_total` | counter (per-window) | 追加事件数 |
| `wf_window_evict_total` | counter (per-window) | 驱逐事件数 |
| `wf_window_late_total` | counter (per-window) | 迟到丢弃数 |

### 缺口 4：数据质量

| 指标 | 类型 | 说明 |
|------|------|------|
| `wf_schema_mismatch_total` | counter | schema 字段不匹配 |
| `wf_null_field_total` | counter | 必填字段为 null |
| `wf_event_order_violation_total` | counter | 乱序事件 |

### 缺口 5：TopN（config 已有，实现缺失）

`MetricsTopNConfig` 在 config 中已定义，但无实现。指标 key（规则名、窗口名）在启动时确定，直接排序截断即可，不需要 LRU。

---

## Monitor Sink 设计

### 为什么比 wp-stats 更简单

warp-fusion 的多数指标是**预聚合**的——key 数量在启动时就确定（规则名来自 WFL，窗口名来自 WFS）。例外是 `alert.emitted_detail`：它按 `(rule, machine, scope_key)` 抽样展开，每个 `(rule, machine)` 用 1024 上限加 LRU 淘汰限制基数。

| | wp-stats | warp-fusion |
|---|---|---|
| 指标 key | 每条 event × 多维（维度无界） | per-rule / per-window（数量固定） |
| 内存控制 | LRU 淘汰冷 key | 不需要——key 不会增长 |
| 复杂度 | StatDim / StatTarget / StatReq | 就是 AtomicU64 |
| 采集接口 | record_begin/end（per-event） | inc / observe（per-aggregation） |

### 管道：snapshot → DataRecord → Monitor Sink

就三步，~200 行新增代码：

```
RuntimeMetrics (已有，保留)
  │  AtomicU64 inc/observe（热路径，不变）
  ▼
snapshot() → MetricsSnapshot
  │  读取进程累计 counter / 当前 gauge，不重置
  ▼
to_records() → Vec<MetricsRecord>
  │  {
  │    __name__: "wf_rule_matches_total", values: 12345, ts: ..., instance: "...", type: "counter", rule_name: "port_scan",
  │    __name__: "wf_window_memory_bytes", values: 1048576, ts: ..., instance: "...", type: "gauge", window_name: "conn_events",
  │    ...
  │  }
  ▼
MonSend channel → Monitor Sink Group
  │
  ▼
┌─────────────────────────────────────────┐
│  SinkDispatcher (已有，fan-out)          │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ │
│  │ file/json│ │ prom_push│ │ arrow_ipc│ │
│  │ 本地文件  │ │  VM/Prom │ │ 实时大盘  │ │
│  └──────────┘ └──────────┘ └──────────┘ │
└─────────────────────────────────────────┘
```

### MetricsRecord

warp-fusion 没有 `DataRecord` 类型。设计一个极简的 key-value map 作为指标传输格式，sink backend 负责序列化（NDJSON 直接 dump，Prometheus 按 label 拼）。

```rust
/// 单条指标记录 —— 就是一组 key-value 对
pub struct MetricsRecord {
    pub fields: Vec<(String, String)>,  // 保持插入顺序
}
```

当前 monitor 出口写出标准样本：`__name__` / `values` / `ts` / `instance` / `type`。`type` 为 `counter` 或 `gauge`。counter 的 `values` 是进程累计值，读取 `metrics.ndjson` 时应取同一序列最新值，不能对各窗求和。`alert.emitted_detail` 同样按累计 counter 导出，但每个 `(rule, machine)` 最多保留 1024 个 scope，满了按最近采样时间淘汰最久未更新的序列。

```rust
// 核心新增代码
impl RuntimeMetrics {
    /// report_interval 触发时调用：读取进程累计计数，产出 MetricsSnapshot
    fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            counters: self.read_counters(),      // 累计 load AtomicU64
            gauges:   self.read_gauges(),        // 不重置，只读当前值
            histograms: self.read_histograms(),  // 不重置，保留原始 bucket counts
        }
    }
}

impl MetricsSnapshot {
    /// 转为 Vec<MetricsRecord>，每条指标一行
    fn to_records(&self) -> Vec<MetricsRecord> {
        let mut records = Vec::new();

        // Counter: per-rule 命中
        for (rule, count) in &self.counters.rule_matches {
            records.push(MetricsRecord { fields: vec![
                ("stage".into(), "match".into()),
                ("name".into(),  "rule_hits".into()),
                ("rule".into(),  rule.clone()),
                ("value".into(), count.to_string()),
            ]});
        }
        // Gauge: per-window 内存
        for (window, bytes) in &self.gauges.window_memory {
            records.push(MetricsRecord { fields: vec![
                ("stage".into(), "window".into()),
                ("name".into(),  "memory_bytes".into()),
                ("window".into(), window.clone()),
                ("value".into(), bytes.to_string()),
            ]});
        }
        // Histogram: 在 snapshot 时计算分位数（在线 O(n) 算法），输出 p50/p99
        for (rule, hist) in &self.histograms.rule_match_latency {
            let p50 = hist.percentile(0.50);
            let p99 = hist.percentile(0.99);
            records.push(MetricsRecord { fields: vec![
                ("stage".into(), "rule".into()),
                ("name".into(),  "match_latency_p50".into()),
                ("rule".into(),  rule.clone()),
                ("value".into(), format!("{:.3}", p50)),
            ]});
            records.push(MetricsRecord { fields: vec![
                ("stage".into(), "rule".into()),
                ("name".into(),  "match_latency_p99".into()),
                ("rule".into(),  rule.clone()),
                ("value".into(), format!("{:.3}", p99)),
            ]});
        }
        records
    }
}
```

### MetricsRecord 序列化示例

```
// Counter 型 → NDJSON
{"stage":"match","name":"rule_hits","rule":"port_scan","value":"12345"}
{"stage":"route","name":"delivered","value":"67890"}

// Gauge 型 → NDJSON
{"stage":"window","name":"memory_bytes","window":"conn_events","value":"1048576"}
{"stage":"window","name":"rows","window":"conn_events","value":"5000"}

// Histogram 型 → NDJSON（snapshot 时在线计算分位数）
{"stage":"rule","name":"match_latency_p50","rule":"port_scan","value":"0.512"}
{"stage":"rule","name":"match_latency_p99","rule":"port_scan","value":"5.237"}
```

> **Histogram 分位数计算**：使用绿色版在线算法（P² algorithm），O(1) 空间、O(1) 插入。snapshot 时直接读取，不需要存储全量 bucket counts 到 MetricsRecord。

### TOML 配置

warp-fusion 的 sink 配置走文件目录模式（`sinks = "sinks"`），不是内联 TOML：

```toml
# wfusion.toml — 主配置
[metrics]
enabled = true
report_interval = "10s"        # snapshot 周期

sinks = "sinks"                # sink 配置目录
```

```toml
# sinks/infra.d/monitor.toml — monitor sink group 配置
[sink_group]
name = "monitor"
batch_size = 1                 # 实时发送，不攒批

# 接收端 1：本地 NDJSON 文件
[[sink_group.sinks]]
name = "json_file"
kind = "file"
[sink_group.sinks.params]
file = "out/metrics.ndjson"
format = "ndjson"

# 接收端 2：Prometheus remote write
[[sink_group.sinks]]
name = "prom_push"
kind = "prometheus"
[sink_group.sinks.params]
endpoint = "http://vm:8428/api/v1/write"
```

### monitor 指标筛选（`[metrics.monitor]`，warp-fusion#115）

默认情况下每个 `report_interval` 的**全部**记录都会发往 monitor sink（文件 NDJSON +
VM/Prometheus）。高频部署下（如同秒数千行、按规则展开的 `flush_seconds_p50/p99`）会产生
可观的落盘/传输量。`[metrics.monitor]` 允许按记录元数据（`stage` / `name` / `label`）
筛选哪些记录发往 monitor sink——筛选只裁剪 monitor fan-out，不影响规则处理、告警输出或
计数本身。

```toml
# wfusion.toml — 主配置
[metrics]
enabled = true
report_interval = "30s"

[metrics.monitor]
default = "include"            # 未命中任何规则时的默认动作：include | exclude

[[metrics.monitor.exclude]]    # 按规则排除：排除优先于 include
stage = "rule"
name = "flush_seconds_*"       # 指标名通配（支持 * 与 ?）
target = "*"                   # 目标（label）通配；"*" = 任意目标

[[metrics.monitor.exclude]]
stage = "receiver"
name = "decode_seconds_*"      # 省略 target → 只匹配全局（无 label）指标
```

匹配语义：

| 字段 | 说明 |
|------|------|
| `stage` | 阶段通配（`receiver`/`router`/`rule`/`alert`/`window`/…）；省略 = `*` |
| `name` | 指标名通配（如 `flush_seconds_*`）；省略 = `*` |
| `target` | 记录 `label` 的通配；省略 = 仅匹配全局记录（无 `label`）；`"*"` = 任意目标 |

优先级：**exclude > include > default**。未配置任何规则时 `default = "include"`，行为与引入筛选前完全一致（升级零变更）。

筛选分两层落地：

1. **注册期（启动）**：仅 monitor 读、不被 console 汇总复用的指标族（`flush_seconds` / `scan_timeout_seconds` 直方图、`events_total`、`rule.memory_bytes`、窗口计量、按源/按机行的计量等），被排除的键**连计数器都不注册** —— 热路径 `inc`/`observe` 命中未注册即 no-op，也不再进快照/构件记录。这样“每秒数千条白生成”的开销从源头消除。
2. **输出期**：console 汇总复用的族（`matches_total` / `instances` / `emitted_total` / `memory_bytes`）与所有标量指标仍全量采集（保证 console 的 `matches=` / `alerts=` / `rules/s` / `memory` 列不变），其被排除的记录在 `snapshot → dispatch_to_monitor` 之间丢弃。

两层都只影响 monitor 输出，不改规则处理/告警/ console 汇总。`[metrics.monitor]` 在启动期确定；改它在 reload 时直接阻断（metrics 任务在 `tail_watchers`，不可重载）。

### snapshot 驱动循环

保留 `run_metrics_task()` 的 tokio interval 循环，改动输出目标：

```rust
// 改造前（metrics.rs 单文件——重构前位置；现 metrics/ 目录模块）
async fn run_metrics_task(...) {
    let mut interval = tokio::time::interval(report_interval);
    loop {
        interval.tick().await;
        let snapshot = metrics.snapshot();
        log_metrics_table(&snapshot);             // ← 删除
        render_prometheus_text(&snapshot);        // ← 删除
        // 新增：
        let records = snapshot.to_records();
        let _ = mon_send.send(records).await;
    }
}
```

### 与现有代码的整合

1. **保留** `RuntimeMetrics` 的 AtomicU64 结构（零改动，热路径不变）
2. **新增** `MetricsRecord` 类型（~20 行）
3. **新增** `snapshot()` + `MetricsSnapshot::to_records()`（~100 行）
4. **新增** `MonSend` channel（`mpsc::Sender<Vec<MetricsRecord>>`）→ 连接 metrics_task → monitor sink
5. **新增** `sinks/infra.d/monitor.toml` → monitor sink group，复用 `SinkDispatcher` → backend 管线
6. **改造** `run_metrics_task()` → 输出从 log/Prometheus 改为 `mon_send.send()`
7. **移除** 手写 Prometheus TCP server（重构前 `metrics.rs` 单文件中的 `serve_prometheus()` / `render_prometheus()`，~150 行） + 日志表格渲染（~50 行）

---

## 实施计划

### P0（必须）

| 项目 | 说明 | 工作量 |
|------|------|--------|
| snapshot() + to_data_records() | 累计读取 AtomicU64 → DataRecord | 0.5d |
| MonSend channel + monitor sink group | 指标进入 sink 管线 | 1d |
| 通道背压 gauge | `metrics/`（counters.rs）+ `alert_task.rs` | 0.5d |
| 端到端延迟 histogram | `metrics/`（counters.rs）+ `engine_task/rule_task/` | 0.5d |

### P1（重要）

| 项目 | 说明 | 工作量 |
|------|------|--------|
| 窗口流入/流出 counter | per-window append/evict/late | 1d |
| file_json_sink connector | 输出 NDJSON 格式 | 0.5d |
| prometheus_sink connector | VictoriaMetrics / Prometheus | 1d |
| 移除手写 TCP server | 替换为 monitor sink | 0.5d |

### P2（增强）

| 项目 | 说明 | 工作量 |
|------|------|--------|
| 分段延迟（append/advance/match） | AtomicU64 inc 包裹 | 1d |
| 数据质量指标 | schema mismatch / null field | 1d |
| TopN（per-rule/window 排序截断） | 规则/窗口数量固定，sort 即可 | 0.5d |

## 告警规则建议

```yaml
- alert: HighLateDropRate
  expr: rate(router_dropped_late_total[5m]) / rate(receiver_rows_total[5m]) > 0.05
  annotations: summary: "迟到丢弃率 > 5%，检查 watermark"

- alert: WindowMemoryNearLimit
  expr: window_memory_bytes / window_max_bytes > 0.85
  annotations: summary: "窗口内存接近上限"

- alert: AlertChannelBackpressure
  expr: rate(alert_channel_full_total[5m]) > 0
  annotations: summary: "告警通道满，可能丢失告警"

- alert: HighDecodeErrorRate
  expr: rate(receiver_decode_errors_total[5m]) / rate(receiver_frames_total[5m]) > 0.01
  annotations: summary: "解码错误率 > 1%，检查 schema 兼容性"

- alert: NoEventsIngested
  expr: rate(receiver_rows_total[5m]) == 0
  for: 5m
  annotations: summary: "5 分钟内无事件摄入"
```
