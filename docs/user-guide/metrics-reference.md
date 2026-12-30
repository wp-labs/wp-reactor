# 运行时指标清单

最后核对：2026-12-30（Asia/Shanghai）
适用范围：`wp-reactor` 当前工作区中的 `wf-runtime` 指标导出实现。本文按代码生成的指标名模板整理，不代表每次采集都会出现所有序列。

## 记录格式与读取口径

运行时按 `[metrics].report_interval` 生成 monitor 记录。单条记录的基础字段如下：

| 字段 | 含义 |
|------|------|
| `__name__` | 指标全名，格式为 `wf_{stage}_{name}` |
| `values` | 指标数值；整数计数器或 gauge，延迟分位数为秒数浮点值 |
| `ts` | 采样时间，Unix 毫秒 |
| `instance` | 当前进程 PID 字符串；进程重启后会变化 |
| `type` | `counter` 或 `gauge` |
| 其他字段 | 该序列的维度标签，见下文 |

指标记录可以带标签，用来区分同一个指标的不同序列。标签字段名随指标类别变化：规则和告警指标用 `rule_name`，窗口指标用 `window_name`，阈值刷新指标用 `result`；按 source 区分的指标用 `source_name`。例如规则 `detect_sip` 的 `wf_alert_emitted_total` 记录会带 `"rule_name": "detect_sip"`：`rule_name` 是字段名，`detect_sip` 是字段值。`wf_window_rows` 则会带 `"window_name": "auth_events"`。有些指标是全局计数，不按规则、窗口或 source 拆分，因此没有这些标签字段；它们仍有 `__name__`、`values`、`ts`、`instance`、`type` 等基础字段。

部分指标还会额外带标签字段，例如 `source_type`、`machine`、`reason`、`rule`、`window` 和 `scope_key`。这些名字也是记录里的字段名，字段值用于进一步区分序列。例如 `machine` 的值可能是 `10.0.0.8`，`scope_key` 的值可能是 `sip=10.0.0.1`。

计数器在进程运行期间累计，周期导出的是当前累计值，不会因一次快照而清零。进程重启后计数从零开始。读取 `metrics.ndjson` 时应取同一序列的最新 `values`，不能把各窗记录加总。gauge 表示当前值或当前采样值。直方图 `_p50`、`_p99` 以 gauge 形式输出，使用固定桶估算分位数，当前快照不会清空直方图；无观测时输出 0。

代码当前可产生 **68 个指标名模板**。按规则、窗口、source 展开的指标会各自产生多条序列；分配器指标要求宿主安装 allocator stats provider；`emitted_detail` 只对已采到且当前仍保留的组合产生序列。配置中的 monitor 排除规则也会过滤对应记录。

下列表格在每个指标行内并列三种输出：第一列是当前记录的 `__name__`，v2.22.0 列给出旧记录的 `stage/name`，v0.27.0 列给出 VM 指标名；`—（忽略）` 表示没有 VM 样本。v2.22.0 的分组值放在 `label`，数值放在 `value`；当前记录数值放在 `values`。当前 counter 的 `values` 是累计值，v2.22.0 的 counter `value` 多数是周期增量（`rule_instances_rejected_total` 和 `alert_episodes_dropped_total` 除外）。v0.27.0 对 counter 调用 `inc_by(value)`，对 gauge 调用 `set(value)`。v0.27.0 输出列表示 sink 收到 v2.22.0 格式记录时的结果；当前格式直接交给 v0.27.0 会因缺少 `stage` 而被忽略。v0.27.0 将 `label` 映射为 `source_name`、`window_name`、`rule_name` 或 `alert_name`；`machine` 映射为 `machine_name`，`scope_key` 保持原名。

## Receiver：接入与解码

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_receiver_connections_total` | 接收连接数 | counter | 无 | `receiver/connections_total` | —（忽略） | 接收端接受的连接累计数。按连接计，不是帧数或行数。 |
| `wf_receiver_frames_total` | 接收批次数 | counter | 无 | `receiver/frames_total` | —（忽略） | 进入 ingest 计量点的 RecordBatch/frame 数。当前每个 batch 加 1；即使一个 batch 有很多行，也只增加 1。 |
| `wf_receiver_rows_total` | 接入行数 | counter | `source_name`；可能有 `source_type`、`machine` | `receiver/rows_total` | `wf_receive_total` | source 接入的累计行数。若能识别 machine，会按 source 与 machine 分组输出，并省略同 source 的无 machine 汇总序列，避免把汇总和分组重复相加；否则输出 source 汇总。 |
| `wf_receiver_decode_errors_total` | 解码错误次数 | counter | `source_name` | `receiver/decode_errors_total` | —（忽略） | 按 source 统计解码错误次数。每次解码错误加 1，不是错误行数。 |
| `wf_receiver_read_errors_total` | 读取错误次数 | counter | `source_name` | `receiver/read_errors_total` | —（忽略） | 按 source 统计读取错误次数。每次读取错误加 1。 |
| `wf_receiver_window_miss_total` | 无法映射到窗口的行数 | counter | `source_name`、`reason`；可能有 `source_type` | `receiver/window_miss_total`（含 source_type、reason） | —（忽略） | 因输入 stream tag 缺失或无法映射到 window schema 而跳过的行数。`reason` 当前包括 `unknown_stream_schema`、`missing_stream_tag_field`。数值按受影响行计，不是 miss 事件批次数。 |

## Router：路由

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_router_route_calls_total` | 路由调用次数 | counter | 无 | `router/route_calls_total` | —（忽略） | 调用路由处理的累计次数，通常对应一次输入 batch 的路由调用。 |
| `wf_router_delivered_total` | 成功投递次数 | counter | 无 | `router/delivered_total` | —（忽略） | 路由结果中成功投递的累计次数，按投递结果/batch 计，不是行数；逐窗行数看 `wf_window_append_total`。 |
| `wf_router_dropped_late_total` | 迟到数据丢弃次数 | counter | 无 | `router/dropped_late_total` | —（忽略） | 路由结果中被判定为迟到并丢弃的累计次数，按路由结果计，不等同于迟到行数；逐窗迟到行数看 `wf_window_late_total`。 |
| `wf_router_skipped_non_local_total` | 跳过的非本地订阅数 | counter | 无 | `router/skipped_non_local_total` | —（忽略） | 直接分发路径上跳过的非本地 subscriber 数量累计。它表示跳过项数，不是 source 行数。 |
| `wf_router_route_errors_total` | 路由失败次数 | counter | `source_name` | `router/route_errors_total` | `wf_route_errors_total` | 按 source 统计路由失败次数。 |

## Evictor：过期与内存驱逐

这些指标统计被移除的 **batch 数**（除 `sweeps_total` 外），不是行数。窗口级总驱逐数另见 `wf_window_evict_total`。

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_evictor_sweeps_total` | 驱逐扫描周期数 | counter | 无 | `evictor/sweeps_total` | —（忽略） | 驱逐器完成的扫描/驱逐周期数。 |
| `wf_evictor_time_evicted_total` | 按事件时间驱逐的批次数 | counter | 无 | `evictor/time_evicted_total` | —（忽略） | 按事件时间过期而移除的 batch 数。 |
| `wf_evictor_ingest_fallback_evicted_total` | 按接入时间兜底驱逐的批次数 | counter | 无 | `evictor/ingest_fallback_evicted_total` | —（忽略） | batch 没有有效事件时间、改按 ingest 时间兜底过期后移除的数量。 |
| `wf_evictor_stateless_reclaimed_total` | 回收的无状态窗口批次数 | counter | 无 | `evictor/stateless_reclaimed_total` | —（忽略） | `over = 0` 的无状态 window 中，消费者已确认完成后回收的 batch 数。 |
| `wf_evictor_memory_evicted_total` | 因内存压力驱逐的批次数 | counter | 无 | `evictor/memory_evicted_total` | —（忽略） | 因全局内存预算压力而驱逐的 batch 数。 |

## Threshold：动态阈值刷新

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_threshold_refresh_total` | 阈值刷新成功或失败次数 | counter | `result=ok` 或 `result=err` | `threshold/refresh_total`（label=ok/err） | —（忽略） | 动态阈值表达式的刷新结果数。成功与失败使用同名指标的不同 `result` 序列；数值不是后台任务运行轮数。 |

## Alloc：进程与分配器内存

只有宿主安装 allocator stats provider 时才会产生这 5 个指标。字节指标是进程级读数，不能直接与某个 window 的值视为同一口径。

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_alloc_current_rss_bytes` | 当前 RSS 字节数 | gauge | 无 | `alloc/current_rss_bytes` | —（忽略） | 当前 resident working set（已触碰的常驻工作集）字节数。 |
| `wf_alloc_peak_rss_bytes` | 历史峰值 RSS 字节数 | gauge | 无 | `alloc/peak_rss_bytes` | —（忽略） | 进程历史峰值 RSS 字节数。 |
| `wf_alloc_current_commit_bytes` | 当前已提交内存字节数 | gauge | 无 | `alloc/current_commit_bytes` | —（忽略） | 分配器当前保留的可读写/已提交字节数；不同分配器实现精度可能不同。 |
| `wf_alloc_peak_commit_bytes` | 历史峰值已提交内存字节数 | gauge | 无 | `alloc/peak_commit_bytes` | —（忽略） | 分配器历史峰值已提交字节数。 |
| `wf_alloc_page_faults_total` | 硬缺页累计次数 | counter | 无 | `alloc/page_faults_total` | —（忽略） | 进程累计硬缺页次数。 |

## Alert：告警管线与输出

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_alert_channel_send_failed_total` | 告警通道发送失败次数 | counter | 无 | `alert/channel_send_failed_total` | —（忽略） | 告警生产端向告警通道发送失败的次数；关闭通道等失败会计入。 |
| `wf_alert_sink_dispatch_failed_total` | sink 分发失败次数 | counter | 无 | `alert/sink_dispatch_failed_total` | `wf_alert_dispatch_failed_total` | sink 写入/分发返回错误的次数。 |
| `wf_alert_channel_full_total` | 告警通道满载次数 | counter | 无 | `alert/channel_full_total` | —（忽略） | 告警输出通道被观察为已满的次数。它反映背压事件，不等于丢失记录数。 |
| `wf_alert_channel_depth` | 告警队列深度 | gauge | 无 | `alert/channel_depth` | —（忽略） | 最近一次更新到的告警 sink 接收通道队列深度，单位为排队 batch 数，不是告警记录数。多 sink 共用该指标槽时读数是最近更新值。 |
| `wf_alert_append_failed_total` | 输出 batch 追加失败次数 | counter | 无 | `alert/append_failed_total` | —（忽略） | 将告警记录追加到列式输出 batch 时失败的次数。它发生在 sink 分发之前。 |
| `wf_alert_dispatch_total` | sink 分发尝试次数 | counter | 无 | `alert/dispatch_total` | —（忽略） | 已执行的 sink batch 分发尝试数；成功和失败尝试都会计入。它不是告警记录数。 |
| `wf_alert_no_sink_records_total` | 没有匹配 sink 的记录数 | counter | 无 | `alert/no_sink_records_total` | —（忽略） | yield 目标没有匹配 sink、因此无法路由的告警记录数。 |
| `wf_alert_drain_dropped_records_total` | 关闭时丢弃的队列记录数 | counter | 无 | `alert/drain_dropped_records_total` | —（忽略） | 关闭期间 drain 等待预算耗尽后，从 sink 队列丢弃的告警记录数。 |
| `wf_alert_escalate_failed_total` | error sink 转发失败次数 | counter | 无 | `alert/escalate_failed_total` | —（忽略） | sink 分发失败后，将失败 batch 转发到 error sink 也失败的次数。 |
| `wf_alert_append_nanos` | 输出 batch 追加耗时估算总量 | counter | 无 | `alert/append_nanos` | —（忽略） | 规则 worker 将 record 追加到列式 batch 所花时间的累计估算值，单位纳秒。耗时约每 64 条采样一次，再乘回 64；这是估算总时长，不是单条延迟。 |

## Alert：按规则统计

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_alert_emitted_total` | 规则输出记录总数 | counter | `rule_name` | `alert/emitted_total` | `wf_alert_emitted_total` | 该规则累计产出的输出记录数，是规则级权威总量。中间 pipeline 输出也计入；最终告警和中间输出不要与 sink dispatch batch 数混为一谈。 |
| `wf_alert_resolved_total` | resolved 输出记录数 | counter | `rule_name` | `alert/resolved_total` | —（忽略） | 生命周期状态为 resolved 的输出记录数，是 `emitted_total` 的子集。未配置 resolve 生命周期的规则通常为 0。 |
| `wf_alert_episodes_dropped_total` | 被丢弃的告警 episode 数 | counter | `rule_name` | `alert/episodes_dropped_total` | —（忽略） | 因实例数或内存上限而丢弃的 alert episode 累计数。episode 被丢弃不会伪造 resolved 记录。 |
| `wf_alert_emitted_detail` | 按机器和作用域拆分的抽样输出数 | counter | `rule_name`、`machine`、`scope_key` | `alert/emitted_detail`（含 machine、scope_key） | —（忽略） | 按规则、machine 和匹配作用域拆分的抽样输出记录计数。此值是抽样后的原始累计数，不乘回 64，因此不能当作精确总量；精确总量看 `wf_alert_emitted_total`。每个 `(rule, machine)` 最多跟踪 1024 个不同 scope。达到上限后，新 scope 会淘汰该 machine 上最久未再采样的序列；被淘汰序列停止导出，若之后再次被抽中则从 1 重新累计。每个导出周期会重复写出当前仍保留的全部 detail 序列。高基数规则要谨慎使用 `scope_key` 查询。 |

### `machine` 与 `scope_key` 的来源

这两个标签描述不同维度。`machine` 来自告警 `OutputRecord.machine_id`，通常由匹配事件的 `wp_src_ip`（代码中的 `MACHINE_ID` 字段）提供；若某类输入没有该字段，source 适配层可能补入该 source 配置的 id。若执行器最终仍拿到空 machine id，当前代码会以规则名兜底。它不是自动探测到的 TCP 对端 IP，除非输入字段或 source id 本身就配置成该地址。

`scope_key` 由规则的 `match` key 字段和值组成，不由 source 名称生成。例如规则以 `sip` 分组，输入行里的 `sip=10.0.0.1` 就会形成 `scope_key="sip=10.0.0.1"`。如果一条规则有多个 key，格式按 key 顺序写为逗号分隔的 `key=value`。

例如 source id 为 `10.0.0.8`，输入行包含 `wp_src_ip=10.0.0.8` 和 `sip=10.0.0.1`，规则按 `sip` 分组且该输出被抽中，则可能得到：

```json
{
  "__name__": "wf_alert_emitted_detail",
  "values": 1,
  "ts": 1798416000000,
  "instance": "40120",
  "type": "counter",
  "rule_name": "detect_sip",
  "machine": "10.0.0.8",
  "scope_key": "sip=10.0.0.1"
}
```

这里的 `machine=10.0.0.8` 标识事件/机器维度，`scope_key=sip=10.0.0.1` 标识规则分组值。两者可以由同一条输入数据带来，但 `scope_key` 也可能是其他 key（例如 `user_id`），而 machine 的取值规则仍是上面所述。

## Rule：规则执行与状态

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_rule_events_total` | 规则输入事件数 | counter | `rule_name` | `rule/events_total` | `wf_rule_events_total` | 送入该规则执行路径的输入事件/行累计数；衡量输入量，不代表匹配成功。 |
| `wf_rule_matches_total` | 规则匹配次数 | counter | `rule_name` | `rule/matches_total` | `wf_rule_matches_total` | 规则执行器完成 match 的累计次数；一条输入事件不一定产生一次 match。 |
| `wf_rule_instances` | 当前活跃规则实例数 | gauge | `rule_name` | `rule/instances` | `wf_rule_instances_total` | 当前活跃状态机实例数，按规则分片汇总。 |
| `wf_rule_memory_bytes` | 规则实例估算内存 | gauge | `rule_name` | `rule/memory_bytes` | —（忽略） | 规则活跃实例状态的估算内存字节数，按规则分片汇总；不是进程 RSS。 |
| `wf_rule_instances_rejected_total` | 被限制拒绝的实例或 key 数 | counter | `rule_name` | `rule/instances_rejected_total` | —（忽略） | 因规则 `max_instances` / `max_memory` 限制被拒绝创建的新增实例/key 累计量。 |
| `wf_rule_cursor_gap_total` | 规则读取窗口时的 cursor gap 次数 | counter | 自定义 `rule`、`window` | `rule/cursor_gap_total`（rule、window 字段） | —（忽略） | 检测到的 cursor gap 次数，说明该规则读取窗口时有数据因驱逐而不可用；这是 gap 次数，不是丢失行数。此指标使用 `rule`、`window` 标签字段，而不是 `rule_name`、`window_name`。 |
| `wf_rule_stats_over_limit_total` | stats 超限拒绝的行数 | counter | `rule_name` | `rule/stats_over_limit_total` | —（忽略） | stats 规则因状态内存 guard 超限而拒收的行数累计；新桶创建超限时的受拒数据会计入，已有桶仍可继续累计。 |

## Window：窗口状态与数据流

以下窗口指标以 `window_name` 区分。`memory_bytes` 与 mailbox 在途量可能统计到共享 Arrow 缓冲的重叠部分，排查内存时不要直接相加。

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_window_memory_bytes` | 窗口逻辑内容字节数 | gauge | `window_name` | `window/memory_bytes` | `wf_window_memory_bytes` | window 的逻辑内容字节数，用于窗口预算会计；不包括所有 Arrow bitmap/offsets 等实际分配开销。 |
| `wf_window_allocated_bytes` | 窗口实际引用 buffer 字节数 | gauge | `window_name` | `window/allocated_bytes` | —（忽略） | window 引用的 Arrow buffer 实际分配字节数，包含 bitmap、offsets 和容量舍入等开销。 |
| `wf_window_fanout_queued_batches` | fanout 当前排队批次数 | gauge | `window_name` | `window/fanout_queued_batches` | —（忽略） | 该 window 的 fanout 输出通道当前排队 batch 数。 |
| `wf_window_fanout_capacity_batches` | fanout 队列容量 | gauge | `window_name` | `window/fanout_capacity_batches` | —（忽略） | 该 window 的 fanout 输出通道配置容量，单位为 batch 数。 |
| `wf_window_mailbox_inflight_bytes` | mailbox 在途字节数 | gauge | `window_name` | `window/mailbox_inflight_bytes` | —（忽略） | 该 window mailbox 已占用的在途字节预算。它与 `memory_bytes` 可能重叠，不应简单相加。 |
| `wf_window_mailbox_budget_bytes` | mailbox 字节预算 | gauge | `window_name` | `window/mailbox_budget_bytes` | —（忽略） | 该 window mailbox 的字节预算容量。没有 mailbox 的运行模式可能保持为 0。 |
| `wf_window_window_capacity_bytes` | 窗口配置容量字节数 | gauge | `window_name` | `window/window_capacity_bytes` | `wf_window_memory_capacity_bytes` | window 配置的最大容量字节数，对应 `max_window_bytes`。名称中有两个 `window`，因为全名由 stage 和 name 拼接而成。 |
| `wf_window_rows` | 窗口当前行数 | gauge | `window_name` | `window/rows` | `wf_window_rows_total` | window 当前保留的行数。 |
| `wf_window_batches` | 窗口当前批次数 | gauge | `window_name` | `window/batches` | —（忽略） | window 当前保留的 batch 数。 |
| `wf_window_acked_lag` | 窗口消费确认延迟批次数 | gauge | `window_name` | `window/acked_lag` | —（忽略） | 消费完成进度与 window 最新序号之间的 batch gap；0 表示已追平。它不是简单的队列长度。 |
| `wf_window_append_total` | 追加到窗口的行数 | counter | `window_name` | `window/append_total` | —（忽略） | 累计追加到该 window 的行数；一次 batch 可增加多行。 |
| `wf_window_evict_total` | 从窗口移除的批次数 | counter | `window_name` | `window/evict_total` | —（忽略） | 从该 window 移除的 batch 数，包含报告中的窗口级驱逐原因汇总；不等于移除行数。 |
| `wf_window_lookup_truncated_total` | 被截短回看历史的批次数 | counter | `window_name` | `window/lookup_truncated_total` | —（忽略） | 因全局内存压力而被强制截短回看历史的 batch 数。 |
| `wf_window_missing_time_total` | 缺少有效时间戳的批次数 | counter | `window_name` | `window/missing_time_total` | —（忽略） | window 声明了 time 字段，但输入 batch 没有有效时间戳的 batch 数。 |
| `wf_window_late_total` | 窗口判定为迟到的行数 | counter | `window_name` | `window/late_total` | `wf_window_late_total` | 被该 window 判定为迟到的行数。可与 `wf_router_dropped_late_total` 对照，但两者单位和统计层次不同。 |

## 延迟分位数

所有这些指标均为 gauge，单位秒。分位数由固定桶估算；`p50`、`p99` 是两个独立指标名。全局 histogram 会输出全局序列，按规则采集的 histogram 会带 `rule_name`。

| 指标（当前 `__name__`） | 简单描述 | 类型 | 标签字段 | v2.22.0 原始记录（stage/name） | v0.27.0 VM 输出 | 单位与含义 |
|------|------|------|------|------|------|------|
| `wf_rule_scan_timeout_seconds_p50` | 规则 timeout 扫描耗时中位数 | gauge | `rule_name` | `rule/scan_timeout_seconds_p50` | —（忽略） | 该规则 timeout 扫描耗时中位数估算。 |
| `wf_rule_scan_timeout_seconds_p99` | 规则 timeout 扫描耗时 99 分位 | gauge | `rule_name` | `rule/scan_timeout_seconds_p99` | —（忽略） | 该规则 timeout 扫描耗时 99 分位估算。 |
| `wf_rule_flush_seconds_p50` | 规则 flush 耗时中位数 | gauge | `rule_name` | `rule/flush_seconds_p50` | —（忽略） | 该规则 flush 耗时中位数估算。 |
| `wf_rule_flush_seconds_p99` | 规则 flush 耗时 99 分位 | gauge | `rule_name` | `rule/flush_seconds_p99` | —（忽略） | 该规则 flush 耗时 99 分位估算。 |
| `wf_receiver_decode_seconds_p50` | 解码耗时中位数 | gauge | 无 | `receiver/decode_seconds_p50` | —（忽略） | Receiver 解码耗时中位数估算。 |
| `wf_receiver_decode_seconds_p99` | 解码耗时 99 分位 | gauge | 无 | `receiver/decode_seconds_p99` | —（忽略） | Receiver 解码耗时 99 分位估算。 |
| `wf_alert_dispatch_seconds_p50` | 告警分发耗时中位数 | gauge | 无 | `alert/dispatch_seconds_p50` | —（忽略） | 告警 batch sink 分发耗时中位数估算；失败分发也会完成一次耗时观测。 |
| `wf_alert_dispatch_seconds_p99` | 告警分发耗时 99 分位 | gauge | 无 | `alert/dispatch_seconds_p99` | —（忽略） | 告警 batch sink 分发耗时 99 分位估算。 |
| `wf_event_e2e_latency_seconds_p50` | 端到端延迟中位数 | gauge | 无 | `event/e2e_latency_seconds_p50` | —（忽略） | 事件时间到输出告警的端到端耗时中位数估算。该观测按约 1/64 输出采样。 |
| `wf_event_e2e_latency_seconds_p99` | 端到端延迟 99 分位 | gauge | 无 | `event/e2e_latency_seconds_p99` | `wf_event_e2e_latency_second_p99` | 事件时间到输出告警的端到端耗时 99 分位估算；同样基于抽样观测。 |

## 实现依据与边界

- 指标名、标签和 `counter`/`gauge` 类型来自 `crates/wf-runtime/src/metrics/records.rs`、`metrics/mod.rs`。
- 累计值、采样窗口和 window gauge 的采集来源见 `metrics/counters.rs`、`metrics/sampling.rs`、`metrics/alloc_stats.rs`。
- `machine`、`scope_key` 的生成链路见 `crates/wf-engine/src/alert/types.rs`、`match_engine/executor/rule_exec.rs`、`match_exec.rs`、`close_exec.rs`，以及 `crates/wf-runtime/src/source/mod.rs`。
- 版本映射按本仓 `v2.22.0` tag 的 `metrics/records.rs`、`metrics/counters.rs`，以及 wp-connectors v0.27.0 release commit `51071d3b87b0bbf23f073c0c6b197974aa4ee292` 的 `src/victoriametrics/exporter.rs`、`src/victoriametrics/wfusion_metrics.rs` 核对。
