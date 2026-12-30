# Changelog

All notable changes to wp-reactor will be documented in this file.

本文件记录面向使用者的变更（行为、DSL、公开 API、配置）；内部实现细节与测试计数不在此展开。段标题 = 版本号 + 发布日期，`-- latest` 仅用于尚未发布的版本。

## [2.24.0] — latest

### Added

- **运行时指标清单**：用户手册新增 `docs/user-guide/metrics-reference.md`，列出当前 monitor 样本的名称、`type`、标签和读取口径。

### Changed

- **自监控样本增加 `type`**：monitor 记录在 `__name__` / `values` / `ts` / `instance` 之外增加 `type`，取值为 `counter` 或 `gauge`。
- **monitor 计数改为进程累计**：`*_total`、`alert.append_nanos`、`alert.emitted_detail` 等 counter 的 `values` 为启动以来累计值，空闲窗口继续输出上次累计并只更新 `ts`。gauge 与直方图 `_p50` / `_p99` 仍导出当前值。counter 写出 `values` 时若超过 `i64::MAX` 则回绕到 0；gauge 超出时饱和到 `i64::MAX`。读取 `metrics.ndjson` 时应取同一序列最新值，不能对各窗求和。VictoriaMetrics 接入已累计的 `values` 时应使用默认 gauge。
- **`alert.emitted_detail` 改为有上限的常驻抽样明细**：按 1/64 抽样记录 `(rule, machine, scope_key)`，`values` 是抽样后的原始累计数，不乘回 64。每个 `(rule, machine)` 最多保留 1024 个 `scope_key`；达到上限后新 scope 会淘汰该 machine 上最久未再采样的序列。被淘汰的序列停止导出，若之后再次被抽中则从 1 重新累计。权威总量仍看 `alert.emitted_total`。每个导出周期会重复写出当前仍保留的全部 detail 序列，单周期体积上限约为 `1024 × machine 数 × 规则数`。

## [2.23.0] — 2026-12-21

### Changed

- **自监控改为标准样本**：全部 monitor 出口统一写入 `__name__` / `values` / `ts` / `instance` 记录。指标名为 `wf_{stage}_{name}`，同一批次共用 Unix 毫秒 `ts`，`instance` 为本进程 PID。

## [2.22.0] — 2026-12-18

### Added

- **缺失时间列与驱逐原因可观测性**：新增按窗口指标 `window.missing_time_total`、
  `evictor.ingest_fallback_evicted_total` 与 `evictor.stateless_reclaimed_total`；
  无有效时间戳批次首次出现时输出带窗名、声明时间列、`over` 与批次来源的 `WARN`，
  后续按 10 分钟节流并在重复告警时附带被抑制批次数。

### Changed

- **驱逐指标口径更精确**：`evictor.time_evicted_total` 现仅统计事件时间过期批次；
  摄入时间兜底回收与 `over = 0` 已消费批次回收改计入新增的拆分指标，不再混入时间驱逐。

### Fixed

- **缺失时间列 / 无状态 `over = 0` 消费窗口不再长期顶满内存并刷屏驱逐告警**：声明了
  `time` 列但入窗批次时间列全空时，未 pin 且已 ack 的批次超过 `over` 后按摄入时间兜底回收，
  并解除混合窗口的队头阻塞（lookback / D4 retention pin 窗口仍保持 fail-safe 保留）；
  `over = 0` 且存在消费者、无 lookback / D4 pin 的窗口按 `acked_floor` 静默回收已消费批次，
  无消费者输出窗行为不变。

## [2.21.0] — 2026-12-17

### Added

- **内置 UDP sink 支持**：升级 `wp-core-connectors 0.13`，迁入自有 UDP 输出
  （`kind = "udp"`，支持 `addr` / `port` / `fmt` / `send_buffer_size`）。每条记录发送一个
  独立 datagram，与 `tcp` / `syslog` / `file` 一致追加 `wp_oml_name` 元字段；运行期引擎与
  连接器模板生成均已注册。

### Changed

- **TCP/TLS sink 连接可靠性提升**：新增 `max_connection_age_secs` 按连接寿命主动重建连接
  （TLS sink 默认 24 小时、纯文本默认关闭），对端断链后自动退避重连，并启用 TCP keepalive
  缩短半开连接发现窗口。

## [2.20.0] — 2026-12-17

### Added

- **规则 `meta` 元数据保留至运行期**：`RulePlan` 新增 `meta` 键值映射，普通 / stats /
  pipeline 规则编译时保留规则级 `meta { ... }`（如 `description`、`mitre`、
  `contract_version`），供控制面与治理工具查询。
- **运行期规则目录查询**：`RuntimeControlHandle::rules()` 返回当前生效规则清单
  （名称、kind、输入/输出窗口、`yield_version`、`meta`、`rule_shards` 及
  `matches_total` / `instances` / `memory_bytes` / `emitted_total` 运行统计摘要）；
  热重载成功后自动刷新。新增的累计统计不随周期指标 drain，查询结果稳定。

### Changed

- **明确 `prometheus_listen` 仅作保留字段**：启动日志、`--metrics-listen` 帮助与文档统一说明
  当前不会监听 HTTP `/metrics` 端口，指标通过 `[metrics.monitor]` sink 导出，避免日志误导。

## [2.19.0] — 2026-12-17

### Added

- **动态阈值支持后台定时刷新**（`[runtime] thresholds_refresh`）。daemon 模式下按配置周期
  （带 ±10% 抖动、单 key 失败退避）异步刷新外部存储中的阈值，修改 Redis 阈值后无需重启
  `wfusion` 即可在一个刷新周期内生效（含 `hysteresis` 派生恢复线）。刷新失败或返回非法值时
  保留上次有效阈值并输出告警与 `threshold_refresh_total{label=ok|err}` 指标；使用
  `thresholds_snapshot` 或 `batch/replay` 时保持离线确定性，不启动后台刷新。热重载应用后
  会同步刷新表达式集合并对既有槽位做一次增量刷新。
- **并行 sink 按 worker 独立连接并发写出**。配置为 `parallel` 的可并发 sink（TCP / Syslog /
  Kafka / HTTP 等）现在为每个消费 worker 建立独立句柄，避免所有外部 I/O 串行在单个锁后面；
  文件等串行 sink 仍保持单共享句柄与最后一个 worker 退出时才停止的语义。组级限流按句柄数均分。

### Fixed

- **零方差基线不再吞掉突增**（`baseline_dev`）：历史基线 σ≈0 时，若当前值偏离 μ 会按
  `baseline_history_sigma_floor`（默认 `1e-9`，可配置）给出非零 z-score，不再静默返回 0。
  同时支持 `baseline_dev(entity, metric, value, event_time)` 显式时间表达式，3 参形态按窗口
  schema 声明的时间字段做相位折桶；开启相位但窗口未声明时间字段时启动期输出 `WARN`。
- **回看窗口历史不再早于 `over` 被静默截断**：`Inner`/`Anti` join 右窗与 `window.has()`
  目标窗会注册回看保护，容量驱逐保留 `over` 范围内的已 ack 历史。全局 `max_total_bytes`
  压力下如需强制截断，会按窗口与受影响规则输出 `WARN` 并计入
  `window_lookup_truncated_total`；显式保留 pin 的数据仍受保护。

### Changed

- `[runtime] executor_parallelism` 现为废弃兼容键：配置时输出迁移告警并被忽略，请使用
  `rule_shards`；`[runtime]` 表启用未知键拒绝，拼写错误会在启动/校验阶段明确报错。

## [2.18.0] — 2026-12-17

### Added

- **`[project_remote]` 支持私有 HTTP(S) 仓库认证**：可配置 `username` 与 `password`
  （Gitea access token 可作为 password，`token` 为别名）；双仓库模式下 `models` /
  `infra` 组可逐字段覆盖顶层凭据。凭据只通过 git2 凭据回调传递，不会写入 remote URL、
  序列化输出或 `Debug` 日志；配置中的 `${SEC_*}` 占位符可通过受保护的
  `.wfusion/sec_key.toml`（兼容 `.warp_parse/sec_key.toml`）注入。
- `ConfigVarContext` 加载 orion-sec 受保护字典，并为 `Debug` 输出增加 `SEC_*`
  与 URL 内嵌凭据脱敏；新增 `expand_string` 公共 API 用于单个字符串的变量展开。

## [2.17.1] — 2026-12-12

### 维护

- **升级 `wp-model-core 0.10.3`**：`Value::Time` 现在可携带时区偏移。
  告警时间字面量仍沿用旧口径归一到 UTC 墙钟，行为不变；本次修复新依赖组合下的编译失败。

## [2.17.0] — 2026-12-11

### Added

- **`resolve ... hysteresis 10%` 现在支持运行期阈值**。迟滞糖只需要「阈值可机械
  缩放」，与它是不是字面量无关，所以外置阈值也能直接用糖写法，不必再手写显式
  `resolve { ... }` 块手工镜像条件：

  ```wfl
  let th = to_int(external("wf_rule_threshold", "host_disk_busy:WARNING"))
  match<s.host:5m:fixed> {
      on event { s.busy_percent | avg > th; }
      resolve after 10m hysteresis 10%   // 恢复线 = th * 0.9，编译期生成
  }
  ```

  常量写法（`let TH = 8` 或 `>= (4 * 2)`）也修好了：它们过去会被误拒，现在与字面量
  完全等价（编译期算出 `7.2`，行为与引入动态阈值前逐字节一致）。

### Fixed

- **动态恢复线会读到触发线的值**（迟滞失效 / 提前恢复）。`resolve` 为省 per-event
  成本复用事件步的累加器，因此恢复条件拿到的是**触发线**的槽位；`resolve ... wall`
  的扫描路径同样受影响。现在恢复线按自己的阈值表达式解析槽位。
- **batch/replay 回放 `resolve` 时“有 firing、0 resolved”不再静默**。EOS 收尾丢弃
  活动 episode 的日志从 `debug` 升到 `info`，并在消息里直接给出排查指引——这是设计
  行为（关闭 ≠ 恢复），不是规则错误。

### Changed

- `wfl explain` 在 `hysteresis` 形态下会展开动态恢复线（`expanded recovery line`），
  否则从输出里看不出恢复线来自外部服务。

## [2.16.0] — 2026-12-10

### Added

- **阈值可以来自外部服务（运行期阈值）**。匹配步骤的阈值不再只能是字面量：用规则级 `let`
  绑定 `external(...)` 的返回值，运营在页面（Redis）改数字后，引擎按新值判定，不必改规则重发布：

  ```wfl
  rule host_disk_busy {
      events { s : metrics_events }
      let th = to_int(external("wf_rule_threshold", "host_disk_busy:WARNING"))
      match<s.host:5m:fixed> {
          on event { s.busy_percent | avg >= th; }
      } -> score(70.0)
  }
  ```

  阈值在启动时取一次并注入判定侧，**判定热路径不访问外部服务**（跑 1000 个事件，
  `external()` 调用次数为 0）；取不到值即启动失败，不会出现“空阈值”静默不告警。
  与引擎侧 `resolve` 正交：同一条规则可以同时用外置触发线与外置恢复线。

- **`--threshold-snapshot` / `[runtime] thresholds_snapshot`**：用一份
  `{"<service>|<arg>": 数值}` 的 JSON 固定全部动态阈值，录制与回放看到同一组值；
  文件缺 key 直接启动失败（不做静默回退）。

### Notes

- 阈值位置**内联** `external()` 不支持，必须经 `let` 绑定（报错会给出可照做的改法）。
- `[runtime] thresholds_refresh` 目前只告警、尚未启用定时刷新（下一版）：本版改阈值需重启进程。
- 热更新（reload）会补装新增/改名的动态阈值；取不到时记 warn，不阻断配置下发。

## [2.15.1] — 2026-12-10

### Changed

- **sink filter 文件可以写注释了**（随 `wp-sink-filter 0.1.1`）：`.cond` 里以 `#` 或
  `//` 开头的整行（允许前导空白）与空行会被忽略，filter 文件可以自解释：

  ```text
  # 恢复事件单独走这个 sink
  $__wfu_status == chars(resolved)
  ```

  只剔**整行**注释：字面量里的 `#` / `//`（`chars(#tag)`、`chars(http://a/b)`）原样
  保留；行内尾注释仍不支持（`#` 可能是字面量的一部分，不猜边界）。只有注释、没有
  表达式的文件报 `Empty`，与其他空文件一样属于启动失败。

### Fixed

- **表达式行带缩进时不再解析失败**：`SinkFilter::parse` 现在先剥注释再 trim，
  `.cond` 里缩进对齐的写法可以直接用。

## [2.15.0] — 2026-12-10

### Added

- **sink 过滤器：把 firing 与 resolved 分到不同 sink**。`[[sink_group.sinks]]` 新增
  `filter`（指向一个 filter 表达式文件的路径，相对 work root 或绝对路径）与
  `filter_expect`（默认 `true`）。同一条规则产出的告警事件流，可以按
  `$__wfu_status == chars(firing)` / `chars(resolved)` 分别投递到告警事实表与恢复通知
  两个 sink，不需要在规则层多 yield，也不需要消费侧再按字段分流。

  ```toml
  [[sink_group.sinks]]
  connect = "kafka_firing"
  filter = "filters/firing.cond"

  [[sink_group.sinks]]
  connect = "notify_recovery"
  filter = "filters/resolved.cond"
  ```

  支持的表达式与 wp-motor（warp-parse）共用同一份实现（`wp-sink-filter`）：
  `$field <op> <literal>`、`&&` / `||` / 括号、`isset($field)`；字面量
  `chars` / `symbol` / `int`（`digit`）/ `float` / `ip` / `bool` / `time`。

### Changed

- **filter 在 `fields` 投影与 `wf_meta_disable` 之前求值**：被 `fields` 裁掉、被
  `wf_meta_disable` 屏蔽的 `__wfu_*` 字段仍然可以参与判定。
- **filter 配置错误 = 启动失败**：文件缺失、为空、语法错误都会让 bootstrap 直接失败，
  而不是静默降级成「投递全部」。理由是一旦 filter 失效，恢复通知会混进告警表，
  属于静默错投，比启动失败更危险。
- 过滤后为空的批次不再触达 sink（避免文件 sink 建出空文件）。

### 不支持的组合

- `filter` 配在 payload-blind sink（`blackhole` / `discard` / `devnull`）上：启动期报错，
  因为这类 sink 不物化记录，filter 无从求值。
- `filter` 配在走原始字符串投递（`send_str`）的 sink 上：调用期报错，不静默放行。

## [2.14.1] — 2026-12-09

### Changed

- **`wfl explain` 行为不变，补齐测试与注释**：新增 resolve / severity 渲染的精确 match block
  断言、`info`（level 0）/ 小数阈值 / `==` 比较符用例，以及 `hysteresis + wall` 组合用例；
  修正 explain 结构字段注释（`steps` 在 hysteresis 形态会填展开谓词、`severities` 是声明顺序）。

### Docs

- `docs/design/alert-lifecycle-design.md` 新增 §16.6：B9 firing / resolved 分流的 sink filter
  方案（采用共享 `wp-condition` / `wp-sink-filter` crate），包含落点、测试计划、发布顺序与验收标准。

## [2.14.0] — 2026-12-09

### Added

- **`wfl explain` 渲染告警生命周期**：现在会显示 `resolve`（`after`、时钟
  `event | wall`、`emit once | every`，以及 `hysteresis` 百分比或显式恢复条件）与
  `severity` 分档（档位名、全局级别、绑定标签、比较与阈值）。未声明
  `resolve` / `severity` 的规则输出保持不变；彩色与非彩色（管道）两条输出路径均已覆盖。

## [2.13.1] — 2026-12-09

### Fixed

- **分档忽略无数据分支**：`severity` 引用的分支本次没有被喂入时（多分支 `||`），不再用
  `Min/Max` 的 ±INF 哨兵或 `Avg/Count` 的 0 产出假档位；无数据一律跳过。
- **fire 行没有档位时，首次进入档位也发升级**：触发线低于最低档阈值时，首条 firing
  不带 `severity`；之后首次满足某档，现在会（在 `emit once` 下也）产出一条 `escalate`
  （旧档缺失，不带 `__wfu_prev_severity`）。升级判定改用显式的 `escalated` 标记，
  不再依赖“是否有旧档”。

### Tests

- 补充分档用例：忽略无数据分支、声明顺序不影响取最高全局级别、无档位 fire 后的首次
  升级、解析 `==`/`!=` 与缺 `when` 报错。
- 文档：`wfl-design.md` §12.13 补 RL12–RL15（分档语法/词表/只升不降/事件路径限制）。

## [2.13.0] — 2026-12-09

### Added

- **值分档新增全局级别 `__wfu_severity_level`**（`info=0 < warning=1 < critical=2`）：
  档位名现在映射到**产品词表**的全局序数，跨规则可比（排序、`critical inhibits warning`、
  按实体取最高级）。规则可只声明子集（如只用 `warning`/`critical`），级别仍按词表落值。
  词表在 `wf-lang::severity::SEVERITY_SCALE`，是产品默认、不进入引擎语义。
- `yield` 可引用 `@__wfu_severity_level`。

### Changed

- **档位选择改为「满足的最高全局级别」**（之前是声明顺序的最后一条）；建议按级别从低到高书写。
- **未知档位名报错**（如 `severity urgent`）：词表为 `info < warning < critical`。

## [2.12.2] — 2026-12-09

### Fixed

- **resolved 行上的 `score(<label>)` 不再丢记录**：resolved 是收口事件，触发步累积器已
  reset，动态 score 原先会求值成非数值并丢弃恢复记录。现在引擎把 episode 的峰值度量
  注入档位标签，`score(<label>)` 在 `fire` / `escalate` / `resolve` 三行都可求值
  （resolved = episode 峰值，与 `__wfu_alert_value` 同值）。`__wfu_score` 仍 clamp 到
  `[0,100]`——要原始度量值用 `__wfu_alert_value`。

## [2.12.1] — 2026-12-09

### Fixed

- **`emit every` 的逐窗心跳报 episode 最高档**：值分档规则使用 `emit every` 时，后续窗口
  即使指标回落到更低档位，`__wfu_severity` 也保持 episode 达到过的最高档（与 `emit once`
  的“只升不降”一致），避免消费侧把心跳误读成降级。

## [2.12.0] — 2026-12-09

### Added

- **WFL 值分档 `severity`：同一条告警按指标值分级，升级不换身份**。在 `match` 块内、`resolve` 之后按从低到高声明档位：
  ```wfl
  match<host:1m:fixed> {
      on event { cpu: m.cpu | avg >= 80; }
      resolve after 5m hysteresis 10%
      severity warning  when cpu >= 80
      severity critical when cpu >= 90
      emit once
  } -> score(80.0)
  ```
  - `<label>` 必须是 `on event` 分支标签，度量值取该分支聚合（`avg/sum/count/min/max`）；阈值是数值字面量（可负）。
  - 命中时取「最后一条满足」的档位（最高档）；档位**只升不降**，升级即使 `emit once` 也会发一条 `escalate`。
  - 分档需配合 `resolve`；当前仅支持事件路径规则（不支持 `on close` / `and close`）。
- **告警生命周期契约新增 4 个字段**（仅配置 `severity` 的规则输出；未配置的规则逐字节不变）：
  - `__wfu_severity`：当前档位名；
  - `__wfu_prev_severity`：升级前档位（仅 `escalate` 行）；
  - `__wfu_alert_event`：`fire` / `escalate` / `resolve`；
  - `__wfu_alert_value`：**告警得分**（判定档位的度量值；resolved 为 episode 峰值）。
- `yield` 可引用 `@__wfu_severity` / `@__wfu_prev_severity` / `@__wfu_alert_event` / `@__wfu_alert_value`。
- 分档**不进入指纹**：firing / escalate / resolved 共用同一个 `__wfu_episode_id`。

## [2.11.1] — 2026-12-08

### Fixed

- **`&&` step 的“未喂入分支”不应判失败**：`on event { a && b }` 求值时，若某个事件不喂某分支（别名不匹配 / `&&` guard 为假 / `distinct` 去重），现在用该分支**已有的累积状态**判定，而不是直接把整个 step 判为不满足。修掉了“重复样本让区间告警误判不命中”“不同 source 的 AND 分支互相干扰”两个问题。
- **explain 把 `&&` step 渲染成 `||`**：现已按 `combine` 输出 `&&` / `||`。
- **防御：close/resolve 求值读取缺失的分支状态不再 panic**（checker 已镜像分支数，此处仅对异常/外部构造的 plan 兜底）。

### Added

- **checker 警告：多分支显式 `resolve` 与触发用了相同的 `&&`/`||` 组合**。恢复条件是触发的补（`&&` 的补是 `||`），同组合很可能是忘了取补，给一条非阻塞 warning。
- 补充测试：区间均值跨事件累积命中、`distinct` 去重不打断 AND、不同 source 的 AND 分支各自累积、AND 恢复条件正向路径、`||` 触发 + `hysteresis` 展开为 `&&` 补步、explain 的 `&&` 渲染、引擎层区间迟滞死区/恢复 e2e。

## [2.11.0] — 2026-12-08

### Added

- **WFL 支持同一 step 的多谓词 `&&`（区间 / AND 触发条件）**：`on event` 里分号是**时序阶段**、`||` 是**或**，都表达不了「同一窗口的均值同时满足上下界」。现在同一步的两个谓词可用 `&&` 连接：
  ```wfl
  match<host:1m:fixed> {
      on event { m.cpu | avg >= 0.80 && m.cpu | avg < 0.90; }
      resolve after 5m { m.cpu | avg < 0.80 || m.cpu | avg >= 0.90; }
  }
  ```
  `&&` step 是**单阶段**：所有分支在**同一事件**上同时成立才算命中（不是先满足 A 再等下一个事件满足 B）。每个分支仍各有自己的累积器；`StepData`/yield 取首个满足分支的度量（区间场景各分支度量相同）。同一 step 内 `||` 与 `&&` 不允许混用。
- **`hysteresis` 支持多谓词区间**：`on event { x | avg >= lo && x | avg < hi; }` + `resolve after 5m hysteresis 10%` 会机械展开为 `x | avg < lo*(1-h) || x | avg >= hi*(1+h)`——逐分支翻转比较符/缩放阈值，并把组合方式取补（`&&` 的补是 `||`）。
- **显式 `resolve` 块可与 `&&` 触发步镜像**：触发是 `&&`、恢复写 `||`（补）即合法（仍按位置镜像 source/field/guard/transforms/measure，只有比较符/阈值可不同）。

### Notes

- 有 `&&` guard 的分支不适用于 `hysteresis`（checker 报错），改用显式 `resolve` 块。
- 链式 `chain`/`seq` 步仍为单分支；`&&` 只用于单 stage 的 `on event` / `resolve` / `close` 块。
- 设计说明见 `docs/design/alert-lifecycle-design.md` §16.4。

## [2.10.3] — 2026-12-08

### Fixed

- **`resolve` + `on close` / `and close` 的规则命中行现在带 episode 身份**：这类记录的命中由 close 路径产出（事件路径不开场），2.10.2 只让 resolved 带身份，firing 行仍是“无主告警”——消费侧拿不到 `__wfu_episode_id`，无法把恢复通知配到对应告警上。现在命中行通过新增的 `CloseOutput.episode_start` 带上 episode 起点，发射侧写出与 resolved **同一个** `__wfu_episode_id` / `__wfu_episode_start_time`（firing 仍不带 `__wfu_episode_end_time`）。`emit once/every` 在 close 路径仍无法判定，逐窗行为不变。

### Tests

- close 形态命中行带 episode 起点（CEP 层）；引擎层 `and close` + `resolve` 的 firing 行 `__wfu_status=firing` 且与后终 resolved 同一 `episode_id`；行式/列式落盘形状一致。

## [2.10.2] — 2026-12-08

### Fixed

- **`resolve` + `on close` / `and close` 的规则重新能恢复**（2.9.0 引入的回归）：该形态的命中记录由 close 路径产出、事件路径不开场，而 2.9.0 把 close 路径改成“只刷新”后，episode 永远不会被建立 → 永不产出 resolved，`__wfu_*` 字段也不出现。现在 close 路径会在首次命中时**补建** episode（不重复计拒收）。注意：这类规则的 firing 行在当时仍不带 episode 身份（2.10.3 已补齐），与 `emit` 不适用于 close 规则的 warning 一致。
- **batch 关机排空屏障的会合超时降级**：某个任务异常导致会合等不到时，不再每轮都等满 10s（否则关机时长放大成 `轮数 × 10s`），首次超时后后续轮次直接通过并打 warn。

### Tests

- 补齐回归用例：close 形态 episode 开场/恢复、close 形态容量拒收只计一次、限速不消耗 `emit once` 额度、墙钟恢复释放跳分片账本、会合超时降级、行式与列式落盘逐字段一致、legacy 记录无生命周期字段。

## [2.10.1] — 2026-12-08

### Fixed

- **batch 模式下「规则 → 中间窗 → 规则」链路不再静默丢行（#140 B11）**：上游规则经 `yield` 写入中间窗后，下游规则在 batch 回放里会读到 0 行（daemon 正常）。根因是 batch 结束时会同时 cancel 所有 rule task，下游可能在上游 `flush_pipes` 把中间行写进窗口之前就退出。现在 batch 关机按**中间窗链路最长跳数**跑多轮（每轮处理输入 + `flush_pipes` 后会合），下游能读到上一轮上游 relay 的行；daemon 模式不启用该屏障，关机行为不变。告警建在 `*_enriched_feed` 这类中间窗之上的场景，CI 现在可以直接用 `wfusion batch` 回归。

### Notes

- 无中间窗的规则：关机轮数为 1，与修复前一致；额外开销是一轮空窗 pull（微秒级）。
- 设计说明见 `docs/design/graceful-shutdown.md`（§ 批量模式关机排空屏障）。

## [2.10.0] — 2026-12-08

### Added

- **WFL 新增 `resolve after <dur> wall`：恢复时长用处理墙钟度量**。默认仍是事件时间（可重放/可对拍），尾部加一个 `wall` 即改为墙钟：
  ```wfl
  resolve after 5m wall                    // 回落之后实体停报也能到点恢复
  resolve after 5m hysteresis 10% wall     // 回落条件与墙钟可叠加
  ```
  语义是**同一个回落条件、换一把尺子**：只把 `after` 从事件时间换成墙钟，因此“指标回落 → 实体停报”能恢复；而“从未观察到回落就停报”**仍然不会**报成恢复（停报是另一类告警）。墙钟到点的恢复由周期扫描（`scan_timeouts`）输出，不依赖新事件到达。
- **`episode` 不再因实体停报而永久挂着**：上述墙钟规则在回落之后即使完全没有新数据，也会在 `after` 后产出 `resolved`。

### Changed

- **声明 `resolve` 的规则改走行式发射路径**（`match_plan_columnar_safe` 对 resolve 规则返回 false，与 close 侧同口径）：列式直写不写生命周期列，走列式会让 firing 记录丢掉 episode 身份。告警规则体量小，换正确性。

### Breaking

- **`wf_lang::ast::ResolveClause` 与 `wf_lang::plan::ResolvePlan` 新增 `clock: ResolveClock`**（新公开枚举 `wf_lang::ast::ResolveClock { Event, Wall }`）。`ResolvePlan` 已 `impl Default`，下游可用 `..Default::default()` 补齐；不写 `wall` 的规则行为完全不变。
- **`wf_cep::cep::CepStateMachine` 新增 `scan_wall_resolved(now_wall_nanos) -> Vec<CloseOutput>`**：墙钟恢复扫描。自行驱动 CEP 的调用方（不经过 `wf-runtime`）需要周期调用它，否则 `wall` 规则只会等到下一次窗口收口才可能恢复。

### Notes

- `wall` 会让规则不可确定性重放，checker 会给 warning；这类规则不应进 `wfgen` oracle 对拍（与 `scan_timeouts` 同源的非确定性）。
- 未注入处理墙钟（纯事件时间驱动 / 单测 / oracle）时不做墙钟判定，事件路径输出不变。

## [2.9.0] — 2026-12-08

### Added

- **WFL 新增 `emit once | emit every`：一个 episode 内发几条告警**。写在 `resolve` 之后，只能与 `resolve` 同现：
  ```wfl
  match<host:30s:fixed> {
      on event { m.cpu | avg >= 80; }
      resolve after 2m hysteresis 10%
      emit once     // 默认：一个 episode 只发一条 firing
  }
  ```
  告警的语义是“一条告警开始/结束各一次”，稳态下每窗口重发一条 firing 属于噪音：重复通知（`repeat_interval`）是消费侧策略，引擎只负责“开场 / 收场”。需要逐窗心跳的规则显式写 `emit every`（2.8.x 行为）。带 `on close` / `and close` 的规则不适用（命中由 close 路径产出，checker 会给 warning）。
- **告警 episode 在首个命中时就建立**，因此 firing 记录（而不只是 resolved）也能带上 `__wfu_status` / `__wfu_episode_id` / `__wfu_episode_start_time`；`yield` 里的 `@__wfu_status` 在 firing 行上求值为 `"firing"`。

### Changed

- **声明 `resolve` 的规则：firing / resolved 共用同一个 `__wfu_episode_id`**（D8 修订）。消费侧可以直接按 id 1:1 配对告警与恢复，不必再靠 `(rule, entity)` 推断：引擎重启、`emit every` 的重复 firing、sink 重试乱序下都不会配错。`__wfu_episode_end_time` 仍然只给 resolved（不猜 `endsAt`）。未声明 `resolve` 的规则输出逐字节不变。
- **稳态 firing 数量下降**（`emit once` 默认）：同一条告警不再每窗口刷一条记录。依赖“每条命中都有一条记录”做计数的看板需改用 `alert.resolved_total` 或改 `emit every`。
- **episode 容量拒收只计一次**：`max_instances` 拒收计入 `alert.episodes_dropped_total` 的时机从“窗口收口”改为“首次命中”，同一窗口不再重复计数。

### Breaking

- **`wf_lang::ast::ResolveClause` 新增 `emit: FiringEmit`**，**`wf_lang::plan::ResolvePlan` 新增 `emit: FiringEmit`**（新公开枚举 `wf_lang::ast::FiringEmit { Once, Every }`）。直接构造这两个结构体的下游需补 `emit`（`ResolvePlan` 已 `impl Default`，可用 `..Default::default()`）。
- **`wf_cep::cep::MatchedContext` 新增 `episode_start_time_nanos: Option<i64>`**：直接构造该结构体的下游需补 `episode_start_time_nanos: None`。

## [2.8.1] — 2026-12-08

### Changed

- **停机 / EOS / reload 收尾不再合成恢复（`resolved`）事件**：收尾时不再有数据，不等于指标已经回落——把「关闭」报成「恢复」会给消费侧送假通知（#140 B10：宁可少报，也别错报）。收尾只丢弃仍在打开的告警 episode，恢复通知统一交给消费侧看门狗（`resolve_timeout`）兜底。正常工作流里的恢复不受影响：episode 状态仍由**完整到期窗口**推进，`alert.resolved_total` 只统计真实回落。
- **`close_all` 收尾不推进告警生命周期**：残缺的尾部窗口（事件只到了一部分）里的低计数/低均值分不清「指标回落」与「数据没到」，不作为恢复证据。

### Breaking

- **`wf_cep::cep::CepStateMachine::drain_resolved_episodes` 移除**，替换为 `discard_open_episodes() -> usize`：清空 episode 表并释放跨分片 episode 账本，**不产生任何输出**，返回被丢弃的条数（用于日志/指标）。调用它的下游（`wf-runtime` 收尾路径、内联测试 DSL、`wfgen` oracle）已同步改完。

### Notes

- 停机时若有未恢复的告警被丢弃，`debug` 日志会打 `alert episodes discarded at flush (no resolved emitted)`，便于确认「没有恢复通知」是预期行为而非漏发。

## [2.8.0] — 2026-12-07

### Added

- **告警恢复事件（`resolve`）**：`match` 块内可声明 `resolve after <dur> { ... }` 或 `resolve after <dur> hysteresis <pct>%`。引擎按「规则 + 实体」维护告警生命周期，条件回落到恢复门槛且持续满足 `after` 后，在**同一条告警身份**上输出一条恢复记录，用于「告警结束/指标回落时再推一条通知」。不需要新增反向规则，因此不会翻倍规则与通知配置，也沿用现有降噪与限速。
- **恢复记录契约字段**：恢复记录携带 `__wfu_status="resolved"`、`__wfu_episode_id`（16 hex）、`__wfu_episode_start_time`、`__wfu_episode_end_time`；普通告警记录保持原有字段集（缺省即 firing，旧消费侧无需改动）。`yield` 中可引用 `@__wfu_status` / `@__wfu_episode_*`。
- **新指标 `alert.resolved_total` / `alert.episodes_dropped_total`**：恢复发射数，以及因容量上限被拒收的告警 episode 数（分片规则按规矩求和）。
- **内联测试 DSL 支持生命周期断言**：`expect { hit[i].status == "firing"/"resolved"; }`；`close_trigger = eos/flush` 时对仍在打开的 episode 收尾。

### Changed

- **告警 episode 上限跨分片共享**：`limits.max_instances` 对告警生命周期 episode 的上限改为**跨分片总量**（此前每分片各占一份，总数可达 N 倍）。容量不足时拒收新 episode 并计入 `alert.episodes_dropped_total`，**不伪造**恢复事件（由消费侧看门狗兼容）。
- **`resolve` 的恢复判定使用事件时间**：按首个不成立窗口起算，连续不成立达到 `after` 才恢复；窗口内再次命中会重置计时。无事件到达的窗口不创建实例，因此「实体停报」不会被判为恢复。

### Breaking

- **`wf_lang::plan::MatchPlan` 新增 `resolve: Option<ResolvePlan>`**，**`wf_cep::cep::CloseOutput` 新增 `resolved: Option<EpisodeResolution>`**，**`wf_engine::alert::OutputRecord` 新增 `lifecycle: AlertLifecycle`**（新公开类型 `AlertStatus` / `AlertLifecycle` / `EpisodeResolution`）。直接构造这些结构体字面量的下游需补对应空值（`resolve: None` / `resolved: None` / `lifecycle: Default::default()`）；空值语义与 2.7.x 完全一致，不写 `resolve` 的规则输出逐字节不变。

### Notes

- `resolve` 当前仅支持 `:fixed` 窗口的单 stage `match` 规则，且与 `on event<accu>`、`conv`、管道 stage 互斥；显式 `resolve { ... }` 步骤必须与 `on event` 结构镜像（仅比较符与阈值可不同）。

## [2.7.0] — 2026-11-15

### Added

- **新指标 `rule.instances_rejected_total`**：被 `limits.max_instances` / `limits.max_memory` 拒收的新 key 累计数（按规则维度）。上限生效后是静默丢检测（新 key 不再建实例 → 配对失败），此前没有任何信号可供告警，只能从告警量下降间接猜测。分片规则每个 shard 只上报本地增量，各分片求和即为真实总量。

### Changed

- **`rule.memory_bytes` 恒有值**：此前仅当规则配置了 `limits.max_memory` 才维护每实例内存估算，其余规则该指标为 0，导致内存问题排查时无法从指标侧看到实例状态占用。现改为始终维护（每事件开销仍由既有摊还门控约束）。依赖「未配 limits 时该指标为 0」做判定的告警 / 看板需相应调整。
- **CEP 实例内存大幅下降（线上 OOM 修复）**：实例内每个被引用字段原建一条 1024 条上限的值序列，包括 `s.http_url` 这类只读末值的普通投影、`first(b.body)` 这类只要首值的引用。现按用途分类存储——普通投影 / `last` 只留 1 个槽，`first` 只留首值 1 个槽，只有 `collect_*` / `stddev` / `percentile` / 对字段求值的 `min·max·sum·avg·count` 才保留有界序列。线上规则实测单实例 59.4 KB，预估降至 8–12 KB 量级。语义不变：裁剪后首值仍被钉扎，`first()` 结果不受影响。
- **字段序列新增 64 KiB 字节上限**：在原有 1024 条之上再按字节封顶，避免 `collect_list(body)` 这类大值收集只按条数封顶仍涨到几十 MB。预算至少保留 1 个值（不做裁剪丢数据）。L3 收集值（`collected_values`）同步补对称的字节上限。

### Breaking

- **`wf_lang::plan::MatchPlan` 新增公开字段 `field_modes`**（`HashMap<String, HashMap<String, FieldMode>>`，新公开枚举 `wf_lang::plan::FieldMode`）。引擎内部经编译器产出计划，不受影响；直接在代码里构造 `MatchPlan` 字面量的下游（如 `wfgen` 的 datagen / oracle 测试）需补 `field_modes: Default::default()`。空表语义 = 全部按 `FieldMode::Series` 存储，与 2.6.x 行为一致。

## [2.6.1] — 2026-11-05

### Changed

- **`wp-core-connectors` 0.10 → 0.11**：接入上游文件 sink 的容量滚动与历史归档压缩（`max_size` / `max_rolls` / `roll_compress`，仅文本协议 `protocol = "txt"` 生效），并随之升级 `zip` 9.x / `zstd` 0.14，消除 RUSTSEC-2026-0367 / 0368 / 0369 与 0391 / 0398 / 0403。`max_size` / `max_rolls` / `roll_compress` 随 connector 参数透传到引擎内置的 file sink，无需引擎侧改动。

## [2.6.0] — 2026-10-13

### Added

- **WFL 新增 `to_int(x)`：数字字符串转精确整数（warp-fusion#109）**：把数字字符串字段（如 `"6"`、`"1036"`）转成整数，可直接用于数值比较与运算（`to_int(s.count) >= 3`），不必再用 `regex_match` 模拟数值范围。空串 / 非数字 / 非整值（`"6.5"`）/ 缺失 → null（条件不成立）；参数已是整数或整值浮点则转换。guard、`yield` 等位置均可用；两个求值器（CEP / 引擎）与 checker 均已接入。

### Fixed

- **WFL `case` 的 subject 缺失或为 `null` 时改走 `_` 默认分支（warp-fusion#110）**：此前 subject 求值为 null（字段缺失或显式 null）会直接短路成空值，导致 `case e.severity { "high" => "HIGH", ..., _ => "UNKNOWN" }` 在 severity 缺失时得 `""` 而非 `"UNKNOWN"`。现将「subject 缺失/为 null」视为所有模式均不命中，落入 `_` 默认分支；未写 `_` 时仍得 null（guard / where 位置等价条件不通过）。CEP 与引擎（L3 yield 路径）两个求值器同步修正。

## [2.5.1] — 2026-10-12

### Changed

- **`wf-connector-api` 0.3 → 0.4**（并随之对齐 `wp-core-connectors` 0.10.0 → 0.10.1）。上游把 `orion-error` 0.9 的对齐放在 `wf-connector-api 0.4` 发布，`wp-core-connectors 0.10.1` 也改为 `^0.4`；引擎同步到 `^0.4`，避免依赖图里同时出现 `wf-connector-api` 的 0.3 与 0.4 两份（会造成 `SourceReason` / `StructError` 类型分裂）。无源码改动。

## [2.5.0] — 2026-10-12

### Changed

- **错误栈对齐 `orion-error` 0.9**（`orion-error` 0.8 → 0.9、`orion-variate` 0.13 → 0.14）。消除依赖图中 0.8 与 0.9 两个互不互通的 `StructError` 类型。
- **连接器依赖对齐 0.9 线**：`wp-connector-api` 0.13 → 0.14、`wp-connector-utils` 0.3 → 0.5、`wp-core-connectors` 0.9 → 0.10、`wp-knowledge` 0.18 → 0.19、`wf-connector-api` 0.3（→ 0.3.1）。
  - 此前引擎（0.9）与仍在 0.8 线的连接器混用，跨 crate 传递 `StructError` 会因两个不互通的结构化错误类型而无法编译。本次统一为单一 `orion-error 0.9`。
  - 无源码改动，行为不变。

## [2.4.0] — 2026-10-12

### Added

- **monitor 指标可按配置筛选（warp-fusion#115）**：新增 `[metrics.monitor]` 段，可按 `stage` / `name`（指标名）/ `target`（标签）的通配规则选择哪些运行指标发往 monitor sink（文件 NDJSON、VM/Prometheus 等）。支持 `include` / `exclude`（`exclude` 优先）与 `default = "include" | "exclude"`。
  - 被排除的记录不再写入文件 monitor sink，也不发往 VM 等其他 monitor sink；筛选只裁剪 monitor 输出，不影响规则处理、告警输出与计数本身。
  - 未配置筛选规则时保持原有行为（全部输出），升级后现有 monitor 输出不变。
  - **启动期即生效**：仅 monitor 读、不被 console 汇总复用的指标族（如 `flush_seconds` / `scan_timeout` 直方图、`events_total`、窗口计量等），被排除的键**连计数器都不注册**——热路径 `inc`/`observe` 直接跳过，也不再构造快照与记录，消除“每秒数千条白生成”的导出开销。console 汇总复用的族（`matches_total` / `instances` / `emitted_total` / `memory_bytes`）保留注册，只在输出侧剔除，console 输出不受影响。
  - **误配提示（WARN，不拒绝）**：若排除了仓库 bench / 诊断脚本会从 `metrics.ndjson` 回读的指标（`emitted_total` / `append_total` / `acked_lag` / `evict_total` / `memory_bytes` / `dispatch_total` / `matches_total` / `events_total` / `rows_total` / `decode_errors_total`），启动时打一条 `WARN [res]` 点名，避免相关校验静默读不到数据。
  - 由于 metrics 任务不可热重载，改动 `[metrics.monitor]` 会在 reload 时被阻断并提示需重启（配置在启动期确定）。

## [2.3.0] — 2026-09-20

### Added

- **列类型映射收敛为单一实现**：接收侧不再维护自己的 WPL→Arrow 表，与连接器侧共用同一实现（公开路径与签名不变）。此前两张手工表可能静默分叉的那类问题，从结构上不再可能发生。

### Changed

- **未声明类型的整数字段**：`|v| >= 2^53`（f64 无法精确表达）由浮点改为整数输出；`|v| < 2^53` 与声明了类型的字段（`digit` / `float` 等）不变。
- **公开 API 改名**（源码级，无行为变化）：`Value::Number` → `Value::Float`、`Value::Digit` → `Value::Int`、`DataType::Digit` → `DataType::Int`、`DataType::Array(String)` → `DataType::Array(ArraySubtype)`。按变体名匹配的下游需同步改名（编译期报错，不会静默）。
- **依赖升级**：`arrow` 59→60、`wp-arrow` 0.3→0.4、`wp-model-core` 0.9→0.10、`wp-connector-api` 0.12→0.13、`wp-core-connectors` 0.8→0.9、`wf-connector-api` 0.2→0.3、`wp-knowledge` 0.17→0.18。自建 workspace 需一并升级。

### Fixed

- **规则里「能编译、永远不生效」的函数组合现改为编译期报错（warp-fusion#101 同类位置）**：集合/统计函数（`first` / `last` / `collect_set` / `collect_list` / `stddev` / `percentile`）、`window.has(...)`、`baseline(...)` 此前写进缺乏对应上下文的位置能通过编译，而运行期静默求值为空——规则不触发、事件被静默过滤、告警缺失且全程无报错。现按位置拒绝并提示可用位置：
  - `window.has(...)`：仅 `events` 的 `&&` 过滤与分支 guard；
  - `baseline(...)`：仅事件 guard（`baseline_dev(...)` 不受限）；
  - 集合 / 统计函数：仅 `score` / `entity` / `yield`，以及 `match` / `close` 规则的规则级 `let` 与 post-join `where`。
- **无限定 `has(...)` 现编译期报错**：`has` 是窗口方法，必须写成 `<window>.has(field)`；无限定写法在所有求值器里都没有实现（恒为空）。
- **stats 桶键（`group by`）限定为字段、`bucket(field, 'day'|'hour'|'minute'|'second')` 或 `tier(field, b1, …)`**：其它写法（字段算术、任意函数）会让整行被跳过、桶永远为空且无告警，现编译期报错。
- **`>2^53` 的整数不再被量化**：纳秒时间戳等大整数此前经值层往返会丢精度，使「相差 <128ns」的区间比较随机翻转、同刻跨流配对丢约一半命中，且症状静默（规则偶尔不触发）。现全程由精确整数承载。
- **`arrow_framed` 文件源不再丢批**：单文件里超过 1 批的数据此前从第 2 批起被静默丢弃（仅文件源暴露，TCP 源不受影响）。
- **小数形式的时间戳不再偏 64ns**：`"1700000000123.0"` 这类带小数点的数字与数字字符串，现与整数通道同口径。
- **接收侧列转换不再静默丢值**：未支持的源类型组合此前会让整个投影作废（字段全缺失却无报错），现按目标类型产出空值列并留 WARN。
- **时长字面量溢出改为报错**：`30s` / `7d` 这类字面量的数字部分是任意 64 位整数，超出后乘法会溢出——debug 下 panic、release 下静默回绕成一个完全不同的时长（`<巨大数字>d` 可能变成“一天”）。现直接在字面量处报错。

### Tests

- 新增回归覆盖：值层整数与 `2^53` 判界、列类型契约（含跨仓端到端）、位置依赖函数的拒绝 / 放行位置矩阵。

## [2.1.0] — 2026-09-17

### Added

- **支持在线行为基线检测（baseline）**：流式指标可与“自身历史基线”对比做离群判定，开箱可用：
  - **实时判定（judge）**：与最近 K 个已收盘窗比，`|z|>3` 告警（单次尖峰/位移最敏感）；
  - **周期检测（detect）**：与长留存周期画像比（同相位），`(v−μ)/μ>5` 告警（量级偏离）；
  - **忙闲相位同窗**：只与“历史同期”（同相位桶）比较，`period/bucket` 可配；
  - 基线由窗口收盘聚合为 `n/sum/sum_sq` 可加三元组（新增 `sumsq`），支持启动历史 warm
    与半衰期加权；周期画像数据源支持 CSV 周期重载或外部事实库（PG）直聚合；
  - 规则侧新增 `baseline_dev` / `sumsq` / `phase_bucket` 内建。

### Changed

- **外部供给刷新的一致性提升**：刷新过程中读取方不再可能看到新旧数据混用的中间状态；
  刷新对查询性能的影响更小。**配置与使用方式不变**（`knowdb.toml` / `refresh` / VEL `code`
  写法、日志锚点均不变）。
- **供给 SQL 变量（VEL）配置错误改为启动即报错**，不再推迟到首次刷新时才失败。

### Fixed

- **修复刷新与动态 join 配置并发时的偶发 join 退化**（漏命中 / 降级为全表扫描）。

### Removed

- **`wf-lang` 移除 `.wfg` 场景语法的公开 API（`wfg_ast` 模块、`wfg_parser` 模块、`parse_wfg` 函数）**：
  `.wfg` 的 AST 与解析器在本仓库与 `wfgen`（warp-fusion）各存一份，本仓库这份已无使用者，且仍停留在
  旧注入语法；为避免两份语法继续分叉，场景语法统一归口 `wfgen`。原先借它校验场景模板的 `wfadm`
  已改用 `wfgen` 的解析器；引擎（wf-engine / wf-cep / wf-runtime）不受影响。

## [2.0.24] — 2026-09-17

### Fixed

- **`first(field)` 不再漂移（warp-fusion#100）**：实例内字段样本此前只保留最近 1024 个，超过上限后 `first(field)` 从「最早事件的值」退化为「当前样本的首个值」并随窗口变化——用它做聚合唯一键或 `alert_id` 的规则会输出多个唯一键，下游按唯一键 upsert 时形成多条记录。现最早样本始终保留，`first(field)` 在整个实例周期内稳定；`last(field)` / `count(alias)` / `stat.count(window_event(alias))` 不变。
- **阈值必须是编译期常量（warp-fusion#101）**：阈值位置此前允许字段引用、`let` 引用、函数调用以及折叠不出结果的退化常量（如除零），编译通过但分支永不满足且无报错；现编译期拒绝并给出改写提示。规则级**常量** `let`（`let THRESHOLD = 3`，含常量算术）可直接用作阈值，非常量 `let` 引用仍拒绝。

### Changed

- **规则级 `let` 前向引用改为明确报错**：`let a = b` 而 `b` 声明在后时，此前报「字段 `b` 不存在」容易带偏；现直接提示按声明顺序解析（判定结果与可接受的规则集不变）。
- **输入复杂度硬限制取代进程 abort**：表达式嵌套分组 ≤ 5 层、同一分组内算子链 ≤ 16 层（长 `in (...)` 与长实参列表不受影响）、规则级 `let` 引用链 ≤ 5 层（成环报错）。此前约 200 层括号、200 层 `let` 链或数千项算子链会让编译进程栈溢出直接崩掉（无位置信息）。

## [2.0.23] — 2026-09-14

### Fixed

- **L3 序列函数只写在规则级 `let` 中时输出为空（warp-fusion#99）**：单绑定、无 join/close 的规则下，`first` / `last` / `collect_*` 等只出现在 `let` 里（yield 以 let 名间接引用）时结果为空（entity 输出 `alert_id` 为空）；现已修复，与直接写在 `yield` 中结果一致。

### Tests

- 补充 issue #99 回归用例（let 内 L3、close 路径、pipeline 与 `on each` 场景）；`wf-lang` 1182 / `wf-cep` 361 / `wf-engine` 1043 全绿。

## [2.0.22] — 2026-09-14

### Changed

- **`@first_match_time` 语义文档补全（issue #98，行为不变）**：语言参考/规则编写/核心概念/快速开始补充——实例首次满足条件的处理墙钟：重复输出保持首次值、迟到/乱序事件不覆盖、新实例周期重置、未命中无值；`on each` 等于当前匹配事件的系统时间；与 `@emit_time` 不可互替；毫秒数字字段用 `time_to_ms(@first_match_time)`。

### Tests

- `@first_match_time` 覆盖补全：hop/滚动窗口与 session 窗口（wf-cep；含收口墙钟、同会话保持与新会话重置）；`on each` 引擎路径（首次满足=系统墙钟≠输入事件时间、`time_to_ms` 可写数字）；惰性墙钟注入与乱序迟到事件不覆盖；yield-only 静态门与列式门排除断言（`SystemVar`）——`wf-lang` 1174 / `wf-cep` 361 / `wf-engine` 1041 全绿。

## [2.0.20] — 2026-09-07

### Added

- **规则级字符串常量 `let` 可在 `events` 条件里复用正则（issue #90）**：`regex_match` 的 pattern 可按名引用规则级常量字符串（同一正则可复用于 URI / 请求头 / 请求体等多个字段）；`let` 可声明在 `events` 之前或之后；常量引用在编译期内联为字面量，行为与手写内联正则一致，pattern 仍编译期校验；非字面量 `let` 与未声明名报错。

### Changed

- **建模工具链 `moju` → `jumo` 更名（公开 API 与行为不变）**：注解宏依赖由 `moju-derive` 迁移到 crates.io 的 `jumo-derive`，`#[moju(...)]` / `::moju_derive::MoJu` 更名为 `#[jumo(...)]` / `::jumo_derive::Jumo`（元数据语义不变）。

## [2.0.19] — 2026-09-06

### Fixed

- **wf-engine: 内存驱逐 WARN 防刷屏（warp-fusion#86）**——驱逐告警改为首条详报 + 滚动/收尾汇总，不再每条驱逐刷屏；保留拒收/抖动计数跨窗口供指标告警。

### Changed

- **代码质量系列重构（moju/jumo Code Quality 视图驱动：按文件/模块拆分、降复杂度并补单测，公开 API 与行为不变）**：
  - `wf-engine`：`executor/eval` 目录化（`builtins.rs` 拆 handler 族 / `walkers.rs` 等）；`stats_exec/exec.rs` 巨型方法拆为 `row_acc.rs` 单行与整批域累加自由函数簇（`process_rows` CC 47→7、`process_batch_rows_impl` CC 37→7）；`eval/mod.rs` / `builtins.rs` / `utils.rs` / `rows.rs` / `keys.rs` 降复杂度；`spill_serde.rs` serialize/deserialize 拆变体级 helper（max CC 37→14，去重读回 Arc 语义保留）；`columnar_eval.rs` `eval_vec`/`col_vec`/`list_index_vec`/`compare_scalars`/`arithmetic` 拆分（max CC 19→13）；各文件配套行式/列式/序列化边界回归单测；
  - `wf-lang`：`wfl_parser/clauses.rs` 目录化为 `clauses/{mod,join,preset}.rs`；`match_p/steps.rs` 按职责拆 `branch.rs`/`seq.rs`；`contract`/`expr` 子模块内函数级拆分（`case_expr`/`test_block`/`options_block`/`stats_clause_only` 等）；`events.rs`/`conv_p.rs`/`stats_p.rs` 与 join/preset/limits 子句解析降复杂度——超阈值函数与告警清零；
  - `wf-cep`：`eval/funcs.rs`（1384 行）按内置函数族拆 `funcs_{str,num,misc,time}.rs`（分派表瘦身，handler 逐字搬移）；`eval/cmp.rs` 常量折叠提取 `fold_f64_binop`（max CC 13→8）；
  - 验证：`wf-engine` 1040 / `wf-lang` 1162 / `wf-cep` 357 全绿；双 clippy（all-targets + lib `unreachable_pub`）与 fmt 0；workspace check 通过（jumo/moju code-quality 报告同步重算）。

## [2.0.18] — 2026-09-06

### Changed

- **P4 落地：`wf-cep` 收编引擎同步执行核（公开 API 与行为不变）**：
  - 依赖墙闭环：`GuardMasks` → `wf_cep::masks`；Arrow 列 → `Value` 值提取核心（`extract_field_value` 族 + wfl structured-JSON 判定）→ `wf_cep::value_extract`；CEP 状态机与逐事件解释求值器（cep 16 生产文件 + cep/tests）→ `wf_cep::cep`；列式行视图（ColumnarEvent/JoinRow/TriggerEvent/FieldIndex/批级 join 行 + 列式 scope-key 直读）→ `wf_cep::row_views`；
  - `wf-engine` 公开路径零变化（`match_engine::{cep, columnar, event_bridge}` shim 重导出，99 个引用文件零改动）；Event/FieldSource/载具同 crate，孤儿规则约束消解；cep → wf-config 反向耦合以 `DEFAULT_OUTPUT_TIME_FORMAT` 上移 `wf-lang` 根消除；
  - 语义测试归位：341 项随迁 wf-cep（cep/tests 140 + sem_tests 201：accu/any_l2/close/seq_l2/seq_order/cep_core/join_key/l2 子集/l3 整组/eval_coverage 纯段），`cargo test -p wf-cep` 独立秒测（0.01s）——语义改动不再触发 wf-engine 编译；helpers/join-harness 双侧副本保 engine 剩测。
- **工程内务（公开 API 与行为不变）**：
  - `wf-runtime`：`rule_task` `process_batch` 行循环 H-1..H-5 拆分（~1085 → 503 行：machine/on-each 双路循环独立、advance/scan-close 相位提同步自由函数）+ 行循环级 release 基准（`row_loop_*`，无 sleep 直驱 process_batch）；`lifecycle/spawn.rs` receiver/source 组与 metrics 任务组拆出 `spawn_receiver.rs`/`spawn_metrics.rs`；`lifecycle/compile.rs` 测试外移 + 规则检查诊断组拆出 `compile_diag.rs`；`perf_diag.rs` 大测试外移；
  - `wf-lang`：`check_func_call` 错误样板收口（145 处统一 `rule_error`）并按内建函数类别切片 6 helper（agg/numeric/time/str/mv/misc），`check_str_func` 再分 pattern/hash 族；
  - 全仓 >1500 行 / 超大型文件拆分收尾（~30 刀）：生产 11（fanout/columnar/each_exec/rule_task/event_bridge/spill/column_batch/metrics/executor/cep/compiler hub 收口 + `#[path]` sibling 子模块）+ 测试 19 主题分片（coverage/bench/集成套件原样搬移，测试名与断言零改动）；
  - rustfmt 存量漂移整仓收敛（18 文件 3765+/3078-，纯格式化零语义）；CI fmt job 固定 toolchain 1.98（rustfmt 1.9.0）+ 前置版本打印，杜绝 stable 升级导致 fmt 规则漂移刷红。
- **文档**：refactor 会话交接快照 v2–v8 入库；`p4-wf-cep-plan` 决策链（v0.1–v0.5：纯叶 → 停片 3 → 片 4-6 直接搬迁立项 → S1 边界确认 → B0-B2 执行记录）与 S1 边界确认报告。

- **验证**：`wf-cep` 341 / `wf-engine` 1002（+73 ignored）/ `wf-runtime` 606（+15）/ `wf-lang` 1051 全绿；双 clippy（all-targets + lib `unreachable_pub`）与 fmt 0；`wf-cep` 依赖墙保持（无 tokio / async / IO）。跨仓 warp-fusion 升依赖验证见发布流程。

## [2.0.17] — 2026-09-03

### Changed

- **工程内务（公开 API 与行为不变）**：
  - `wf-runtime`：`rule_task` 单体拆分——目录化后抽出 `debug.rs`（批级调试统计）与 `stager.rs`（`PipeBatchStager` 中间管道列式装载全家：类型/形状解析/JSON 值渲染/`PendingEventBatch`）；`process_batch`（~1300 行）逐步内抽：columnar_each 快路径独立方法、`build_deferred_rows`（L2 延迟物化读批相位）、`log_batch_start`/`log_batch_summary`（批前/批尾诊断），并用 `PendingAlertColumns::builder_for` 收口 emit 路径 8 处同构列 builder get-or-create（净减 ~200 行）；
  - `wf-engine`：`stats_exec.rs`（4162 行）拆为 `stats_exec/` 六文件——`mod.rs`（头文档 + 同名 re-export 面，对外路径零变化）、`masks.rs`（批级 where mask 缓存）、`accum.rs`（状态/累加类型簇）、`state.rs`（桶表 + spill 窗口状态）、`exec.rs`（`StatsExecutor` 主实现）、`eval.rs`（归并/求值/读取纯函数簇）；`fanout.rs` 目录化为 `fanout/`（核心 + 分片行路由）；拆分中重组历史混合 doc 归属，修正随迁漂移的相对路径；
  - 可见性门禁：`stats_exec::StatsBucket` re-export 链对齐 `unreachable_pub`（lib 目标门禁保持 0）；
- **文档/资产**：生产单体文件补模块导航（rule_task/each_exec/fanout/check_funcs/spawn）；refactor 会话交接快照入库；moju 渲染图与布局产物更新。

- **验证**：`wf-engine` 1338 / `wf-runtime` 606 / 跨仓 warp-fusion 364 项全绿（含 oracle 对拍 e2e）；双 clippy（all-targets + lib `unreachable_pub`）与 `wf-cep` 依赖墙 0 告警。

## [2.0.16] — 2026-09-03

### Changed

- **工程内务（公开 API 与行为不变）**：
  - `wf-engine`：`match_engine` 内层模块归位为 `cep/`（单实例 CEP 状态机），目录结构如实表达依赖分层；
  - pub 面收敛：三 crate 收敛 60+ 对外不可达的 `pub` 为 `pub(crate)`，CI 新增 lib 目标 `unreachable_pub` 门禁；
  - `wf-lang`：`MatchPlan` 等核心 plan 类型支持 `Default`（测试/扩展构造约定，新增字段不再要求逐构造点同步）；
  - 新增 `wf-cep` crate：沉淀纯逻辑单元（time / 缓存 / error / Value 层 / external / 行字段存储），`wf-engine` 公开路径经 shim 重导出保持不变；
- **测试/CI**：黑盒契约测试移至 crate 级集成测试；`wf-cep` 依赖墙（禁 tokio，允许 arrow 数据面）。

## [2.0.15] — 2026-09-03

### Added

- **wf-lang / wf-engine: `match` 分组 key 支持函数/字面量派生表达式（issue #80）**——`let k = coalesce(s.a, s.b, "none")` / `concat` / `case` / 字面量等表达式求值结果可作为窗口分组 key（`match<k:10m>`），事件按派生值进入实例；求值失败/缺失与普通 key 缺失行为一致，该事件不进入任何实例；纯字段形态 `let` key（#83）仍内联为等值字段、聚合结果与直接写嵌套路径 key 一致；
  - v1 边界：派生表达式须为无状态纯事件函数（窗口统计/查询类与 `now*` 时间相关函数不可作 key）；`let` 与 join 右窗字段同名时 `let` 优先；
- **wf-engine / wf-runtime: 表达式派生 key 规则支持 `rule_shards` 分片（issue #80）**——分片按派生键逐行求值哈希，同派生键事件恒入同一分片（窗口跨事件聚合状态完整），表达式 key 规则不再退化为单路串行；
  - v1 边界：表达式分片为逐行求值（未向量化）；分片键含表达式的规则与普通字段键规则不共享同一窗口分片配置（自动回退单 worker 保证正确）；

### Fixed

- **wf-engine: 异步落盘等待看门狗**——`flush` / 背压等待超时（60s）快速失败并输出诊断，不再无限挂起。

## [2.0.14] — 2026-09-02

### Added

- **`match` 分组 key 支持 `let` 派生字段与多层嵌套路径（issue #83）**：`match<attacker_ip:1d:fixed>`（引用 `let` 派生）与 `match<s.extensions_obj.obj.id:1d:fixed>`（多层嵌套路径）均可作为分组 key，聚合结果与等价写法一致；缺失 / 为空 / 路径漏写段的事件与现有 key 缺失行为一致（不进入任何实例）。
  - v1 边界：派生 key 仅支持纯字段路径形态的 `let`、单事件源规则；与 `rule_shards > 1` 分片、`conv`、pipeline stage 的组合暂不支持。

## [2.0.13] — 2026-09-02

### Added

- **wf-lang / wf-engine: `@first_match_time`（issue #82）**——窗口实例首次完整命中（match/close 结果）的引擎处理墙钟；accu 重复输出保持首次值、新窗口重算、未命中无值；
- **wf-lang / wf-engine: `@event_*` 与 `@evidence_*` 时间语义分离（issue #82）**——`@event_first_time` / `@event_last_time` 表达窗口候选事件跨度（first_seen / last_seen），`@evidence_start_time` / `@evidence_end_time` 表达命中证据跨度，不再互为别名；

### Changed

- **docs: 时间系统变量语义更新**——区分事件 / 证据 / 窗口 / 处理时钟四类时间。

## [2.0.12] — 2026-09-01

### Added

- **wf-lang / wf-engine: `let` 派生字段补齐 match（CEP）/ close 路径（issue #79）**——match/close 接入 `apply_lets`（join 前注入，entity/yield/where/score 可引用）；
- **wf-lang / wf-engine: `case` 值分派表达式（issue #79）**；
- **wf-runtime: decode-route-merge（P1+P2）**——route+dispatch 内联进 decode 任务，拆除 parse 池；

### Changed

- **wf-config: `rule_parallelism` → `rule_shards`**（default 1，alias 兼容；分片为专家显式开启——廉价规则×大规则集负收益）；
- **wf-runtime: metrics.ndjson 每行追加 `time` 字段**（RFC3339 UTC，墙梯档位对齐）。

### Performance

- **wf-engine: 单 key 字符串规则列式直读 ScopeKey**——免 Value/Vec 物化，advance −10.8%。
- **wf-engine: limits 内存检查摊还 + branch_guard_masks 视图惰性化**——advance −2.9%。

## [2.0.11] — 2026-08-31

### Changed

- **Dependencies**: `foldhash` 0.1 → 0.2、`toml` 1.0 → 1.1、`sha1` 0.10 → 0.11、`wp-arrow` 0.2 → 0.3。

## [2.0.10] — 2026-08-30

### Fixed

- **wf-engine: join 索引多 key 支持**——`Window.join_index` 改为每 key 字段一个索引，`set_join_key` 逐字段幂等累积（不再首键独占）；`join_lookup*` 增加 `key_field` 按字段选索引，无索引字段才回退扫描；`set_join_key` 持 log 读锁贯穿构建+注册（消除热重载新增 key 竞态）。

### Performance

- **混跑 q8 deferred join 全窗扫描 → O(1) 索引**——mix 30M 从冻结（卡 ~1.5M）到 105s / EPS 763K / clean；`multi_key_bench` 扫描 vs 索引加速 **2039×~30103×**。

## [2.0.9] — 2026-08-28

### Added

- **wf-lang / wf-engine: `time_to_s` / `time_to_ms`（issue #69）**——time/数值 → epoch 秒/毫秒 `digit`，纳秒归一化后转目标单位。
- **wf-lang: 顶层列表 + `use` 导入（issue #73）**——`expr in <name>` 引用、`use` include 导入，编译期展开为字面 InList + 类型检查。
- **wf-lang / wf-engine / wf-runtime: HOP 滑动窗口 `match<key:hop(size, slide)>`**——事件扇入 size/slide 个覆盖窗口、`w_start+size` 收口；附带 conv `top_ties(N)` 并列全输出。Q5/Q7 对齐，覆盖率 100%。

## [1.2.0] — 2026-08-19

### Added

- **wf-engine / wf-runtime**: Sharded `match` rules are now deferable — `RulePush.shard_rows` broadcasts the shared batch + per-shard row subset (`events=None`), with columnar sharding byte-identical to the row path; `route_parse` no longer excludes sharded windows from deferred broadcast. Q2 **~8M → ~17.86M** (+123%), EMIT 747 816 exact.
- **wf-engine**: Key sharding moved off the window-actor hot path — `precompute_shard_rows` partitions batches in the parallel parse stage and the actor reuses the result (defensive re-partition fallback). Cuts actor-side partition CPU ~98%, but the wall is per-row partition cost, not its location — hence `ScopeKey`.
- **wf-engine**: `ScopeKey` — typed match-key enum (`Empty`/`Int`/`Float`/`Str`/`Pair`) read straight from columns, shared by columnar/row sharding (identical below `2^53`); replaces the `Vec<Value> → string → FNV` shard-hash chain.

### Changed

- **wf-engine**: Guard evaluation is now a whole-column vectorized kernel (each `ColumnExpr` node computes a typed `CVec` for the whole batch; byte-identical semantics — SQL three-valued `&&`/`||`, native `i64`, epsilon float, `>2^53` divergence, null propagation); per-row `eval_cx` removed.
- **wf-engine**: Q1 output commit is batched unconditionally (`WF_L3_BATCH` gate removed) — the per-row `Vec::push`×10 + `fill_row_gaps` scan becomes one `commit_each_rows_batch` per segment.
- **wf-engine**: Q1 last materialization removed — numeric `entity == yield` fields are written straight as raw `f64` (byte-identical to the `Value` path for Digit/Float/Chars/untyped targets).
- **wf-engine**: `InstanceKey` migrated to `ScopeKey` — instance lookup is serialization-free.
- **wf-runtime**: Deferred hit rows materialize via the `materialize_fields` projection (`materialize_rows_filtered`) instead of full `materialize_rows`.

### Fixed

- **wf-engine**: Block-level fill misplaced gaps in sparse segments (`[real0, real2, fill]` → `[real0, fill, real2]`), now row-order aligned with `fill_row_gaps`; pinned by equivalence tests.
- **wf-runtime**: Relay/eager push used the batch row count when `events=Some` but `batch=None`, hanging `downstream_close`.
- **wf-engine**: A null/missing entity on the columnar path now emits the empty string (aligned with the eager `Event` path) instead of erroring + continuing.

### Performance

- **wf-engine**: Q2 sharded deferral `~8M → ~17.86M` (+123%); regression suite `[clean]`.
- **wf-engine**: `ScopeKey` shard hash — Q2 `~18M → ~34M` (×2), Q5 `3.7M → 5.23M` (+41%), Q7 `3.5M → 5.02M` (+43%); Q1 unchanged.
- **wf-engine**: `InstanceKey → ScopeKey` — Q2 31.9M; Q5/Q7 4.7–5.0M under load (+35%+).
- **wf-engine**: Q1 on-each third round -13% (batch-level column index, typed `EntityCol`, batched wfx prefix) — single-thread E1 `621.6 → 140.6 ns/row` (-77%); entity==yield f64 write → 13.79M @100m.
- **wf-engine**: L3 batch commit — 100m EPS **+305%**, CPU -16%, RSS halved, EMIT 92M exact.
- **wf-engine**: P3 guard kernel — no Q2 gain (window-actor single-writer wall); the per-event CPU win is deferred until that wall falls.

### Documentation

- **Design**: Added `docs/design/columnar-match-state-machine.md` (sharded no-materialization design); corrected the Q2 acceptance target (~90M receive-only is not a sensible goal).
- **Design**: `q1-throughput-bisection.md` §23 — the EMIT end-of-run sampling artifact (81.65M vs 92M is exporter flush lag, not ~11% row loss); `[clean]` is the integrity authority.
- **Design**: `columnar-execution-progress.md` — residual-materialization A/B/C survey; none are current hot spots → no blind fixing.
- **Design**: Stale-doc cleanup — removed `reviewed.md`, fixed 8 dead links, corrected the `error-handling.md` crate-boundary table.

## [1.1.0] — 2026-08-18

### Changed

- **Config**: `HumanDuration` accepts an `ms` suffix (previously integer seconds only), unblocking sub-second intervals such as `report_interval = "100ms"`.
- **Semantics (documented divergence)**: columnar `%` and comparisons over `Int64` / `Timestamp(Ns)` are evaluated as native `i64`, which is **more precise than the interpreted path above `2^53`** (e.g. `2^53 == 2^53 + 1` is now `false`); below `2^53` both paths are identical.
- **Alert ids (`wfx_id`)**: on the `on each` path the id now hashes rule name + event time (+ origin) only — fields no longer take part. Match rules keep the scope-key path.

### Performance

- **Columnar execution** landed for guards and stateless `on each` rules: per-event guard cost ~15× lower, Q1 end-to-end EPS 10M → 12.1M, and per-row work in the on-each path is down ~65% (constant yield fields are coerced once per batch; `wfx_id` per-row cost −88%).

## [1.0.2] — 2026-08-17

### Changed

- **Preread parse budget now charges content bytes**: a batch is charged its wire-sized content instead of the decoded Arrow allocation, which over-counted ~10× and starved the source → parse pipeline to a handful of slots. Note the budget now bounds *content* in flight — decoded RSS under a downstream stall can approach ~10× the configured value.
- **Default `parse_buffer_bytes` lowered 256 MiB → 128 MiB** (≈ 18 slots for 8 MiB frames). Raising it buys a little throughput at a large RSS step-up (256 MiB ≈ 12–14 GB RSS; 1–2 GiB ≈ 7.5M EPS); 4 GiB over-deepens and regresses.

### Fixed

- **Preread budget under-admitted batches** (it charged the decoded allocation instead of content), collapsing the default budget to ~2 slots; a batch whose content fits is now admitted when exactly its content is free.

## [1.0.1] — 2026-08-17

### Fixed

- **Alerts produced during the shutdown flush are no longer dropped**: the sink consumer previously exited after a single drain when cancellation fired, losing the final alerts (rule tasks evaluate closes and emit their last alerts as part of graceful shutdown, after the consumer had stopped). It now keeps consuming until all producers drop the channel or a 1s drain budget expires.
- **Same fix for the sharded `conv` stage**: the cancel path exited before shards flushed their final buckets, losing complete buckets for rules with `conv_window`. It now consumes until all shard senders drop or the drain budget expires, then drops still-unsealed (partial) buckets as before — partial top(N) / sort results are never emitted.

## [1.0.0] — 2026-08-17

### Added

- **Nested field extraction in yield expressions** (`object` / `array` fields): `s.roles_obj.source.process.uid`, `s.roles_obj.related[0].process.name`. Missing members, out-of-range indices and intermediate type mismatches omit the yield field (chars targets degrade to the empty string) instead of failing the record, and nested paths also work inside structured `object { }` / `array [ ]` yield members. Match keys and join conditions stay single-level (nested paths are rejected there), as do aggregation arguments; `window.has(nested.path)` infers the column from the leaf member. (warp-fusion#64)
- **`on event<accu>` — within-window accumulation**: count and evidence keep accumulating after the block fires, and each further qualifying event re-fires with running cumulative values until the window expires. Only for a single `on event` step with no close block; a throttle-suppressed re-fire keeps the accumulation. `wfl explain` renders it as `on event<accu>`. (warp-fusion#65)
- **Rule sharding**: `max_throttle` / `max_instances` / `max_memory_bytes` are enforced **collectively across a rule's shards** (shared sliding-window throttle, exact CAS instance reservation, rule-wide fail latch) instead of per shard; `rule_instances` sums across shards.
- **Sharded `conv` rules (fixed windows)**: shards route their raw close outputs to a conv stage that buckets by the fixed window, seals a bucket only once every shard's watermark has passed its end, then applies the global top-N / sort and the shared rate limit — a slow shard never loses closes. On cancel, unsealed (partial) buckets are dropped instead of emitting wrong top-N results.

### Fixed

- **Sharded limits are exact**: instance admission uses a CAS reservation (previously it could overshoot by up to `shard_count - 1`); `max_memory_bytes` stays approximate under sharding (memory grows non-atomically).
- **The shared throttle honors `on_exceed = fail_rule`** in the conv stage (previously it silently degraded to throttle).
- **`rule_instances`** sums across a rule's shards via delta reports (previously last-writer-wins) and reconciles to zero on drain.

### Dependencies

- Restored the `wp-knowledge` local override and bumped its requirement to `0.16`, which resolves `lru` 0.18.2 and clears `cargo audit` RUSTSEC-2026-0253; the audit is now clean.

## [0.3.0] — 2026-08-05

- Aligned the version scheme to `0.3.x` and upgraded dependencies (`wp-connector-api` 0.12, `wp-core-connectors` 0.8, `wp-model-core` 0.9, `wp-knowledge` 0.15). No language or runtime behavior changes beyond the 0.1.42 release notes below.

## [0.1.42] — 2026-08-04

### Fixed

- **wf-engine**: a yield field that references an optional input field missing from the event no longer fails the whole record. Such a field previously fell back to the empty string, failed type coercion (e.g. `yield security_alerts (attacker_latitude = s.attacker_latitude)` errored with "expects a finite number" when the field was absent) and dropped the record; it is now omitted (null column in Arrow / absent in JSON) while the other fields still emit. Explicit NaN / Infinity / type mismatches remain hard errors. Applies to `on each`, match and close yield paths. (warp-fusion#62)

### Documentation

- **Language reference**: documented `join ... anti` (whitelist exclusion) alongside `snapshot` / `asof` / `asof within`, including multi-condition joins (`&&`).

## [0.1.41] — 2026-08-02

### Added

- **`[metrics] console_output`** (default `true`): the periodic `res`-domain metrics summary can now be disabled — previously the field did not exist and `console_output = false` was silently dropped by serde. Prometheus export and monitor-channel snapshots are unaffected. (warp-fusion#61)
- **`on event seq { ... }` / `on event any { ... }`** replace the old `chain { ... }` block (removed) for ordered and unordered correlation:
  - `seq` — ordered chains with per-step `within <dur>` gaps, `not has <alias> within <dur>` negation, and `consec` / `skip = past_last|to_next` (`to_next` deferred to L3);
  - `any` — unordered co-occurrence: all steps are evaluated in parallel and the rule fires once every step has met its threshold, regardless of arrival order;
  - bare `on event { ... }` defaults to `seq`; labeled seq steps register with `stat.*` (e.g. `match_event(spam)`); `on event seq` / `any` are rejected in pipeline stages.

### Fixed

- **Negation windows** are active only after the preceding step completes; a negative `within` gap (an out-of-order completion) counts as a violation, and `consec` / `within` resets no longer wipe an in-window violation flag.
- **`on event any` honors `on_exceed = fail_rule`** (previously silently downgraded to throttle).
- **Idle windows expire on time**: the periodic timeout scan advances the effective watermark by the wall-clock time elapsed since the last event, so instances expire by their window TTL even with no input at all.
- **Unused-alias lint** now counts aliases referenced only from seq-mode steps.

### Documentation

- **User guide / examples aligned with the current code**: `.wfs` uses `stream_tag`; window config lives in a required external `windows.toml`; TCP sources use `connect = "tcp_src"` with `addr` / `port`; file sources document the `csv` format; `wfusion run` / `wfusion config` are replaced by `wfusion daemon` / `wfusion batch` and `wfadm conf diff`; metrics are documented as monitor-sink NDJSON records instead of a Prometheus HTTP endpoint.

## [0.1.39] — 2026-07-30

- Log-initialization updates only; no notable changelog entries.

## [0.1.38] — 2026-07-29

### Added

- **wf-lang / wf-runtime**: Added parameterized `yield preset` support with positional reference arguments, defaulted parameters, `$param` substitution inside preset bodies, and `_global.wfl` prelude loading without conflicting with `$VAR` preprocessing.

### Fixed

- **wf-lang / wf-runtime**: Improved `yield preset` diagnostic source lookup to handle declarations split across whitespace or `//` comments, matching the parser and preprocessor behavior for parameterized presets.

## [0.1.37] — 2026-07-29

### Changed

- **wf-runtime**: Changed DEBUG rule execution logging to use a bounded detail budget per batch/scan, with batch summaries preserving aggregate counts while suppressing high-cardinality per-event detail logs after the first 20 entries.
- **wf-runtime**: Pre-computed rule alias execution order and gated debug-only counters, output classification, event references, scope-key formatting, and instance counts behind DEBUG/detail checks to keep logging disabled paths lightweight.

### Added

- **wf-engine / wf-runtime**: Added state-machine progress diagnostics for DEBUG rule execution logs, including scope key, machine id, step/branch labels, threshold comparison details, measured values, and active instance counts.
- **wf-runtime**: Added rule execution funnel logs for bind rejects, accumulate/advance/match outcomes, close/match/each executor output paths, timeout/flush scans, internal pipeline writes/drops/errors, and alert sink dispatch/no-sink outcomes.

## [0.1.36] — 2026-07-24

### Added

- **wf-lang / wf-engine**: new string helpers `sha1_n(text, length)`, `join(value, ...)` and `join_by(separator, value, ...)` — `join` concatenates scalar values as-is, `join_by` inserts the explicit separator without trimming / case folding / escaping; missing field arguments become empty segments, while other failed expressions still fail the call.

## [0.1.35] — 2026-07-23

### Added

- **wf-runtime**: new `_global.wfl` project prelude convention — project-level `yield preset` declarations are loaded automatically and the prelude is excluded from ordinary rule compilation; duplicate preset names (inside the prelude, or between the prelude and rule files) are rejected.

### Fixed

- **wf-runtime**: `_global.wfl` preset diagnostics now point at the prelude source instead of the rule file that references the preset.

## [0.1.34] — 2026-07-22

### Changed

- **wf-lang / wf-engine**: Added yield-target type coercion for common output mappings, including numeric and boolean values into `chars` fields and validated coercion for numeric, IP, hex, and time targets.
- **wf-lang / wf-engine**: Changed `coalesce(...)` to skip blank strings as well as null values, and allow mixed scalar fallback types only when each candidate is assignable to the direct `yield` target field.
- **wf-runtime**: Treat `[output]` formatting changes as hot-reloadable so rule executors are rebuilt with the latest project output settings.
- **wf-lang / wf-engine**: Kept `chars` to `time` conversion explicit in both semantic checks and runtime yield coercion; string timestamps must be parsed with an explicit time expression.
- **wf-lang**: Improved source-aware diagnostics for `yield preset` errors so preset field errors point at the preset definition, while explicit rule yield fields still point at the rule's yield clause.
- **wf-runtime**: Normalized numeric time yields to Arrow `TimestampNanosecond` values when writing intermediate pipeline batches, preserving seconds/milliseconds/microseconds/nanoseconds inputs consistently.

### Added

- **wf-lang / wf-engine**: Added structured stream-input object/array support and `merge(obj1, obj2, ...)` for shallow left-to-right object enrichment in WFL expressions and yield outputs.
- **wf-lang**: Added `yield preset` declarations and `yield target : preset_a, preset_b (...)` references for composing reusable yield field sets with ordered override semantics; later presets override earlier fields, and explicit rule yield fields override presets.
- **wf-config / wf-engine**: Added project-level `[output]` configuration with `time_format` and UTC `time_zone`, used as the default format for one-argument `strftime(time)` calls.
- **wf-engine**: Added `RuleExecutorOptions` for passing output formatting and yield target type metadata without growing constructor argument lists.

### Documentation

- **User guide / design**: Added `merge(obj1, obj2, ...)` usage examples for object passthrough and incremental enrichment, and documented its shallow override order plus fallback behavior for missing object field references versus hard evaluation failures.

## [0.1.33] — 2026-07-19

### Changed

- **wf-engine**: Replaced the broad `ProviderWindow::rows_mut()` escape hatch with scoped `ProviderWindow::update_rows()` for provider-row mutation.

### Added

- **wf-lang / wf-engine / wf-runtime**: Added yield-only wfusion metadata references such as `@__wfu_rule_name` and `@__wfu_score`, allowing rules to map engine-managed metadata into ordinary output fields while keeping `__wfu_*` yield targets reserved.
- **wf-lang**: Added a centralized wfusion metadata field directory, including field names, types, yield availability, and a restricted intermediate-window metadata subset for automatic pipeline fields.
- **wf-runtime**: Added the built-in `__window_miss` provider window for recoverable dynamic-routing misses, including `unknown_stream_schema` and `missing_stream_tag_field` diagnostics, bounded payload samples, and `wf_receiver_window_miss_total` metrics.
- **wf-runtime**: Window-miss snapshots now keep recently updated keys when the bounded `__window_miss` provider reaches capacity, instead of evicting rows only by original insertion order.

### Documentation

- **Design docs**: Documented wfusion-managed metadata field semantics, including `rule_name = @__wfu_rule_name`, reserved `__wfu_*` output targets, yield-only access, and sink-stage `wf_meta_disable` behavior.

### Fixed

- **wf-runtime tests**: Added NDJSON, CSV, Arrow framed, external source, metrics, and capacity-eviction coverage for window-miss handling.

## [0.1.32] — 2026-07-14

### Changed

- **wf-engine**: Unified WFL `time` expression values on epoch milliseconds: `now()` and `now_ms()` now return milliseconds, `strptime()` and `time_bucket()` return milliseconds, and `strftime()` / `time_diff()` accept epoch seconds, milliseconds, microseconds, or nanoseconds by timestamp width.
- **wf-config / wf-engine / wf-runtime**: Changed `wf_meta_disable` handling to use compiled `wildmatch` matchers, supporting exact WarpFusion metadata field names and wildcard patterns such as `__wfu_*` and `__wfu_rule_*`.
- **wf-engine / wf-runtime**: Changed sink business routing to compile window patterns into runtime `wildmatch` matchers instead of pre-resolving routes only for startup-known window names.
- **wf-engine**: Reused a shared epoch timestamp normalization helper across alert export and both expression evaluators to keep second/millisecond/microsecond/nanosecond handling consistent.
- **wf-engine**: `time_bucket()` now rejects zero, negative, and non-finite intervals instead of producing surprising bucket results.

### Added

- **wf-lang / wf-engine**: Added yield-only time system variables `@event_first_time`, `@event_last_time`, `@evidence_start_time`, `@evidence_end_time`, `@window_start_time`, `@window_end_time`, and `@emit_time`.
- **wf-lang / wf-engine**: Added yield-only stable stat context functions: `stat.count(window_event(alias))`, `stat.count(match_event(label))`, `stat.count(match_distinct(label))`, `stat.value(trigger(label))`, and `stat.value(final(label))`.
- **wf-engine tests**: Added sink-runtime send-path coverage for `wf_meta_disable` wildcard matching, including projection-before-disable behavior.
- **wf-engine tests**: Removed cross-evaluation exact equality checks for `now()` / `now_ms()` to avoid millisecond-boundary flakes while preserving same-expression timestamp stability coverage.

### Documentation

- **User guide / design**: Documented the time system variables, stable stat context functions, and recommended business-field mappings such as `first_seen`, `last_seen`, `rule_window_start`, and `latest_analysis_time`.

## [0.1.31] — 2026-07-12

### Changed

- **wf-runtime**: Changed the default dynamic stream-tag payload carrier from `wp_stream_tag` to `wp_oml_name`, matching warp-parse OML output naming.

### Documentation

- **User guide**: Updated runtime source examples to use `stream_tag_field = "wp_oml_name"`.


## [0.1.30] — 2026-07-11

### Added

- **wf-lang**: Added explicit WFS window subscription syntax with `stream_tag = ...` and `stream_tag = [...]`.
- **wf-runtime**: Added dynamic stream-tag routing for file NDJSON/CSV replay and external NDJSON sources via `stream_tag_field`, defaulting to `wp_stream_tag` in this release.
- **wf-runtime**: Added per-batch Arrow framed tag tracking so multiple Arrow frames received in one source batch are routed by their own frame tags.
- **wf-config / wf-runtime**: Added sink-group scoped `wf_meta_disable = ["__wfu_*"]` output metadata control for disabling selected WarpFusion-managed alert fields per sink group.
- **wf-engine**: Added long-running and burst-then-drain tests for window memory eviction behavior.

### Changed

- **wf-config / wf-runtime**: Renamed fixed source routing from `stream` to `stream_tag`, and renamed the dynamic payload carrier option from `arrow_tag` to `stream_tag_field`.
- **wf-config**: Relaxed source validation so NDJSON/CSV sources can use dynamic `stream_tag_field` routing without a fixed `stream_tag`, while `arrow_ipc` sources still require an explicit `stream_tag`.
- **wf-engine**: `wf_meta_disable` now marks configured metadata fields as `DataType::Ignore` before sink output, aligning with the wp-motor output suppression model while preserving fields inside the record.
- **wf-engine tests**: Gated long-running memory tests behind the `mem_test` feature.

### Documentation

- **Design / user guide**: Documented `stream_tag`, `stream_tag_field`, Arrow framed tag routing, and JSON/CSV payload carrier routing.
- **Design docs**: Added window memory control design notes and clarified `evict_expired` naming.

## [0.1.29] — 2026-07-10

### Added

- **wf-lang**: Added structured WFL literals `object { ... }` and `array [ ... ]` for building nested output values in `yield`, including object field type hints and duplicate-field validation.
- **wf-lang**: Added WFS schema support for output-only `object`, untyped `array`, and typed `array/T` fields.
- **wf-engine**: Added runtime evaluation and alert export support for structured object and array values, including nested model values and deterministic JSON rendering for structured string output.
- **wf-runtime**: Added UTF-8 storage bridging for structured `object` / `array` fields so structured source values can be serialized into intermediate pipeline windows.

### Documentation

- **User guide**: Documented WFS `object`, `array`, and `array/T` field types and WFL `object { ... }` / `array [ ... ]` structured output syntax.

### Fixed

- **wf-lang**: Structured `object` / `array` field declarations are now rejected for stream and provider input windows; source JSON object/array values should be declared as `chars` and structured outputs built in `yield`.
- **wf-lang**: `mvcount`, `mvjoin`, `mvdedup`, `mvsort`, `mvreverse`, `mvindex`, and `mvappend` now accept untyped and empty array literals where runtime behavior supports them.
- **wf-lang**: `array/float` and `mvappend` type checks now consistently allow digit/float element promotion.
- **wf-runtime**: Structured pipeline values now fail fast on non-finite numeric values instead of silently serializing invalid JSON.

## [0.1.28] — 2026-07-10

### Added

- **wf-lang**: Added source-aware WFL diagnostics for parse and semantic compile failures, including file path, diagnostic category, rule/test context, line/column, and source snippets.
- **wf-runtime**: Rule bootstrap now surfaces source-aware WFL diagnostics for rule-file parse errors, semantic compile errors, and intermediate topology cycle errors.

### Fixed

- **wf-lang**: Improved WFL diagnostic location selection for `yield` errors so repeated tokens in `match`, `entity`, and `yield` clauses point to the failing `yield` argument, including inline single-line rules.

## [0.1.27] — 2026-07-09

### Added

- **wf-lang**: Added type checking and inference for new WFL helper functions: `now()`, `now_s()`, `now_ms()`, `now_us()`, `now_ns()`, `is_blank()`, `null_if_blank()`, `default_if_blank()`, `md5()`, `sha1()`, `sha256()`, `hex()`, and `stable_id()`.
- **wf-engine**: Added runtime support for current engine time helpers, blank-string helpers, hash/hex helpers, and stable alert ID generation in both L2 expression evaluation and yield/L3 evaluation paths.

### Fixed

- **wf-engine**: `now_*` helpers now share one cached timestamp within a single expression and across all yield fields for one output record, preventing `created_time` / `created_ns` drift inside the same alert.
- **wf-engine**: `stable_id()` now hashes typed, length-prefixed value segments instead of ambiguous separator-joined values, avoiding collisions when inputs contain separator-like bytes.

### Documentation

- **User guide**: Expanded the WFL language reference with current blank handling, current-time, time formatting/parsing, hash/encoding, stable ID, and multivalue function behavior.

## [0.1.26] — 2026-07-09

### Added

- **wf-config**: Added source-level `enable` support so disabled sources can stay in topology configuration without being started.
- **wf-data / wf-runtime**: Added shared time parsing support for source ingestion and runtime timestamp conversion.

### Fixed

- **wf-config tests**: Updated fusion config tests for source enable handling and time parsing coverage.

## [0.1.25] — 2026-07-02

### Added

- **External window config** (`windows.toml`): window configurations (`[window.xxx]`) can live in a separate file instead of inline in `wfusion.toml` — the loader reads the configurable path (`windows = "conf/windows.toml"`) and merges it with inline configs.

### Changed

- **Config loader**: origins are now tracked for windows defined in external files, so reload diffs stay accurate.

### Chore

- **cargo audit**: ignored RUSTSEC-2023-0071 (`rsa` Marvin Attack) — a deep transitive dependency via `wp-knowledge`; no patched version available, and the attack needs network-level timing observation that does not apply to this usage.

## [0.1.24] — 2026-07-01

### Added

- **RuntimeControlHandle**: A clonable handle (`Send + Sync`) for external callers (e.g., admin API server) to trigger hot reload on a running `Reactor`. Uses `mpsc` + `oneshot` channel for serialised, async-safe control — no two reloads run concurrently.
- **Reactor::run()**: New method that combines `wait_for_signal`, `shutdown`, and `wait()` into a single lifecycle loop with integrated reload control. Replaces the old `wait_for_signal(reactor.cancel_token())` pattern.
- **Reactor::apply_reload()**: Core hot-reload implementation. Compiles new rules, diffs per-window topology, and swaps rule tasks at runtime while preserving windows, router, sinks, evictor, and metrics tasks.
- **Reactor::swap_rule_tasks()**: Orchestrates cancelling old rule tasks, draining/flushing pending emits (with configurable timeout via `DEFAULT_RELOAD_DRAIN_TIMEOUT`), and spawning the new rule generation.
- **ReloadRequest / ReloadOutcome**: Control-channel types:
  - `ReloadRequest::Reload` — carries `RawFusionConfigTree`, `FusionConfig`, and a `oneshot::Sender<RuntimeResult<ReloadOutcome>>` for the reply.
  - `ReloadOutcome::Applied(FusionReloadPlan)` — reload succeeded.
  - `ReloadOutcome::Blocked(FusionReloadPlan)` — reload refused; plan lists changes that require a full restart.
- **WindowRegistry now RwLock-protected**: Four internal `HashMap`s (`windows`, `provider_windows`, `subscriptions`, `notifiers`) switched from bare `HashMap` to `RwLock<HashMap<…>>`, enabling concurrent read access during routing/eviction while allowing runtime window additions/replacements.
- **WindowRegistry::try_add_window()**: Add a new window at runtime — supports incremental hot reload (L2) without rebuilding existing windows.
- **WindowRegistry::try_replace_window()**: Replace a specific window definition at runtime — supports modification hot reload (L3).
- **FusionConfigLoader::load_raw()**: Splits config loading into raw TOML tree + effective `FusionConfig`, preserving origin tracking needed for reload diff.
- **RawFusionConfigTree::from_toml_str()**: Convenience constructor to parse raw config from an inline TOML string (useful for embedders and tests).

### Changed

- **Reactor lifecycle fields restructured**: `watchers: Vec<JoinHandle<…>>` split into `head_watchers` (alert, evictor), `tail_watchers` (receiver, metrics), and `rule_watch` — enabling hot-swap of rule tasks in isolation while keeping the rest of the engine running.
- **Dedicated `rule_cancel` token**: Rules get their own child `CancellationToken` (nested under root `cancel`), so reload can cancel just the rule tasks without stopping the rest of the engine.
- **CLI daemon flow**: `Reactor::start()` + `wait_for_signal()` + `reactor.shutdown()` + `reactor.wait()` replaced with `Reactor::start()` + `reactor.run()`. The loader now yields raw config alongside effective config.
- **Metrics::sample_windows()**: Updated to match `WindowRegistry::get_window()`'s new `&str` parameter signature.

### Fixed

- **Rule task drain deadlock**: Rule tasks whose `emit()` blocks on a full alert channel (not cancellation-responsive) would hang the hot swap indefinitely. Mitigated with `DEFAULT_RELOAD_DRAIN_TIMEOUT` (5 s); stale tasks are detached and reaped at the next reload or at final `wait()`.
- **Clippy `large_enum_variant`**: `ReloadRequest::Reload`'s `FusionConfig` field boxed with `Box<FusionConfig>` to reduce enum size.

## [0.1.23] — 2026-06-26

### Added

- **wf-config**: Added `[project_remote]` configuration section for remote project/schema fetching.

## [0.1.22] — 2026-06-25

### Changed

- Bump version 0.1.21 → 0.1.22.
- Removed unused source files.
- Added `cargo tree` dependency snapshot for workspace auditing.

## [0.1.21] — 2026-06-28

### Added

- **wf-lang**: WFG scenario AST (`wfg_ast.rs`) and parser (`wfg_parser/`) moved
  from `wfgen` (warp-fusion) into `wf-lang`, consolidating all language
  definitions in one crate.  Exported as `parse_wfg` alongside `parse_wfl` and
  `parse_wfs`.
- **wf-lang**: Added `fail()` and `error()` helper functions to the public error
  API for constructing `LangError` values without needing to import
  `ToStructError`.
- **wf-config**: Added `AdminApiConf` / `AdminApiTlsConf` / `AdminApiAuthConf`
  config structs for the admin API (`[admin_api]` section in wfusion.toml).
  Default port is `127.0.0.1:19080` to avoid conflict with warp-parse's
  `19090`.

### Changed

- Bump version 0.1.20 → 0.1.21.

### Removed

- **wf-lang**: Removed W002 lint (`lint_missing_on_close`) — the warning was
  pattern-based and could not determine whether a rule actually needed a
  close block, producing noise for legitimately event-only rules.

### Documentation

- **WFG design**: Canonical WFG design document moved from `warp-fusion` to
  `wp-reactor/docs/design/wfg-design.md`, co-located with the parser/AST
  implementation in `wf-lang`.

## [0.1.19] — 2026-06-24

### Documentation

- **WFG**: Moved the canonical WFG design document to
  `warp-fusion/docs/design/wfg-design.md`, where `wfgen` is implemented, and
  left `wp-reactor/docs/design/wfg-design.md` as a pointer to the migrated
  document.
- **WFL/WFG design alignment**: Updated design notes to distinguish
  `wp-reactor` library capabilities from the CLI/tooling implemented in the
  sibling `warp-fusion` repository, including `wfl test/replay/verify` and
  `wfgen` generation/verification workflows.
- **WFG syntax**: Aligned the WFG design with current `wfgen` parser behavior
  (`with(count)`, optional `for RULE`, `then use(...)`, extended `expect`
  metrics) and marked `not(...) within(...)` as parser-supported but not yet
  datagen-supported.

## [0.1.17] — 2026-06-21

### Added

- **wf-lang**: `collect_bind_tracking_aliases` now collects aliases from plain
  `Expr::Field(FieldRef::Qualified/Bracketed)` expressions. Previously only
  series functions (e.g. `count(e)`) contributed to `tracked_bind_aliases`;
  now `e.dip` in yield expressions correctly adds alias `e` to the set.
- **wf-engine**: `build_eval_context` now exposes bind_data and step_data
  field values as plain field names (e.g. `dip`) in addition to the existing
  prefixed keys (`_bind_e_field_dip`, `_step_0_field_dip`). This allows
  yield expression evaluators that look up fields by plain name to find them.
- **wf-lang tests**: 4 new unit tests for `collect_bind_tracking_aliases`
  covering qualified/bracketed/simple field refs and full yield expressions.
- **wf-engine tests**: 1 new unit test for `build_eval_context` verifying
  plain field name exposure from bind_data.

### Changed

- **wf-lang**: `collect_rule_bind_tracking_aliases` and
  `collect_bind_tracking_aliases` visibility changed `fn` → `pub(crate)` for
  testability.

### Fixed

- **wf-engine**: Fixed 2 pre-existing clippy warnings in
  `match_engine/tests/l2/expr.rs` (collapsible-if + let-unit-value).

## [0.1.15] — 2026-06-18

### Added

- **wf-runtime**: `DataSourceBatchSource` adapter (`wf-runtime/src/source/mod.rs`) —
  bridges `wp_connector_api::DataSource` to `wf_connector_api::BatchSource`,
  handling Arrow IPC / NDJSON / wp_arrow framed decode and EOF mapping.
- **wf-runtime**: `ArrowFramed` format extracts the wp_arrow frame tag and uses
  it as the routing stream name when no explicit `stream` param is configured.
- **wf-engine**: `external()` WFL function support — `ExternalCallHandler` trait
  + global `dispatch_external_call` + `eval_external` shared helper
  (`wf-engine/src/external.rs`). Both eval paths (executor + match_engine)
  route `external()` to the global handler.
- **wf-runtime**: `ExternalRuntime` + `RedisBackend` (`wf-runtime/src/external/`)
  — bridges WFL `external()` calls to `wp_knowledge::facade` (Redis backend).
  Bootstrap installs the handler and initializes Redis from `knowdb.toml`.
  Error handling: `external_exists` returns `Bool(false)` on Redis failure
  (fail-closed); `external_value` returns `None`.

### Changed

- **wf-connector-api integration landed.** Runtime now consumes source data
  via the `BatchSource` trait, replacing inline Arrow IPC / NDJSON decode logic
  in `spawn_external_source_tasks`.
- **`wp-core-connectors` upgraded 0.5.0 → 0.5.2.** Source factories validate
  `data_format` in `validate_spec`; `WireFormat` enum
  (`Ndjson` / `ArrowStream` / `ArrowFramed`) replaces the runtime's custom
  `SourceFormat`. Decode logic delegates to connector-layer shared helpers
  (`decode_arrow_ipc_batches` / `decode_arrow_framed_batches`).
- **`wp-connectors` upgraded v0.15.4 → v0.15.5.**
- **Config parameter renamed:** `format` → `data_format` for source payload
  format declaration (TCP / file / syslog sources).
- **Removed `listen_addr` from `Reactor`.** TCP listen address is a connector
  implementation detail, not tracked at the Reactor level. `spawn_receiver_task`
  now returns `TaskGroup` instead of `(Option<SocketAddr>, TaskGroup)`.
- **Removed dead `Receiver` struct** and inline TCP handler
  (`handle_connection` / `handle_connection_stream` / `read_frame` for TCP)
  from `receiver.rs`. Production code uses the connector factory path.
- **`wf-config`**: file source validation now reads `data_format` instead of
  `format`.
- **`wf-runtime`**: file source replay path now reads `data_format` instead of
  `format`.

### Fixed

- **EOF handling.** `DataSource` returning `SourceReason::EOF` no longer
  causes infinite retry loops — the source task exits cleanly when the stream
  ends.
- **Schema resolution.** Arrow formats (`ArrowFramed` / `ArrowStream`) skip
  pre-resolved window schema at startup — the schema is embedded in the IPC
  stream itself, so resolving from a (possibly empty) stream name was
  incorrect.
- **`external()` error handling.** `call_bool` returning `Ok(None)` (exists=false)
  now directly returns `Bool(false)` instead of incorrectly falling through to
  `call_value`. Previously, "password not in weak-password DB" would trigger a
  spurious HGET query.
- **`external()` code dedup.** Both eval paths now share `eval_external()`
  helper instead of duplicating arg-parsing logic.
- **`external()` test pollution.** `OnceLock` global handler test adjusted to
  avoid cross-test state leakage.

### Documentation

- `docs/source-architecture.md` rewritten to reflect the three-layer
  architecture (connector SourceFactory + WireFormat + BatchSource).
- `docs/user-guide/runtime-config.md` updated for connector-based TCP source
  params (`addr` / `port` / `framing` / `data_format`).
- `docs/design/arrow-tcp-stream-compatibility.md` marked as implemented.
- `docs/design/warp-fusion.md` Reactor struct updated (removed `listen_addr`).
- `docs/design/external-function-design.md` §6.1 error handling updated with
  full dispatch logic; §10 Phase 0 implementation details updated; §11.1
  known P0 limitations table added (L1-L5).
- All example TOML configs updated `format` → `data_format`.

## [0.1.12] — 2026-06-15

### Added

- **wf-runtime**: Added external source startup through the `wp-core-connectors` source factory registry, including builtin `file`, `tcp`, and `syslog` source factory registration.
- **wf-runtime**: Added global sink factory import support so application-registered `wp-core-connectors` sink factories are available during sink dispatcher bootstrap.

### Changed

- **Workspace**: Kept `wp-core-connectors` on the published `0.5` crate dependency and added `async-broadcast` for source acceptor lifecycle control.
- **wf-runtime**: External source ingestion now reuses WFS-to-Arrow schema resolution before routing decoded NDJSON payloads.
- **wf-runtime**: External source parameters are converted to typed JSON values (`bool`, integer, float, or string) before factory validation/build.

### Fixed

- **wf-config**: Batch mode validation again rejects enabled non-file sources, preventing daemon-style receivers from starting in batch runs.
- **wf-config**: Enabled external sources now require a non-empty `stream` so schema subscription failures are caught during configuration validation.
- **wf-runtime**: Unknown external source kinds now fail bootstrap with a clear error instead of being silently skipped.
- **wf-runtime**: External source decode and route failures are now logged and reflected in receiver decode / route error metrics.
- **wf-runtime**: Source acceptors now receive a `ControlEvent::Stop` on runtime cancellation.

## [0.1.7] — 2026-06-12

### Added

- **wp-core-connectors**: File and TCP sinks now support Arrow output via `protocol = "arrow"`.
- **wp-core-connectors**: Arrow file sinks support append mode and optional `sync` fsync for durability.
- **wp-core-connectors**: Arrow TCP sink supports automatic reconnect with exponential backoff.

### Changed

- **wp-core-connectors**: Arrow sink configuration consolidated under `protocol` dispatch (`"arrow"` / `"txt"`).

### Fixed

- **wp-core-connectors**: Invalid `protocol` values now produce a clear configuration error instead of silently defaulting to text mode.

## [0.1.3] — 2025-11-15

### Added

- **wf-core**: Added `CoreReason` and `CoreResult<T>` as the structured error boundary for core APIs.
- **wf-runtime**: Added `RuntimeReason` and `RuntimeResult<T>` for runtime lifecycle, receiver, metrics, tracing, schema, sink, and task boundaries.
- **wf-config**: Added `ConfigReason` and `ConfigResult<T>` for configuration loading, validation, path resolution, and sink configuration errors.
- **wf-lang**: Added `LangReason` and `LangResult<T>` for parser, validator, and compiler entry points.
- **wf-vars**: Added `VarsReason` and `VarsResult<T>` for variable expansion and resolution APIs.
- **wf-engine**: Added `EngineReason` and `EngineResult<T>` for the CLI boundary.

### Changed

- **Workspace**: Upgraded `orion-error` to `0.8.1` and adopted `#[derive(OrionError)]` reason enums with stable identities.
- **Workspace**: Removed `anyhow` from workspace and crate manifests used by `wf-core`, `wf-runtime`, and `wf-engine`.
- **wf-engine**: CLI failures now render structured `DiagnosticReport` output directly instead of converting runtime failures to unstructured errors.
- **wf-runtime**: Runtime task handles now return `RuntimeResult<()>`, preserving structured task failures through shutdown and supervisor joins.
- **wf-config**: Sink configuration variable expansion now wraps lower variable errors at the sink boundary while carrying the source file path in structured context.
- **wf-config**: Configuration APIs now use structured conversion paths (`source_err`, `source_raw_err`, and `conv_err`) instead of ad hoc string wrapping.
- **wf-lang**: Parser and compiler APIs now return structured errors while keeping parser-combinator internal error handling local to the parser.
- **wf-vars**: Variable expansion APIs now return structured errors with explicit resolve, template, and TOML reasons.

### Fixed

- **wf-runtime**: Metrics HTTP response write timeouts are now reported as structured timeout errors instead of being silently ignored.
- **wf-runtime**: Supervisor shutdown failures now preserve the lower structured error source chain instead of flattening it into a string detail.
- **wf-config**: Sink defaults, connector, business route, and infra route preprocessing failures now include structured `path` context.

### Docs

- **Docs**: Updated the error-handling design notes to describe the structured error boundaries across `wf-core`, `wf-runtime`, `wf-config`, `wf-lang`, `wf-vars`, and `wf-engine`.
- **Docs**: Updated configuration variable resolution examples and dependency notes to use `ConfigResult`, `VarsError`, and `orion-error`.

## [0.1.0]

### Added

- `wfusion` runtime config supports explicit `mode = "daemon" | "batch"`.
- Input sources are unified under `[[sources]]`; TCP ingress is configured as a source and no longer uses `[server]`.
- File source formats now include:
  - `ndjson`
  - `arrow_framed`
  - `arrow_ipc`
- `arrow_framed` file replay support was added for the current `wp_arrow` length-prefixed framed format.
- User documentation was reorganized into `docs/user-guide/` with topic pages:
  - `index.md`
  - `quick-start.md`
  - `language-reference.md`
  - `runtime-config.md`
  - `tooling.md`

### Changed

- Sink runtime integration now uses `wp-core-connectors`.
- Runtime output export is now record-first:
  - internal `OutputRecord` values are exported to `DataRecord` before sink dispatch
  - sink dispatch reuses the sink `send_record` path instead of a JSON-only path
- Structured runtime output now injects reserved engine fields with the `__wfu_` prefix:
  - `__wfu_id`
  - `__wfu_rule_name`
  - `__wfu_score`
  - `__wfu_entity_type`
  - `__wfu_entity_id`
  - `__wfu_origin`
  - `__wfu_close_reason`
  - `__wfu_fired_at`
  - `__wfu_emit_time`
  - `__wfu_summary`
- `yield_fields` are expanded into exported sink records alongside the fixed `__wfu_*` fields.
- `yield_fields` with array types are currently exported as compact JSON strings.

### Fixed

- Structured output export now preserves typed `yield_fields` for `ip`, `time`, and `hex` instead of degrading them to `chars`.
- Sink dispatch no longer relies on sink kind name prefixes such as `arrow-*` to decide the payload path.
- Reserved prefix conflicts are now rejected when user `yield_fields` attempt to emit fields under `__wfu_`.
- `wfgen verify` now accepts both legacy alert JSONL fields and the new structured `__wfu_*` runtime output fields.
- Close-path aggregate expressions in `score(...)` and `yield (...)` now evaluate against step context, including:
  - `count(alias)`
  - `count(step_label)`
  - `avg(alias.field)`
  - aggregate expressions nested inside `if ... then ... else ...` and builtin functions such as `concat(...)`
- Downstream `match + close` rules now aggregate intermediate float fields correctly from close-step data, so expressions such as `avg(x.__wfu_score)` and `avg(x.risk_score)` no longer collapse to `0.0`.
- When the same alias can resolve to both event-step and close-step context during close evaluation, aggregate lookup now prefers the close-step series to avoid double-counting.
- Close-path `count(alias)` and `avg/sum/min/max/first/last(alias.field)` now also work for filtered bind aliases declared in `events { ... }`, even when that alias is not used as a match step source.
- Event-path matches now process auxiliary filtered bind aliases before step-source aliases, so same-row expressions such as `count(hi)` and `avg(elevated.risk_score)` see the current row as well.
- `match`, `on each`, and `close` executor paths no longer silently drop `yield` fields when expression evaluation returns `None`; they now fail with explicit `RuleExec` errors.
- Checker validation now rejects ambiguous set-level aggregate expressions such as `avg(alias)`, `sum(alias)`, `min(alias)`, and `max(alias)`, while continuing to allow `count(alias)`.

### Docs

- User guide examples now document:
  - `arrow_framed` vs `arrow_ipc`
  - explicit file source format selection
  - structured output export semantics
  - `__wfu_*` reserved fields
  - array export behavior as JSON string
- Changelog now records the executor-side close aggregation fix, non-silent `yield` failures, and the checker restriction on ambiguous set-level aggregates.
