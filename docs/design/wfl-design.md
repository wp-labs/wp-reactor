# WFL v2.1 设计方案（整合版）
<!-- 角色：架构师 / 语言设计 | 状态：v2.1 对齐中（含实现对齐清单） | 更新：2026-02-26 -->

## 1. 设计目标与范围

### 1.1 目标
- 在保持轻量前提下，实现三件事：
  - 更简洁：默认可读语法，首屏可上手。
  - 更强表达：覆盖安全检测与实体行为分析主场景（阈值、时序、缺失、关联、基线、会话、评分）。
  - 更易懂：语法、语义、执行模型一一对应，可解释可调试。

### 1.2 范围
- WFL 是 WarpFusion 的检测 DSL，不是通用流计算平台 SQL。
- 优先支持：安全关联检测、风险告警归并与实体行为分析。
- 不追求：任意 DAG、任意子查询、全功能分析查询语言。

### 1.3 v2.1 升级目标（从“设计完整”到“可证明正确 + 可持续演进”）
- **可证明正确**：同一输入在 `online/replay/shuffle` 三条路径上结果一致（在容差内）。
- **可持续演进**：语法、输出字段、运行模式都能灰度发布与可回滚。
- **可运营治理**：规则上线前给出资源预算、兼容性报告与风险分级。

### 1.4 文档-实现对齐清单（2026-06-24）

> 本节按当前代码实现状态整理。若后文“设计目标/规划”与本节冲突，以本节为准。

| 条目 | 文档目标 | 当前实现状态 | 备注 |
|------|---------|--------------|------|
| `|>` 多级管道 + `_in` | L3 核心能力 | ✅ 已实现 | 解析、编译、运行、replay 均可用 |
| `conv { sort/top/dedup/where/top_ties }` | L3 核心能力 | ✅ 已实现 | 与 `fixed`/`hop` 窗口配合（sliding/session 拒绝，语义检查已加）；`top_ties` 并列全输出（RANK，2026-08-23） |
| `match<...:hop(size, slide)>` | L3 滑动窗口 | ✅ 已实现 | HOP 窗口：每事件扇入 size/slide 个覆盖窗口，`w_start+size` 收口（2026-08-23） |
| `match<...:session(gap)>` | L3 行为分析窗口 | ✅ 已实现 | gap 超时切段语义已落地 |
| `stats<dur:fixed\|session> group by(...) { agg as label }` | 声明式窗口统计 | ✅ 已实现 | 度量 count/sum/avg/min/max/distinct/last/top；每 (键×桶) 收口一行 |
| deferred join：`join ... reduce ... within [..] on ... as label emit at expr` | 事件到期关联 | ✅ 已实现 | `on each` 驱动挂起 → watermark 到期评估（Q8/Q9 形态，2026-08-23 端到端激活） |
| join 后 `where` 过滤 | L2 关联过滤 | ✅ 已实现 | 富化后输出前求值，false/None 抑制（Q3/Q20 形态） |
| `join snapshot/asof [within]/anti` | L2 关联能力 | ✅ 已实现 | 包含 asof 时间约束与右表时间列检查；parser/AST 已支持 `anti` |
| `limits { ... }` | v2.1 推荐声明 + 运行时预算 | ✅ 已实现 | 未声明给 Warning，声明后有编译/运行时约束 |
| 内联 `test { input/expect/options }` + `wfl test --shuffle --runs N` | Conformance 基础 | ✅ `warp-fusion` 已实现 | `wp-reactor` 有 parser/runner；同级 `warp-fusion` 提供独立 `wfl` CLI |
| `yield@vN` 与契约版本治理 | v2.1 强制能力 | ⚠️ 部分实现 | 已做 `@vN` 与 `meta.contract_version` 一致性检查；未做到“每条规则强制声明” |
| `pattern name(...) { ... }` | 可组合规则片段 | ✅ 已实现 | 编译前文本展开，`wf explain` 可保留来源 |
| `on each alias [where expr]` | 逐条无状态规则 | ✅ 已实现 | 不创建 match instance；不能作为 pipeline stage |
| `match` 内 `resolve` 子句 | 告警生命周期（firing/resolved） | ✅ 已实现 | 语法/校验/计划 + `wf-cep` episode 状态机 + `wf-engine` 契约字段 + yield 元字段（`@__wfu_status` / `@__wfu_episode_*`）+ flush 收尾。尾项：专用 resolved 指标与 wfgen oracle。设计见 [alert-lifecycle-design.md](alert-lifecycle-design.md) |
| `yield` 时间系统变量 | 告警时间语义字段 | ✅ 已实现 | `@event_first_time` / `@event_last_time` / `@evidence_start_time` / `@evidence_end_time` / `@window_start_time` / `@window_end_time` / `@emit_time` |
| `yield` 引用 wfusion 元字段 | 输出元字段映射为普通字段 | ✅ 已实现 | 支持 `rule_name = @__wfu_rule_name`；左侧仍禁止 `__wfu_*` |
| `yield preset` | 复用公共输出字段集合 | ✅ 已实现 | 支持 `yield preset name <params...> (...)` 与 `yield target : preset<args...> (...)` |
| `_global.wfl` / project prelude | 项目级公共声明入口 | ✅ 已实现 | 从 `runtime.rules` glob 的非通配前缀目录自动加载，只承载 `yield preset` 声明，不自动引入可执行 rule |
| `meta.lang` 强制 | v2.1 治理 | ❌ 未实现 | 当前 checker 未强制每条规则声明 `meta.lang` |
| `derive { ... }` | L2 特征派生 | ❌ 未实现 | AST/解析/编译链路未接入 derive block |
| `score { item = expr @ weight; ... }` | L2 可解释评分 | ❌ 未实现 | 当前仅支持 `score(expr)` |
| 隐式 `yield (...)` | L3 语法糖 | ❌ 未实现 | 当前 `yield` 目标窗口仍必填 |
| RulePack/`pack.yaml`/`lint --strict`/`meta.lang` 强制 | v2.1 治理 | ❌ 未实现 | `warp-fusion` 有 `wfl lint` CLI，但尚未形成 RulePack/strict 治理闭环 |
| ExplainJSON / CostPlan / baseline 持久化 | v2.1 工程化能力 | ❌ 未实现 | 当前 explain 为文本输出，未产出机器可消费 JSON 与成本计划 |
| M29 传输可靠性三档 | `best_effort/at_least_once/exactly_once` | ❌ 未实现 | 当前仍以 best-effort 路径为主 |

**已知语义偏差（需文档与实现后续统一）：**
- `time_bucket`：实现采用“秒数数值参数”；函数参数位置的 `5m` 会在解析时转换为秒数 `300`。
- `expect { hit[i].field(...) }`：语法已支持，但执行器目前返回“not yet supported”。
- `wp-reactor` 未提供独立 `wfl` CLI；同级 `warp-fusion` 已提供 `wfl test/replay/verify/explain/lint/fmt`。

---

## 2. 核心思想：一个语义内核

> WFL 是前端语言；真正执行的是 Core IR。语法可以演进，语义内核不漂移。

### 2.1 Core IR 四原语（唯一真相源）
1. `Bind`：绑定事件源（window + filter）。
2. `Match`：按 key+duration 维护状态机并求值步骤。
3. `Join`：对匹配上下文做 LEFT JOIN enrich。
4. `Yield`：写入目标 window（含系统字段）。

### 2.1.1 wfusion 管理元字段

wfusion 告警输出包含一组由平台管理的元字段，字段名统一使用 `__wfu_` 前缀。它们不是业务字段，也不能由规则在 `yield` 左侧直接声明或覆盖。

统一元字段目录是字段名、类型和可用范围的唯一来源。当前字段集：

| 字段 | 类型 | 说明 |
|------|------|------|
| `__wfu_id` | `chars` | 告警内容标识 |
| `__wfu_rule_name` | `chars` | 触发规则名 |
| `__wfu_score` | `float` | 规则评分 |
| `__wfu_entity_type` | `chars` | 实体类型 |
| `__wfu_entity_id` | `chars` | 实体标识 |
| `__wfu_origin` | `chars` | 告警来源路径 |
| `__wfu_close_reason` | `chars` | close 路径原因；非 close 路径为空字符串 |
| `__wfu_fired_at` | `chars` | 告警触发时间，沿用当前导出格式 |
| `__wfu_emit_time` | `chars` | 引擎发出时间，沿用当前导出格式 |
| `__wfu_summary` | `chars` | 引擎生成的告警摘要 |

WFL 的 `yield` 表达式允许读取这些元字段，并映射到普通输出字段：

```wfl
yield security_alerts (
    rule_name = @__wfu_rule_name,
    score = @__wfu_score
)
```

语义约束：

- 左侧 `rule_name` / `score` 是目标 output window 的普通字段，必须在 `.wfs` 中声明并通过类型检查。
- 左侧仍禁止 `__wfu_* = ...`，避免规则覆盖平台管理字段。
- 右侧 `@__wfu_*` 只在 `yield` 表达式上下文可用；`where`、`score(...)`、`entity(...)` 中不可用。
- `@__wfu_*` 的类型来自统一元字段目录，例如 `@__wfu_rule_name: chars`、`@__wfu_score: float`。
- 写入 intermediate window 的平台字段使用独立的受限目录，目前只自动注入 `__wfu_rule_name`、`__wfu_score`、`__wfu_entity_type`、`__wfu_entity_id`。
- `wf_meta_disable` 仍只影响 sink 输出阶段，不影响规则内部将元字段映射为普通字段。

### 2.2 语法糖策略
- `|>`、`conv`、隐式 window 都是语法糖。
- 编译阶段先 desugar 成 Core IR，再交运行时。
- 运行时不理解语法糖，只执行 Core IR。

---

## 3. 三文件 + RulePack 模型

### 3.1 文件职责
- `windows.wfs`：逻辑数据定义（window、field、time、over）。
- `rules.wfl`：检测逻辑（bind/match/join/yield）。
- `runtime.toml`：物理参数（mode、max_bytes、watermark、sinks）。

### 3.2 RulePack 入口
- `pack.yaml` 作为统一入口，声明版本、语言配置、特性和文件列表。

```yaml
version: "2.1"
language: "wfl-2.1"
default_features: ["l1", "l2"]
conformance: "strict"
windows:
  - windows/security.wfs
rules:
  - rules/brute_scan.wfl
runtime: runtime/wfusion.toml
```

### 3.3 设计约束
- `.wfs` 是上游依赖（先有数据定义，后有规则）。
- `.wfl` 仅能引用 `use` 导入的 window。
- `.toml` 只管物理参数，不写业务规则。

### 3.4 v2.1 治理字段（新增）
- RulePack 级：`language` 与 `conformance` 必填；`conformance` 目标允许 `strict|compat`。
- Rule 级：每条规则必须声明 `meta.lang`（如 `"2.1"`）和 `meta.contract_version`（输出契约版本号）。
- 发布门禁目标：`wfl lint --strict` 校验治理字段完整性，缺失即编译错误。

> 当前实现状态：同级 `warp-fusion` 已提供 `wfl lint`，但 RulePack、`--strict`、`meta.lang` 强制校验尚未落地；`yield@vN` 与 `meta.contract_version` 的一致性校验已实现。

---

## 4. 能力分层（L1/L2/L3）

### L1（默认，MVP）
- `events + match + score + entity + yield + fmt()`
- 含：OR 分支（`||`）、复合 key（`match<f1,f2:dur>`）、`on close`/`and close` 双模式关闭
- 含：`count`/`sum`/`avg`/`min`/`max`/`distinct` 聚合
- 含：`$VAR` / `${VAR:default}` 变量预处理
- 场景：阈值、单步/多步时序、缺失检测、基础聚合。

### L2（增强）
- `join + baseline + window.has() + 条件/字符串/时间函数`
- 场景：情报关联、异常偏离、集合判定、实体建模。

### L3（高级，feature gate）
- `|>`、`conv`、`fixed`、`session(gap)`、`hop(size, slide)`、集合/统计函数、`stats<>` 声明式统计、隐式中间窗口。
- 场景：多级聚合、Top-N、固定间隔报表、后处理、滑动热点统计。

> 当前代码没有解析 rule 内 `features [...]`；L3 能力由语义检查和具体语法使用约束。

### 4.1 v2.1 强制能力（由提案升级为主规范）
- 显式 key 映射：多源异名字段必须使用 `key { logical = alias.field }`。
- Join 时点语义：`join` 必须显式声明 `snapshot`、`asof [within dur]` 或 `anti`。
- 规则资源预算：推荐每条规则声明 `limits { ... }`；省略时编译器发出 Warning。
- 输出契约版本：推荐 `yield target@vN (...)`；当前仅在声明 `@vN` 时校验它与 `meta.contract_version` 一致。
- 一致性测试门禁：内联 `test` 已可作为库级 contract runner；独立 CLI 与发布门禁仍待补齐。

**分层对照表：**

| 特性 | L1 | L2 | L3 |
|------|:--:|:--:|:--:|
| `use` / `rule` / `meta` / `events` | ✓ | | |
| `match<key:dur>` 单/复合 key、滑动窗口 | ✓ | | |
| 多步序列、`on close`/`and close`、OR 分支（`\|\|`） | ✓ | | |
| `count`/`sum`/`avg`/`min`/`max`/`distinct` | ✓ | | |
| `yield target (...)` 显式目标 | ✓ | | |
| `-> score(expr)` 单通道风险分 | ✓ | | |
| `score { item = expr @ weight; ... }` 分项评分 | | 规划 | |
| `derive { x = expr; ... }` 特征派生块 | | 规划 | |
| `fmt()` 格式化 | ✓ | | |
| `$VAR` 变量预处理 | ✓ | | |
| `join` 外部关联 | | ✓ | |
| `baseline()` 基线偏离 | | ✓ | |
| `window.has(field)` 集合判定 | | ✓ | |
| `entity(type, id_expr)` 实体声明 | ✓ | | |
| `fixed` 固定间隔窗口 | | | ✓ |
| `match<key:hop(size, slide)>` HOP 滑动窗口 | | | ✓ |
| `conv { sort/top/dedup/where/top_ties }` 结果集变换 | | | ✓ |
| `stats<dur:fixed\|session> group by(...)` 声明式统计 | | | ✓ |
| deferred join（`emit at`） | | | ✓ |
| `\|>` 多级管道 | | | ✓ |
| 隐式 yield | | | 规划 |
| 隐式中间 window（pipeline 展开） | | | ✓ |
| **── 行为分析扩展 ──** | | | |
| `if/then/else` 条件表达式 | | ✓ | |
| 字符串函数（`contains`/`regex_match`/`len`/`lower`/`upper`） | | ✓ | |
| 时间函数（`time_diff`/`time_bucket`） | | ✓ | |
| 集合函数（`collect_set`/`collect_list`/`first`/`last`） | | | ✓ |
| `match<key:session(gap)>` 会话窗口 | | | ✓ |
| 统计函数（`stddev`/`percentile`） | | | ✓ |
| 稳定统计上下文（`stat.count(...)`/`stat.value(...)`） | | | ✓ |
| 增强 `baseline(expr, dur, method)` | | | ✓ |
| baseline 持久化 | | | 规划 |

### 4.2 行为分析能力扩展（规划）

> 以下能力用于支持实体行为分析场景（用户会话建模、行为基线、风险评分），**不影响 Core IR 四原语和五阶段管道结构**。所有新能力均为函数/表达式/窗口模式/实体声明/特征派生扩展，编译器将新语法 desugar 到现有 Bind/Match/Join/Yield 框架内执行。

#### 4.2.1 L2 行为分析基础

**条件表达式**：`if expr then expr else expr`
- 分支计算，替代多规则拆分。
- 典型场景：按条件赋值（`if duration > 300 then "long" else "short"`）。
- 评分场景推荐辅助函数 `hit(cond)`，将 bool 条件映射为 1.0/0.0。

**时间函数**：
- `time_diff(t1, t2)` → float：两时间戳间隔（秒），用于响应时延分析、会话间隔计算。
- `time_bucket(field, interval)` → time：时间分桶，返回 epoch milliseconds，配合 `fixed` 做时间粒度归并。

**字符串函数**：
- `contains(field, pattern)` → bool：子串包含判定。
- `regex_match(field, pattern)` → bool：正则匹配判定。
- `len(field)` → digit：字符串长度。
- `lower(field)` / `upper(field)` → chars：大小写转换。
- `join(v1, ...)` / `join_by(separator, v1, ...)` → chars：按调用方给定内容拼接标量值，不做 trim、大小写转换、转义或长度前缀编码；可与 `sha1_n(text, length)` 组合生成规则自定义短 ID。

#### 4.2.2 L3 行为分析高级

**集合函数**（窗口内值收集）：
- `collect_set(alias.field)` → array/T：去重值收集（用于行为模式提取：一个会话访问了哪些资源）。
- `collect_list(alias.field)` → array/T：有序值收集（用于操作序列还原：按时间排列的操作链）。
- `first(alias.field)` → T：实例内按到达序首个被接受事件的字段值（跨整个实例窗口稳定，可用于组成稳定的聚合唯一键）。
- `last(alias.field)` → T：实例内按到达序最后被接受事件的字段值。

`collect_set(alias.field)` 和 `stat.count(window_event(alias))` 使用同一个 rule instance
内的 alias 事件集合；前者输出该集合中字段值的去重数组，后者输出该集合的事件数。
如果某条事件缺少 `field`，它仍计入 `stat.count(window_event(alias))`，但不会进入
`collect_set(alias.field)` 的数组。alias 字段样本集合规模有界：首个样本始终保留，另保留
最近最多 1024 个样本（合计至多 1025 个）；`collect_set` / `collect_list` / `first` / `last`
均基于这组样本。因此 `first` 不受窗口规模影响（始终是最早事件的值），`last` 始终是最新事件
的值；大窗口或重复字段值场景下，`collect_set(alias.field)` 的数组长度可能小于
`stat.count(window_event(alias))`。

位置约束（issue #101 同类位置）：这组函数只对 instance 收集序列求值，仅 yield/derive
上下文（score/entity/yield、match/close 规则的规则级 `let` 与 post-join `where`）提供该
序列；写进 wf-cep 逐事件/逐行求值的位置（`events` bind filter、`join ... within` 表达式界、
`emit at`）、`on each` 的 `where` filter / score / entity / yield / `let` / post-join `where`，
或 stats 度量 `where` / `conv` 表达式时恒求值为空 → 静默不触发，checker 直接拒绝。

同一闸门还覆盖另外两项动态上下文：`window.has(...)` 需要窗口查找（只有 bind filter 与
分支 guard 带窗口表可用；instance 位置 score/entity/yield·`let`·post-join `where`、`within`
界 / `emit at` / `on each` 全部位置 / stats 度量 `where` / `conv` 表达式均拒绝），
`baseline(...)` 的滚动状态只在 event guard 上跨事件累积（除 guard 外一律拒绝；其它位置
每次从空表起步 → `deviation()` 恒 `0.0`，是**常数**而非空值；`baseline_dev` 走全局 store
不受限）。位置能力矩阵：instance 上下文提供实例序列（L3 可用），bind filter 额外提供窗口
查找；逐行求值、三项能力皆无的位置还有 stats 度量 `where`（`stats_exec` 每行建 ctx）与
`conv` 链 `sort`/`dedup`/`where`（收口批按 output 逐行，ctx 只含 key 与 step label）。

注意分支 guard 的**两处求值**：累积阶段带窗口表与滚动状态；窗口收口时按 permissive 语义
重估（只把**显式 `false`** 当拦截），而重估用的合成事件只带 `close_reason`——因此引用事件
字段的 guard 在重估时得 `None`（不拦截），与累积阶段不会互相矛盾。

**会话窗口**：`match<key:session(gap)>`
- 按活动间隔自动分割会话：相邻事件时间差超过 `gap` 即切分新窗口。
- 与滑动窗口（固定时长）和 fixed（固定间隔）互补；适用于用户登录会话、操作序列等不规则时间跨度场景。
- `gap` 为 DURATION 类型，语义为"静默超时"。

**统计函数**：
- `stddev(alias.field)` → float：标准差（异常偏离检测）。
- `percentile(alias.field, p)` → float：分位数（P50/P95/P99 分析），`p` 为 0~100 的 digit。

**稳定统计上下文**：
- `stat.count(window_event(alias))` → digit：当前 rule instance/window 内，source alias `alias` 进入窗口的候选事件总数。
- `stat.count(match_event(label))` → digit：`on event` step label `label` 接受为证据的命中事件数；要求该 branch 使用 `count` measure。
- `stat.count(match_distinct(label))` → digit：`on event` step label `label` 的精确 distinct 数量；要求该 branch 使用 `distinct | count`。
- `stat.value(trigger(label))` → float：`on event` step label `label` 第一次满足阈值时的 measure value。
- `stat.value(final(label))` → float：`and close` step label `label` 在本次输出时的最终 measure value。
- `window_event(...)`、`match_event(...)`、`match_distinct(...)`、`trigger(...)`、`final(...)` 是统计 selector，只能作为 `stat.count(...)` / `stat.value(...)` 的参数使用。
- selector 参数是静态符号，不加引号；`alias` 必须引用当前规则 source alias，`label` 必须引用当前规则已命名的 match/close step label，缺失时编译失败。
- `match_event(label)` / `match_distinct(label)` / `trigger(label)` 只能引用 `on event` label；`final(label)` 只能引用 `and close` label。
- `stat.count(...)` / `stat.value(...)` 只允许在 `yield` 表达式里使用。
- 第一版只读取规则运行时已经维护的 window/event、branch、distinct、measure 快照，不支持任意字段统计，避免无界内存成本。

**增强基线**：
- `baseline(expr, dur, method)` 扩展 `method` 参数：`mean`（默认）/ `ewma`（指数加权） / `median`。
- 基线持久化：基线状态定期快照落盘，重启后恢复（不从零冷启动）。

**单通道风险评分**：当前实现为 `-> score(expr)`；`-> score { ... }` 为规划项。
- 规则层仅产出单一风险分，不再在规则中声明等级。
- 支持跨规则累加：多条规则对同一实体产出 score，下游聚合总分。
- `score(expr)` 中 `expr` 须为 digit/float 类型。

#### 4.2.3 结构影响评估

| 组件 | 是否变更 | 说明 |
|------|:--------:|------|
| Core IR 四原语 | 否 | Bind/Match/Join/Yield 不变 |
| 主执行链 | 调整 | 执行链统一为 BIND→SCOPE→JOIN→ENTITY→YIELD→CONV；其中 ENTITY 为声明位，不引入独立计算算子 |
| 表达式求值器 | 扩展 | 新增 `if/then/else` 节点、新内置函数 |
| WindowStore | 扩展 | 新增 session window 模式 |
| MatchEngine | 扩展 | 支持 session gap 触发窗口切分 |
| YieldWriter | 扩展 | 支持 `score` 输出与 `entity_type/entity_id` 系统字段注入 |
| 运行时状态 | 扩展 | baseline 持久化需增加 snapshot 组件 |

---

## 5. WFL 语义模型（整合原方案）

WFL 采用固定主执行链，阶段顺序不可变（`entity(...)` 为 YIELD 前置声明，不新增独立执行阶段）：

`BIND -> SCOPE -> JOIN -> ENTITY -> YIELD -> CONV`

- BIND：`events { alias : window && filter }`
- SCOPE：`match<keys:window_spec> { on event ... [on close|and close ...] } -> score(expr)` / `on each alias [where expr] -> score(expr)`
- JOIN：`join dim_window snapshot on sip == dim_window.ip`、`join dim_window asof within 24h on ...` 或 `join dim_window anti on ...`
- ENTITY：`entity(host, e.host_id)`（必选，声明规则输出实体键）
- YIELD：`yield target_window[@vN] (field = expr, ...)`；当前目标窗口必填。
- CONV（L3）：`conv { where/sort/top/dedup ... }`

### 5.1 关键统一（解决旧版歧义）
- **Step 数据源必须显式**：`source_ref | ...`，不允许空 source。
- `|>` 展开后，后续 stage 自动绑定编译器注入别名 `_in`（显式可见，可 `wf explain` 查看）。`_in` 是保留标识符，用户不可作为普通别名使用。
- `yield` 采用 **子集映射**：yield 命名参数 + 系统字段必须是目标 window fields 的子集（名称、类型一致）。
- yield 中不得出现未定义字段；未覆盖的非系统字段写入 `null`。同一输出 window 可被多条规则复用。
- `match` 采用显式双阶段：`on event { ... }`（必选）+ 可选关闭块。关闭块有两种模式：
  - `on close { ... }`：OR 模式（默认），事件路径与关闭路径**独立**触发告警；
  - `and close { ... }`：AND 模式，事件路径与关闭路径**同时满足**才在关闭时触发单次告警。
- `on each alias [where expr] -> score(...)` 为逐条无状态规则：对别名 `alias` 的每条输入独立求值一次，不创建 match instance，不参与窗口关闭/超时扫描。
- `yield` 可引用当前规则的系统值 `@score`，用于把 `-> score(expr)` 的结果映射到业务字段；`@score` 仅在 `yield` 中合法，并且可像普通数值一样继续参与 `yield` 表达式计算。
- `yield` 时间系统变量采用明确语义命名：`@event_first_time` / `@event_last_time` 表示窗口内候选事件（进入实例的被接受事件）的首尾时间；`@evidence_start_time` / `@evidence_end_time` 表示本次命中证据事件的首尾时间；`@first_match_time` 表示实例首次完整命中的引擎处理墙钟；`@window_start_time` / `@window_end_time` 表示规则窗口边界；`@emit_time` 表示本次输出记录的稳定产出时间。它们类型均为 `time`，且只允许出现在 `yield` 表达式中。
- `derive { ... }` 为规划中的特征派生块；当前解析器不接受该语法。
- `entity(type, id_expr)` 为实体建模一等语法，禁止再依赖 `yield` 手工拼 `entity_type/entity_id`。
- 推荐每条规则声明 `limits { ... }` 资源预算；省略时编译器发出 Warning（未来版本可能升级为错误）。当前运行时会执行声明的预算，但尚未产出独立 `CostPlan`。
- **聚合写法统一**：`alias.field | distinct | count` 与 `distinct(alias.field)` 在语义上等价，编译阶段统一 desugar 为同一聚合 IR。
- 新增 `test { input/expect }` 规则测试块：仅用于 `wf test`/CI 前置校验，不进入生产执行链。

---

## 6. Window Schema（.wfs）

### 6.1 EBNF（简化版）

```ebnf
schema_file   = { window_decl } ;
window_decl   = "window" , IDENT , "{" , { window_attr } , fields_block , "}" ;
window_attr   = stream_attr | time_attr | over_attr ;
stream_attr   = "stream" , "=" , ( STRING | string_array ) ;
string_array  = "[" , STRING , { "," , STRING } , "]" ;
time_attr     = "time" , "=" , IDENT ;
over_attr     = "over" , "=" , ( DURATION | "0" ) ;
fields_block  = "fields" , "{" , { field_decl } , "}" ;
field_decl    = field_name , ":" , field_type ;
field_name    = IDENT | dotted_ident | quoted_ident ;
dotted_ident  = IDENT , "." , IDENT , { "." , IDENT } ;   (* 兼容 WPL 产出的 detail.sha256 类字段 *)
quoted_ident  = "`" , { ANY - "`" } , "`" ;               (* 包含特殊字符时使用反引号 *)
field_type    = base_type | "object" | "array" | ("array" , "/" , base_type) ;
base_type     = "chars" | "digit" | "float" | "bool" | "time" | "ip" | "hex" ;
```

### 6.2 语义约束（保留原设计）
- window 名称全局唯一。
- `over > 0` 时 `time` 必选且类型为 `time`。
- `over = 0` 表示静态集合，可省略 stream/time。
- 多 stream window 要求 schema 兼容。
- 无 `stream_tag` 属性的 window 仅作为 yield 目标（不订阅任何数据流）。

### 6.3 类型映射
- `chars -> Utf8`
- `digit -> Int64`
- `float -> Float64`
- `bool -> Boolean`
- `time -> Timestamp(Nanosecond, None)`
- `ip/hex -> Utf8`
- `object -> Struct/Object`
- `array -> List(Any)`
- `array/T -> List(T)`

---

## 7. WFL 文法

> L3 特性（`|>`、`conv`、`fixed`）以 `(* L3 *)` 标注。L1/L2 实现可忽略带 L3 标注的产生式。
>
> 未实现的产生式以 `(* 未实现 *)` 标注。标注的产生式保留完整语法定义供前瞻参考，当前编译器不解析。

```ebnf
wfl_file      = { use_decl } , { pattern_decl } , { rule_decl } , { test_block } ;
use_decl      = "use" , STRING ;
pattern_decl  = "pattern" , IDENT , "(" , IDENT , { "," , IDENT } , ")" , "{" , raw_match_with_score_body , "}" ;
rule_decl     = "rule" , IDENT , "{" , [ meta_block ] , events_block , stage_chain , [ limits_clause ] , "}" ;

stage_chain   = ( pattern_call | stage , { "|>" , stage } ) , entity_clause , yield_clause , [ conv_clause ] ;  (* |> 和 conv 为 L3 *)
stage         = trigger_clause , [ "->" , score_expr ] , { join_clause } ;
trigger_clause= match_clause | each_clause ;
pattern_call  = IDENT , "(" , pattern_arg , { "," , pattern_arg } , ")" ;

meta_block    = "meta" , "{" , { IDENT , "=" , STRING } , "}" ;

events_block  = "events" , "{" , event_decl , { event_decl } , "}" ;
event_decl    = IDENT , ":" , IDENT , [ "&&" , expr ] ;

match_clause  = "match" , "<" , match_params , ">" , "{" , [ key_block ] , on_event_block , [ close_block ] , "}" ;
match_params  = [ field_ref , { "," , field_ref } ] , ":" , window_spec ;
each_clause   = "on" , "each" , IDENT , [ "where" , expr ] ;
key_block     = "key" , "{" , key_item , { key_item } , "}" ;
key_item      = IDENT , "=" , field_ref , ";" ;
window_spec   = DURATION                              (* 滑动窗口 *)
              | DURATION , ":" , "fixed"              (* 固定间隔窗口 *)
              | "session" , "(" , DURATION , ")"      (* 会话窗口，L3 行为分析，已实现 *)
              | "hop" , "(" , DURATION , "," , DURATION , ")" ;  (* HOP 滑动窗口 size,slide；size % slide == 0，已实现 *)
on_event_block= "on" , "event" , "{" , match_step , { match_step } , "}" ;
close_block   = close_mode , "close" , "{" , match_step , { match_step } , "}" ;
close_mode    = "on"                                    (* OR 模式：事件路径与关闭路径独立触发 *)
              | "and" ;                                 (* AND 模式：两路径同时满足才触发 *)
match_step    = step_branch , { "||" , step_branch } , ";" ;
step_branch   = [ IDENT , ":" ] , source_ref , [ "." , IDENT | "[" , STRING , "]" ] , [ "&&" , expr ] , pipe_chain ;
source_ref    = IDENT ;                (* events 别名 或 |> 后续 stage 的 _in *)
(* 全局硬限制（超限一律编译期报错）：
   1) 表达式嵌套分组 <= 5 层——防深嵌套把递归下降打爆栈（栈溢出不可捕获）；
   2) 同一分组内的算子链 <= 16 层（`a+b+c`、`a||b||c`、`not not …` 各算一层，
      分组重置计数）——算子链在解析器里是 loop、不吃解析栈，却会构造出与项数
      同阶的左深 AST，下游按 AST 递归的遍历（类型检查 / 常量折叠 / let 内联 /
      键派生 / 代码生成）同样会打爆栈；两条限制合起来给出「任一表达式沿路径的
      链式深度 <= (5+1) x 16 = 96 层」的硬上界（实测安全线 ~254 层）；
   3) 规则级 `let` 引用链 <= 5 层；*)
pipe_chain    = { "|" , transform } , "|" , measure , cmp_op , atomic_expr ;
                (* atomic_expr 必须是编译期常量：数字/字符串字面量（可取负、可括号算术），
                   或规则级常量 let（编译期内联为字面量；warp-fusion#101）。
                   pipeline stage 内规则级 let 不可用（stage scope 无 let 绑定）。
                   字段引用 / 函数调用在触发判定中求值不出结果 → 分支永不触发，
                   checker 直接拒绝（warp-fusion#101）。 *)
transform     = "distinct" ;
measure       = "count" | "sum" | "avg" | "min" | "max" ;

join_clause   = "join" , IDENT , join_mode , "on" , join_cond , { "&&" , join_cond } ;     (* L2 *)
join_mode     = "snapshot"
              | "asof" , [ "within" , DURATION ]
              | "anti" ;
join_cond     = field_ref , "==" , field_ref ;

(* deferred join（`emit at`，Q8/Q9 形态，已实现）：驱动事件挂起至到期评估 *)
deferred_join = "join" , IDENT , [ "reduce" , reduce_spec ] , [ "within" , bound , "," , bound ] ,
                "on" , join_cond , [ "as" , IDENT ] , "emit" , "at" , expr ;
reduce_spec   = ( "maxrow" | "minrow" | "top" ) , "(" , field_ref , [ "," , expr ] , ")" ,
                [ "tie" , "(" , field_ref , [ "desc" ] , ")" ] ;
bound         = [ "<" ] , expr ;

(* join 后 where 过滤（富化后、输出前，Q3/Q20 形态，已实现） *)
rule_where    = "where" , expr ;

score_expr    = "score" , "(" , expr , ")" ;                                   (* 简洁写法 *)

entity_clause = "entity" , "(" , entity_type , "," , expr , ")" ;              (* L1：实体声明，规则必选 *)
entity_type   = IDENT | STRING ;

yield_preset_decl = "yield" , "preset" , IDENT , [ "<" , [ yield_preset_param , { "," , yield_preset_param } , [ "," ] ] , ">" ] ,
                    "(" , [ named_arg , { "," , named_arg } , [ "," ] ] , ")" ;
yield_preset_param = IDENT , [ "=" , expr ] ;
yield_clause  = "yield" , yield_target , [ ":" , yield_preset_ref , { "," , yield_preset_ref } ] ,
                "(" , [ named_arg , { "," , named_arg } , [ "," ] ] , ")" ;
yield_target  = IDENT , [ "@" , "v" , INTEGER ] ;
yield_preset_ref = IDENT , [ "<" , [ expr , { "," , expr } , [ "," ] ] , ">" ] ;
named_arg     = yield_field , "=" , expr ;
yield_field   = IDENT ;

conv_clause   = "conv" , "{" , conv_chain , { conv_chain } , "}" ;             (* L3，已实现；fixed/hop 窗口 *)
conv_chain    = conv_step , { "|" , conv_step } , ";" ;                        (* L3，已实现 *)
conv_step     = ("sort" | "top" | "top_ties" | "dedup" | "where") , "(" , [ conv_args ] , ")" ;  (* L3，已实现 *)
conv_args     = expr , { "," , expr } ;                                        (* L3，已实现 *)

stats_clause  = "stats" , "<" , stats_window , ">" , [ "group" , "by" , "(" , field_ref , { "," , field_ref } , ")" ] ,
                "{" , stats_measure , { stats_measure } , "}" ;               (* 声明式窗口统计，已实现 *)
stats_window  = DURATION , ":" , "fixed" | DURATION , ":" , "session" ;
stats_measure = IDENT , "|" , stats_agg , [ "(" , field_ref , ")" ] , [ "as" , IDENT ] , ";" ;
stats_agg     = "count" | "sum" | "avg" | "min" | "max" | "distinct" | "last" | "top" , "(" , INTEGER , "," , field_ref , ")" ;

limits_clause = "limits" , "{" , limit_item , { limit_item } , "}" ;   (* 可选；省略时编译 Warning *)
limit_item    = "max_memory" , "=" , STRING , ";"
              | "max_instances" , "=" , INTEGER , ";"
              | "max_throttle" , "=" , STRING , ";"
              | "on_exceed" , "=" , STRING , ";" ;       (* throttle | drop_oldest | fail_rule *)

(* 规则测试（input/expect，供 wf test 使用） *)
test_block     = "test" , IDENT , "for" , IDENT , "{" , input_block , expect_block , [ options_block ] , "}" ;
input_block    = "input" , "{" , { input_stmt } , "}" ;
input_stmt     = "row" , "(" , IDENT , "," , field_assign , { "," , field_assign } , ")" , ";"
               | "tick" , "(" , DURATION , ")" , ";" ;
field_assign   = ( IDENT | STRING ) , "=" , expr ;
expect_block   = "expect" , "{" , { expect_stmt } , "}" ;
expect_stmt    = "hits" , cmp_op , INTEGER , ";"
               | "hit" , "[" , INTEGER , "]" , "." , hit_assert , ";" ;
hit_assert     = "score" , cmp_op , NUMBER
               | "origin" , "==" , STRING
               | "entity_type" , "==" , STRING
               | "entity_id" , "==" , STRING
               | "field" , "(" , STRING , ")" , cmp_op , expr ;
options_block  = "options" , "{" , { option_item } , "}" ;
option_item    = "close_trigger" , "=" , close_trigger_val , ";"
               | "eval_mode" , "=" , eval_mode_val , ";"
               | "permutation" , "=" , ( "shuffle" | STRING ) , ";"
               | "runs" , "=" , INTEGER , ";" ;
close_trigger_val = "timeout" | "flush" | "eos" ;
eval_mode_val  = "strict" | "lenient" ;

(* 表达式（简化） *)
expr          = or_expr ;
or_expr       = and_expr , { "||" , and_expr } ;
and_expr      = cmp_expr , { "&&" , cmp_expr } ;
cmp_expr      = add_expr , [ cmp_op , add_expr ]
              | add_expr , "in" , "(" , expr , { "," , expr } , ")"
              | add_expr , "not" , "in" , "(" , expr , { "," , expr } , ")" ;
cmp_op        = "==" | "!=" | "<" | ">" | "<=" | ">=" ;
add_expr      = mul_expr , { ("+" | "-") , mul_expr } ;
mul_expr      = unary_expr , { ("*" | "/" | "%") , unary_expr } ;
unary_expr    = [ "-" ] , primary ;
atomic_expr   = unary_expr ;
primary       = NUMBER | STRING | "true" | "false"
              | field_ref
              | system_var
              | close_reason_ref
              | func_call
              | if_expr
              | "(" , expr , ")" ;
if_expr       = "if" , expr , "then" , expr , "else" , expr ;                  (* L2 行为分析：条件表达式 *)
system_var    = "@score"
              | "@event_first_time"      (* 命中证据首条事件时间 *)
              | "@event_last_time"       (* 命中证据末条事件时间 *)
              | "@evidence_start_time"   (* 命中证据跨度起点 *)
              | "@evidence_end_time"     (* 命中证据跨度终点 *)
              | "@window_start_time"     (* 规则窗口开始时间 *)
              | "@window_end_time"       (* 规则窗口结束时间 *)
              | "@emit_time" ;           (* 稳定输出时间 *)
close_reason_ref = "close_reason" ;
func_call     = [ IDENT , "." ] , IDENT , "(" , [ expr , { "," , expr } ] , ")" ;
                (* window.has 的第二参数为 STRING 字面量（目标字段名），语法上走 expr→primary→STRING，
                   语义上由编译器按 T12 规则校验为目标 window 的字段名。 *)
field_ref     = IDENT
              | IDENT , "." , IDENT
              | IDENT , "[" , STRING , "]" ;              (* 访问带点字段：alias[\"detail.sha256\"] *)

(* 词法（简化） *)
IDENT         = ALPHA , { ALPHA | DIGIT | "_" } ;
NUMBER        = DIGIT , { DIGIT } , [ "." , DIGIT , { DIGIT } ] ;
INTEGER       = DIGIT , { DIGIT } ;                           (* 非负整数，用于 test hits/hit[idx] *)
STRING        = '"' , { ANY - '"' } , '"' ;
DURATION      = DIGIT , { DIGIT } , ( "s" | "m" | "h" | "d" ) ;
ALPHA         = "a".."z" | "A".."Z" | "_" ;
DIGIT         = "0".."9" ;
ANY           = ? any unicode char ? ;
```

### 7.1 保留标识符
- `_in`：`|>` 后续 stage 的隐式输入别名，编译器注入，用户必须以此名引用前级输出。
- `@score`：当前规则 score 系统值，只能在允许系统变量的表达式上下文中使用。
- `@event_first_time` / `@event_last_time`：命中证据首尾事件时间，只允许在 `yield` 中使用。
- `@evidence_start_time` / `@evidence_end_time`：本次命中所用证据（被接受为命中依据的事件）的跨度起点/终点；`@event_first_time` / `@event_last_time` 表达窗口内候选事件的首尾（二者不是别名）。
- `@window_start_time` / `@window_end_time`：规则窗口边界时间，只允许在 `yield` 中使用。
- `@emit_time`：稳定输出时间；同一条输出记录内多次引用必须取同一个值。
- `@name`：规划中的 `derive` 派生项引用前缀；当前解析器除 `@score` 外不接受任意 `@name`。
- `close_reason`：窗口关闭原因只读上下文字段（`timeout` / `flush` / `eos`）。

### 7.1.1 带点字段名访问
- `.wfs` 允许字段名包含 `.`（如 `detail.sha256`）。
- `.wfl` 引用这类字段时，使用下标形式：`alias["detail.sha256"]`，避免与 `alias.field` 命名空间歧义。

### 7.2 表达式与函数
- 表达式支持：`== != < > <= >= && || in not in + - * / %`。
- 内置函数：

| 函数 | 签名 | 层级 | 说明 |
|------|------|:----:|------|
| `count` | `count(alias)` → digit | L1 | 事件计数 |
| `sum` | `sum(alias.field)` → digit/float | L1 | 求和（field 须为 digit/float） |
| `avg` | `avg(alias.field)` → float | L1 | 平均值（field 须为 digit/float） |
| `min` | `min(alias.field)` → T | L1 | 最小值（field 须为可排序类型） |
| `max` | `max(alias.field)` → T | L1 | 最大值（field 须为可排序类型） |
| `distinct` | `distinct(alias.field)` → digit | L1 | 去重计数（须为 Column 投影） |
| `fmt` | `fmt(STRING, expr, ...)` → chars | L1 | 位置参数格式化，`{}` 占位符 |
| `baseline` | `baseline(expr, duration)` → float | L2 | 滚动基线均值（expr 须为 digit/float） |
| `baseline` | `baseline(expr, duration, method)` → float | L3 | 扩展方法：`mean`(默认)/`ewma`/`median`；支持持久化 |
| `window.has` | `window.has(field)` / `window.has(field, target_field)` → bool | L2 | 成员判定：判断当前上下文字段值是否存在于目标 window 字段值集合 |
| **── 行为分析扩展 ──** | | | |
| `if/then/else` | `if expr then expr else expr` → T | L2 | 条件表达式，两分支类型须一致 |
| `hit` | `hit(cond)` → float | 规划 | 条件命中映射；当前未实现 |
| `derive` | `derive { x = expr; ... }` | 规划 | 当前未实现 |
| `score`（分项） | `score { item = expr @ weight; ... }` | 规划 | 当前未实现 |
| `time_diff` | `time_diff(t1, t2)` → float | L2 | 两时间戳间隔（秒） |
| `time_bucket` | `time_bucket(field, interval_seconds)` → time | L2 | 时间分桶，返回 epoch milliseconds；第二参数为秒数数值，函数参数中的 `5m` 会被解析为 `300` |
| `contains` | `contains(field, pattern)` → bool | L2 | 子串包含判定 |
| `startswith` / `endswith` | `startswith(text, prefix)` / `endswith(text, suffix)` → bool | L2 | 前缀/后缀判定 |
| `startswith_any` / `endswith_any` | `startswith_any(text, p1, ...)` / `endswith_any(text, s1, ...)` → bool | L2 | 多候选前缀/后缀判定 |
| `replace` | `replace(text, pattern, replacement)` → chars | L2 | 正则替换（SPL 对齐能力） |
| `replace_plain` | `replace_plain(text, from, to)` → chars | L2 | 普通字符串替换 |
| `trim` | `trim(field)` → chars | L2 | 去除字符串首尾空白 |
| `ltrim` / `rtrim` | `ltrim(field)` / `rtrim(field)` → chars | L2 | 去除左/右侧空白 |
| `concat` | `concat(expr, ...)` → chars | L2 | 字符串拼接 |
| `join` / `join_by` | `join(expr, ...)` / `join_by(separator, expr, ...)` → chars | L2 | 标量值拼接；取不到的参数按空字符串片段处理，不做 trim、大小写转换或转义 |
| `split` | `split(field, separator)` → array/chars | L2 | 按分隔符切分字符串为多值 |
| `regex_match` | `regex_match(field, pattern)` → bool | L2 | 正则匹配判定（pattern 须为 STRING 字面量） |
| `cidr_match` | `cidr_match(ip, subnet)` → bool | L2 | IP 子网判定（subnet 须为 STRING 字面量 `"addr/prefix"`，编译期校验；兼容 IPv4/IPv6，Sigma `|cidr` 等效） |
| `len` | `len(field)` → digit | L2 | 字符串长度 |
| `lower` | `lower(field)` → chars | L2 | 转小写 |
| `upper` | `upper(field)` → chars | L2 | 转大写 |
| `coalesce` | `coalesce(v1, v2, ...)` → T | L2 | 按顺序取第一个非 null 且非 blank 字符串的值 |
| `merge` | `merge(obj1, obj2, ...)` → object | L2/L3 | 对 object 做左到右浅合并，后面的同名 key 覆盖前面的 key；缺失的 object 字段引用按空对象处理，其他求值失败仍失败 |
| `isnull` / `isnotnull` | `isnull(expr)` / `isnotnull(expr)` → bool | L2 | 空值检查 |
| `abs`/`ceil`/`floor`/`round`/`sqrt`/`exp`/`sign`/`trunc`/`pow`/`log`/`clamp`/`is_finite` | 数学函数 | L2 | 数值表达式辅助函数 |
| `strftime` / `strptime` | 时间格式化/解析 | L2 | time/chars 转换 |
| `sha1_n` | `sha1_n(text, length)` → chars | L2 | SHA-1 小写十六进制前 N 位，N 为 1 到 40 的整数 |
| `collect_set` | `collect_set(alias.field)` → array/T | L3 | 窗口内字段值样本（首个样本 + 最近最多 1024 个）的去重收集；与 `stat.count(window_event(alias))` 基于同一 alias 事件集合 |
| `collect_list` | `collect_list(alias.field)` → array/T | L3 | 窗口内字段值样本（首个样本 + 最近最多 1024 个）的有序收集 |
| `mvjoin` | `mvjoin(array_expr, separator)` → chars | L3 | 多值数组按分隔符拼接为字符串（SPL 对齐能力） |
| `mvdedup` | `mvdedup(array_expr)` → array/T | L3 | 多值数组去重（保留首次出现顺序） |
| `mvindex` | `mvindex(array_expr, index[, end])` → T/array | L3 | 多值数组取元素或切片 |
| `mvsort` / `mvreverse` | `mvsort(array_expr)` / `mvreverse(array_expr)` → array/T | L3 | 多值数组排序/反转 |
| `first` | `first(alias.field)` → T | L3 | 实例内按到达序首个被接受事件的字段值（跨整个实例窗口稳定） |
| `last` | `last(alias.field)` → T | L3 | 实例内按到达序最后被接受事件的字段值 |
| `stddev` | `stddev(alias.field)` → float | L3 | 标准差 |
| `percentile` | `percentile(alias.field, p)` → float | L3 | 分位数（p 为 0~100） |
| `mvcount` | `mvcount(array_expr)` → digit | L3 | 多值/集合元素个数（SPL 对齐能力） |

- 当前 `score` 输出仅支持 `score(expr)`。`score { item = expr @ weight; ... }` 的分项贡献语义为规划项。
- `derive` 相关求值与 `@name` 引用为规划项，当前实现不解析。
- 集合判定（L2）：`window.has(field)` 判断“当前上下文字段值”是否存在于目标 window 的同名字段值集中；目标 window 须为静态集合（`over = 0`）或维度表。返回 `bool`。
- v2.1 中，`join` 必须显式声明 `snapshot/asof/anti`；`yield` 目标窗口必填，推荐携带契约版本（`target@vN`）。
- v2.1 中，`limits { ... }` 为推荐声明块（省略时编译器发出 Warning）；声明后作为运行时资源安全边界。

**`window.has(field)` 语义（L2）：**

| 问题 | 规则 |
|------|------|
| `field` 参数含义 | 参数是**当前上下文的字段值表达式**（如 `domain`、`req.domain`），不是字段名字面量。 |
| 匹配目标字段 | 默认按“同名字段”匹配：`window.has(req.domain)` 会在目标 window 中查找字段 `domain`。 |
| 异名字段匹配 | 使用两参数形式：`window.has(ctx_expr, "target_field")`，如 `bad_ips.has(req.sip, "ip")`。第二参数为 STRING 字面量（目标 window 字段名），避免与别名/标签解析冲突。 |
| 匹配范围 | 仅在目标字段上做等值成员判定，不做全字段扫描。 |
| 可用窗口类型 | 目标 window 必须是静态集合（`over = 0`）或维度表（低频更新、用于 enrich/查表；在 `runtime.toml` 通过 `role = "dimension"` 声明）。 |
| 判定时点 | 在规则求值时基于目标 window 的当前快照判定。 |

**聚合双写法（统一语义）：**

| 写法 | 示例 | 说明 |
|------|------|------|
| 管道式 | `scan.dport | distinct | count` | 常用于 `match` 步骤 |
| 函数式 | `distinct(scan.dport)` | 常用于 `yield` / `score(expr)` 表达式 |

- 两种写法编译后等价，统一到同一聚合 IR。
- 推荐：`match` 用管道式，`yield` 用函数式，保持可读性一致。

### 7.3 变量预处理（L1）

`.toml` 中 `[vars]` 定义的变量可在 `.wfl` 中引用，编译前文本替换：

```toml
# runtime.toml
[vars]
FAIL_THRESHOLD = "5"
SCAN_THRESHOLD = "10"
```

```wfl
match<sip:5m> {
  fail | count >= $FAIL_THRESHOLD;          // → count >= 5
  scan.dport | distinct | count > ${SCAN_THRESHOLD:10};  // 带默认值
}
```

- `$VAR`：直接替换，变量未定义则编译错误。
- `${VAR:default}`：变量未定义时使用默认值。
- 预处理发生在解析之前（纯文本替换）。

### 7.4 关键语义
- OR 分支：任一命中即转移；未命中分支字段为 `null`。
- `on event`：事件到达时求值；关闭块（`on close` / `and close`）：窗口关闭时求值（固定窗口到期、session gap 超时、flush 或 eos）。
  - `on close`（OR 模式）：事件路径与关闭路径各自独立判定，满足即触发告警。事件路径在条件满足时**立即**发出告警，不等待窗口关闭；关闭路径在窗口关闭时独立判定 `close_ok`。
  - `and close`（AND 模式）：事件路径满足后不立即发出告警，而是标记 `event_ok = true`。窗口关闭时判定 `close_ok`，**仅当 `event_ok && close_ok`** 才触发告警。
- 若省略关闭块，命中在事件路径即刻产出，不等待窗口关闭触发。关闭阶段不额外产出告警。
- `null` 与运行时异常按 `runtime.eval.mode` 执行（`strict` 或 `lenient`），避免规则结果漂移。
- `join`：固定 LEFT JOIN 语义。
- `conv`：仅 `fixed` 可用。
- 规则发布时，编译器同时校验 `limits`、契约版本兼容性与 conformance 套件结果。

---

## 8. 编译模型（整合原方案）

### 8.1 编译流水线
1. 变量预处理：`$VAR` / `${VAR:default}`。
2. 解析：`.wfs` + `.wfl` -> AST；`.wfl` 支持 `use`、`pattern`、`rule`、内联 `test`。
3. 语义检查：字段、类型、window 引用、over 约束、`join` 时间模式、`yield@vN` 契约声明。
4. 治理检查：`yield@vN` 与 `meta.contract_version` 一致性；`limits` 推荐声明（省略发 Warning）。`meta.lang` 强制和 RulePack 治理尚未落地。
5. desugar：展开 `pattern`、`|>`、隐式中间 window、`conv` 钩子。
6. 生成 `RulePlan`（供 MatchEngine 执行）。
7. 若存在 `test_block`，生成 contract runner 输入；该测试块不进入生产运行时。
8. 输出文本 explain；ExplainJSON、CostPlan、derive DAG 为规划项。

### 8.2 RulePlan 结构
```rust
pub struct RulePlan {
    pub name: String,
    pub binds: Vec<BindPlan>,
    pub match_plan: MatchPlan,
    pub each_plan: Option<EachPlan>,
    pub joins: Vec<JoinPlan>,
    pub entity_plan: EntityPlan,
    pub yield_plan: YieldPlan,
    pub score_plan: ScorePlan,
    pub pattern_origin: Option<PatternOriginPlan>,
    pub conv_plan: Option<ConvPlan>,
    pub limits_plan: Option<LimitsPlan>,
}
```

`CostPlan` 当前未实现。运行时预算通过 `LimitsPlan` 进入执行器。

```rust
pub struct JoinPlan {
    pub right_window: String,
    pub mode: JoinMode,                 // Snapshot | Asof { within } | Anti
    pub conds: Vec<JoinCondPlan>,
}

pub struct YieldPlan {
    pub target: String,
    pub version: Option<u32>,           // from optional yield@vN
    pub fields: Vec<YieldField>,
}
```

### 8.3 Parser/AST 草图（Match 双阶段）

```rust
pub struct MatchClauseAst {
    pub params: MatchParamsAst,
    pub key_map: Vec<KeyMapItemAst>,          // 可选；多源异名键时必填
    pub on_event: Vec<MatchStepAst>,           // 必选，且非空
    pub on_close: Option<CloseBlock>,          // 可选
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseMode {
    Or,  // "on close"  — 事件路径与关闭路径独立触发
    And, // "and close" — 两路径同时满足才触发
}

#[derive(Debug, Clone, PartialEq)]
pub struct CloseBlock {
    pub mode: CloseMode,
    pub steps: Vec<MatchStepAst>,
}

pub struct KeyMapItemAst {
    pub logical_key: String,
    pub source: FieldRefAst,                   // alias.field
}

pub struct MatchStepAst {
    pub branches: Vec<StepBranchAst>,          // 对应 `||`
}

pub struct StepBranchAst {
    pub label: Option<String>,
    pub source: SourceRefAst,
    pub field: Option<FieldSelectorAst>,
    pub guard: Option<ExprAst>,
    pub pipe: PipeChainAst,
}

pub struct EntityClauseAst {
    pub entity_type: EntityTypeAst,
    pub entity_id_expr: ExprAst,
}

pub enum JoinModeAst {
    Snapshot,
    Asof { within: Option<DurationLitAst> },
    Anti,
}
```

```rust
pub struct EntityPlan {
    pub entity_type: EntityType,
    pub entity_id_expr: ExprPlan,   // 运行期求值后统一归一化到 chars
}
```

```rust
pub enum MatchPhase {
    Event,
    Close,
}

pub enum CloseReason {
    Timeout,
    Flush,
    Eos,
}

pub struct MatchPlan {
    pub keys: Vec<FieldRef>,
    pub key_map: Option<Vec<KeyMapPlan>>,
    pub window_spec: WindowSpec,
    pub event_steps: Vec<StepPlan>,
    pub close_steps: Vec<StepPlan>,            // 为空时不产出关闭路径告警
    pub close_mode: CloseMode,                 // Or（默认）| And
    pub tracked_bind_aliases: HashSet<String>,
    pub tracked_bind_fields: HashMap<String, HashSet<String>>,
    pub tracked_plain_fields: HashSet<String>,
}
```

- 运行期判定依赖 `close_mode`：
  - **OR 模式（`on close`）**：事件路径在 `eval(event_steps)` 全部满足时**立即**发出告警，并设置 `event_emitted = true`；关闭路径在窗口关闭时独立求值 `close_ok = eval(close_steps)`，满足即发出关闭告警。两路径独立运作。
  - **AND 模式（`and close`）**：事件路径满足后仅标记 `event_ok = true`，不立即发出告警。关闭路径在窗口关闭时求值 `close_ok`，最终命中条件为 `event_ok && close_ok`，仅在关闭阶段发出单次告警。
  - **省略关闭块**：等价于无关闭路径。事件路径满足即刻发出告警，关闭阶段不额外产出告警。
- 关闭上下文：执行关闭块时注入 `close_reason ∈ {timeout, flush, eos}`。
- 派生求值：`derive_ctx = eval_once(derive_plans)` 为规划项，当前没有 `derive_plans`。
- 关闭块仅做条件判定，不新增独立 `join/yield` 执行动作。

### 8.4 explain 输出
- 展开后的规则（去语法糖）。
- 状态机图（状态/转移/超时）。
- 字段血缘（字段从哪来、在哪步变换）。
- 评分展开（`score { ... }` 展开后的分项贡献与总分公式）为规划项。
- 派生图（`derive` 项依赖 DAG 与求值顺序）为规划项。
- 机器可消费 JSON（稳定 schema，供 CI 比对与审计系统入库）为规划项；当前 explain 以文本输出为主。
- 规则决策 trace 模板（事件命中路径、join 取值时点、score_contrib 明细）。

---

## 9. 运行时执行模型（整合原方案）

### 9.1 固定执行链
`Receiver -> Router -> WindowStore -> MatchEngine -> JoinExecutor -> YieldWriter -> Sink`

### 9.2 事件驱动
- 新事件只分发到”引用该 window”的规则。
- 匹配成功后触发 join/yield。
- timeout wheel 定期触发窗口关闭与 maxspan 过期，并以 `close_reason = timeout` 执行 `on close` 求值。
- 显式 flush 触发时，`close_reason = flush`。
- 输入流结束（end-of-stream）触发时，`close_reason = eos`。

### 9.2.1 Join 执行
- Join 在 match 命中后、yield 输出前执行（`execute_match_with_joins` / `execute_close_with_joins`）。
- `execute_joins()` 接收 `event_time_nanos` 参数，按声明顺序逐个执行 join。
- Snapshot join 调用 `WindowLookup::snapshot()`；Asof join 调用 `WindowLookup::snapshot_with_timestamps()`。
- `RegistryLookup` 通过 `Window::time_col_index()` 获取时间列位置，使用 `batch_to_timestamped_rows()` 从 Arrow RecordBatch 提取 `(i64, HashMap)` 行。
- Close 路径 asof join 使用 `Instance.last_event_nanos`（实例最后处理事件时间），确保不会”前看”到实例生命周期之外的右表版本。

### 9.3 并发控制
- 全局 `Semaphore(executor_parallelism)`（注：键已移除——2026-08 后规则并发 = `rule_shards` 分片，每分片独立 rule task 通道，无全局信号量）。
- join/yield 包裹超时。
- 规则执行与 IO 解耦（避免阻塞主分发循环）。

---

## 10. 容错与一致性语义

### 10.1 传输层（可靠性分级）
- v2.1 将传输从“仅 best-effort”升级为可选分级：`best_effort` / `at_least_once` / `exactly_once`。
- 协议基础仍为 `wp-motor -> wp-reactor` 单向推送，帧格式 `[4B len][payload]`。
- 默认模式维持 `best_effort`（成本最低）；高价值场景可按配置切换更高可靠性。

**可靠性等级与适用场景：**

| 模式 | 语义 | 成本 | 典型场景 |
|------|------|------|----------|
| `best_effort` | At-Most-Once（允许丢失） | 最低 | 大规模在线检测、低延迟优先 |
| `at_least_once` | 至少一次（允许重复） | 中 | 需要可重放、可补算的生产检测 |
| `exactly_once` | 端到端幂等/事务一致 | 最高 | 高审计要求、逐条可追溯场景 |

**过载策略（必须配置）：**

| 项 | 规范 |
|----|------|
| 队列容量 | 接收侧/发送侧均使用有界队列，避免无界内存增长。 |
| 溢出策略 | `drop_oldest`（默认）\| `drop_newest` \| `sample`。 |
| 退化策略 | 连续溢出时触发限流或采样，并上报质量降级指标。 |
| 可观测性 | 至少暴露 `dropped_events_total`、`send_queue_full_total`、`reconnect_total`、`backpressure_seconds_total`。 |

建议配置（`runtime.toml`）：

```toml
[transport]
reliability = "best_effort"     # best_effort | at_least_once | exactly_once
frame = "len32_payload"         # [4B len][payload]
max_frame_bytes = 1048576
read_timeout = "30s"
write_timeout = "30s"

[transport.replay]              # reliability != best_effort 时启用
wal_dir = "/var/lib/warpfusion/transport-wal"
ack_timeout = "5s"
max_inflight = 10000

[transport.backpressure]
queue_capacity = 65536
on_overflow = "drop_oldest"     # drop_oldest | drop_newest | sample
sample_ratio = 0.2              # on_overflow=sample 时生效
max_block = "200ms"

[monitoring.thresholds]
dropped_events_ratio_warn = 0.001
backpressure_seconds_warn = 30
replay_lag_seconds_warn = 60
```

### 10.2 基线持久化（行为分析）
- 目标：避免重启后 baseline 从零冷启动，减少误报尖峰。
- 快照对象：`baseline(expr, dur[, method])` 的聚合状态（mean/ewma/median）。
- 恢复顺序：启动时加载最新快照后，从实时输入继续更新；历史缺口需依赖外部补数。

建议配置（`runtime.toml`）：

```toml
[behavior.baseline_store]
dir = "/var/lib/warpfusion/baseline"
snapshot_interval = "5m"
max_snapshots = 24
restore = "latest"             # latest | clean
```

### 10.3 风险告警幂等
- `alert_id = sha256(rule_name + scope_key + window_range)`。
- AlertSink 本地去重缓存 + 下游透传（风险告警输出）。

### 10.4 事件时间
- per-window：`watermark`、`allowed_lateness`、`late_policy`。
- 迟到策略：`drop | revise | side_output`。

---

## 11. 热加载策略

- 仅 `.wfl` 与 `[vars]` 支持热加载。
- `.wfs` 与运行时物理参数变更需重启。
- reload 采用 Drop 策略：丢弃在途状态机，立即切新规则。

### 11.1 匹配语义：reload = 重新开始匹配（2026-08-16 拍板）

reload 生效时刻是匹配语义的**硬边界**：

- 新规则世代只对 reload 之后**新到达窗口的事件**开始匹配；
- 窗口内已驻留的存量数据（reload 前已 append 的批次）**不回放、不重扫**：
  push 模式下规则经有界 channel 只收到新的广播，存量对新规则不可见；
- 旧规则世代的在途部分匹配状态被丢弃，不产出部分结果；横跨 reload 边界的
  匹配（如 reload 时尚未闭合的窗口聚合）不保证完整；
- 窗口本身（数据、watermark、schema）跨 reload 保留；拓扑变更（schema/window
  集合）被 `ReloadOutcome::Blocked` 拒绝，需重启（L4）后才清零。

该语义与 Drop 策略一致（旧状态丢弃 + 新状态从零），是当前实现的最简一致读法。
若未来业务要求"reload 后对存量重扫"，需引入回放通道或快照扫描，属架构级变更，
不在当前契约内。

```text
wf reload
  -> 读取新 .wfl + [vars]
  -> 语法/语义检查
  -> 编译 RulePlan
  -> 原子替换规则集
```

---

## 12. 语义约束（整合版）

### 12.0 Rule 头部与治理约束（v2.1）
- `meta.lang` 与“每条规则必须声明 `meta.contract_version`”是治理目标，当前 checker 尚未强制。
- `limits { ... }` 块推荐声明但当前非必需；省略时编译器发出 Warning（未来版本可能升级为编译错误）。块内各字段（`max_memory`、`max_instances`、`max_throttle`、`on_exceed`）均可省略，省略时编译默认值为 `None`（不限制），`on_exceed` 默认 `throttle`。
- 当 `yield target@vN (...)` 声明版本时，`vN` 必须与 `meta.contract_version` 一致；缺失或不一致为编译错误。
- `CostPlan` 与 high-risk 发布阻断为规划项，当前未实现。

### 12.1 Events
- 别名唯一；window 必须存在；过滤字段必须存在。
- `events {}` 不能为空；`on each alias` 中的 `alias` 必须来自同一规则的 `events` 声明。

### 12.2 Match
- `match<...>` 中 key 允许为空；但多事件源且存在异名键时，必须声明 `key { logical = alias.field }`。
- 固定窗口：`duration > 0`；会话窗口：`gap > 0`。
- `maxspan` 仅用于固定窗口，且 `maxspan <= 涉及 window 的最小 over`。
- `sum/avg` 仅数值；`distinct` 仅列投影。
- `on event` 块必选且至少包含一条 step。
- 关闭块（`on close` / `and close`）可选；若省略，关闭阶段不产出告警。
- `derive` 块为规划项，当前语法不支持。
- step 必须显式 source（不允许空 source）。
- `match` 与 `on each` 互斥；同一规则只能选择一种触发模型。

**双阶段求值语义：**

| ID | 规则 |
|----|------|
| M1 | `on event` 在每次事件到达时求值，更新事件阶段命中状态。 |
| M2 | 关闭块在窗口关闭时求值一次，得到 `close_ok`；若缺省则关闭阶段不产出告警。 |
| M3 | **OR 模式**（`on close`）：事件路径满足后**立即**发出告警并设 `event_emitted = true`，关闭路径 `close_ok` 满足时**独立**发出告警。两路径独立运作。 |
| M3a | **AND 模式**（`and close`）：事件路径满足后仅标记 `event_ok = true`，不立即发出。关闭路径的最终命中条件为 `event_ok && close_ok`，仅在关闭阶段发出单次告警。 |
| M4 | 关闭块只做条件判定，不引入新的 `join/yield` 动作；命中后仍按同一 stage 的 `join -> yield` 流程输出。 |

**`on each` 逐条求值语义：**

| ID | 规则 |
|----|------|
| EAC1 | `on each alias` 对该别名的每条输入独立求值一次，成功时立即进入 `join -> entity -> yield`。 |
| EAC2 | `on each` 不创建 scope key / instance，不参与 `scan_expired`、`flush close`、`eos close`。 |
| EAC3 | `where expr`（若存在）在单条事件上下文中求值；结果为 `false` 时直接跳过该条，不产出输出。 |
| EAC4 | `on each` 不支持 `on close` / `and close` / `close_reason`。 |
| EAC5 | `on each` 允许 `join`，其 join 观察时间固定为当前输入事件时间。 |
| EAC6 | `on each` 仍必须通过 `-> score_out` 产生系统字段 `score`，与 `match` 规则保持一致。 |
| EAC7 | `on each` 写出到可被下游继续消费的中间 window 时，输出记录的时间列默认继承当前输入事件时间；若目标 window 定义了 time 字段而 `yield` 未显式赋值，runtime 必须自动填入该时间。 |
| EAC8 | 中间 window 依赖图必须是有向无环图（DAG）；禁止规则自回写，也禁止多规则形成 `A -> B -> A` 之类的循环。 |

**`on each` 中间输出约定：**

- `on each -> score(...)` 产出的 `__wfu_score` 表示“当前规则对当前输入记录的逐条评分结果”，可供下游继续计算；它不是“最终 alert 分数”。
- 中间 enriched 记录自动透传：`__wfu_score`、`__wfu_rule_name`、`__wfu_entity_type`、`__wfu_entity_id`。
- 当某个 window 被识别为中间消费目标时，编译器应将上述 `__wfu_*` 字段视为该 window 的隐式可用字段；用户无需在 `.wfs` 中重复声明。
- 中间 enriched 记录默认不暴露任何时间类 `__wfu_*` 系统字段。
- 因此中间层默认不带 `__wfu_fired_at`、`__wfu_scored_at`、`__wfu_emit_time`。
- 若目标 window 定义了 time 列，runtime 仅在用户未显式给该列赋值时，才将当前输入事件时间写入该 time 列，用于下游窗口推进；该时间列不因系统透传自动变成额外的 `__wfu_*` 字段。
- 若用户需要把时间作为普通业务字段保留下来，应在 `yield (...)` 中显式声明，例如 `event_time = e.event_time`。

**derive 求值规则（规划，当前未实现）：**

| ID | 规则 |
|----|------|
| D1 | `derive` 在 `on event/on close` 判定后求值，先于 `score` 与 `yield`。 |
| D2 | `derive` 在同一窗口内按声明顺序求值；每项仅计算一次并缓存。 |
| D3 | `@name` 仅可引用同一 `derive` 块内已声明项；前向引用编译错误。 |
| D4 | `derive` 禁止循环依赖；出现环时报编译错误。 |

**match key 解析规则：**

| ID | 规则 |
|----|------|
| K1 | `match<k1,k2:dur>` 中未限定名 key（如 `sip`）要求在本 match 涉及的所有事件源中都存在同名字段。 |
| K2 | key 可用限定名（如 `fail.sip`）消歧；仅影响解析，不改变“各事件源都需可提取该 key”的约束。 |
| K3 | 多事件源字段名不同（如 `fail.sip` vs `scan.src_ip`）时，必须使用 `key { logical = alias.field }` 显式映射；禁止自动推断。 |
| K4 | `key` 块中逻辑键名必须唯一；同一逻辑键映射到的字段类型必须一致。 |
| K5 | 复合 key 按逻辑键声明顺序形成键元组，各位置按 K1~K4 独立校验。 |

**session 模式约束：**

| ID | 规则 |
|----|------|
| S1 | `session(gap)` 中 `gap` 必须 > 0。 |
| S2 | session 关闭条件：同 key 在 `gap` 内无新事件（静默超时），或收到流结束/显式 flush。 |
| S3 | 关闭块（`on close` / `and close`）在 session 关闭时求值；关闭时点为 S2 触发时刻。 |
| S4 | session 无固定 duration；状态保留仍受 window `over` 与运行时上限约束。超限时强制切段并触发一次 `on close` 求值。 |

**`close_reason` 语义：**

| ID | 规则 |
|----|------|
| C1 | `close_reason` 为只读上下文字段，取值集合固定为：`timeout` / `flush` / `eos`。 |
| C2 | `close_reason` 仅允许在关闭块（`on close` / `and close`）与其后的 `derive`/`yield` 中引用；在 `on event` 中引用编译错误。 |
| C3 | 关闭触发映射：定时器/窗口到期 -> `timeout`，显式 flush -> `flush`，输入流结束 -> `eos`。 |
| C4 | 关闭块规则可显式按原因分流（如 `close_reason == "timeout"`），用于抑制 flush/eos 场景误报。 |

**窗口关闭触发状态图（timeout / flush / eos）：**

```text
              +----------------------------+
              | Window Active (event_ok ?) |
              +-------------+--------------+
                            |
         close(timeout/flush/eos) arrives
                            v
              +----------------------------+
              | Inject close_reason        |
              | eval close block->close_ok |
              +-------------+--------------+
                            |
              +-------------+--------------+
              |      close_mode ?          |
              +------+-----+--------------+
                     |                    |
             [AND mode]            [OR mode]
                     |                    |
                     v                    v
      +--------------------+    +----------------------+
      | event_ok &&        |    | close_ok &&          |
      | close_ok ?         |    | close_steps 非空 ?    |
      +-----+---------+---+    +------+----------+----+
            |yes      |no            |yes        |no
            v         v              v            v
   +------------+ +----------+ +------------+ +----------+
   | emit close | | no emit  | | emit close | | no emit  |
   | alert      | | (close)  | | alert      | | (close)  |
   +------------+ +----------+ +------------+ +----------+
```

> 注：OR 模式下，事件路径在 `on event` 满足时已**独立**发出告警（不在此图中），
> 关闭路径仅判定 `close_ok`；AND 模式下事件路径不独立发出，仅在关闭时合并判定。

**关闭原因与输出判定（按 close_mode 区分）：**

| 关闭触发 | `close_reason` | AND 模式输出条件 | OR 模式输出条件 |
|----------|----------------|------------------|-----------------|
| 窗口到期 / session gap 超时 | `timeout` | `event_ok && close_ok` | `close_ok`（且关闭块非空） |
| 显式 flush | `flush` | `event_ok && close_ok` | `close_ok`（且关闭块非空） |
| 输入流结束（EOS） | `eos` | `event_ok && close_ok` | `close_ok`（且关闭块非空） |

> 说明：`close_reason` 仅标记”为什么关闭”，不改变命中判定公式。OR 模式下事件路径已独立触发，关闭路径仅需 `close_ok`；AND 模式命中公式为 `event_ok && close_ok`。

**生产触发策略建议（flush / eos）：**

| 场景 | 推荐触发 | 目的 | 规则侧建议 |
|------|----------|------|------------|
| 日常在线运行 | 仅 `timeout` | 维持稳定窗口生命周期 | 缺失检测优先按 `close_reason == "timeout"` 判定，避免维护期误报 |
| 规则热加载 / 滚动发布 | 主动 `flush` | 在切换前收敛在途窗口并生成可审计关闭输出 | 对”必须完整窗口”的规则，可在关闭块中显式排除 `flush` |
| 有界批次输入完成 | `eos` | 明确批次边界并触发最终关闭 | 批处理规则可允许 `eos` 触发输出；实时规则可对 `eos` 单独分流 |
| 异常中断（崩溃/kill -9） | 无显式触发（恢复后进入新窗口周期） | 保证流程可继续，不承诺中断期间数据补回 | 不应依赖 `flush/eos` 才能产出关键检测结果 |

**运维流程建议：**
1. **滚动发布/重启：** `stop intake -> wait in-flight drain -> trigger flush -> wait flush outputs -> switch binary`。
2. **热加载规则：** 新规则先编译通过并原子替换，再对旧代状态执行一次 `flush`，确保审计链路连续。
3. **EOS 使用边界：** `eos` 仅用于“输入确实结束”的场景；对常驻流若频繁出现 `eos`，应视为上游稳定性异常并触发运维告警。

**监控指标建议：**
- `window_close_total{reason=timeout|flush|eos}`
- `window_emit_total{reason=timeout|flush|eos}`
- `window_emit_suppressed_total{reason=...}`（关闭路径条件不满足）
- `unexpected_eos_total`（常驻流应接近 0）

**推荐配置（runtime.toml）：**

```toml
[runtime.close]
# 审计字段映射（与语义规则 C3 保持一致）
flush_emit_reason = "flush"
eos_emit_reason = "eos"

# 运维触发策略
enable_flush_on_reload = true      # 热加载时自动触发一次 flush
enable_flush_on_shutdown = true    # 优雅停机前触发 flush
drain_timeout = "30s"              # 等待在途窗口收敛
flush_wait_timeout = "10s"         # flush 后等待输出收敛
eos_for_bounded_input_only = true  # 仅有界输入允许主动 eos

[monitoring.thresholds]
unexpected_eos_total_per_5m = 1            # >0 即建议触发运维告警
flush_close_ratio_warn = 0.30              # 5m 内 flush close 占比运维告警阈值
window_emit_suppressed_ratio_warn = 0.20   # 抑制率预警
window_emit_suppressed_ratio_crit = 0.40   # 抑制率严重运维告警
```

- `flush_close_ratio` 计算口径：`close_total{reason=flush} / close_total{reason=timeout|flush|eos}`。
- `window_emit_suppressed_ratio` 计算口径：`emit_suppressed_total / (emit_total + emit_suppressed_total)`。

**Limits 运行时执行语义（L2）：**

| ID | 规则 |
|----|------|
| LR1 | `max_instances`：在新实例创建前检查。当活跃实例数 ≥ 限额时，按 `on_exceed` 执行动作。 |
| LR2 | `max_memory`：在**每次事件到达**时检查（非仅新实例创建时）。累加所有活跃实例的 `estimated_bytes()` + 即将创建的新实例基础开销 `base_estimated_bytes()`（仅 `is_new` 时计入）。总量 ≥ 限额时按 `on_exceed` 执行动作。`drop_oldest` 采用循环淘汰（可能一次淘汰多个实例），包括当前 key 的实例——若当前 key 是最老实例，其累积状态丢失，`entry()` 重新创建空白实例，循环将重建基础开销计入预算继续检查直到总量 < 限额。编译阶段对数值前缀做单位换算溢出检查（`checked_mul`），防止大数值 panic。 |
| LR3 | `max_throttle`：在事件路径（match 命中）和关闭路径（close/scan_expired/close_all）均检查。使用滑动窗口计数器 `(emit_count, emit_window_start)` 跟踪；窗口过期后自动重置。关闭路径按 `(created_at, key)` 双键排序后处理，保证 `created_at` 相同时仍具备确定性顺序。 |
| LR4 | `on_exceed = throttle`：丢弃当前事件/抑制当前告警，不影响后续事件。match 路径抑制时重置实例状态以复用。close 路径抑制时设 `close_ok = false`。 |
| LR5 | `on_exceed = drop_oldest`：严格淘汰 `created_at` 最早的实例，包括当前 key 自身（若其为最老）——被淘汰的当前 key 将以空白状态重建，累积进度丢失。`max_memory` 场景下采用循环淘汰直到总量 < 限额（可一次淘汰多个实例）。无可淘汰实例时返回 `Accumulate`。对 `max_throttle` 场景等效 `throttle`。 |
| LR6 | `on_exceed = fail_rule`：标记规则永久失败（`failed = true`），后续所有事件直接返回 `Accumulate`，不可恢复。 |
| LR7 | 内存估算采用粗粒度方式（治理级，非精确分析器）：struct 基础开销 128 字节、每个 BranchState 80 字节、distinct_set 按元素计入、String 值 `len + 24` 字节、completed_steps 每项 64 字节、baselines 每项 128 字节。 |

### 12.3 Join

#### 12.3.1 编译约束
- `join` 必须显式声明时间模式：`snapshot` 或 `asof [within dur]`；省略模式编译错误。
- `on` 两侧字段必须可解析且类型**一致**（跨类型编译错误）。
- join 右侧字段（来自 join window）**必须**以 `window_name.field` 限定名引用；左侧可使用上下文字段（如 `sip` 或 `fail.sip`）。
- `asof` 右表必须具备时间列（由 window `time` 字段声明）；无时间列编译错误（T49）。
- `within` 必须 > 0（T50）。
- 多 join 按声明顺序执行；后续 join 可引用前序 join 新增字段。

#### 12.3.2 运行时语义

**Snapshot 模式**：
- 调用 `WindowLookup::snapshot()` 获取右表全量行（`Vec<HashMap<String, Value>>`）。
- 按声明顺序遍历行，找到**第一行**满足所有 `on` 条件的即为命中行。

**Asof 模式**：
- 调用 `WindowLookup::snapshot_with_timestamps()` 获取带时间戳的行（`Vec<(i64, HashMap<String, Value>)>`）。
- 时间戳由右表 window 的 `time` 列提取（`TimestampNanosecondArray` 原始 i64 纳秒值）。
- 时间列字段同时作为普通字段保留在行的 fields map 中（与 snapshot 模式一致）。
- 过滤条件：`ts <= event_time_nanos && ts >= min_ts`，其中：
  - 无 `within`：`min_ts = i64::MIN`（回看无限远）。
  - 有 `within`：`min_ts = event_time_nanos - within_nanos`（溢出安全：`i64::try_from(within.as_nanos()).unwrap_or(i64::MAX)` + `saturating_sub`）。
- 在满足时间过滤和 `on` 条件的行中，选择**时间戳最大**的行（最近的版本）。
- 若无符合条件的行，join 产出为空（不报错，后续表达式可能因缺少字段而失败）。

**时间点选择（match vs close 路径）**：
- `on event` 命中路径：`event_time_nanos` 取自 `MatchedContext.event_time_nanos`。
- `on close` 命中路径：`event_time_nanos` 取自 `CloseOutput.last_event_nanos`（该实例最后一次处理事件的时间），**而非** `watermark_nanos`（全局水位）。这确保 asof join 不会"看到"该实例生命周期之外的右表数据。

**字段合并**：
- 命中行的每个字段以两种方式写入 eval context：
  - 限定名：`window_name.field_name`（始终写入）。
  - 裸名：`field_name`（仅当 eval context 中不存在同名字段时写入，防止覆盖 key/label 字段）。

### 12.4 Yield
- 目标 window 必须存在，且满足：`stream_tag` 为空（纯输出 window）并且 `over > 0`。
- v2.1 推荐显式版本目标：`yield target@vN (...)`；当前目标 window 必填，`@vN` 可选但一旦声明必须与 `meta.contract_version` 一致。
- yield 命名参数 + 系统字段必须是目标 window fields 的**子集**（名称和类型匹配）。
- yield 中不得出现 window 未定义的字段名；未覆盖的非系统字段值为 null。
- 自动注入系统字段：`rule_name`(chars)、`emit_time`(time)、`score`(float)、`entity_type`(chars)、`entity_id`(chars)、`origin`(chars)。
- `score_contrib` 与 `score { ... }` 传递契约为规划项，当前未实现。
- `score` 可由 `match ... -> score_out` 或 `on each alias [where expr] -> score_out` 产生；`entity_type/entity_id` 仅由 `entity(type, id_expr)` 产生。
- `origin` 标识告警产生路径：事件路径为 `"event"`，关闭路径为 `"close:timeout"`/`"close:flush"`/`"close:eos"`。
- `entity(type, id_expr)` 为必选声明。
- `score` 范围固定为 `[0,100]`；超出范围按运行时策略处理（默认 `clamp`）。
- `score`、`entity_type`、`entity_id` 为系统字段，禁止在 `yield` 命名参数中手工赋值；`score_contrib` 为规划系统字段。
- `__wfu_*` 为中间输出保留前缀，禁止在 `yield` 命名参数中手工赋值。
- `yield target[@vN] (...)` 为当前写法；`yield (...)` 隐式目标为规划项，当前解析器不接受。
- `yield preset name <params...> (...)` 用于定义一组可复用的 yield 字段赋值；preset 不单独输出，也不绑定某个目标 window。
- `yield target[@vN] : preset1<args...>, preset2 (...)` 用于组合 preset。展开顺序为从左到右应用 preset，后面的 preset 覆盖前面的同名字段，当前 `yield (...)` 覆盖所有 preset 同名字段；展开后的字段集合仍按 `target` window 做字段存在性、保留前缀和类型校验。
- preset 参数按位置绑定；带默认值参数可省略，必填参数不得排在带默认值参数之后。`$param` 只在 `yield preset` 声明内部表示 preset 参数；普通 `$VAR` 仍属于 WFL 预处理变量。
- preset 中的表达式在使用点作用域解析。推荐 preset 只放常量、`@score`、`@__wfu_*`、时间系统变量和其他与事件 alias 无关的通用表达式；若引用事件 alias，则该 alias 必须在使用 preset 的规则中可解析。
- preset 当前不支持嵌套引用；同一个 `yield` 中重复引用同名 preset 应报编译错误。
- `_global.wfl` / project prelude 从 `runtime.rules` glob 的非通配前缀目录自动加载，可用于集中声明项目级 preset；例如 `rules/**/*.wfl` 对应 `rules/_global.wfl`，`rules/current/*.wfl` 对应 `rules/current/_global.wfl`。prelude 会从普通规则文件列表中排除，且只允许 `yield preset` 声明，避免全局文件隐式改变检测行为。
- 最终 alert 输出与中间 enriched 输出应区分：
  - 最终 alert 记录可保留 `__wfu_fired_at` / `__wfu_emit_time` / `__wfu_origin` 等告警语义字段。
  - 中间 enriched 记录默认不应引入任何时间类 `__wfu_*` 字段，避免把“逐条评分事件”和“最终告警事件”混淆。
- 当 `yield` 目标会被下游规则继续消费时，系统字段应随记录一并透传；统一保留前缀为 `__wfu_*`，下游可直接引用 `__wfu_score`、`__wfu_rule_name`、`__wfu_entity_type`、`__wfu_entity_id`，无需在目标 window schema 中重复声明这些列。
- 下游 `match` 消费中间记录时，`__wfu_score` 在窗口语义下表示“一组记录上的逐条评分列”，因此后续 `score(...)` 通常应使用聚合形式，如 `avg(x.__wfu_score)`、`max(x.__wfu_score)`、`sum(x.__wfu_score) / count(x)`，而不是直接把 `x.__wfu_score` 视为单值。

**推荐建模示例：**

```wfl
rule enrich_each_event {
  events {
    e: auth_events
  }

  on each e -> score(if e.action == "failed" then 70.0 else 10.0)

  entity(ip, e.sip)

  yield enriched_events (
    event_time = e.event_time,
    sip = e.sip,
    username = e.username
  )
}

rule final_risk {
  events {
    x: enriched_events
  }

  match<sip:5m> {
    on event {
      x | count >= 1;
    }
  } -> score(avg(x.__wfu_score) + 10.0)

  entity(ip, x.sip)

  yield final_out (
    sip = x.sip
  )
}
```

### 12.5 Pipeline/Conv
- `|>` 后续 stage 禁止 `events`。
- `yield`/`conv` 仅末 stage 可出现。
- `conv` 仅 fixed 模式可用。

**`|>` 展开语义：**

| ID | 规则 |
|----|------|
| P1 | 编译器为每个 `\|>` 前级生成隐式中间规则 + 隐式 window，语义等价于手写多规则 |
| P2 | 后续 stage 的 match key 必须是前级输出字段的子集 |
| P3 | **隐式集合绑定**：后续 stage 编译器注入 `events { _in : <前级隐式 window> }`，用户以 `_in` 引用 |
| P4 | **字段作用域**：`_in` 可见字段**仅限**前级 key 字段 + 聚合结果；原始事件字段**不穿透** |
| P5 | **聚合字段命名**：隐式推导时取函数名（`count`/`sum`/...）；同名冲突编译错误，须改用显式 yield 消歧 |
| P6 | **空值传播**：前级 OR 分支未命中侧字段为 null；后续 stage 聚合跳过 null（count 不计、sum 跳过） |
| P7 | **类型继承**：key 字段保持原类型；聚合字段统一为 `digit`（count/sum/min/max）或 `float`（avg） |
| P8 | 隐式 window 的 `over` 取下一级 match 的 duration |

### 12.6 类型系统（编译期强制）

所有类型和引用检查在**编译期**完成，不允许延迟到运行时报错。

**类型规则：**

| ID | 规则 |
|----|------|
| T1 | `sum(a.f)` / `avg(a.f)` — f 必须为 `digit` 或 `float`；否则编译错误 |
| T2 | `min(a.f)` / `max(a.f)` — f 必须为可排序类型（`digit`/`float`/`time`/`chars`）；`ip`/`bool` 不可排序 |
| T3 | `distinct(a.f)` 或 `a.f | distinct | count` — 参数必须为 Column 投影（`alias.field` 或 `alias["detail.sha256"]`），不接受 Set 级别（`alias`）；返回 `digit` |
| T4 | `count(a)` 或 `a | count` — 参数为 Set 级别，返回 `digit`；`count(a.f)` 编译错误（应使用 `distinct`） |
| T5 | `fmt(STRING, expr, ...)` — `{}` 占位符数量必须等于后续参数数量；每个参数可为任意类型；返回 `chars` |
| T6 | `baseline(expr, duration)` — expr 必须为 `digit`/`float` 类型表达式；返回 `float` |
| T7 | `==` / `!=` 两侧操作数类型必须一致；跨类型比较编译错误 |
| T8 | `>` / `>=` / `<` / `<=` 两侧操作数必须为 `digit` 或 `float`；不同数值类型自动提升为 `float` |
| T9 | `&&` / `\|\|` 两侧必须为 `bool` 类型表达式 |
| T10 | yield 命名参数的值表达式类型必须与目标 window 对应字段类型一致 |
| T11 | `window.has(x)` 中 `x` 必须可解析为当前上下文字段值；其类型必须与目标 window 同名字段类型一致 |
| T12 | `window.has(x, "f")` 中 `"f"` 必须是 STRING 字面量且为目标 window 已定义字段名；`x` 类型必须与 `f` 类型一致 |
| T13 | `window.has(...)` 的目标 window 必须满足：`over = 0` 或被标记为维度表（dimension） |
| **── 行为分析扩展类型规则 ──** | |
| T14 | `if c then a else b` — `c` 必须为 `bool`；`a` 与 `b` 类型必须一致；返回类型 = `a` 的类型 |
| T15 | `hit(c)` 为规划函数，当前未实现 |
| T16 | `time_diff(t1, t2)` — `t1`、`t2` 必须为 `time` 或 numeric；返回 `float`（秒） |
| T17 | `time_bucket(f, interval_seconds)` — `f` 必须为 `time` 或 numeric；`interval_seconds` 必须为 numeric；返回 `time` |
| T18 | `contains(f, pat)` — `f` 与 `pat` 必须为 `chars`；返回 `bool` |
| T19 | `regex_match(f, pat)` — `f` 必须为 `chars`；`pat` 须为 STRING 字面量（编译期校验正则合法性）；返回 `bool` |
| T19b | `cidr_match(f, cidr)` — `f` 必须为 `ip` 或 `chars`；`cidr` 须为 STRING 字面量（编译期校验 CIDR 合法性）；返回 `bool` |
| T20 | `len(f)` — `f` 必须为 `chars`；返回 `digit` |
| T21 | `lower(f)` / `upper(f)` — `f` 必须为 `chars`；返回 `chars` |
| T22 | `collect_set(a.f)` / `collect_list(a.f)` — 参数必须为 Column 投影；返回 `array/T`（T 为 f 的类型） |
| T23 | `first(a.f)` / `last(a.f)` — 参数必须为 Column 投影；返回类型 = f 的类型 |
| T24 | `stddev(a.f)` — f 必须为 `digit` 或 `float`；返回 `float` |
| T25 | `percentile(a.f, p)` — f 必须为 `digit` 或 `float`；`p` 须为 digit 字面量且 0 ≤ p ≤ 100；返回 `float` |
| T26 | `baseline(expr, dur, method)` — expr 须为 `digit`/`float`；method 须为 STRING 字面量（`"mean"`/`"ewma"`/`"median"`）；返回 `float` |
| T27 | `match ... -> score(expr)` 中 `expr` 须为 `digit` 或 `float`；规则产出单一 `score: float` |
| T28 | `match ... -> score { item = expr @ weight; ... }` 为规划语法，当前未实现 |
| T29 | `score` 分项 `weight` 规则为规划项 |
| T30 | `score` 分项名唯一性规则为规划项 |
| T31 | 规则总分范围为 `[0,100]`；超出范围按 `on_overflow` 策略处理（默认 `clamp`） |
| T32 | `entity(type, id_expr)` 中 `type` 必须为编译期常量（IDENT 或 STRING） |
| T33 | `entity(type, id_expr)` 中 `id_expr` 必须为可标识标量（`chars`/`ip`/`hex`/`digit`）；执行期统一归一化为 `chars` |
| T34 | 每条规则必须且仅能声明一个 `entity(type, id_expr)` |
| T35 | 每个最终 stage 必须且仅能产出一个 `score(expr)`；非最终 pipeline stage 不带 score |
| T36 | `yield` 命名参数中禁止出现 `score` / `entity_type` / `entity_id` 等系统字段；`score_contrib` 为规划字段 |
| T36a | `on each` 与 `match` 互斥；每条规则至多一个 `on each` 子句。 |
| T36b | `on each` 中 `alias` 必须解析到 `events` 中已声明的输入别名。 |
| T36c | `on each` 第一版禁止聚合函数、窗口状态函数与关闭态字段（如 `count/sum/distinct/baseline/close_reason`）；仅允许单条记录表达式。 |
| T37 | `derive` 项名唯一性规则为规划项 |
| T38 | `derive` 引用 `@name` 解析规则为规划项；当前仅支持 `@score` 系统变量 |
| T39 | `derive` 图无环检查为规划项 |
| T40 | `@name` 类型规则为规划项 |
| T41 | `runtime.eval.mode` 仅允许 `strict` 或 `lenient`；默认 `strict` |
| T42 | `strict` 模式下，`null` 参与比较/算术/逻辑或运行时异常会中止当前 `(rule,entity,window)` 求值，且不输出 `yield` |
| T43 | `lenient` 模式下，`null`/异常按配置缺省值折算后继续求值，并记录运行时运维告警计数 |
| T44 | `close_reason` 类型为 `chars`，仅允许与字符串字面量 `"timeout"`/`"flush"`/`"eos"` 比较 |
| T45 | 在 `on event` 中引用 `close_reason` 编译错误 |
| T46 | `yield` 中引用 `close_reason` 时类型为 `chars?`（nullable），需与目标字段类型一致 |
| T47 | `coalesce(a, b, ...)` 至少需要 1 个参数；运行时按顺序跳过 null 和 blank 字符串。普通表达式要求参数类型兼容，直接作为 `yield` 赋值表达式时可由目标字段继续校验/转换混合标量类型 |
| T47b | `merge(obj1, obj2, ...)` 至少需要 1 个参数；参数必须为 object；运行时执行左到右浅合并，后面的同名 key 覆盖前面的 key；缺失的 object 字段引用按空对象处理；object 字面量内部表达式失败、函数失败或非 object 参数会使 `merge()` 求值失败 |
| T48 | `try(expr, default)` 为规划函数，当前未实现 |
| T49 | `join ... asof` 中 `asof` 右表必须具备版本时间列（由 window `time` 字段声明） |
| T50 | `join ... asof within DURATION` 中 `within` 必须 > 0；省略 `within` 时使用运行时默认值 |
| T51 | `yield target@vN (...)` 中 `vN` 必须为正整数，且与 `meta.contract_version` 一致 |
| T52 | `meta.lang` 强制为规划治理项，当前未实现 |
| T53 | `limits` 块省略时发出 Warning；块内 `max_memory/max_instances/max_throttle/on_exceed` 各项可省，省略默认 `None`（不限制）/ `on_exceed` 默认 `throttle`；`on_exceed` 仅允许 `throttle|drop_oldest|fail_rule`。`max_instances` 必须为正整数（> 0）；`max_throttle` 的 count 部分必须为正整数（> 0），unit 仅允许 `s|sec|m|min|h|hr|hour|d|day`；`max_memory` 数值前缀必须 > 0，单位仅允许 `KB|MB|GB`，且单位换算后不得溢出 `usize` |
| T54 | `CostPlan` 与 `risk_level=high` 发布阻断为规划项，当前未实现 |
| T55 | `yield preset name <params...> (...)` 中 preset 名称在同一文件或 project prelude 作用域内必须唯一；同一 preset 内参数名必须唯一；必填参数不能排在带默认值参数之后 |
| T56 | `yield target : preset1<args...>, preset2 (...)` 中每个 preset 必须已定义；重复引用同一 preset 为编译错误；preset 实参数量必须落在必填参数数和参数总数之间；preset 当前不支持嵌套引用 |
| T57 | preset 展开后的 yield 字段集合仍必须满足 T10/T36/T51 等全部 yield 约束；preset 本身不绕过目标 window 字段校验 |

**静态引用解析：**

| ID | 规则 |
|----|------|
| R1 | **跨步引用**：`label.field` / `label["field.with.dot"]` 中 `label` 必须是当前步骤的**前序步骤**标签；引用后续步骤编译错误 |
| R2 | **跨步字段类型**：`label.field` 或下标形式的字段类型由 label 所在步骤的事件集 window schema 静态确定；不存在的字段编译错误 |
| R3 | **events 字段引用**（规则体内）：`alias.field` / `alias["field.with.dot"]` 中 `alias` 必须在 `events {}` 中声明，字段必须在对应 window 的 `fields {}` 中定义 |
| R3a | **events 过滤表达式**（`event_decl` 的 `&& expr` 部分）：过滤表达式的上下文是**单一 window**，裸 IDENT 直接解析为该 window 的字段名（如 `action == "failed"`）。若同时需要引用其他 window（如 `window.has`），则自身别名也可前置引用（如 `req: dns_query && bad_domains.has(req.domain)`），编译器将 `event_decl` 的 alias 在过滤表达式作用域内提前注册。 |
| R4 | **join 字段引用**：join window 字段**必须**以 `window_name.field` 或 `window_name["field.with.dot"]` 限定名引用；裸字段名不搜索 join window |
| R5 | **解析优先级**（规则体内）：events 别名 → match 步骤标签 → 聚合函数结果；未找到即编译错误，不做回退猜测。**例外**：`event_decl` 过滤表达式内裸 IDENT 按 R3a 规则优先解析为当前 window 字段 |
| R6 | **OR 分支 nullable**：`\|\|` 各分支标签字段在后续可引用，但标注为 nullable；对 nullable 字段做 `sum`/`avg` 时编译器警告 |
| R7 | **derive 引用解析**为规划项；当前 `@name` 除 `@score` 外不解析 |
| R8 | **close_reason 解析**：`close_reason` 解析为关闭上下文字段，不参与 events/join/步骤标签同名搜索 |

### 12.7 实体主键与评分聚合

| ID | 规则 |
|----|------|
| E1 | 实体键通过 `entity(type, id_expr)` 显式声明；编译器生成系统字段 `entity_type/entity_id`。 |
| E2 | `type` 建议使用稳定字面量（如 `user`/`host`/`ip`/`process`）；同一规则内不可变化。 |
| E3 | `id_expr` 允许引用当前上下文字段或表达式结果；执行期若为空则该次输出丢弃并计入 `entity_id_null_dropped`。 |
| E4 | 跨规则评分累加键固定为 `(entity_type, entity_id, time_bucket)`；缺少任一维度不得参与累加。 |
| E5 | `yield` 中禁止手工写 `score/entity_type/entity_id`，避免与系统注入冲突；`score_contrib` 为规划字段。 |

### 12.8 风险等级映射层（可选）

- WFL 规则层只产出 `score`，不声明等级字段。
- 若需要等级展示，由运行时按统一映射策略从 `score` 派生 `risk_level`。
- 映射策略需版本化（如 `risk_level_map_version`），便于审计与回放一致。
- 等级映射默认基于 `[0,100]` 评分刻度。

建议配置（`runtime.toml`）：

```toml
[risk]
risk_level_map = "default_v1"

[risk.score]
min = 0
max = 100
on_overflow = "clamp"      # clamp | error
emit_contrib = true         # 开启时输出 score_contrib(JSON)
contrib_format = "auto"      # auto | object | json_string

[risk.level_maps.default_v1]
low_max = 30
medium_max = 60
high_max = 85
# > high_max => critical
```

### 12.9 `score_contrib` 下游传递契约（规划，当前未实现）

- 生成时机：`match -> score_out` 求值完成后生成 `score_contrib`，再进入 `entity -> yield`。
- 透传字段：`rule_name`、`entity_type`、`entity_id`、`score`、`score_contrib` 一并写入输出 row。
- Sink 编码：
  - `contrib_format = "object"`：JSON 类 sink 以嵌套对象输出。
  - `contrib_format = "json_string"`：行式 sink 以 JSON 字符串输出。
  - `contrib_format = "auto"`：由 sink 类型自动选择（默认）。
- 下游约束：下游不得重算总分，应以 `score` 为准，仅将 `score_contrib` 用于解释与审计。

下游消费示例：

```json
{
  "rule_name": "entity_risk_score",
  "entity_type": "host",
  "entity_id": "host:node-01",
  "score": 75.0,
  "score_contrib": {
    "burst": 30.0,
    "uniq_dests": 25.0,
    "ps_hit": 20.0,
    "exfil": 0.0,
    "total": 75.0
  }
}
```

```json
{
  "rule_name": "entity_risk_score",
  "entity_type": "host",
  "entity_id": "host:node-01",
  "score": 75.0,
  "score_contrib": "{\"burst\":30.0,\"uniq_dests\":25.0,\"ps_hit\":20.0,\"exfil\":0.0,\"total\":75.0}"
}
```

- 上例第一条对应 `contrib_format = "object"`；第二条对应 `contrib_format = "json_string"`。

### 12.10 Null/异常语义矩阵（strict / lenient，规划）

- 目标：统一 `null` 与运行时异常行为，避免不同执行节点产生结果漂移。

| 场景 | `strict` | `lenient` | 说明 |
|------|----------|-----------|------|
| 比较（`== != > >= < <=`）任一侧为 `null` | 运行时错误 `E_NULL_CMP`，中止当前求值 | 结果为 `false` | 避免隐式三值逻辑渗透到检测语义 |
| 算术（`+ - * / %`）任一侧为 `null` | 运行时错误 `E_NULL_ARITH` | 使用 `lenient_numeric_default`（默认 `0.0`）替代 | 仅在 `lenient` 折算 |
| 逻辑（`&& ||`）任一侧为 `null` | 运行时错误 `E_NULL_BOOL` | 使用 `lenient_bool_default`（默认 `false`）替代 | 保持 bool 决策稳定 |
| `hit(cond)` 中 `cond = null` | 运行时错误 `E_NULL_HIT` | 返回 `0.0` | `hit()` 为规划函数 |
| 聚合 `sum/avg/min/max` 输入含 `null` | 跳过 `null`；若有效样本数为 0 则报 `E_EMPTY_AGG` | 跳过 `null`；若有效样本数为 0 返回 `lenient_numeric_default` | 与窗口稀疏数据兼容 |
| 聚合 `count(set)` | 与 `null` 无关，按事件条数计数 | 同 `strict` | `count(set)` 不看列值 |
| 聚合 `distinct(col)` | 跳过 `null` 值 | 同 `strict` | 统一高基数统计口径 |
| 除零（`x / 0`） | 运行时错误 `E_DIV_ZERO` | 返回 `lenient_numeric_default` | 建议配合运维告警计数监控 |
| `derive` 项求值异常 | 当前窗口求值失败，不输出 | 当前项按默认值折算，继续后续项 | `derive` 为规划语法 |

对照样例（规划语法示例，当前解析器不接受 `derive` 和 `score {}`）：

```wfl
rule null_semantics_demo {
  events {
    e: endpoint_events
  }
  match<host_id:1h:fixed> {
    on close {
      e | count >= 1;
    }
    derive {
      p95_out = percentile(e.bytes_out, 95);   // bytes_out 全为 null 时会触发空聚合
      first_proc = first(e.process);           // 可能为 null
    }
  } -> score {
    exfil = hit(@p95_out > 1000000) @ 70.0;
    script = hit(@first_proc == "powershell") @ 30.0;
  }
  entity(host, e.host_id)
  yield risk_scores@v2 (
    host_id = e.host_id,
    p95_bytes = @p95_out
  )
}
```

输入（同一窗口）：`host_id="node-01"`，`bytes_out=null`，`process=null`。

| 模式 | 结果 |
|------|------|
| `strict` | `derive.p95_out` 触发 `E_EMPTY_AGG`，当前 `(rule,entity,window)` 求值中止，不输出 `yield`。 |
| `lenient` + `coerce` | `p95_out = lenient_numeric_default(0.0)`，`first_proc` 比较结果为 `false`，总分 `score = 0.0`，可正常输出并附带 `score_contrib`。 |
| `lenient` + `drop_rule` | 发生异常时行为与 strict 接近：当前窗口不输出，但仍记入 lenient 统计。 |

回放样例（输入 -> 输出）：

输入事件（同一窗口）：

```json
[
  {
    "host_id": "node-01",
    "event_time": "2026-02-16T10:00:00Z",
    "bytes_out": null,
    "process": null
  }
]
```

`strict`（无输出，当前窗口被中止）：

```json
[]
```

`lenient + coerce`（继续输出）：

```json
[
  {
    "rule_name": "null_semantics_demo",
    "entity_type": "host",
    "entity_id": "node-01",
    "score": 0.0,
    "score_contrib": {
      "exfil": 0.0,
      "script": 0.0,
      "total": 0.0
    },
    "host_id": "node-01",
    "p95_bytes": 0.0
  }
]
```

`lenient + drop_rule`（无输出，但计数增加）：

```json
[]
```

建议配置（`runtime.toml`）：

```toml
[runtime.eval]
mode = "strict"                 # strict | lenient
lenient_numeric_default = 0.0    # lenient 生效
lenient_bool_default = false     # lenient 生效
lenient_string_default = ""      # lenient 生效
lenient_on_error = "coerce"      # coerce | drop_rule

[runtime.close]
flush_emit_reason = "flush"      # 固定为 flush，供审计
eos_emit_reason = "eos"          # 固定为 eos，供审计
```

- 监控建议：暴露 `eval_null_coerced_total`、`eval_runtime_error_total`、`eval_drop_rule_total` 三类指标。

### 12.11 规则测试（input / expect）

- 目标：把规则正确性前置到 CI，在发布前通过可回放、可断言的小样本测试拦截回归。
- 当前实现：`.wfl` 内联 `test` 可被库级 contract runner 执行；同级 `warp-fusion` 已提供 `wfl test` CLI，支持 `--shuffle` 与 `--runs`。
- 测试块只用于测试，不参与生产执行链。

**测试语义规则：**

| ID | 规则 |
|----|------|
| CT1 | `test <name> for <rule_name>` 的目标规则必须存在且唯一。 |
| CT2 | `input` 中 `row(alias, ...)` 的 `alias` 必须在目标规则 `events {}` 中声明。 |
| CT3 | `row` 字段名允许 `IDENT` 或 `STRING`（用于 `detail.sha256` 等带点字段）。 |
| CT4 | `row` 按声明顺序注入；缺失字段按 `null` 处理，类型转换与运行时一致。 |
| CT5 | `tick(dur)` 推进测试时钟并触发窗口关闭；若未显式 `tick`，测试结束自动按 `options.close_trigger`（默认 `eos`）收尾。 |
| CT6 | `expect { hits ... }` 断言该测试产生的输出条数；`hit[i]` 要求 `0 <= i < hits`。 |
| CT7 | `hit[i].field("x")` 读取第 `i` 条输出字段；字段不存在或类型不匹配即断言失败。 |
| CT8 | `options.eval_mode` 仅允许 `strict|lenient`；`options.close_trigger` 仅允许 `timeout|flush|eos`。 |

**CI 建议：**
- Pull Request 可执行 `wfl test <all-wfl-files>`；在 `wp-reactor` 内可通过 Rust 测试或直接调用 contract runner 覆盖。
- 失败即阻断合并，并输出失败测试名、失败断言、输入重放片段。

**`wfl test` 失败输出（建议增强）：**

- 退出码：全部通过返回 `0`；任一测试失败返回 `2`；解析/编译错误返回 `3`。
- 输出层级：先给 `summary`，再列 `failures[]`；每个失败项都可独立重放。

推荐 JSON（`--format json`）结构：

```json
{
  "summary": {
    "total": 12,
    "passed": 11,
    "failed": 1,
    "duration_ms": 842
  },
  "failures": [
    {
      "test": "dns_no_response_timeout",
      "rule": "dns_no_response",
      "code": "E_ASSERT_EQ",
      "message": "hit[0].origin expected close:timeout but got close:flush",
      "assertion": "hit[0].origin == \"close:timeout\"",
      "actual": "close:flush",
      "replay": {
        "rows": 1,
        "ticks": ["31s"],
        "close_trigger": "flush"
      },
      "loc": {
        "file": "rules/dns.wfl",
        "line": 1333
      }
    }
  ]
}
```

建议错误码：
- `E_PARSE_CONTRACT`：契约语法错误。
- `E_RULE_NOT_FOUND`：`for <rule>` 目标不存在。
- `E_GIVEN_ALIAS`：`row(alias, ...)` 的 alias 未在规则 `events` 中声明。
- `E_ASSERT_EQ`：等值断言失败。
- `E_ASSERT_BOUNDS`：`hit[i]` 越界。
- `E_FIELD_MISSING`：`hit[i].field("x")` 字段不存在。

终端摘要（默认文本）建议：
- `FAILED tests=1/12 file=rules/dns.wfl`
- `- dns_no_response_timeout: E_ASSERT_EQ at rules/dns.wfl:1333`
- `  assertion: hit[0].origin == "close:timeout"`
- `  actual: close:flush`
- `  replay: wfl test rules/dns.wfl --test dns_no_response_timeout --dump-replay`

### 12.12 可证明正确性门禁（Conformance，规划）

- v2.1 发布门禁目标包含三层：`test`、`shuffle`、`scenario verify`，三者均通过才允许发布。
- 引入 Reference Evaluator 作为语义裁判：与生产引擎共享 RulePlan，但执行路径独立。
- 判定口径统一：`missing == 0 && unexpected == 0 && field_mismatch == 0`。

> 当前实现状态：同级 `warp-fusion` 已提供 `wfl test --shuffle --runs`、`wfl verify`、`wfgen gen/verify/send`；“发布门禁/Reference Evaluator 独立裁判”仍是治理规划。

**Conformance 套件（必须）：**

| 层级 | 命令 | 目标 |
|------|------|------|
| 单元测试 | `wfl test rules/*.wfl` | 规则逻辑正确性 |
| 顺序扰动 | `wfl test rules/*.wfl --shuffle --runs 20` | 顺序/乱序不变性 |
| 集成对拍 | `wfgen gen -> wfusion run + wfgen send -> wfgen verify` | 引擎端到端一致性 |

**Reference Evaluator 约束：**

| ID | 规则 |
|----|------|
| CF1 | Reference Evaluator 必须按事件时间有序执行，不启用背压、乱序和迟到丢弃策略。 |
| CF2 | Reference 与 Runtime 的输出比较必须使用统一容差参数（`time_tolerance`、`score_tolerance`）。 |
| CF3 | 任一层级失败都必须输出可复放最小样本（行集 + tick + 配置）。 |
| CF4 | 发布流程默认阻断失败构建；仅允许带审计记录的人工 override。 |

### 12.13 告警生命周期（`resolve`，已实现）

设计全文见 [alert-lifecycle-design.md](alert-lifecycle-design.md)（含语法、episode 状态机、契约字段、性能与验收）。

> **当前进度**：语法 / 校验 / 计划 / `wf-cep` episode 状态机 / `wf-engine` 契约字段 / yield 元字段 / flush 收尾均已落地；尾项：专用 resolved 指标与 wfgen oracle。

```wfl
match<host:1m:fixed> {
    on event { x | avg > 8; }
    resolve after 3m { x | avg < 7.2; }        // 或 resolve after 3m hysteresis 10%
}
```

| ID | 规则 |
|----|------|
| RL1 | `resolve` 仅允许出现在 `match` 规则中；`on each` / `stats` 形态编译错误。 |
| RL2 | `resolve` 仅允许出现在单 stage 规则中；`\|>` 管道内出现编译错误。 |
| RL3 | 窗口必须为 `:fixed`；`sliding` / `session` / `hop` 编译错误（close 节拍不稳定，见设计文档 §7.2）。 |
| RL4 | `resolve after <dur>` 的时间基准为**事件时间**：条件连续不成立 ≥ `dur` 才输出 `resolved`；不使用墙钟。 |
| RL5 | `hysteresis` 与显式步骤块互斥；`hysteresis` 仅适用于 `on event` 为单分支且尾部为 `measure cmp 数值字面量` 的形态。 |
| RL6 | `resolve` 与 `on event<accu>` 互斥。 |
| RL7 | `resolve` 块的步骤语法与类型约束同 `on close`（T1/T3/T4、R1–R5 等）。 |
| RL8 | 恢复由系统字段 `__wfu_status` 表达，**不新增** `AlertOrigin` 变体；`__wfu_origin == "close:*"` 仅表示窗口关闭，不得解释为恢复。 |
| RL9 | `resolved` 记录的 `score` 在 close 上下文求值（常量 `score(...)` 等价于 last_score；动态 score 见设计文档 D5a）；`ends_at` = 最后一次命中窗口末端，而非 resolved 发射时刻。 |
| RL10 | 显式 `resolve { ... }` 必须与 `on event` **结构镜像**（步骤数/分支数相同，每分支 source/field/guard/transforms/measure 相同），仅 `cmp`/`threshold` 可不同——运行时直接把恢复条件作用在事件步累加器上。 |
| RL11 | `resolve` 与 `conv`（sort/top/dedup）暂互斥：conv 会把恢复事件从命中列表里截断。 |
| RL12 | `severity <name> when <label> <cmp> <number>` 仅允许与 `resolve` 同时出现；`<label>` 必须是 `on event` 分支标签；阈值必须是数值字面量。 |
| RL13 | `<name>` 必须在产品词表内（`info < warning < critical`，全局级别 0/1/2）；未知名字编译错误，规则可只声明子集。 |
| RL14 | 档位取「满足的**最高全局级别**」（与声明顺序无关）；档位只升不降，升级即使 `emit once` 也发 `escalate`。 |
| RL15 | `severity` 目前仅支持事件路径规则（带 `on close` / `and close` 的规则编译错误）。 |

> 内联测试 DSL：`expect { hit[i].status == "firing" / "resolved"; }`；`close_trigger = eos/flush` 时对 open episode 收尾 drain（真实运行时 flush 语义）。

---

## 13. 示例（从原设计迁移后的标准写法）

> 说明：以下示例聚焦检测语义；若片段中省略 `meta.lang`、`meta.contract_version` 或 `limits`，视为“文档简写”。生产发布须补全 §12.0 治理约束。

### 13.1 阈值检测
```wfl
use "security.wfs"

rule brute_force {
  events {
    fail: auth_events && action == "failed"
  }
  match<sip:5m> {
    on event {
      fail | count >= 3;
    }
  } -> score(70.0)
  entity(ip, fail.sip)
  yield security_alerts@v2 (
    sip = fail.sip,
    fail_count = count(fail),
    message = fmt("{} failed {} times", fail.sip, count(fail))
  )
}
```

### 13.2 时序关联 + enrich
```wfl
use "security.wfs"

rule brute_then_scan {
  events {
    fail: auth_events && action == "failed"
    scan: fw_events
  }
  match<sip:5m> {
    on event {
      fail | count >= 3;
      scan.dport | distinct | count > 10;
    }
  } -> score(if count(fail) > 10 then 90.0 else 70.0)
  join ip_blocklist snapshot on sip == ip_blocklist.ip
  entity(ip, fail.sip)
  yield security_alerts@v2 (
    sip = fail.sip,
    threat = ip_blocklist.threat_level,
    message = fmt("{} brute+scan", fail.sip)
  )
}
```

### 13.3 缺失检测（A -> NOT B）
```wfl
use "dns.wfs"

rule dns_no_response {
  events {
    req: dns_query && bad_domains.has(req.domain)
    resp: dns_response
  }
  match<query_id:30s> {
    on event {
      req | count >= 1;
    }
    and close {
      resp && close_reason == "timeout" | count == 0;
    }
  } -> score(50.0)
  entity(ip, req.sip)
  yield security_alerts@v2 (
    sip = req.sip,
    domain = req.domain,
    message = fmt("{} query {} no response", req.sip, req.domain)
  )
}
```

### 13.4 多级管道（L3）
```wfl
use "security.wfs"

rule port_scan_detect {
  events {
    d: fw_events && action == "deny"
  }
  match<sip,dport:5m> {
    on close {
      d | count >= 3;
    }
  }
  |> match<sip:10m> {
    on close {
      _in | count >= 10;
    }
  } -> score(80.0)
  entity(ip, _in.sip)
  yield security_alerts@v2 (
    sip = _in.sip,
    port_count = count(_in),
    message = fmt("{} scanned {} ports", _in.sip, count(_in))
  )
}
```

### 13.5 用户会话行为分析（L3 行为分析）
```wfl
use "access.wfs"

rule abnormal_session {
  meta {
    description = "检测单次会话内异常操作模式：访问资源过多或操作间隔异常"
  }
  events {
    op: user_operations
  }
  match<uid:session(30m)> {
    on close {
      op | count >= 1;
    }
  } -> score(
    if distinct(op.resource) > 50 then 95.0
    else if time_diff(last(op.event_time), first(op.event_time)) > 1800 then 75.0
    else 55.0
  )
  entity(user, op.uid)
  yield behavior_alerts@v2 (
    uid = op.uid,
    resource_count = distinct(op.resource),
    resources = collect_set(op.resource),
    op_sequence = collect_list(op.action),
    first_seen = first(op.event_time),
    last_seen = last(op.event_time),
    session_duration = time_diff(last(op.event_time), first(op.event_time)),
    message = fmt("{} accessed {} resources in session", op.uid, distinct(op.resource))
  )
}
```

### 13.6 实体风险评分（L3 行为分析）
```wfl
use "security.wfs"

rule entity_risk_score {
  meta {
    description = "基于多维行为指标计算实体风险分数"
  }
  events {
    e: endpoint_events
    ps: endpoint_events && contains(lower(process), "powershell")
  }
  match<host_id:1h:fixed> {
    on close {
      e | count >= 1;
    }
    derive {
      burst = count(e) / baseline(count(e), 7d);
      uniq_dests = distinct(e.dest_ip);
      p95_out = percentile(e.bytes_out, 95);
      ps_hit = hit(count(ps) > 0);
      exfil = hit(@p95_out > baseline(avg(e.bytes_out), 7d) * 3.0);
    }
  } -> score {
    burst = hit(@burst > 2.0) @ 30.0;
    uniq_dests = hit(@uniq_dests > 100) @ 25.0;
    ps_hit = @ps_hit @ 20.0;
    exfil = @exfil @ 25.0;
  }
  entity(host, e.host_id)
  yield risk_scores@v2 (
    host_id = e.host_id,
    event_count = count(e),
    unique_dests = @uniq_dests,
    p95_bytes = @p95_out,
    processes = collect_set(e.process),
    message = fmt("{} risk score computed over 1h window", e.host_id)
  )
}
```

### 13.7 登录行为基线偏离（L2/L3 行为分析）
```wfl
use "auth.wfs"

rule login_anomaly {
  events {
    login: auth_events && action == "success"
  }
  match<uid:1h:fixed> {
    on close {
      login | count >= 1;
    }
  } -> score {
    surge = hit(count(login) > baseline(count(login), 30d, "ewma") * 3.0) @ 50.0;
    volume = hit(count(login) > 20) @ 30.0;
    geo_spread = hit(distinct(login.geo_city) > 3) @ 20.0;
  }
  entity(user, login.uid)
  yield behavior_alerts@v2 (
    uid = login.uid,
    login_count = count(login),
    baseline_count = baseline(count(login), 30d, "ewma"),
    locations = collect_set(login.geo_city),
    login_category = if count(login) > 20 then "heavy" else if count(login) > 5 then "normal" else "light",
    message = fmt("{} login count {} vs baseline {}", login.uid, count(login), baseline(count(login), 30d, "ewma"))
  )
}
```

### 13.8 规则测试（CI 前置）
```wfl
test dns_no_response_timeout for dns_no_response {
  input {
    row(req,
      query_id = "q-1",
      sip = "10.0.0.8",
      domain = "evil.test",
      event_time = "2026-02-17T10:00:00Z"
    );
    tick(31s);
  }
  expect {
    hits == 1;
    hit[0].score == 50.0;
    hit[0].origin == "close:timeout";
    hit[0].entity_type == "ip";
    hit[0].entity_id == "10.0.0.8";
    hit[0].field("domain") == "evil.test";
  }
  options {
    close_trigger = timeout;
    eval_mode = strict;
  }
}
```

---

## 14. 与原方案差异与兼容

### 14.1 保留内容
- 三文件模型（.wfs/.wfl/.toml）。
- 事件时间语义（watermark/allowed_lateness）。
- OR 分支、`on close`、join enrich、baseline、conv。

### 14.2 收敛改进
- 统一到 Core IR 四原语。
- 消除空 source step 歧义。
- 语法糖全部 desugar，不进运行时。
- L1/L2/L3 分层上线，避免首版过载。

### 14.3 迁移策略
- 提供 `wf migrate`：旧规则自动转换到 v2.1 规范（补全 `meta/lang`、`limits`、`yield@vN`）。
- 提供 `wf lint --strict`：识别不兼容写法并给修复建议。

---

## 15. 实施路线

> v2.1 路线按“先立硬门槛，再扩能力”执行；每个 Phase 都要求可回放验收。

### Phase 0（v2.1 规范冻结）
- 将 `key` 映射、`join snapshot/asof`、`limits`、`yield@vN` 升级为主规范。
- 固化 `meta.lang` / `meta.contract_version` 约束与 `pack.yaml` 治理字段。
- 同步更新 lint 规则：缺失治理字段直接编译失败。

### Phase 1（可证明正确基础）
- 交付 Reference Evaluator（语义裁判）与 Conformance 套件。
- CI 接入三层门禁：`test` + `shuffle` + `scenario verify`。
- **wfgen P1**：rule-aware + oracle + verify，输出差异归因报告。

### Phase 2（可运营治理）
- 编译器输出 `CostPlan`，支持规则级资源预算预估与风险分级。
- 发布流程引入阻断策略：`risk_level=high` 默认阻断，需审计化 override。
- ExplainJSON 落地，支持机器消费的血缘/评分/成本视图。

### Phase 3（能力扩展）
- L3（`|>`/`conv`）+ 性能优化 + 分布式 V2 完善。
- 行为分析高级能力：session window、集合函数、统计函数、增强 baseline。
- **wfgen P2**：时序扰动矩阵 + 压测模式 + PR 友好差异报告。

### Phase 4（可靠性分级）
- 传输层从单一 best-effort 扩展到 `best_effort/at_least_once/exactly_once`。
- 对不同可靠性档位产出 SLA、吞吐、延迟与成本基准。
- 建立灰度与回滚手册：同规则在不同可靠性档位可平滑切换。

---

## 16. 设计原则（团队共识）

1. 显式优先于隐式。
2. 一种能力只保留一种主写法。
3. 编译器可解释性优先于语法炫技。
4. 先稳定 L1/L2 再扩 L3。
5. 文法、示例、执行器必须同步演进。


---

## 17. v2.1 已纳入主规范与后续提案（P1/P2）

> 目标：先把“正确性与治理”做成硬门槛，再继续提升复用能力与开发效率。

### 17.1 已纳入 v2.1 主规范（原 P0 项）

| 能力 | 状态 | 主规范落点 |
|------|------|------------|
| 显式 key 映射 | 已纳入 | §7 `key_block`、§12.2 K3~K5 |
| Join 时间语义（snapshot/asof） | 已纳入 | §7 `join_mode`、§12.3 |
| 规则资源预算（limits） | 已纳入 | §7 `limits_clause`、§12.0、§12.6 T53/T54 |
| 输出契约版本（yield@vN） | 已纳入 | §7 `yield_target`、§12.4、§12.6 T51 |
| 顺序/乱序一致性门禁 | 已纳入 | §12.12 Conformance |

### 17.2 P1-1 可组合规则片段（pattern/template）

- 目标：复用常见安全模式，减少复制粘贴造成的语义漂移。
- 建议：支持参数化片段，在编译期展开到标准 RulePlan。

```wfl
pattern burst(alias, key, win, threshold) {
  match<${key}:${win}> {
    on event { ${alias} | count >= ${threshold}; }
  }
}
```

- 约束：片段不可引入隐式副作用；展开后必须可 `wf explain` 完整还原。

### 17.3 P1-2 规则包发布治理（Registry + Rollback）

- 目标：让语言升级、契约升级、可靠性切换都能灰度发布并可回滚。
- 建议：引入规则包注册中心，记录 `rule/version/contract/compatibility/owner`。

```yaml
rule: brute_force
lang: "2.1"
contract: "risk_scores@v2"
compatibility: "backward"
rollback_to: "risk_scores@v1"
```

- 验收：任一规则发布都能回答“影响面、灰度计划、回滚目标”。

### 17.4 建议落地顺序

1. 先完成 v2.1 强制项（本版已冻结到主规范）。
2. 再做 `pattern/template`，提升规则研发效率。
3. 最后做 Registry/Rollback 治理，把演进过程产品化。

---

## 18. 测试数据生成工具方案（wfgen）

本章节已从 WFL 主规范中拆分：

说明：

- WFG（场景 DSL）进入独立演进周期，与 WFL 主规范解耦维护。
- 本文不再维护 WFG 详细语法与 EBNF；`.wfg` 的解析器/AST 与生成器均位于
  `warp-fusion` 仓库的 `wfgen` crate，主设计文档为
  `warp-fusion/docs/design/wfg-design.md`。
