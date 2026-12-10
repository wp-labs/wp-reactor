# 告警生命周期（firing / resolved）设计

> **状态：Phase 1 ✅ / Phase 2a ✅ / Phase 2b ✅ / Phase 2c ✅（yield 元字段、flush 收尾）/ 专用指标 ✅；尾项：wfgen oracle**
>
> | 阶段 | 范围 | 状态 |
> |---|---|---|
> | Phase 1 | `ast::ResolveClause`、`match_p` parser、checker R1–R9、`MatchPlan.resolve` + `hysteresis` 展开 | ✅ |
> | Phase 2a | `wf-cep`：episode 状态机、`fired_in_window`、`CloseOutput.resolved`、`close_bench_resolve` | ✅ |
> | Phase 2b | `wf-engine` 契约字段/列 + `build_episode_id` + 行式 close；`wf-runtime` builder 接线 | ✅ |
> | Phase 2c | `@__wfu_status`/`@__wfu_episode_*` 在 yield 中可引用；flush 收尾（**2.8.1 起改为不发 resolved**，见 §7.8）；端到端用例 | ✅ |
> | Phase 2d | `emit once|every`（默认 `once`）+ episode 在 fire 路径建立 + firing 带 episode 身份（D8 修订） | ✅ |
> | 指标 | `alert_resolved_total`（emitted 子集）+ `alert_episodes_dropped_total` | ✅ |
> | 尾项 | wfgen oracle（跨仓、需升 tag）；firing 记录带 `episode_id` | ⏳ |
>
> 实现要点与偏差（相对正文）：
> - `resolve` 仅支持裸 `on event { ... }` 形态；`seq`/`any` 后写 `resolve` 为**语法错误**。
> - AST/Plan 中迟滞字段名为 `hysteresis_percent`（存百分数）。
> - **显式 `resolve { ... }` 必须与 `on event` 结构镜像**（同 source/field/guard/transforms/measure，仅 cmp/threshold 可不同）——checker R6b。
> - 限速抑制**不影响**生命周期判定：命中被抑制仍算“条件成立”（修正 §7.5）。
> - **契约字段只给声明了 `resolve` 的规则加**：firing 也携带 `__wfu_status="firing"` / `__wfu_episode_id` / `__wfu_episode_start_time`（`__wfu_episode_end_time` 只给 resolved），未声明 `resolve` 的规则零 schema 变化。
> - **`emit once`（默认）**：一个 episode 只发一条 firing，稳态不刷屏；`emit every` 恢复 2.8.x 逐窗行为（§16.1）。仅对无 `on close` 的规则生效。
> - **`resolve after <dur> [event | wall]`**：默认事件时间；`wall` 用处理墙钟度量 `after`（回落条件不变），覆盖“回落之后实体停报”的场景（§16.2）。
>   关键字是一个**成对**的简称集：`event` ↔ `wall`。不要写成 `event_time` / `wall_time`（只改一个会破坏对仗），
>   更不要写 `wallclock`——它是名词短语 “wall clock” 的连写，不是 `event` 的对仗词，**解析器不接受**。
>   时钟关键字跟在 `resolve` 子句**之后**（`after <dur> hysteresis <pct>% wall` 或 `after <dur> { ... } wall`），不在 `after` 后面。
> - `episode_id`（16 hex 内容哈希）在 firing / resolved 上**同一个**；消费侧可直接配对，`(rule, entity)` 作为兼容键。
> - **resolved 记录走行式 close 路径**（`close_plan_columnar_safe` 对 resolve 规则返回 false）。
> - `resolve` 与 `conv` 暂互斥（checker R9）。
> - resolved 的 `score` 使用 close 上下文求值（常量 score 与 `last_score` 等价；动态 score 有偏差）。
> - 表达式侧**不新增 `@status` 等 SystemVar**，而是直接复用 `@__wfu_status` / `@__wfu_episode_*`（已有 `WfuMeta` 机制，零 AST 变更）。
> - **停机 / EOS / reload 收尾不合成 resolved**（`discard_open_episodes`）："关闭"不是"恢复"，恢复通知由 watchdog 兜底（§7.8、#140 B10）。淘汰（`max_instances`）同样不伪造 resolved。
>
> 2026-12-07 · 代码基线：`wp-reactor` HEAD
> · 相关实现：`crates/wf-lang`（AST/parser/checker）、`crates/wf-cep`（状态机）、
> `crates/wf-engine`（告警输出/列批）、`crates/wf-runtime`（生命周期钩子）
> · 相关文档：[match-expiry-semantics.md](match-expiry-semantics.md)、
> [wfl-design.md](wfl-design.md) §12、[warp-fusion.md](warp-fusion.md) §4.5

---

## 0. 结论（TL;DR）

1. **恢复是告警的生命周期状态，不是一类新的检测事件。** 不采用"再配一条反向规则"的方案。
2. 在引擎侧实现：按 `(rule_name, scope_key)` 维护 **episode**（`starts_at` / `last_firing_at` /
   `last_score`），窗口关闭时判定条件是否回落，满足 `resolve after` 后在同一告警身份上输出
   `resolved` 记录。
3. 语法是**纯增量**的：`match` 块内新增一个 `resolve` 子句；不写它的规则 AST/Plan/运行时
   行为**一位都不变**。
4. 通知策略（分组、静默、`send_resolved`、重复通知）**留在消息中心**，不进引擎。
5. 消费侧的超时兜底（watchdog）是**永久能力**，不是过渡方案。

---

## 1. 背景与需求

告警触发时已能通过消息中心推送；需求是**告警结束时再推一条恢复通知**。

WFL 当前的定位是"条件满足时产出一行检测事实"：`match` 在命中时产出告警，窗口关闭
（`timeout` / `flush` / `eos`）只是聚合期的边界，**不代表恢复**。因此引擎目前没有
"这条告警此前是否处于活动态"的概念，也就没有"结束"信号。

---

## 2. 为什么不采用"反向规则"

### 2.1 逐条评估

| 论点 | 评估 | 说明 |
|---|---|---|
| 无法表达"从超阈到回落"的跳变 | **成立** | 规则只对当前窗口求值。写 `value < 8` 的结果是**每个低于阈值的窗口都产出一行**，绝大多数时间、绝大多数实体都在产事件。缺的不是补集，而是**边沿语义**与**跨窗口状态** |
| `match` 聚合规则没有可机械镜像的反向条件 | **不成立，不要用这条** | `max>=8` 的补集就是 `max<8`，`avg>=8` 的补集是 `avg<8`，窗口内是精确补集。用这条论证会被一句"`max < 8` 就能写"反打 |
| 规则与配置翻倍 | **成立** | 每条规则还要多一套 yield target 绑定、sink 路由、通知模板、最低级别、静默配置；监控基数同样翻倍 |
| 污染告警列表与统计 | **成立** | 反向规则是新 `rule_name` → 新身份 → 页面出现"CPU 负载恢复"这类伪告警；活动数、自愈率、值班统计全部失真 |
| 绕过降噪机制 | **成立** | 现有 `max_throttle` 是规则级滑窗预算（`limits` LR3/LR4），镜像规则是独立实例 → 独立预算；阈值线抖动时会成对刷屏 |
| 没有迟滞与确认 | **成立** | "低于阈值"一次就发，7.9（阈值 8）这种擦线回落也算恢复，随后又超阈 → 反复开关 |

### 2.2 结论

反向规则方案真正的问题不是"表达不出补集"，而是：

1. **没有边沿检测**（补集在每个安静窗口都产出，信噪比极低）；
2. **身份问题**（新规则 = 新指纹 = 新 episode，页面无法表达"同一条告警结束了"）；
3. **配置与降噪粒度错位**（降噪天然是 `(rule, entity)` 粒度，镜像规则拿不到）；
4. **一次性投入**（引擎有了原生生命周期后要全部删除）。

---

## 3. 概念模型

| 概念 | 含义 | 现有对应物 |
|---|---|---|
| **规则（rule）** | 检测逻辑，配置单位 | `rule <name> { ... }` |
| **指纹（fingerprint）** | `(rule_name, scope_key)` 组成的稳定标识 | **缺失**：`wfx_id` 每次发射都变；`scope_key` 未序列化 |
| **episode** | 指纹上的一次连续发作：`starts_at` → `resolved` | **缺失**（本文新增） |
| **告警记录** | 某次发射的一条输出（可能被限速丢弃、被分组合并） | `OutputRecord` / `AlertColumnBatch` |

一次 episode 内部可以有很多条记录（每个窗口一条、或 `accu` 模式每条事件一条），
但对外只体现为**一个告警对象的状态流转**。

---

## 4. 与既有 close 语义的关系（重要）

现有契约里已经有：

- `AlertOrigin::{Event, Close { reason }, Deferred}`，`reason ∈ {Timeout, Flush, Eos}`；
- 系统字段 `__wfu_origin`（`"event"` / `"close:timeout"` / `"close:flush"` / `"close:eos"`）
  与 `__wfu_close_reason`。

**`close` 是"窗口关闭"，不是"告警恢复"**，两者必须正交：

| | 触发时机 | 语义 | 消费侧应如何处理 |
|---|---|---|---|
| `origin = close:timeout` | 窗口到期 | 聚合期结束，`and close` 规则在此判定是否产出告警 | 正常告警，**不得**当作恢复 |
| `status = resolved` | 条件回落 + `resolve after` 满足 | 该 episode 结束 | 关闭对应 episode、发恢复通知 |

> ⚠️ 消费侧若把 `__wfu_origin == "close:*"` 当恢复信号，会在 `and close` 规则的
> **正常告警**上误判。契约文档必须显式写明这一点。

---

## 5. 语法设计

### 5.1 主形态：`resolve` 子句，位于 `match` 块内、close 块之后

```wfl
rule cpu_level {
    events { x : metrics && x.metric == "cpu" }

    match<host:1m:fixed> {
        on event { x | avg > 8; }
        resolve after 3m { x | avg < 7.2; }        // 恢复条件：显式、可任意组合
    } -> score(80.0)

    entity(host, x.host)
    yield cpu_alerts (
        rule   = "cpu_level",
        detail = fmt("{} cpu={}", @status, x.host),   // @status = firing | resolved
    )
}
```

- 恢复条件复用 `match_steps` 语法（与 `on close` 一致：`label: source.field | measure cmp threshold;`）。
- **结构约束（v1）**：显式块必须与 `on event` 结构镜像（同上例：同 `x`/`avg`，只差比较符与阈值）。
  运行时直接把恢复条件作用在事件步的累积器上，不为它另建累加器（per-event 零成本的前提，见 §10.2.2）。
- `after <duration>` 是**事件时间**上的"条件连续回落时长"。
- 与 `and close` / `on close` 可共存：close 决定"本窗口是否算告警"，resolve 决定"告警是否结束"。

### 5.2 糖：简单阈值守卫用百分比迟滞

```wfl
match<host:1m:fixed> {
    on event { x | avg > 8; }
    resolve after 3m hysteresis 10%        // 编译期展开为 x | avg <= 7.2
}
```

展开规则（编译期，产出显式 `StepPlan`，运行时不特殊处理）：

| 比较符 | 恢复条件 |
|---|---|
| `>` | `measure <= threshold * (1 - h)` |
| `>=` | `measure < threshold * (1 - h)` |
| `<` | `measure >= threshold * (1 + h)` |
| `<=` | `measure > threshold * (1 + h)` |

适用条件（否则编译错误并提示改写显式块）：`on event` **恰好一个分支**、无 `&&` guard、
尾部为 `measure cmp <数值字面量>`。

### 5.3 明确不支持

```wfl
// ✗ 镜像规则（本次要消灭的形态）
rule cpu_recovered { match<host:1m:fixed> { on event { x | avg < 7.2; } } ... }

// ✗ 第二个 yield target：会得到两套路由/模板
resolve yield cpu_recovered_alerts (...)

// ✗ 墙钟超时：破坏 replay 与 wfgen oracle 对拍
resolve after timeout "5m"

// ✗ 无实例 / 无窗口节拍的形态（见 §6）
on each x { ... }                      // EAC2：on each 不创建 instance
stats<1m:fixed> group by (...) { ... } // stats 每桶无条件产出一行，不需要生命周期
match<host:5m> { ... }                 // sliding：累积器在 fire 时被 reset（见 §7.2）
```

### 5.4 文法

```ebnf
match_body     = ... , [ close_block ] , [ resolve_clause ] ;
resolve_clause = "resolve" , "after" , DURATION ,
                 ( "hysteresis" , PERCENT | "{" , match_steps , "}" ) ;
```

`hysteresis` 与显式块**互斥**（二选一）。

### 5.5 解析落点

`crates/wf-lang/src/wfl_parser/match_p/steps.rs::parse_ordered_block` 目前是：

```rust
let on_event = cut_err(on_event_block)...;
let on_close = opt(close_block)...;
Ok((on_event, on_close, None, MatchMode::Seq))
```

改为多解出一位 `resolve`。`match_steps` 的 `collect_until_close` 天然以 `}` 收尾，
故 `resolve { ... }` 内部语法与 `on close` 完全一致。

> **顺手重构**：`OnEventBody` 现在是 4 元组，再加一位变 5 元组。既然要动它，
> 建议改成 `struct MatchBody { on_event, on_close, resolve, seq, mode }`。

---

## 6. 编译期校验

| ID | 规则 |
|---|---|
| R1 | `resolve` 仅允许出现在 `match` 规则；`on each`、`stats` 形态编译错误 |
| R2 | 仅允许单 stage 规则；`\|>` 管道内出现 `resolve` 编译错误（v1） |
| R3 | 窗口必须 `:fixed`。sliding / session / hop 报错并提示改写（原因见 §7.2） |
| R4 | `hysteresis` 与显式块互斥；`hysteresis` 要求单分支 + `cmp 数值字面量` |
| R5 | `resolve` 与 `on event<accu>` 互斥（`accu` 会在窗口内重复 fire，语义与性能均冲突） |
| R6 | `resolve { ... }` 内 alias 必须来自本规则 `events`；度量类型约束与 close 块一致（T1/T3/T4 等） |
| R6b | 显式 `resolve { ... }` 必须与 `on event` **结构镜像**：步骤数/分支数相同，每分支 source/field/guard/transforms/measure 相同，仅 `cmp`/`threshold` 可不同 |
| R7 | `@status` / `@episode_id` / `@starts_at` / `@ends_at` 仅在含 `resolve` 的规则中可用（避免无意义引用） |
| R8 | lint warning：`after` 小于窗口时长时提示（等价于"首个不合格窗口即恢复"，通常不是本意） |
| R9 | `resolve` 与 `conv`（sort/top/dedup）暂互斥 |

> 语言规范中的对应条目为 `wfl-design.md` §12.13 的 **RL1–RL9**（编号不同，避免与
> §12.6 的静态引用 R1–R8 冲突）：本文 R1→RL1、R2→RL2、R3→RL3、R4→RL5、R5→RL6、
> R6→RL7。R7（`@status` 可用性）无单独条目，并入 RL8 的字段/变量说明；R8 为 lint，
> 不在规范表；RL4（事件时间基准）与 RL9（`last_score` / `ends_at`）见 §7.3、§8.5。

---

## 7. 语义规范

### 7.1 episode 状态机

```mermaid
stateDiagram-v2
    [*] --> Firing: 合格窗口（新建 episode）
    Firing --> Firing: 合格窗口（刷新 last_firing_at / last_score）
    Firing --> Resolving: 不合格窗口（false_since = last_firing_at）
    Resolving --> Firing: 再次合格（清空 false_since，不发通知）
    Resolving --> [*]: elapsed >= after（输出 resolved，ends_at = last_firing_at）
    Suppressed --> Suppressed: 限速抑制（不改任何 episode 状态）
```

| 事件 | 判定 | 动作 |
|---|---|---|
| 窗口 close，条件成立 | **qualified** | 无 open episode → 新建：`starts_at = 本窗口起点`；刷新 `last_firing_at = 本窗口末端`、`last_score` = 本次 score |
| 窗口 close，条件不成立且**恢复门槛满足** | **false** | `false_since = last_firing_at`；若 `本窗口末端 - false_since >= after` → 输出 resolved，关闭 episode |
| 窗口 close，条件不成立但**未过恢复门槛** | **dead band** | 不刷新也不计时（迟滞死区，如 fire `>8`、resolve `<7.2` 而值=7.5） |
| 任一命中被限速抑制 | 仍算 **qualified** | 限速只影响“是否发告警”，不影响生命周期（§7.5） |
| `after` 未到又成立 | 抖动 | 清空 `false_since`；episode 保持 open；**不输出额外记录** |
| resolved 后再次成立 | 新发作 | 新建 episode（新 `episode_id`），`starts_at` = 当前窗口起点 |
| 实体不再上报 | 无窗口 | **不算恢复**（见 §7.6），由消费侧 watchdog 兜底 |

### 7.2 时钟与节拍：为什么 v1 只支持 `:fixed`

节拍 = 窗口 close。但 close 的含义随窗口模式而变，且 `match-expiry-semantics.md` §3
已经冻结了"fire 后 reset"的行为：

| 窗口模式 | close 含义 | `reset` 基准 | 能否作为 episode 节拍 |
|---|---|---|---|
| `:fixed` | 桶末端，桶与桶不重叠 | `window_start`（桶起点） | ✅ 周期确定、窗口边界唯一 |
| `sliding` | `created + SPAN`，且 fire 会把 `created_at` 改成 fire 事件时间 | `now_nanos`（fire 事件时间） | ❌ 周期随 fire 漂移，`fired_in_window` 无意义 |
| `:hop` | 重叠桶各自 close | `window_start` | ⚠️ 需"全部覆盖窗口都不满足"的判定，v2 |
| `session(gap)` | gap 超时 | `window_start` 或事件时间 | ⚠️ close 本身即"静默"，与恢复语义重叠，v2 |

固定窗口下所有的 `starts_at` / `ends_at` / `false_since` 都由**桶边界**计算，因此
**不引入新的非确定性**；流尾部由 `flush` 收尾的时机沿用既有语义
（`match-expiry-semantics.md` §5：`scan_timeouts` 的墙钟推进是已知非确定源，约 0.0036%）。

### 7.3 时间字段基准

- `starts_at` = **首个命中的窗口起点**（桶对齐，确定性，可对拍）。
- `ends_at` = **最后一次命中的窗口末端**，不是 resolved 的发射时刻。消费侧据此计算
  真实持续时长，并区分"持续时长"与"确认延迟"。
- 传输上：**firing 记录不带时间戳**（留空常量），**resolved 记录带 `starts_at` / `ends_at`**。
  理由见 §10（避免 hot path 每行一次 ISO 字符串分配）。

### 7.4 同一窗口内可能多次 fire

**不要假设"每窗口每 key 只 fire 一次"。** `emit_phase` 在 fire 后调用
`instance.reset(plan, reset_at)` 清空累积器与 `event_emitted`，因此同一桶内若条件
再次累积成立，会**再次 fire**。

设计含义：

1. `last_firing_at` 每次 fire 都刷新（幂等）。
2. 需要一个**窗口作用域**的标记 `fired_in_window: bool`（fire 后置 true，**不随桶内
   reset 清除**，随新桶实例自然为 false），用于 close 时判定"本桶是否 fire 过"。
   不能用 `event_ok` / `event_emitted`：它们在 fire 时就被 reset 了。
3. 对 `and close` 规则，"本窗口是否告警"直接用现成的 `close_is_qualified(&output)`
   （`CloseMode::And => event_ok && close_ok`）。

### 7.5 硬约束：限速抑制 ≠ 条件不成立

这条不写对会产出**批量假恢复**：

- `rate_limit_close` 在限速时把 `close_ok` 置 `false`（`cep/expiry.rs`）；
- match 路径抑制时直接 `reset` 实例（LR4："抑制时重置实例状态以复用"），累积器被清空。

实现约定（Phase 2a 已落地）：

1. **限定性在限速之前判定**：扫描路径先算 `qualified = close_is_qualified || fired_in_window`，
   再做 episode 状态更新，最后才 `rate_limit_close`；
2. **match 路径的限速分支在 `reset` 前置 `fired_in_window = true`**——限速只在“条件已满足”
   后才触发，故该窗口确实“条件成立”，不能被当作回落；
3. 因此 `suppressed` 不需要单独标记，也不会引入假恢复；代价是**被抑制的命中仍会开/续 episode**
   （下次恢复时消费侧可能收到一条没有对应 firing 通知的 resolved，由 `episode_id` 幂等兑付）。

### 7.6 "无数据"不是恢复

固定窗口的实例只在**有事件到达时**创建。实体彻底停止上报 → 不产生新桶实例 → 不产生
close → **不会**判定为 false。

这是刻意的：`agent` 停摆是独立的告警类型（stale / 心跳丢失），不能报成"恢复"。
该场景由消费侧 watchdog 兜底（§11）。

### 7.7 抖动合并

- 引擎侧：`after` 是唯一的去抖；`after` 内再次合格 → 清空计时，**不输出任何东西**。
- 窗口内再次合格：`emit once`（默认）不重复产出 firing（episode 已开过场）；
  `emit every` 保留逐窗记录（旧行为，消费侧靠同一个 `episode_id` 去重）。
- 消费侧：按 `episode_id` 做幂等——"同一 episode 仍在 firing"不发新通知，因此
  `RECOVERED → REOPEN → RECOVERED` 天然合并为一次结论，**不需要**引擎做
  `group_wait`。

### 7.8 reload / 淘汰 / 停机

| 场景 | 处理 |
|---|---|
| 热加载（`reload = Drop`，`wfl-design.md` §11.1） | 新 generation 从零开始，旧状态丢弃；open episode 走 `discard_open_episodes`，**不输出 resolved**（旧告警由 watchdog 兜底） |
| `max_instances` 超限（新 episode 拒收） | **不伪造 resolved**；计入 `alert_episodes_dropped_total`，由 watchdog 兜底 |
| 内存 `drop_oldest`（实例级淘汰） | 实例被驱逐、episode 保留（体量 3×i64，受跳分片共享的 `max_instances` 约束），**不伪造 resolved**；实例级驱逐由 evictor 指标观察 |
| 正常停机 / EOS（`close_all(Flush)`） | **不发 resolved**：`close_all` 只收口尾部告警实例、不推进 episode 状态，剩余的 open episode 由 `discard_open_episodes` 丢弃（清表 + 释放跳分片账本），日志 debug 打 `alert episodes discarded at flush` |
| **进程重启 / 崩溃**（无状态恢复） | 状态**完全丢弃**（episode 表 + 实例累加器 + 窗口缓冲都不落盘）。重启后首次命中会开一个**新 episode**（新 `episode_id`），旧告警由 watchdog 兜底；详见 §16.3 的决策与将来可选的最小账本方案 |
| `max_throttle` 抑制 | 不改变 episode 状态（§7.5） |

**为什么收尾不发 resolved（#140 B10）**：停机/EOS 时最后几个桶是**残缺窗口**
（事件只到了一部分），残缺桶里的低计数/低均值分不清"指标真的回落了"还是
"数据还没到"。拿它当恢复证据就是误报——**宁可少报，也别错报**。所以 episode
状态只由**完整到期窗口**（expiry）推进；"告警确实结束了但引擎没机会观察"这种
情形属于消费侧 watchdog 的职责（`resolve_timeout` 兜底），不是引擎的事。

---

## 8. 契约扩展

### 8.1 系统字段

在 `crates/wf-lang/src/wfu_meta.rs` 新增（`WFU_PREFIX = "__wfu_"`）：

| 概念 | 契约字段 | 系统变量 | 类型 | firing | resolved |
|---|---|---|---|---|---|
| 状态 | `__wfu_status` | `@__wfu_status` | chars | `"firing"` | `"resolved"` |
| episode 身份 | `__wfu_episode_id` | `@__wfu_episode_id` | chars | 16 hex（同一 episode 同一个） | 同 firing |
| 起始 | `__wfu_episode_start_time` | `@__wfu_episode_start_time` | time | 首命中窗口起点 | 同 firing |
| 结束 | `__wfu_episode_end_time` | `@__wfu_episode_end_time` | time | **不带**（不猜 endsAt） | 最后命中窗口末端 |
| 指纹补充 | `__wfu_scope_key` | — | chars | 暂未输出 | 同 |

> **实现取舍（D8，2.9.0 修订）**：字段出现范围以「规则是否声明 `resolve`」为门——
> 声明了规则，firing / resolved **都**带 episode 身份（消费侧不需要靠“字段缺省”推断
> 状态，也能直接配对）；未声明的规则字段全部缺省，输出逐字节不变。
> 旧版（2.8.x）“只有 resolved 带字段”已被取代：那时 firing 没有身份，消费侧只能靠
> `(rule, entity)` 猜，重启/`emit every`/乱序下会配错。

`__wfu_episode_id` 固定 16 hex → `SmolStr` 内联；`__wfu_scope_key` **条件生成**（见 8.3）。
`__wfu_scope_key` 同时是既有缺口：`OutputRecord.scope_key` 目前是 `#[serde(skip)]`，
`AlertColumnBatch` 也没有这一列，消费侧只能按 `(rule, entity)` 归并——当
`match` 的 key 与 `entity(...)` 的 id 表达式不一致（如 `match<sip>` + `entity(dip)`）
或多 key 规则时会串。

### 8.2 `episode_id` 算法

```
episode_id = hex16( fnv1a( rule_name \0 scope_key_bytes \x1f ... \0 starts_at ) )
```

- 复用 `build_wfx_id` 的字节流风格（`match_engine/executor/alert.rs`）；
- **确定性**：replay / wfgen oracle 可逐条对拍；
- **无需持久化计数器**；reload 后同窗口重算得到同一 id（这是期望行为）；
- **解决 ABA**：晚到的 `resolved` 带旧 `episode_id`，消费侧只接受与当前 open
  episode 匹配的那条，不会关掉新 episode。

### 8.3 避免每行分配的三条规则

1. `status` / `close_reason` / `origin` → `ColumnData::Const`（批内常量，0 每行成本）。
2. `episode_id` 固定 16 hex → `SmolStr` 内联（≤22B，零堆分配）。
3. `scope_key` **仅当**编译期可判定 `match` keys 与 `entity` id 表达式不同时才生成列；
   相同则消费侧用 `entity_id` 即可。

### 8.4 表达式侧：yield 中引用生命周期字段

**不新增 `@status` 等 SystemVar**：直接复用已有的 `@__wfu_*` 元字段机制
（`Expr::WfuMeta`，解析/校验已通），只在 `YieldMeta` 里填值。

| 写法 | firing | resolved |
|---|---|---|
| `@__wfu_status` | 求值为空（字段被略过） | `"resolved"` |
| `@__wfu_episode_id` | 空 | 16 hex |
| `@__wfu_episode_start_time` / `@__wfu_episode_end_time` | 空 | ISO UTC |

所以“恢复文案”不需要第二套模板：

```wfl
yield alerts (
    host    = e.host,
    status  = @__wfu_status,          // firing 时被省略，resolved 时为 "resolved"
    episode = @__wfu_episode_id,
)
```
这样"恢复文案"不需要第二套模板：
`detail = fmt("{} {}", @status, x.host)` 一条表达式覆盖两种状态。

### 8.5 `resolved` 记录的其它字段

- `score` 在 **close 上下文**求值（D5a）：常量 `score(...)` 与 episode 的 last_score
  等价；动态 score 用恢复窗口上下文（wf-cep 未持有 fire 时的分数）。路由示例
  `score >= 80 → PagerDuty` 在常量 score 规则下不会在恢复时换通道。
- `fired_at` / `emit_time` 按普通发射语义填写。
- `origin` 沿用产出路径：resolved 由 close 路径在窗口到期时产出，`origin` 为
  `close:timeout`（flush 收尾为 `close:flush`）。**不新增 `Origin::Resolved`**——
  状态一律以 `__wfu_status` 为准，避免消费侧把 `origin` 当状态机。
- **不会被富化谓词抑制**：配了 `join` / post-join `where` 的规则，恢复事件
  仍然发射——join 照常执行用于字段富化，但 miss / `where=false` 只抑制普通
  命中，不抑制 resolved（否则会在恢复时静默不通知）。普通命中保持原有抑制语义。

---

## 9. 运行时与实现落点

| 层 | 文件 | 改动 |
|---|---|---|
| AST | `wf-lang/src/ast/match_.rs` | 新增 `ResolveClause { after, hysteresis: Option<f64>, steps }`，挂进 `MatchClause` |
| Parser | `wf-lang/src/wfl_parser/match_p/steps.rs` | `parse_ordered_block` 补 `opt(resolve_block)`；`OnEventBody` → `struct MatchBody` |
| Plan | `wf-lang/src/plan.rs` | `MatchPlan.resolve: Option<ResolvePlan>`（`None` = 旧行为，零分支差异） |
| Checker | `wf-lang/src/checker/rules/resolve.rs`（新增） | R1–R8；`hysteresis` 展开为显式 `StepPlan` |
| 测试 DSL | `wf-lang/src/wfl_parser/contract/expect.rs`、`wf-engine/src/match_engine/contract.rs` | `expect { hit[i].status == "resolved"; }`（`HitAssert::Status`）；收尾不 drain（要靠 `tick` 推进水位产生恢复） |
| CEP 状态 | `wf-cep/src/cep/state.rs` | `Instance.fired_in_window: bool`；`CepStateMachine.episodes: EngineHashMap<ScopeKey, Episode>`；`Episode.firing_emitted`（`emit once` 去重账） |
| CEP close | `wf-cep/src/cep/expiry.rs`、`close.rs`、`mod.rs`、`window.rs` | episode 在 fire 路径开场（`touch_episode` / `note_firing`）；带 `on close` 的规则在 close 路径**补建**（不重复计拒收）；三态判定（§7.5）；`skip_close` 增加 episode 门控（§10.2.1）；`resolved: Option<EpisodeResolution { starts_at, ends_at }>`；`discard_open_episodes`（收尾只丢弃、不输出） |
| 输出 | `wf-cep/src/cep/types.rs` | `CloseOutput.resolved`（`None` = 普通 close；`Some` = 同身份恢复事件） |
| 告警 | `wf-engine/src/alert/types.rs`、`column_batch*.rs` | `AlertLifecycle { status, episode_id, episode_start, episode_end }`；4 列（`Const`/`Rows` 折叠纪律） |
| 常量 | `wf-lang/src/wfu_meta.rs` | 4 个 `WFU_*` 常量 + `WfuMetaField` 变体 |
| 运行时 | `wf-runtime/src/engine_task/rule_task/*` | flush / reload / evict 三处收尾（§7.8） |
| 指标 | `wf-runtime/src/metrics/*` | `alert.resolved_total`（`emitted_total` 的子集，按 rule）+ `alert.episodes_dropped_total`（按 rule，shard delta） |
| 对拍 | `wfgen/src/oracle/mod.rs` | 真值模拟器同步 episode 状态机 |

---

## 10. 性能与资源

### 10.1 成本表

| 路径 | 现状 | 新增 | 量级 |
|---|---|---|---|
| 解析 / 编译 | — | 一个 `ResolveClause` 节点 | 一次性，可忽略 |
| **每事件 advance** | 主导成本 | **0** | 靠复用现有累积器实现（§10.2.2） |
| 每 fire | `build_wfx_id` 一次 FNV | +1 次 typed-key 查找 | 每 fire 一次，仅 opt-in 规则 |
| 每 close | Or 模式直接跳过 | 轻量条件求值 + 状态更新 | 每 (key, 窗口) 一次，仅**有 open episode** 的 key |
| 列构建 | `Const`/`Rows` 折叠 | firing 批 +2 列（常量 + 内联），resolved 批 +4 列 | resolved 量小 |
| 序列化 | JSON / record | firing +2 key，resolved +4 key | 仅 opt-in 规则 |

### 10.2 四个必须做对的点

#### 1. 用"episode 存在性"门控 close 评估

`scan_expired_at_impl` 现有的快速路径：

```rust
let skip_close = skip_non_alerting
    && self.plan.close_steps.is_empty()
    && match self.plan.close_mode {
        CloseMode::And => !instance.event_ok,
        CloseMode::Or  => true,        // ← 无 close 块时的默认形态
    };
```

若只写 `&& self.plan.resolve.is_none()`，opted-in 规则的**每个实体每窗**都要跑
close 评估。正确做法是两级门控：

```rust
let skip_close = skip_non_alerting
    && (self.plan.resolve.is_none()
        || !self.episodes.contains_key(&key.scope_key))   // 无 open episode → 与今天等价
    && ...;
```

告警实体是极少数，故 99%+ 的 close 仍走原快速路径。

#### 2. 恢复判定不要复用 `evaluate_close`

`evaluate_close` 会构建 `StepData` / `Vec`、做分配。恢复判定只需要一个 `bool`：
直接读 `Instance.step_states` 里已累积的 measure，写
`fn resolve_satisfied(&instance) -> bool`，O(#steps)、不重扫事件、不建对象。

> **求值基准（必须写进 checker 错误信息与用户文档）**：`resolve` 条件作用于
> **本窗口内自上次 fire 起的累积**；若本窗口未 fire，则覆盖整个窗口。
> 这是 `emit_phase` 在 fire 后 `reset` 累积器的直接后果（§7.4）。典型用法
> （每桶 fire 一次后回落）下，该基准正好等价于"回落后的尾部值"，符合直觉。

#### 3. episode map 的 key 必须是 `ScopeKey`

`cep/state.rs` 的 `Instance` 注释已经写明教训：

> storing a `Vec<Value>` copy here duplicated the key for every instance, **the
> dominant per-instance memory at high entity cardinality (wp-reactor#19)**

episode map 必须复用 typed `ScopeKey`（`Empty/Int/Float/Str/Pair`，已实现
`Hash`/`Eq`），**不得**存 `Vec<Value>`：

```rust
episodes: EngineHashMap<ScopeKey, Episode>,   // 不是 HashMap<Vec<Value>, _>
```

单条 episode 约 **100–140B**（`SmolStr` 16 hex id、3×i64、f64、槽位开销）：

| 活跃告警实体数 | episode 内存 |
|---|---|
| 1 万 | ~1.5 MB |
| 10 万 | ~15 MB |
| 100 万 | ~150 MB ← 危险区 |

必须接入现有资源治理：**已接入** `SharedLimits` 的 episode 共享账本
（`try_reserve_episode` / `release_episode`，跳分片 CAS 精确，恢复/收尾释放）；
`drop_oldest`（episode 级）与 `disk_provider`（redb）落盘仍未接入；拒收时
**不伪造 resolved**，计 `alert_episodes_dropped_total`。

#### 4. 禁止 `resolve` + `on event<accu>`

`accu` 会在窗口内**每条合格事件都重复 fire**，此时"每 fire 一次 episode 查找"退化为
"每事件一次"，直接踩进 advance 热区；语义上也与状态流转冲突 → R5 编译期拒绝。

### 10.3 量化（示例假设，实施时替换为真实基数）

假设：8 条 level 规则、每条 5000 个活跃实体、`:fixed 1m`。

- close 评估：8 × 5000 / 60s ≈ **670 次/秒**，每次 O(#steps) 无分配（~200ns）≈ 单核 **0.01%**；
- fire 侧查找：同量级；
- 内存：4 万 episode ≈ **5 MB**；
- 事件热路径：**+0**；
- 未启用 `resolve` 的规则：**完全不受影响**（schema、列数、分支全不变）。

真正的风险不是稳态成本，而是**基数失控**（把 `resolve` 挂到 per-IP / per-URL 这类
百万级 key 的规则上）。

#### 实测（Phase 2a，`close_bench_resolve`）

release 构建，10 万活跃 episode，固定 1m 桶，安静桶收口耗时：

| 场景 | plain（无 resolve） | 带 resolve | 增量 |
|---|---|---|---|
| 稳态（`after` 远大于窗口，只刷新计时） | 373 ns/close | 617 ns/close | **+243 ns** |
| 立即恢复（`after 0s`，含 episode 移除 + 输出） | 373 ns/close | 644 ns/close | **+270 ns** |

结论：每 close 增量 < 0.3µs（验收线 1µs），且**只作用于已开 episode 的 key**；
事件热路径零增量（未启用 `resolve` 的规则完全不受影响）。

> 复跑：`cargo test --release -p wf-engine close_bench_resolve -- --ignored --nocapture`

### 10.4 基准与验收

1. `wf-engine/src/match_engine/tests/close_bench_resolve.rs`：每 close 增量基准（已落地：
   稳态 +243ns / 恢复 +270ns）。
2. `rule_loop_*` release 基准：带/不带 `resolve` 的规则每事件成本差必须为 **0**。
3. perf-diag 墙梯（`recv/decode/floor/rules/emit`）：新增启用 `resolve` 的用例，
   确认 `rules` 档只涨 close 评估、`emit` 档只涨新增列。
4. `wf-examples/performance/memory_stability`：高基数 key + `resolve`，确认
   `max_instances`（跳分片共享 episode 账本）正确约束、`alert_episodes_dropped_total` 有读数。
   （跨分片账本已有单测：`resolve_lifecycle::episode_budget_is_shared_across_shards`。）
5. 确定性：`wfgen` oracle 加 episode 状态机后，**未启用 `resolve` 的规则输出逐字节一致**。

---

## 11. 通知策略分工（引擎 vs 消息中心）

提案初稿曾写"降噪在引擎侧做，参考 Alertmanager 的 `group_wait` / `group_interval`"——
**这是层次错误**：这两个参数在 Alertmanager 里属于 route/receiver 层，不在规则求值层。

| 关注点 | 归属 | 说明 |
|---|---|---|
| 条件是否回落（episode 状态机） | **引擎** | 本文 §7 |
| 迟滞与 `resolve after` 去抖 | **引擎** | 检测侧噪声 |
| 按指纹归并、路由、静默、模板 | **消息中心** | `group_wait` / `group_interval` / `repeat_interval` |
| `send_resolved` 开关 | **消息中心** | 各集成默认值不同，属通道配置 |
| 通知幂等（同 episode 不重复推） | **消息中心** | 用 `episode_id` 做键 |
| 静默/无数据的超时兜底（watchdog） | **消息中心** | **永久能力**，不是过渡方案 |

Alertmanager 的"resolved 重发 5 分钟"不必照搬（消费侧状态是持久化的），但它对应的
**状态丢失兜底**必须由 watchdog 承担——因为引擎的 episode 状态是内存态，reload 即丢。

---

## 12. 兼容与迁移

- `resolve` 是纯增量语法；未使用的规则 AST / Plan（`resolve: None`）/ 输出 schema /
  运行时行为**全部不变**。
- `MatchPlan` 新增字段给 `Option`，符合该结构"新增字段给空安全默认"的约定
  （`plan.rs` 注释），既有 60+ 字面量构造点无需逐点修改。
- `wf-lang/src/wfl_parser/tests` 与 `wf-cep` 语义测试新增用例；既有用例零改动。
- 版本：`wfl-design.md` §12.13 新增 **RL1–RL11** 与本语义条目（§1.4 对齐清单同步加行）；
  `warp-fusion.md` §4.5.1 的 `AlertRecord` 示例同步补字段。
- 兼容性风险：消费侧若已把 `origin == "close:*"` 当恢复信号，需同步纠正（§4）。

---

## 13. 待确认决策（已给默认，review 后可改）

| # | 决策 | 默认取向 | 理由 |
|---|---|---|---|
| D1 | `after` 的时间基准 | **事件时间**（`false_since = last_firing_at`） | 确定性、可 replay/对拍；`after 3m` + 1m 桶 = 连续 3 个不合格桶后恢复 |
| D2 | firing 记录是否带 `ends_at` 租约（Prometheus `now + 4*interval` 风格） | **不带** | 避免与 `resolve after` 形成两套恢复来源；静默兜底统一交给 watchdog |
| D3 | `resolve` 条件的时间基准 | **复用 fire 步累积器**（自上次 fire 起；未 fire 则整窗），并要求 resolve 步骤与 `on event` **结构镜像** | per-event 成本为 0（§10.2.2）；镜像约束由 checker R6b 强制 |
| D4 | 是否新增 `AlertOrigin::Resolved` | **不新增**，用 `status` 字段 | 防止消费侧把 `origin` 当状态机 |
| D5 | resolved 的 `score` | 沿用 `last_score` | 避免路由/升级在恢复时换通道 |
| D5a | resolved 的 `score`（实现取舍） | **close 上下文求值** | wf-cep 不持有 fire 分数；常量 `score(...)` 与 last_score 等价，动态 score 留 Phase 2c |
| D8 | 生命周期字段的出现范围 | ~~仅 resolved 记录携带~~ → **按规则门控：firing 也带**（2.9.0 修订） | 未声明 `resolve` 的规则仍零 schema 变化；声明了则 firing/resolved 共用 `episode_id`，消费侧不需要靠字段缺省推断状态 |
| D9 | 列式 close 路径 | **resolve 规则回落行式** | 不改 29M 级列式热路径；resolved/close 体量小 |
| D6 | 字段/变量命名 | 字段 `__wfu_episode_start_time`/`__wfu_episode_end_time`；变量 `@episode_start_time`/`@episode_end_time` | 对齐既有 `__wfu_*` 与 `@*_time` 家族 |
| D7 | AST/Plan 中迟滞字段命名 | `hysteresis_percent`（百分数） | 避免"10" 被误读为小数比例；展开时除以 100 |

---

## 14. 验收清单

- [x] `cargo test -p wf-lang`：`resolve` 语法/checker R1–R8 全绿
- [x] `cargo test -p wf-cep`：状态机单测（合格/不合格/抑制/抖动/re-open）
- [x] `cargo test -p wf-engine`：列批字段与 `Const`/`Rows` 折叠
- [x] `cargo test -p wf-runtime`：flush / reload / evict 收尾
- [x] `close_bench`：`resolve_row` 档增量在预算内（< 1µs/row）
- [x] row-loop 基准：未启用 `resolve` 的规则每事件成本差 = 0
- [ ] `wfgen` oracle：未启用规则的 30M 级输出逐字节一致（需先发 `wf-reactor` tag）
- [ ] memory_stability：百万级 key + `resolve` 不突破 `max_instances`
- [x] 契约文档更新：`close` vs `resolved` 语义对照、4 个新字段、`@status`
- [x] 指标：`alert.resolved_total` / `alert.episodes_dropped_total` 有读数，且随 flush 增量上报
- [x] inline 测试 DSL：`hit[i].status == "firing"/"resolved"` 断言（收尾不 drain：要靠 `tick` 推进水位）
- [x] 停机/EOS 不发 resolved：`discard_open_episodes` 清表 + 释放跳分片账本，有单测覆盖账本不泄漏
- [ ] 消费侧对齐：按 `episode_id` 幂等、`send_resolved` 开关、watchdog 兜底
- [x] B2：episode 在 fire 路径建立 + `emit once/every` 语法（默认 `once`）；firing 带 episode 身份（D8 修订）
- [x] B2 测试：`emit_once_emits_one_firing_per_episode` / `emit_every_reopens_after_resolve` / `wfl_emit_once_reports_one_firing_and_shared_episode_identity`
- [x] B4：`resolve after <dur> [event | wall]`（默认 `event`）；墙钟扫描接入 `scan_timeouts`
- [x] B4 测试：`wall_clock_resolves_without_further_events` / `wall_clock_does_not_resolve_without_observed_drop` / `event_clock_ignores_wall_scan` / `scan_timeouts_resolves_wall_clock_episode_without_new_events`
- [x] B3（重启状态丢失）：**决策为不落盘**（§16.3）——重启丢弃全部状态，消费侧按 `(rule, entity)` 合并 + watchdog 兜底；将来若重启重复通知成为痛点，按 §16.3 的「最小账本」方案评估

---

## 15. 参考

- Prometheus Alerts API（`startsAt` / `endsAt`、`for` 语义）
- Alertmanager Configuration（`group_wait` / `group_interval` / `repeat_interval` /
  `resolve_timeout` / `send_resolved`）
- 本仓：[match-expiry-semantics.md](match-expiry-semantics.md)（fire/reset 生命周期，§3/§5 必读）
- 本仓：[warp-fusion.md](warp-fusion.md) §4.5（告警输出与 sink 路由）
- 本仓：[wfl-design.md](wfl-design.md) §11.1（reload = Drop）、§12（语义约束）

---

## 16. 开放项：issue #140 的待办设计

本节记录已拍板的决策与待实施的语法形态，避免重复讨论。

### 16.1 B2 — episode 内发一次还是多次（✅ 已实施，2.9.0）

**问题**：`on event` 每窗口命中都产一条 firing，稳态下每 30s 一条，消费侧要自己判定
“同一告警还在”才能不重复通知。且 episode 原本只在 **window close** 才建立，所以 firing
记录拿不到 `episode_id`（B1/B5 同一根因）。

**已实施形态**：

```wfl
match<host:30s:fixed> {
    on event { m.cpu | avg >= 80; }
    resolve after 2m hysteresis 10%
    emit once              // 一个 episode 只发一条 firing（默认）
    // emit every          // 每个命中窗口都发（2.8.x 旧行为）
}
```

- `emit` 子句**只能**跟 `resolve` 同现（无生命周期就没有“一个 episode”的概念），
  否则是语法错误。
- 默认值 `once`：引擎负责“episode 开始/结束各一次”，重复通知属于消费侧策略
  （`repeat_interval`）；`every` 留给需要逐窗心跳的规则。
- episode 常规起点是 **fire 路径**（首个命中桶起点即 `starts_at`）；带 `on close` /
  `and close` 的规则命中由 close 路径产出、事件路径不开场，因此在 close 路径**补建**
  （`touch_episode(..., count_drop = !close_steps.is_empty())`，避免与事件路径重复计拒收）。
- firing 记录带 `__wfu_status="firing"` + `__wfu_episode_id` + `__wfu_episode_start_time`
  （D8 已于 2.9.0 修订；close 路径的 firing 于 2.10.3 补齐），与后终的 resolved 同一个 id。
- **限制**：带 `on close` / `and close` 的规则命中记录由 close 路径产出，`emit` 策略
  无法在那里判定（checker 给 warning，行为保持逐窗）。

> 2.10.3：close 路径产出的 firing 现在也带 episode 身份（`CloseOutput.episode_start`
> 随命中记录输出，发射侧据此写 `__wfu_episode_id` / `__wfu_episode_start_time`），
> 与 resolved 同一 id。此前 §16.1 记为“只有 resolved 带身份”的限制已消除；
> `emit once/every` 在 close 路径仍无法判定，逐窗行为不变。

### 16.2 B4 — 无数据时的恢复时钟（✅ 已实施 2.10.0）

**问题**：`after` 默认走事件时间，实体彻底停报时不产生窗口 → 永不恢复（§7.6 的刻意行为）。

**已实施语法**（尾部一个词，缺省即 `event`）：

```wfl
resolve after 5m            // 事件时间（默认，可重放/可对拍）
resolve after 5m wall       // 处理墙钟：停报过后仍能到点恢复
resolve after 5m hysteresis 10% wall   // 回落条件与墙钟可叠加
```

- 语义：**同一个回落条件，只把 `after` 的量尺换成处理墙钟**。所以“指标回落 → 实体停报”
  这种真实故障能恢复；而“从未观察到回落就停报”**不会**被报成恢复（保持 §7.6 / B10 的取舍）。
- 起算点：首个“条件不成立”窗口收口时的处理墙钟（`Episode.false_since_wall`）。之后
  不依赖新事件——`scan_timeouts` 周期的 `scan_wall_resolved` 扫到点就输出。
- 未注入处理墙钟（纯事件时间驱动 / 单测 / oracle）时不做墙钟判定，事件路径确定性不变。
- 代价：不可确定性重放，checker 给 warning（R11）；这类规则不要进 wfgen oracle 对拍。

### 16.3 B3 — 重启后 episode 状态丢失（决策：**不落盘，重启即丢弃**）

**问题**：episode 表、实例累加器、窗口缓冲全在内存。进程重启（含崩溃/OOM）后全部丢失：

- 首次命中会开**新 episode**（`starts_at` 变了 → 新 `episode_id`）→ 消费侧会看到一条重复的
  firing（`emit once` 的去重账 `firing_emitted` 也随进程消失）；
- 旧 episode 永远不会拿到 resolved，由**消费侧 watchdog** 收口；
- 本桶的 count/avg 从 0 重算（检测侧也会短暂断片，不只是生命周期）。

#### 决策（2026-12-08）

**不实现状态落盘。重启/崩溃 = 丢弃全部内存状态，等下一步再说。**

理由：

1. 这是**质量改善而非功能**——“告警结束时推一条恢复通知”不依赖它；重启时的重复通知/孤儿告警
   可以靠消费侧按 `(rule, entity)` 在窗口期内合并 + watchdog 兜底（**零成本**）。
2. 重启同时丢的是实例累加器与窗口缓冲，**只恢复 episode 做不到“检测无损”**，只能做到
   “生命周期不中断”——目标必须写成“不重复通知 / 不产生孤儿告警”，而不是“无感重启”。
3. `emit once` 的 `firing_emitted` 恢复后有两个互相矛盾的期望：静默（不重发）会在消费侧
   也重启时导致**漏报**；补发则放弃“不重复”。默认必须选补发 → 收益只剩下“id 稳定”。
4. 收益可在真实数字下再判：先把停机丢弃从 debug 日志提到指标（`alert.episodes_discarded_total`
   之类的待办），看到重启真丢多少条，再决定是否上账本。

#### 为什么不能复用现有的“落盘”能力

| 现有能力 | 实际语义 | 能否用于 B3 |
|---|---|---|
| `limits { disk_provider = "redb"; max_disk = ... }` | **stats 规则专用**（checker 限死）；**窗口内写回缓存**：`create` 删旧建新、close 后 `cleanup` 删文件；文件名 `spill_{rule}_{pid}{_shard}.rb`（带 pid），**启动时清掉 `spill_*.rb` 残留** | ❌ 三处语义相反：只 stats、close 即删、启动清残留 |
| `AsyncPersister`（`docs/design/async-persist.md`） | 通用异步批量落盘管道（写侧后台 worker，热路径只入队） | ✅ 基础设施可复用，但今天没有任何 match/CEP/episode 状态落盘 |

结论：对 match 规则存 episode 必须**新开一个用途**，不能拿开关打开。

#### 将来若要做：最小账本（方案 B）的实施要点

只持久化 **`scope` + `starts_at` + `firing_emitted`**（不存 `last_firing_at` / `false_since*`）：

- 路径稳定（**不带 pid**）：`<state_dir>/episode_{rule}{_shard}.rb`，默认 `<work-dir>/alert_state/`，
  `WF_ALERT_STATE_DIR` 可覆盖；按 (rule, shard) 隔离，分片键哈希稳定 → 恢复能归位到同一分片。
- 写入时机只在**生命周期跃迁**：开 episode（含 `firing_emitted` 翻位）、resolve（删除）。
  写侧入队 `AsyncPersister`，队列有界；写失败/磁盘满 → **降级丢弃持久化 + warn**，绝不阻塞 rule task。
- 恢复时按年龄过滤：`starts_at` 超出 `max(over, 2×after)` 的直接丢弃（避免长时间停机后诈尸）。
- **fail-open**：文件版本不符/反序列化失败 → 丢状态 + warn；绝不得“读到坏状态就永久抑制告警”。
- 恢复后默认 **re-emit 一次**（可选 `quiet`）：`episode_id` 不变 → 有状态的消费侧幂等去重，
  消费侧也重启过则能重建告警。
- 只在**声明 `resolve` 的规则**上 opt-in（候选形式 `limits { episode_state = "redb" }`）；
  `batch`/replay 模式**强制关闭**（不能污染确定性输出与 wfgen 对拍）。

取舍（估）：只存这三个字段时不写 `last_firing_at` → 重启后 resolved 的 `ends_at` 可能偏短、
回落计时重启后重新起算（恢复延后 `after`）；两类误差都在“少报”方向，与 B10 一致。

#### 成本估

| 方案 | 持久化字段 | 稳态写量（10k 活跃告警、30s 窗口） | 复杂度 |
|---|---|---|---|
| A 不落盘（**当前决策**） | — | 0 | — |
| B 最小账本 | `scope`+`starts_at`+`firing_emitted` | **≈1 写/s**（只在开/关） | 中 |
| C 全量账本 | + `last_firing_at` + `false_since*` | ≈333 写/s（≈20KB/s） | 中偏高 |

性能不是瓶颈（每事件成本 0，写侧全在低频跃迁点）；C 买到的精确性（`ends_at` 精确、回落计时
连续）收益很小，不建议。

#### 重新评估的触发条件

- 指标显示每次重启丢弃的 open episode 数量可观（先补 `alert.episodes_discarded_total`）；
- 重启造成的重复通知已经落到用户可见渠道（短信/电话/企微群），而不是只进看板；
- 消费侧确认自己无法按 `(rule, entity)` 合并（比如通知渠道没有幂等能力）。

### 16.4 B6/B7 — 区间/多谓词（`&&`）触发与恢复（✅ 已实施 2.11.0）

**问题**：`on event` 里分号是**时序阶段**（step 序列），分支 `||` 是**或**。两条路都表达不了
「同一个窗口的均值同时满足上下界」（区间型告警，如 `0.80 ≤ x < 0.90`）：拆成两个 step 会
变成两阶段状态机（条件永不满足），同一步里又写不出 `&&`。`hysteresis` 也因此只能用于单分支。

**语法**：同一步的两个谓词用 `&&` 连接（与 `||` 同族，**同一 step 内不允许混用**）：

```wfl
match<host:1m:fixed> {
    on event { m.cpu | avg >= 0.80 && m.cpu | avg < 0.90; }   // 区间（且）
    // 恢复 = 触发条件的补（`&&` 的补是 `||`）：
    resolve after 5m { m.cpu | avg < 0.80 || m.cpu | avg >= 0.90; }
    // 或让引擎机械展开迟滞：恢复为 avg < 0.72 || avg >= 0.99
    // resolve after 5m hysteresis 10%
}
```

- `&&` step 是一个**单阶段**：所有分支在**同一事件**上同时成立才算命中（不是先满足 A 再等
  下一个事件满足 B）。
- 每个分支仍各有自己的累积器（可与 `||` 一致地按 source/field/measure 镜像）；`StepData`/
  yield 取**首个满足分支**的度量——区间场景各分支度量相同（都是同一个 `avg`）。
- 恢复条件按**位置**镜像触发步（R6b 不变：同 source/field/guard/transforms/measure，只有
  cmp/threshold 可不同）。因为 `&&` 的补是 `||`，触发是 `&&`、恢复写 `||` 是合法的镜像。
- `hysteresis` 现支持单 step 的**多谓词**：checker 逐分支要求「无 guard + 数值字面量阈值 +
  单调比较符」，编译期逐分支翻转比较符/缩放阈值，并把组合方式取补（`&&` ↔ `||`）。

**实现落点**：

| 层 | 文件 | 改动 |
|---|---|---|
| AST | `wf-lang/src/ast/match_.rs` | `MatchStep.combine: StepCombine`（`Or` 默认 / `And`） |
| Parser | `wf-lang/src/wfl_parser/match_p/branch.rs`、`steps.rs` | `parse_step_branches` 支持 `\|\|` 与 `&&`，混用报错 |
| Plan | `wf-lang/src/plan.rs` | `StepPlan.combine: StepCombine` |
| Compiler | `wf-lang/src/compiler/match_build.rs` | 透传 `combine`；`expand_hysteresis` 逐分支翻转 + 组合取补 |
| Checker | `wf-lang/src/checker/rules/resolve.rs` | `hysteresis` 放开到多谓词单 step（逐分支校验） |
| CEP 触发 | `wf-cep/src/cep/step.rs` | `evaluate_and_step`：所有分支满足才命中（全部累积，不提前返回） |
| CEP close/恢复 | `wf-cep/src/cep/close.rs` | `evaluate_close_step` 支持 `And`（全部满足） |

**边界**：

- `&&` 只用于单 stage 的 `on event`（以及 `resolve`/`close` 块）；链式 `chain`/`seq` 步仍单分支。
- 有 `&&` guard 的分支不再适合 `hysteresis`（checker 报错），改用显式 `resolve` 块。
- 区间恢复也可以用**事件级守卫**绕过（`events { m : feed && m.cpu < 95 }`），但那是**事件级
  预过滤**：高值样本被挡在窗口外会让均值失真（幸存者偏差），恢复也会跟着偏——`&&` step 是
  正确的窗口内谓词，优先用它。

### 16.5 B12 — 值分档（severity，✅ 已实施 2.12.0）

**问题**：同一条规则、同一个窗口的指标值落在不同区间时，希望给出不同级别
（`warning` / `critical`），且**升级不换告警身份**（不新增 `rule_id` / 指纹 / episode）。

**结论**：分档是 **episode 的级别状态**，不是一类新的检测事件。写法是在原规则上
加 `severity`，引擎在同一 `episode_id` 上输出 `fire` / `escalate` / `resolve`。

**语法**（`match` 块内、`resolve` 之后，可多条，按声明顺序从低到高）：

```wfl
match<host:1m:fixed> {
    on event { cpu: m.cpu | avg >= 80; }
    resolve after 5m hysteresis 10%
    severity warning  when cpu >= 80
    severity critical when cpu >= 90
    emit once
} -> score(80.0)
```

- `severity <name> when <label> <cmp> <number>`：
  - `<label>` 必须是 `on event` 分支标签，度量值取该分支聚合（`avg/sum/count/min/max`）；
  - 阈值是数值字面量（可负）；
  - 档位名必须在**产品词表**内（当前 `info < warning < critical`，全局级别 0/1/2）；
  - 命中时取「满足的**最高全局级别**」（与声明顺序无关；规则可只声明子集，级别仍按词表落值）。
- 必须与 `resolve` 同时出现（分档是 episode 内的级别变化）。
- 当前仅支持事件路径规则（`on close` / `and close` 的命中由 close 路径产出，
  升级判定尚未接入）。

**语义**：

1. 每个命中窗口从对应分支的累积器算当前档位（`compute_measure` 同源）；
2. episode 记录**达到过的最高档**；本次命中刷新出更高档时，即使 `emit once`
   也产出一条升级记录（`__wfu_alert_event = "escalate"`）；
3. 档位**只升不降**（安全优先）；回落不降档，直到 resolved；`emit every` 的逐窗心跳
   也报 episode 的最高档（避免消费侧看到伪降级）；
4. resolved 记录带 episode 的最高档；
5. 分档**不进入指纹**：`firing` / `escalate` / `resolved` 共用同一个 `__wfu_episode_id`。

**契约扩展**（仅配置了 `severity` 的规则输出；未配置的规则逐字节不变）：

| 字段 | 出现位置 | 含义 |
|---|---|---|
| `__wfu_severity` | fire / escalate / resolve | 当前档位名（`info` / `warning` / `critical`） |
| `__wfu_severity_level` | fire / escalate / resolve | **全局级别**（`info=0 < warning=1 < critical=2`），跨规则可比 |
| `__wfu_prev_severity` | 仅 escalate | 升级前的档位 |
| `__wfu_alert_event` | fire / escalate / resolve | 生命周期事件类型 |
| `__wfu_alert_value` | fire / escalate / resolve | **告警得分**（判定档位的度量值；resolved 为峰值） |

`yield` 可引用 `@__wfu_severity` / `@__wfu_severity_level` / `@__wfu_prev_severity` /
`@__wfu_alert_event` / `@__wfu_alert_value`。

> 词表是**产品默认**（`wf-lang::severity::SEVERITY_SCALE`），不是引擎语义；引擎只承载
> `(全局级别, 名字)`。换词表/改成 profile 配置只改这一处。

**实现落点**：

| 层 | 文件 | 改动 |
|---|---|---|
| AST | `wf-lang/src/ast/match_.rs` | `SeverityTier`；`MatchClause.severities` |
| Parser | `wf-lang/src/wfl_parser/match_p/steps.rs` | `severity <name> when ...`（可负阈值） |
| Plan | `wf-lang/src/plan.rs` | `ResolvePlan.severities`；`SeverityPlan`（标签→步骤/分支/度量） |
| Compiler | `wf-lang/src/compiler/match_build.rs` | `compile_severities` |
| Checker | `wf-lang/src/checker/rules/resolve.rs` | `check_severities`（需 resolve / 标签存在 / 名称唯一 / 不支持 close 路径） |
| CEP | `wf-cep/src/cep/{mod,window,types,expiry}.rs` | 档位求值、episode 最高档、升级发射、resolved 带档 |
| Engine | `wf-engine/src/alert/{types,column_batch}.rs`、`executor/{match_exec,close_exec}.rs` | 契约字段（行式 + 列式） |
| 元字段 | `wf-lang/src/wfu_meta.rs` | `__wfu_severity` 等四个 `WfuMetaField` |

**注意**：`severity` 的度量值来自**命中窗口的聚合**。`score(<label>)` 在 fire /
escalate / resolve 三行都可求值（resolved 行由引擎把 episode 峰值注入回档位标签，
与 `__wfu_alert_value` 同值）；但 `__wfu_score` 会 clamp 到 `[0,100]`——需要原始
度量值时请用 `__wfu_alert_value`（或 `@__wfu_alert_value`）。

**与「按持续时长升级」的区别**：`escalate after 2h`（episode 年龄驱动）是另一条
设计线（见 #140 的备选方案），不在值分档范围内；两者可以并存（时长升级做二次
告警流），但不应混在同一个 PR。

### 16.6 B9 — firing / resolved 分流：sink filter（已实施：方案 A 共享 crate）

> 决策日期：2026-12-09。实施日期：2026-12-10。状态：**已实施（wp-reactor 2.15.0）**。
> 实施结果与偏差见 [§16.6.8](#1668-实施结果2026-12-10)。

**问题**：一条 rule 只有一个 `yield`（`RulePlan.yield_plan` 是单数），firing 与
resolved 只能写进同一个输出窗 / 同一个 topic。下游要分开发恢复通知、或写入
schema 不同的事实表 / 信号表，只能在消费侧按 `__wfu_status` / `__wfu_origin`
再分流。

B9 要的是**投递层**按记录分流，不是规则层多 yield。多 yield 会让同一个检测状态机
产生多个输出身份，和 B12 的教训（一个逻辑告警不要拆成两条规则）冲突；正确分工是：
规则产出唯一告警事件流，sink 负责按记录决定投递。

**已验路径（warp-parse → wp-motor）**：warp-parse 已经跑通 sink filter，但执行点
不在 connector 工厂，而在 wp-motor 的 `SinkDispatcher` / `SinkRuntime`：

| 环节 | 位置 | 行为 |
|---|---|---|
| 配置 | `wp-config/src/sinks/types.rs::RouteSink` | `filter: Option<String>`（**文件路径**）、`filter_expect: bool`（默认 `true`） |
| 加载 | `wp-config/src/structure/sink/instance.rs::read_filter_content` | 读 `filter` 指向的文件；不存在则静默不启用 |
| 解析 | `wp-motor/src/runtime/sink/act_sink.rs` | `TCondParser::exp()` → `SinkRuntime.cond` |
| 求值 | `wp-motor/src/sinks/routing/dispatcher/oml.rs::evaluate_sink_matches` | `cond.evaluate(record) == filter_expect` 才投递 |
| 表达式 | `wp-config/src/cond/parse.rs::WarpConditionParser` | `$status == chars(resolved)`；支持 `&&` / `||` / 括号 / `isset` |

`wp-connectors` 的工厂只接收 `ResolvedSinkSpec.filter`，**不执行**它。

**决策（2026-12-09）：采用方案 A —— 抽出并发布共享轻量 crate**

不采用另外两条路：

- **方案 B（wp-reactor 直接 git 依赖 wp-motor 的 `wp-config`）**：会把 `wpl` /
  `wp-oml` 整条解析链拖进 wp-reactor，依赖过重且跨仓版本强耦合。
- **方案 C（在 wp-reactor 内复制一套 filter 实现）**：两份语法/求值实现会漂移，
  同一份 filter 文件在 warp-parse 与 wfusion 上可能给出不同结果。

方案 A 的目标是**一个语法、一份实现、两个产品共用**：

```text
wp-model-core
    ▲
wp-sink-filter ──▶ wp-condition ──▶ orion_exp / wp-primitives
    ▲
    ├── wp-motor（wp-config / sink runtime）
    └── wp-reactor（wf-runtime / wf-engine）
```

#### 16.6.1 crate 设计

**`wp-condition`（发布现有 crate）**

- 通用的 `ConditionParser` / `Expression` 求值器，目前只在 wp-motor workspace 内
  以 path 依赖存在（`crates/wp-condition`，未发布到 crates.io）。
- 发布前需要：把 `version.workspace` / `edition.workspace` / `license.workspace`
  改成显式值；确认 `orion_exp` 依赖（当前是 path）与 crates.io 0.1.2 的差异，
  必要时先发布 `orion_exp`。

**`wp-sink-filter`（新增小 crate）**

承载原来在 `wp-config/src/cond/parse.rs` 里的 `FieldDataOperator`，以及 sink 场景
的文件加载与 `DataRecord` 求值。建议对外 API：

```rust
use std::path::Path;
use wp_model_core::model::DataRecord;

/// 编译后的 sink 过滤条件。
pub struct SinkFilter { /* Expression<DataField, RustSymbol> */ }

impl SinkFilter {
    /// 解析 filter 文件内容，例如 `$__wfu_status == chars(resolved)`。
    pub fn parse(src: &str) -> Result<Self, FilterError>;

    /// 从文件加载；不存在、为空、语法错误都返回错误（wfusion 侧启动即失败）。
    pub fn load(path: &Path) -> Result<Self, FilterError>;

    /// 对单条输出记录求值。缺失字段按「不匹配」处理；可用 `isset($field)` 显式判断。
    pub fn matches(&self, record: &DataRecord) -> bool;

    /// 按 `filter_expect` 决定是否投递：`matches == filter_expect`。
    pub fn deliver(&self, record: &DataRecord, filter_expect: bool) -> bool {
        self.matches(record) == filter_expect
    }
}
```

字段访问统一走 `DataRecord::field(name)`；`$__wfu_status` 这类**下划线开头**的
字段名必须在共享 parser 的标识符规则内（现有 `take_var_name` 是否支持需先加一条
单测确认；不支持就放宽并保留回归用例）。

**字面量兼容性**：wp-motor 现有实现依赖 `wpl::parser::datatype::take_field`（支持
`chars(...)` / `digit(...)` / `float(...)` / `bool(...)` 等）。共享 crate 不应为了
这个把 `wpl` 拖进来，做法是：

1. 盘点现有生产 filter 文件，列出实际用到的字面量形式；
2. 在 `wp-sink-filter` 内实现这些形式的轻量 parser；
3. 用 golden 用例保证与 wp-motor 现有 `WarpConditionParser` 逐条一致；
4. 遇到未支持的形式，加载期报错并指明位置，不静默降级。

#### 16.6.2 wp-reactor 落点

| 层 | 文件 | 改动 |
|---|---|---|
| 配置结构 | `wf-config/src/sink/route.rs` | `RouteSink` 增加 `filter: Option<String>`、`filter_expect: bool`（默认 `true`） |
| 配置解析 | `wf-config/src/sink/build.rs::resolve_route_sink` | 不再硬编码 `filter: None`；透传 `filter`，并把 `filter_expect` 带到运行时 |
| 运行时构建 | `wf-runtime/src/sink_build.rs` | 启动期 `SinkFilter::load()` 编译；文件缺失/语法错误 = 启动失败 |
| 记录投递 | `wf-engine/src/sink/runtime.rs::send_record(send_records)` | 在 `fields` 投影和 `wf_meta_disable` **之前**求值；不投递直接返回成功 |
| 路由 | `wf-engine/src/sink/dispatch.rs` | 仍按窗名路由；filter 只在 `SinkRuntime` 求值一次，避免 dispatch/runtime 双重求值 |

**求值顺序（重要）**：filter 在**原始输出记录**上求值（投影前），这样
`__wfu_status` / `__wfu_origin` 以及被 `fields` 裁掉、被 `wf_meta_disable` 屏蔽的
字段仍然可见。`send_column_batch` 会重建 `DataRecord` 后走 `send_records`，因此
列式路径同样覆盖；`send_str`（原始字符串）无法做结构化过滤，明确不支持，配置了
filter 的 raw sink 应在启动期拒绝。

**缺失文件行为**：wfusion **启动即失败**（与 wp-motor 的静默禁用不同）。理由是
filter 配错会导致告警/恢复投递到错误的 sink，属于静默错投；启动失败比线上少报
/错报更安全。该差异写入配置文档。

#### 16.6.3 配置与 B9 示例

```toml
# sink.d/business.d/alert_routing.toml
[sink_group]
name = "alert_routing"
windows = ["lifecycle_alerts"]

[[sink_group.sinks]]
connect = "kafka_firing"          # 告警事实表
filter = "filters/firing.cond"

[[sink_group.sinks]]
connect = "notify_recovery"       # 恢复通知
filter = "filters/resolved.cond"

# filter_expect = false 可反转：表达式为假时投递
```

```text
# filters/firing.cond
$__wfu_status == chars(firing)

# filters/resolved.cond
$__wfu_status == chars(resolved)
```

若共享 parser 暂不支持 `$__wfu_status` 的下划线开头标识符，则先用 yield 出来的
普通字段（如 `$status`），并在 `wp-sink-filter` 里补上 `__wfu_` 标识符支持。

#### 16.6.4 测试计划

**共享 crate（`wp-condition` / `wp-sink-filter`）**

- 解析/求值：`== != > >= < <=`、`&&` / `||`、括号、`isset`、缺失字段、类型不匹配；
- 字面量：`chars` / `digit` / `float` / `bool`（按盘点结果补齐），golden 对比 wp-motor
  现有 `WarpConditionParser`；
- 标识符：`$status`、`$__wfu_status`、点号/下划线字段；
- 文件加载：正常、空文件、缺失、语法错误（错误信息带路径与位置）。

**wp-motor 回归**

- 把 `wp-config` 的 `FieldDataOperator` 切到 `wp-sink-filter` 后，现有 dispatcher
  filter 测试与生产 filter 文件全部保持结果一致；`TCondParser` 保留兼容别名。

**wp-reactor 集成**

- 配置反序列化：`filter` / `filter_expect` 默认值；
- 两个 sink 的目标分流：firing 行只到 firing sink、resolved 行只到 recovery sink；
- `filter_expect = false` 反向；
- filter 在投影前求值：被 `fields` 裁掉的 `__wfu_*` 仍可用于判定；
- 缺失文件 / 非法表达式 / raw sink 配 filter → 启动失败；
- 列式 batch 路径与非 batch 路径结果一致。

**跨产品一致性**

- 维护一组 `filter + record → decision` 的 JSON 向量，wp-motor 与 wp-reactor 的 CI
  都跑同一份，防止两边语法/求值漂移。

**性能**

- 启动期只编译一次；求值路径不分配、不克隆记录；
- 微基准：单条件 / 多条件 / 缺失字段；目标是在典型告警速率下开销 < 1%。
  若 `DataRecord::field` 是线性查找，考虑在首次求值后缓存字段索引。

#### 16.6.5 发布顺序

1. 预检：`orion_exp` 本地版本 vs crates.io 0.1.2；`wp-model-core` 版本对齐（两边
   统一到同一 minor）。
2. 发布 `wp-condition`（必要时先发布 `orion_exp`）。
3. 发布 `wp-sink-filter`。
4. wp-motor 切到已发布 crate，保持行为不变，出 tag。
5. wp-reactor 实现配置 + 求值 + 测试，出组件 tag（`main`）。
6. warp-fusion 同步 reactor tag，出 `alpha` tag；补示例与配置文档。
7. 在 #140 评论实施结果与兼容性说明。

#### 16.6.6 风险与待验证

| 风险 | 处理 |
|---|---|
| `orion_exp` 本地版本与 crates.io 不一致 | 先 diff；必要时发布新版本，避免 `wp-condition` 依赖到错误版本 |
| `wp-model-core` 两仓版本不一致 | 发布前对齐到同一 minor |
| `wpl` 字面量形式覆盖不全 | 盘点生产 filter 文件，冻结兼容矩阵；未支持形式加载期报错 |
| `$__wfu_status` 标识符不被接受 | 放宽共享 parser 的标识符规则并加回归用例 |
| 缺失文件行为与 wp-motor 不一致 | 文档标注；wp-reactor fail-fast，后续可评估统一 |
| filter 求值开销 | 启动期编译 + 字段索引缓存 + 微基准 |

#### 16.6.7 验收标准

- [x] `wp-condition`、`wp-sink-filter` 发布并带文档/示例。
- [x] wp-motor 使用已发布 crate，现有 filter 测试与 golden 全部通过。
- [x] wp-reactor `RouteSink.filter` / `filter_expect` 可配置、可校验。
- [x] filter 在投影前对原始记录求值，行式与列式路径一致。
- [x] B9 示例（firing / resolved 两个 sink）端到端通过。

#### 16.6.8 实施结果（2026-12-10）

**发布链已闭环**（三段都在 crates.io，由各自仓库的 tag 触发 CI 发布）：

| crate | 版本 | 来源仓 |
|---|---|---|
| `orion_exp` | 0.2.0 | `galaxio-labs/orion-exp` |
| `wp-condition` | 0.1.0 | `wp-labs/wp-motor` |
| `wp-sink-filter` | 0.1.0 | `wp-labs/wp-motor` |

`wp-motor` 的 `release.yml` 新增 `publish-crate` 任务：按依赖序逐个发布，并在发布
后轮询稀疏索引等上一个 crate 真正可解析再发下一个（否则 `cargo package` 会报
`no matching package named wp-condition`）；重复打 tag 安全（已发布的版本跳过）。

**落点与计划一致的部分**

| 层 | 文件 | 实际改动 |
|---|---|---|
| 配置结构 | `wf-config/src/sink/route.rs` | `RouteSink.filter: Option<String>`、`filter_expect: bool`（默认 `true`） |
| 配置解析 | `wf-config/src/sink/build.rs` | `spec.filter` 透传配置值；`ResolvedRouteSink.filter_expect` 带到运行时 |
| 运行时构建 | `wf-runtime/src/sink_build.rs::build_sink_filter` | 启动期 `SinkFilter::load()`；相对路径按 work root 解析 |
| 记录投递 | `wf-engine/src/sink/runtime.rs` | `accepts()` 在投影与 `wf_meta_disable` **之前**求值 |

**与计划的偏差（及原因）**

1. **raw sink 的拒绝点从「启动期」移到「调用期」**。计划写「配置了 filter 的 raw
   sink 应在启动期拒绝」，但实际上「是不是 raw sink」在 connector 层没有可靠的类型
   查询（只有 kind 字符串）。因此：payload-blind kind（`blackhole` / `discard` /
   `devnull`）在**启动期**拒绝；其余 sink 若走 `send_str`，则在调用点返回错误——
   不静默放行。这是精度换时机的取舍：宁可晚报，不可错放。
2. **空批次不再触达 sink**。过滤后为空的 `send_records` 直接返回成功，否则文件
   sink 会建出空文件。
3. **`__wfu_status` 这类下划线开头的标识符可用**。§16.6.3 列为待验证风险，经
   `filter_runs_before_output_projection` 用例确认共享 parser 支持，无需放宽规则。
4. **字面量是 WPL 的有意子集**：`chars` / `symbol` / `int`(`digit`) / `float` /
   `ip` / `bool` / `time`。与旧 `wp-config` 的行为一致（它用的
   `DataTypeParser::from_str` 也只支持这几个）；`ip_net(...)` 之类一直是不支持的，
   现在仍是**加载期报错**而不是静默不匹配。为了不让 `wp-lang`（整个 WPL 解析器）
   进入 wp-reactor，没有复用它的字面量解析。

**测试落点**

- `wf-config`：`filter` / `filter_expect` 反序列化与默认值。
- `wf-engine`：filter 丢弃、`filter_expect=false` 反转、**投影前求值**、逐条过滤、
  空批次跳过、无 filter 全放行、`send_str` 拒绝绕过 filter。
- `wf-runtime`：相对/绝对路径、文件缺失 / 空文件 / 语法错误 / 空字符串 → 启动失败、
  payload-blind 拒绝、以及**端到端**：同一窗口的 firing 与 resolved 分别落到两个
   sink 文件，且互不串行。

**已知未做**（有意留下）

- 跨产品 golden 向量（§16.6.4「跨产品一致性」）：两边现在共用同一份
  `wp-sink-filter` 实现，漂移风险已从「两份代码」降为「同一份代码的版本号」，
  暂时不必再维护一套 JSON 向量。
- filter 求值微基准（§16.6.4「性能」）：`SinkFilter::matches` 每次按字段名查找，
  与 wp-motor 同构；未测。若后续出现热点，再补字段索引缓存。
- [ ] 缺失文件、非法表达式、raw sink 配 filter 均启动失败且有明确错误。
- [ ] 跨产品 decision 向量在两边 CI 一致。
- [ ] 配置参考与 #140 更新完成。

#### 16.6.8 非目标

- 不做 rule 级多 yield / `yield A on event, yield B on resolve`（保持一规则一事件流）；
- 不做 group 级 filter（先只支持 sink 级，与 wp-motor 对齐）；
- 不支持 `send_str` 原始字符串路径的 filter；
- 不改变 firing/resolved 的规则契约、`episode_id` 或指纹语义。
