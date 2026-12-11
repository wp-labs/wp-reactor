# 运行期阈值（dynamic thresholds）设计

> 状态：**设计草案，未实施**。日期：2026-12-10。
> 来源：[warp-fusion#142](https://github.com/wp-labs/warp-fusion/issues/142) 的阻塞项 ——
> 「阈值外置（Redis）」与「引擎侧 resolved」目前不能同时成立。
> 相关：`alert-lifecycle-design.md`（§16 / resolve 语义）、`wf-cep` 依赖墙。

---

## 1. 问题

`wfl` 的窗口判定阈值（`on event` / `and close` / `resolve` 的 step 阈值）必须是
**编译期常量**：

```
error: threshold `th` cannot be evaluated by the trigger check; thresholds must be
       compile-time constants (number / string literal, optionally negated or in parentheses)
       — this branch would never trigger
```

用户把两档触发线放进 Redis（`to_int(external("wf_rule_threshold", key))`，页面改数字
5 秒生效），于是要在「阈值外置」和「引擎侧 resolved」之间二选一。

目标：**让 `external()` 能作为阈值**，同时不把外部调用放进每事件的判定热路径。

非目标：

- 不支持把 `score` / `entity` / `yield` / `where` 里的 `external()` 改成定时采样
  （那些是"每次输出求值一次"，量级小，语义本来就是"求值那一刻的值"，见 §9）；
- 不支持任意表达式作为阈值（只支持"由 `external()` 与常量构成"的表达式，见 §3.3）；
- **不支持在阈值位置内联 `external()`**（必须经规则级 `let` 绑定，见 §3.1/§3.6）。

---

## 2. 现状与约束（已核实）

| 事实 | 位置 | 影响 |
|---|---|---|
| `external()` **可以**在 wf-cep 内求值 | `wf-cep/src/external.rs`、`wf-cep/src/cep/eval/funcs.rs::eval_func_external` | 架构上不是"cep 不能调外部" |
| `ExternalRuntime::call` 是**同步**、直连后端 | `wf-runtime/src/external/runtime.rs:42` | 一次缓存 miss 就是一次 Redis 往返 |
| 阈值判定是**每事件每分支**调用 | `wf-cep/src/cep/step.rs:109`（`evaluate_step_with_progress`） | 热路径上不能碰外部调用 |
| TTL 缓存实际在 `wp-knowledge` 的 runtime 层 | `wp-knowledge/src/runtime.rs`（`result_cache_ttl_ms`，来自 `[fun.*]` 的 `ttl`）；`wf-runtime/src/external/mod.rs` 模块注释里写的"LRU"已不在这一层 | 采样新鲜度由 `max(refresh, ttl)` 决定 |
| 已有"外层注入标量"的先例 | `machine.set_processing_wall(..)`（`wall` 时钟） | 槽位注入与现有架构同构，不是新范式 |

**结论**：限制不是"做不到"，而是"不能在热路径上做"。解法是把求值移出热路径，
判定侧只读一个原子量。

### 2.1 成本口径：两个维度，别混在一起

| 维度 | 上界 | 由什么决定 |
|---|---|---|
| 后端往返（真去 Redis） | ~3.6 次/s（18 个唯一 key / 5s） | `[fun.X] ttl_ms` |
| **事件路径本地开销** | **每事件每分支一次** | `check_threshold`（`wf-cep/src/cep/step.rs:109`） |

**命中缓存也不是免费的**：每次判定仍要 3–4 次堆分配 + 一次全进程共享的读锁 ——
`value_to_str` 的 `to_string()`、`fetch_redis_cache` 的 `.cloned()`、facade 的 `v.clone()`、
回程 `Value::Str(s.into())`；锁在 `wp-knowledge/src/runtime.rs:290`（`RwLock<LruCache<..>>`）。

**实测（release，`wf-cep/tests/threshold_cost_bench.rs`，Apple Silicon，两次运行差异 <5%）**：

```text
==== 每事件路径（advance_at：累加 + 阈值判定，不含 emit） ====
const 阈值            140.3 ns/event
slot  阈值            128.6 ns/event      Δ ≈ 0（低于噪声）

==== 单次“读阈值” ====
slot（atomic load）      0.25 ns
按需求值 external(mock)     24.0 ns     97×（只含分发 + 一次构造，下界）
按需求值 external(cache~)  127.9 ns    517×（近似 facade 命中：锁 + 克隆 + 分配）
```

结论比预期更明确：按需求值（真实缓存形态）**≈ 128 ns/事件/分支**，而该步自身的
每事件成本只有 140 ns —— 相当于把这条规则的每事件成本**翻倍**；槽位是 0.25 ns，
在整条路径里不可测。命令：

```bash
cargo test --release -p wf-cep --test threshold_cost_bench -- --ignored --nocapture
```

> 写 bench 时的一个副产品：**“按需求值”今天并不存在**。`check_threshold` 只对阈值
> 做常量折叠，折叠失败直接 `false`，表达式从不求值——所以第一版 bench 把三种写法
> 塞进 `advance_at` 时三行数字一模一样。若将来真要做按需求值，等于往热路径上新接一条
> 求值链路（含 `eval_expr_ext` + external 分发），不是“把限制放宽”那么简单。

**异步刷新后这两项都消失**：判定侧只剩 `AtomicU64` 的 relaxed load，不经过 facade、
不分配、不取锁。所以"成本高"只适用于**按需求值**那一档，不适用于本方案。

惰性求值能救的地方有限：`resolve` 只在关窗判定、`score`/`yield`/`where` 每次输出求值一次
（本来就很冷）；`on event` 是每事件，懒不了 —— 而阈值主要长在 `on event` 上。

---

## 3. 语法设计

### 3.1 建议：不引入新关键字，**但只允许经 `let` 绑定**

动态阈值**只能**通过规则级 `let` 声明；阈值位置不接受内联的 `external()`：

```wfl
rule host_disk_busy {
    events { s : metrics_events }
    let th = to_int(external("wf_rule_threshold", "host_disk_busy:WARNING"))
    let lo = to_int(external("wf_rule_threshold", "host_disk_busy:WARNING:recover"))

    match<s.host:5m:fixed> {
        on event { s.busy_percent | avg >= th; }
        resolve after 10m { s.busy_percent | avg < lo; }
        emit once
    } -> score(70.0)
    entity(host, s.host)
    yield lifecycle_alerts (
        host   = s.host,
        status = @__wfu_status,
    )
    limits { max_memory = "64MB"; max_instances = 10000; on_exceed = throttle; }
}
```

```wfl
// 不接受：阈值位置内联 external()
on event { s.busy_percent | avg >= to_int(external("wf_rule_threshold", "k")); }
//   error: dynamic thresholds must be bound to a rule-level `let` first:
//          `let th = to_int(external(...))` then reference `th` here
```

**为什么只留 `let`：**

1. **声明点唯一**。动态性只出现在规则头部的 `let` 区，审阅时一眼能看到"这个阈值是外置的"。
   内联写法会让动态表达式散落到每个 step / branch 的阈值里（一个 `match` 块可以有多个 step、
   每个 step 多个 branch）。
2. **诊断可执行**。内联写法报错时用户只能看到"阈值非常量"；强制 `let` 后可以给一条
   **可照做**的修复建议（把表达式搬到 `let`）。
3. **语法面不增加**。`let` 是既有构造，没有新 token。
4. **消掉一个隐患**。内联写法下 `now_hour()` 这类表达式会"语法合法、但被当成采样值"；
   强制绑定后，它必须写成一条 `let`，而 `let` 的初始值会被 `external-pure` 检查拦下。

`let` 在这个位置的既有约定（**已实测**，容易踩）：

- 放在 `events { }` **之后**、`match` **之前**；
- 每条 `let` **不带分号**（`let parts = split(b.url, "/")` 同款）；
- 放在 `events` 之前只接受字符串字面量（regex 复用那一类），数值会被拒。

### 3.2 `let` 的三种结果（需要在文档/explain 里讲清）

| 初始值 | 编译结果 | 求值时机 |
|---|---|---|
| 可常量折叠（字面量、算术、字面量 `let`） | 内联为常量 | 编译期 |
| **external-pure 且不可折叠**（本次新增） | **槽位** | 定时采样 |
| 含字段引用 / 聚合（仅 `on each` 的派生字段） | 每事件派生 | 每事件 |

`match` 规则里只允许前两类；第三类维持现状（`match` 规则不支持每事件派生 `let`）。

### 3.3 表达式形状（external-pure）

这一节约束的是**规则级 `let` 的初始值**，不是阈值位置（阈值位置只能引用 `let` 名）。

允许作为动态 `let` 初始值的表达式，**只**由以下成分构成：

- 字面量（数字 / 字符串 / 布尔）；
- `external(service, args...)`：`service` 与 `args` **必须是常量字面量**
  （槽位按表达式文本去重，动态参数会让“同一个表达式”指向不同 key）；
- 白名单标量转换与算术：`to_int` / `to_float`、`+ - * /`、括号、一元负号。

**不允许**（保持现有报错）：

- 字段引用（`s.v`）——`match` 规则本来就不支持每事件派生 `let`；
- 聚合（`avg()` / `max()` 等）；
- 时间函数（`now()` / `now_hour()` / `strftime()`）—— 时间语义请用 `resolve ... wall`，
  否则重放不可复现；
- 其它内置 / L3 函数。

判定实现：`wf_lang::const_fold` 折叠失败后，再跑一次 `is_external_pure(expr)`；
两者都不成立才报错。

### 3.4 报错文案

两类错误分开报，都要能直接告诉用户"下一步做什么"：

```text
// 1. 阈值非常量、也不是对动态 let 的引用
threshold `<expr>` is neither a compile-time constant nor a reference to a dynamic
`let`; thresholds may be a literal, or a rule-level `let` bound to `external(...)`

// 2. 阈值位置内联了 external()
dynamic thresholds must be bound to a rule-level `let` first:
  let th = to_int(external(...))
then reference `th` in the threshold
```

`hysteresis` 糖同样走这条判据（warp-fusion#144 点 3）：它只需要阈值**可机械缩放**，
所以常量与 external-pure 两种都支持——常量在编译期算成字面量，动态阈值留成
`thr * (1 ∓ pct%)` 表达式（bootstrap 会给它单独注册一个槽位）。只剩“字段引用 /
聚合”这类真正不可缩放的阈值报错：

```text
`hysteresis` requires a constant numeric threshold (e.g. `avg > 8`) or one bound to
 a rule-level `let` of `external(...)`; otherwise write an explicit `resolve { ... }` block
```

### 3.5 被否掉的候选

| 候选 | 写法 | 否掉的理由 |
|---|---|---|
| **B. 内置包装器** | `> dynamic(external(...))` | 新增内置函数 = 新增类型检查 / plan / explain / 文档面；参数能把什么放进去又需要再定义边界。语义收益为零（`external()` 本身已经足够显式） |
| **C. 独立 `params { }` 块** | `params { th = external(...) }` | 边界最清晰，但与 `let` 职责重叠、多一套语法。**保留为将来升级路径**：若要扩到 severity 阈值 / `where`，`let` → `params` 是机械迁移 |
| **E. 全局 `[thresholds]` 配置表** | 在 `wfusion.toml` 里按规则名配阈值 | 配置与规则分离后，"这条规则用哪个阈值"要看两个文件；且按键/实体维度的阈值无法表达 |
| **F. 每调用带间隔** | `external_timed(3, "svc", key)` | 见 §3.6 |
| **G. 阈值位置内联 `external()`** | `avg >= to_int(external(...))` | 见 §3.6 |

### 3.6 为什么不做 `external_timed(3, ...)` 和内联 `external()`

两个候选（§3.5 的 F、G）分别否在下面。

#### F. `external_timed(3, ...)`

技术上可行，但不采纳，三个理由：

1. **两个函数做同一件事**，语言面上永久多一条岔路：checker / explain / 文档都要解释
   "什么时候用哪个"，而两者唯一区别是一个语法修饰符。
2. **时间属性属于阈值，不属于取值**。`external()` 只是"取一个值"；"多久刷一次"是
   **阈值判定**的要求。挂在函数名上会让 `score(x + external_timed(3, ...))` 这类写法
   "语法合法但语义无意义"。
3. **去重语义会打架**。注册表按 `(service, args)` 去重；两条规则绑同一 key、分别写
   `3` 和 `30`，谁赢？取 min？按规则？这个歧义完全是由语法造出来的——全局单间隔
   没有这个问题。

另外位置参数 `3` 本身单位就不明确（秒？毫秒？）。

**如果将来真的需要"某些阈值快、某些慢"**，形状应该是命名式、且挂在**绑定**上，
而不是"定时版函数"：

```wfl
let th = external("wf_rule_threshold", key) refresh 3s
```

即"这个绑定每 3s 刷一次"。属于 P3，等真有这个需求再做。

#### G. 阈值位置内联 `external()`

`on event { s.v | avg >= to_int(external(...)); }` 这种写法不接受。理由见 §3.1
（声明点唯一 / 诊断可执行 / 语法面不增加 / 消掉"被当成采样值"的隐患），这里只做索引：

- 唯一放行的是**规则级 `let` 绑定**，阈值位置只接受字面量或对 `let` 名的引用；
- 内联写法必须在 checker 阶段报 §3.4 的第 2 类错误，而不是拖到运行期退化成"恒不触发"。
  这一点是必须报错的实质原因：`check_threshold` 折叠失败后走值比较路径，数值度量比不出结果，
  分支会静默不触发。

---

## 4. 执行模型

### 4.1 类型

```rust
// wf-cep：阈值从「表达式」变成「常量 | 槽位」
pub enum Threshold {
    Const(f64),
    Slot(Arc<AtomicU64>),      // f64 的 bits；读侧 relaxed load
}
```

```rust
// wf-runtime：进程级一个注册表
struct ThresholdRegistry {
    subs: Vec<ThresholdSub>,
}
struct ThresholdSub {
    key: ExternalKey,                   // (service, args) 归一化后的键
    slot: Arc<AtomicU64>,
}
```

### 4.2 为什么现在不用双缓冲（以及将来怎么无痛换）

"双缓冲 / RCU / seqlock"都是成熟做法，但要分**粒度**看它换来什么：

| 粒度 | 双缓冲解决什么 | 本方案 |
|---|---|---|
| 单个阈值（f64） | 撕裂 | **用不上**：`AtomicU64` 存 f64 bits，单次 load 必然完整 |
| 一组阈值（warning / critical / recover） | 读到"新 warning + 旧 critical"的混合态 | 真实存在，但故障面小（下一次刷新即自洽） |
| 整张阈值表热重载 | 配置半新半旧 | wp-knowledge 的 `generation` 已在做 |

所以 v1 **保持逐槽 `AtomicU64`**，不引入 `ArcSwap`。若将来需要"整组原子切换"
（三档必须同版本、或整表热重载），升级形状是 **generation + seqlock**，不是 RCU 指针：

```text
写侧：准备全部新值 → 写完 → generation.fetch_add(1, Release)
读侧：g0 = load(Acquire) → 读槽 → g1 = load(Acquire)；g0 != g1 则重读
```

读侧 1–2ns、零引用计数、不引入新依赖，`ThresholdSub` 只需多一个组 id。
三者的读侧成本对比：

| 做法 | 读侧每事件 | 一致性 |
|---|---|---|
| 逐槽 `AtomicU64`（v1） | ~1ns | 单值原子 |
| `ArcSwap<ThresholdTable>` | ~10–20ns（Arc 计数争用） | 整表 |
| generation + seqlock | ~1–2ns | 整表 |

### 4.3 数据流

```text
编译期    checker 分类：可折叠 → Const；external-pure → Slot
          compiler 把 ExternalKey 记进 plan
bootstrap 汇总所有 plan 的 Slot，按 key 去重 → 注册表
          同步做一次「首刷」（失败 = 启动失败）
运行期    后台任务（spawn_blocking 循环）每 refresh 调一次 external
          → fan-out 写所有共享该 key 的 slot（relaxed store）
判定侧    check_threshold 读 1 次 relaxed load
```

**去重**：9 条规则引用同一个 key 只调一次外部，写 9 个 slot。
**线程模型**：`ExternalRuntime::call` 是同步且可能阻塞的，刷新必须跑在
`spawn_blocking`（或独立 std 线程），绝不能挂在 rule task 上。

### 4.4 模式差异（关键取舍）

| 模式 | 启动首刷 | 定时刷新 | 理由 |
|---|---|---|---|
| `daemon` | ✅ | ✅ | 生产需要"改阈值 N 秒生效" |
| `batch` / `replay` | ✅ | ❌ | 回放秒级跑完，定时器几乎不触发，反而让结果依赖运行速度；关掉后整次运行用同一组值，**天然可复现** |

这条顺带把"重放对拍"降级成可选增强：batch/replay 默认就是固定值；
需要指定特定值时用 `--threshold-snapshot` 覆盖首刷（既是录制也是回放输入）。

---

## 5. 语义

| 项 | 决定 | 说明 |
|---|---|---|
| 采样时机 | 定时器（`thresholds_refresh`，默认 `5s`） | 单写者，读侧无锁 |
| 新鲜度上界 | `max(thresholds_refresh, [fun.*].ttl_ms)` | TTL 在 `wp-knowledge` 的 runtime 层，刷新早了也是拿缓存值。建议 `refresh ≤ ttl_ms` |
| 启动首刷 | 同步执行；失败 → **启动失败** | 与 sink filter 加载、`wf_meta_disable` 校验同一套 fail-fast 纪律 |
| 后续刷新失败 | **保留上次值** + 指标 + 限频 warn | fail-close：宁可少报，别错报（对齐 B10） |
| 阈值中途变化 | **不回溯**；新值在下一个窗口收口生效 | 阈值升到当前值之上 → 触发不再成立 → 走正常 `resolve` 判定（期望行为，但必须写进文档，否则运营会以为"改阈值把告警改没了"） |
| 从未成功取到值 | 启动失败 | 不允许"空阈值"运行 |
| 可解释性 | firing / resolved 记录可选带 `__wfu_threshold`（受 `wf_meta_disable` 控制） | 否则事后无法复盘"当时用的是哪个阈值" |

### 5.1 刷新间隔怎么定（`ttl` 会被叠加进来）

最坏新鲜度不是 `refresh`，而是：

```text
最坏新鲜度 ≈ ttl + refresh
```

因为 TTL 在 `wp-knowledge` 的 runtime 层：tick 恰好落在 TTL 到期前一点时，拿到的还是
旧缓存值，得等下一轮。两种用法：

| 目标 | 配置 | 最坏新鲜度 |
|---|---|---|
| 只靠定时器（推荐） | `[fun.X] cache = false`（见下） | ~`refresh` |
| 保留缓存做削峰 | `[fun.X] ttl_ms = refresh` | ~2×`refresh` |
| 不配 / 配 0 | — | **∞（永不过期）** |

**必须避开的坑**：`FunSpec.ttl_ms` 是 `Option<u64>`（`wp-knowledge/src/loader.rs:66`），
`None` 时走 `redis_cache_put(..)` 把 ttl 记成 **0**，而 `fetch_redis_cache` 的判定是
`if entry.ttl_ms > 0 && elapsed > ttl` —— 即 **ttl 0 = 永不过期**（只有 LRU 容量淘汰才丢）。

后果：不配 `ttl_ms` 时，定时器每 tick 读到的是同一个冻结值，表现是
"刷新任务在跑、阈值永远不动"，比按需求值更难排查。**配 `cache = false` 最省事**：
该 fun 的唯一调用方就是刷新任务，缓存没有意义；而且生效上界收敛为 `refresh` 本身。

默认取 `refresh = 5s`。

**成本模型**（每 tick）：

```text
tick 成本 = 唯一 key 数 × 一次 external 调用
```

TTL 命中时是本地查找（几乎为 0），未命中才走后端一次。9 条规则 × 2 个阈值 = 最多 18 个
唯一 key；`refresh = 5s` 下最多 3.6 次/s，且只有 TTL 到期那一次是真实查询。

**保护措施**（必须，因为 `ExternalRuntime::call` 同步且可能阻塞）：

1. 刷新跑在 `spawn_blocking`，**不占 tokio worker**；
2. 每次 tick 有**总预算**（默认 `min(refresh/2, 1s)`），超预算就跳过剩余 key、下一轮
   继续，并打 `threshold_refresh_skipped` 指标；
3. tick 加 **±10% 抖动**，避开所有阈值同相位刷；
4. 单 key 连续失败**退避**（1× → 2× → 4×，上限 1min），恢复时打一条 INFO。

---

## 6. 配置与 CLI

```toml
# wfusion.toml
[runtime]
# 运行期阈值刷新间隔；daemon 生效，batch/replay 不启动定时器
thresholds_refresh = "5s"
```

```toml
# knowdb.toml —— 阈值服务的 fun 定义
[fun.wf_rule_threshold]
# 见 §5.1：该 fun 的唯一调用方是刷新任务，缓存无意义；
# 不配或配 0 等于永不过期，会让“刷新在跑、阈值不动”
cache = false
```

```bash
# 用固定值回放（录制 / 回放同一份快照）
wfusion batch --config ... --threshold-snapshot run.thresholds.json
```

```json
// run.thresholds.json（示意）
{ "wf_rule_threshold|host_disk_busy:WARNING": 82.0 }
```

`--threshold-snapshot` 存在时：跳过定时器，用文件里的值；文件缺某个 key → 启动失败
（不做静默回退，否则对拍会"看起来通过"）。

---

## 7. 诊断

**`wfl explain`**：阈值位置不能显示折叠值，要显示来源：

```text
on event:
  s.busy_percent | avg >= th
    th = runtime(external("wf_rule_threshold", "host_disk_busy:WARNING")) @5s
resolve: after 10m (event) emit once
  s.busy_percent | avg < lo
    lo = runtime(external("wf_rule_threshold", "host_disk_busy:WARNING:recover")) @5s
```

**指标**：

| 指标 | 说明 |
|---|---|
| `threshold_refresh_total{rule,result}` | `result = ok / err` |
| `threshold_refresh_latency_seconds` | 单次刷新耗时（外部后端抖动） |
| `threshold_value{rule,param}`（gauge，可选） | 当前生效值，便于和页面比对 |

**日志**：值变化时打一条 `INFO`（`old → new`），限频。

---

## 8. 兼容性与版本

- **不改变**任何现有合法语法：今天合法的规则不变；今天报错的
  `let th = to_int(external(...))` 变为可用（**基准上放宽**）；阈值位置内联 `external()`
  继续报错，只换文案（§3.4 第 2 类）。无迁移成本；
- 计划结构**不变**：`AggPlan.threshold` 仍是 `Expr`，动态阈值在编译期内联成
  自包含表达式（`to_int(external(...))`），因此不需要改 `wf-lang` 的 plan 类型 /
  jumo 模型（也避免了 100+ 处 `AggPlan` 字面量构造的机械改动）；槽位在 `wf-cep`
  的 `BranchState` 上解析（`#[jumo(skip)]`），不在计划里；
- 版本：`wp-reactor` **minor（2.16.0）**；`warp-fusion` 出 alpha 同步。
  `wp-motor` 不涉及。

---

## 9. 明确不做

| 项 | 理由 |
|---|---|
| `score` / `entity` / `yield` / `where` 里的 `external()` 也改成定时采样 | 那些是"每次输出求值一次"，量级小；改成定时会把输出变成"最多 N 秒前的值"，回归面大。真要统一是"external 值缓存层"这个独立话题 |
| 阈值里放字段 / 聚合 | 阈值不能依赖被判定的事件本身，否则判定不再可解释 |
| 每阈值单独的刷新间隔 | v1 用全局定时器（诉求就是“一个 timer 刷所有”）。`external_timed(3, ...)` 这种“定时版函数”见 §3.6；真要 per-key 控制时用 `refresh` 修饰符（P3） |
| 运行期 `severity` 阈值 | 同 §3.5 候选 C 的升级路径，等有需求再评估 |

---

## 10. 测试计划

**wf-lang（checker / compiler）**

- `external()` 直接写在 `on event` / `resolve` / `and close` 阈值 → **编译报错**，文案匹配 §3.4 第 2 类
  （三个位置都要覆盖：它们共用 `check_pipe_chain`，漏测会漏掉 `resolve`）；
- `let th = to_int(external(...))` → 编译通过，阈值引用解析到同一 Slot（同一 key 去重）；
- 非 external-pure：字段引用 / `avg()` / `now_hour()` → 仍报错，且文案匹配 §3.4；
- 字面量 / 字面量算术 → 仍折叠成 `Const`（回归：不能因为放宽而把常量也变成 Slot）；
- `wfl explain` 渲染 `runtime(external(...))`。

**wf-cep**

- Slot 读写：写入新值后 `check_threshold` 立即按新值判定；
- 未注入（`Const` 路径）行为与今天逐字节一致；
- `resolve` 走同一枚举，事件时钟与 `wall` 时钟都覆盖。

**wf-runtime**

- 注册表：同 key 多 slot 只调一次外部；
- **判定侧零外部调用**：注入 mock handler 计数，跑 N 个事件后调用次数恒为 1（bootstrap 那次）；
  这是 P0 的硬指标，可直接作为一个回归测例；
- 启动首刷失败 → 启动失败；
- 后续刷新失败 → 保持旧值 + `err` 指标；
- `daemon` 起定时器、`batch`/`replay` 不起（断言调用次数）；
- `--threshold-snapshot` 缺失 key → 启动失败；
- `[fun.X]` 未配 `ttl_ms` + 刷两次 → 值不变（锁定 §5.1 的坑，测例即反向文档）。

**端到端**

- daemon + TCP source：改外部值 → N 秒内 firing 行为改变（对齐 `wall_clock` 用例形态）；
- batch 回放：整次运行用同一组值，两次运行逐字节一致（可复现性回归）。

---

## 11. 未决（需产品/使用方确认）

1. **新鲜度**：`refresh = 5s` + `ttl_ms = 5s` 是否满足"页面改完能看到效果"？若要更快，
   需要把 `ttl_ms` 一起调小，并接受更多后端调用。
2. **改阈值即自动恢复**：阈值调高到当前值之上时，正在告的警会在下一个窗口收口时
   `resolved`。这对运维是不是预期行为？（我们的建议：是，且写入文档）
3. **fail-close**：外部服务不可用时保持旧阈值（继续按旧值告警）。是否接受？
4. **`__wfu_threshold`**：是否默认输出（会改变已有 sink 的 schema），还是默认关闭、
   由 `wf_meta_disable` 反向控制？

---

## 12. 分阶段实施

| 阶段 | 内容 | 完成判据 |
|---|---|---|
| **P0（可求值）** | checker 分类（`let` + external-pure）+ `Threshold::{Const, Slot}` + compiler 产出 Slot/Key + bootstrap 首刷 + `--threshold-snapshot` + `wfl explain` | 规则能编译能跑；阈值来自外部；**判定侧零外部调用**；改值需重启 |
| **P1（5s 生效）** | 后台刷新任务（`spawn_blocking` + 预算 + 退避 + jitter）+ `thresholds_refresh` | 改外部值 → `refresh` 内行为变化 |
| **P2（可观测）** | `__wfu_threshold`、`threshold_{refresh_total,age_seconds,value}`、限频日志 | 能复盘"当时用的是哪个值" |
| P3（可选，按需求） | 整表 generation 快照（§4.2）；按绑定覆盖刷新间隔（`refresh 3s`，§3.6）；`params { }` 块 | — |

**为什么要这样切**：P0 与 P1 共享同一个 `Threshold::Slot` 底座，差别只在"谁写这个槽位"。
若 P0 写成"每次判定时现取"，P1 落地时判定侧要整体重写一次（且中间态必须承担 §2.1 的热路径开销）。
所以 P0 就必须是槽位。

P0 单独可交付，但**不是终态**（此时改阈值要重启）；需求方要"页面改完即生效"则 P0+P1 必同时上。
P2 不解决功能，但没有它就无法发现"刷新在跑、值被冻住"这类事故（§5.1）。

估时：P0 约 0.5–1 天，P1 约 0.5 天，P2 约 0.5 天。

---

## 13. P0 实现状态（2026-12-10）

已落地（`wp-reactor`）：

| 层 | 文件 | 内容 |
|---|---|---|
| 语言 | `wf-lang/src/const_fold.rs` | `is_external_pure` / `is_dynamic_threshold` / `contains_external_call` / `collect_external_calls` / `eval_external_pure` / `threshold_slot_key` |
| 语言 | `wf-lang/src/ast/expr.rs` | `ConstLetMode::Threshold` + `inline_threshold_lets`（常量折叠 **或** external-pure 展开，带环检测与链长上限） |
| 检查 | `wf-lang/src/checker/types/pipe.rs` | `threshold_violation(raw, inlined)`：内联 `external()` 报 §3.4 第 2 类；常量/动态均放行 |
| 检查 | `wf-lang/src/checker/rules/resolve.rs` | `hysteresis` 阈值判据改为“可缩放”：常量或 external-pure 均可（先内联 `let` 再判） |
| 编译 | `wf-lang/src/compiler/match_build.rs` | 用同一内联入口，保证计划自包含 |
| 诊断 | `wf-lang/src/explain/sections.rs` | 动态阈值渲染为 `runtime(...) @thresholds_refresh` |
| 判定 | `wf-cep/src/thresholds.rs` | 进程级槽位表（按表达式文本去重）+ `register` / `lookup` / `store` / `load` |
| 判定 | `wf-cep/src/cep/state.rs` | `BranchState.threshold_slot: Option<Arc<AtomicU64>>`（`#[jumo(skip)]`），实例创建时解析一次 |
| 判定 | `wf-cep/src/cep/step.rs` | `check_threshold` 读槽位（1 次 relaxed load），未装配时沿用“恒不满足” |
| 装配 | `wf-runtime/src/thresholds.rs` | `collect_dynamic_thresholds` + `install_from_plans`（首刷 / 快照，失败即启动失败） |
| 装配 | `wf-runtime/src/lifecycle/bootstrap.rs` | bootstrap 调用 `install_from_plans` |
| 配置 | `wf-config` / `wfusion` | `[runtime] thresholds_snapshot` + CLI `--threshold-snapshot` |

**验证**（`cargo test --all` 全绿，另加）：

- `wf-cep/tests/dynamic_threshold_no_external_calls.rs` —— P0 硬指标：跑 1000 个事件，
  `external()` 调用次数恒为 **0**（含未登记与已登记两种形态）；
- `wf-lang` 检查器 11 例（let 绑定 / let 链 / 内联 `external()` 报错 / resolve 位同理 /
  非 external-pure 仍拒 / 裸 `external()` 放行 / `hysteresis` 接受动态阈值 /
  `hysteresis` 接受 `let` 常量 / `hysteresis` 接受可折叠算术 / 字段引用仍拒 / 显式块通过）；
- `wf-lang` 编译器 4 例（内联形状、常量仍折叠、resolve 步内联、explain 渲染）；
- `wf-lang` `const_fold` 7 例（形态白名单、退化常量不算动态、求值语义、字符串标量、收集）；
- `wf-cep` 8 例（槽位生效、改值生效、未登记恒不触发、常量不碰槽位、bit 精确、
  句柄共享、min/max 路径、hand-built plan 也可登记）；
- `wf-runtime` 13 例（收集、快照装配、缺 key 启动失败、无动态阈值不读盘、
  `hysteresis` 动态阈值注册两个槽位（触发线 10.0 / 恢复线 9.0）、
  **reload 只补缺失**、**reload 失败只报告不阻断**、快照按 external 调用去重等）。

**已知坑（review 发现，已修）**：`resolve` 步骤**复用事件步的累加器**（不另建，换
per-event 零成本），所以它的 `BranchState.threshold_slot` 其实是**触发线**的槽位。
恢复线必须按自己的阈值表达式另查一个槽位（`check_threshold_with_slot`），否则
`avg <= lo` 会拿触发线的值去比 —— 表现为“迟滞失效/提前恢复”。同一改动也覆盖了
`resolve ... wall` 的扫描路径。

代价：每次收口每个分支一次槽位查表（含 `format!`），但收口是冷路径（每实例每窗口
一次，1 万实例 × 2 分支 ≈ 4ms/窗口）；P1 若需要可以按实例缓存。

**P0 的明确边界**：

1. 阈值只在启动时取一次 —— 改值需重启（`[runtime] thresholds_refresh` 目前只打 warn）；
2. 快照以 `service|args` 为键，存的是 **external 的原始值**（算术仍在表达式里求值）；
3. `min`/`max` 遇到非数值字段时退回值比较（与常量路径一致）；
4. `to_int` 沿用运行期语义：只接受整值，不静默截断 `8.5`（取到 `8.5` = 启动失败）。

**两条装配路径的差异（review 后补充）**：

| 场景 | 函数 | 失败语义 |
|---|---|---|
| bootstrap | `install_from_plans` | **启动失败**（不允许空阈值运行） |
| hot reload | `install_missing_from_plans` | **只补未登记的 key**；取不到只记 warn，不阻断配置下发 |

reload 不复用严格版是有意的：改 sink / 改日志这类 reload 不该被 Redis 抖动拦住；
代价是新规则取不到阈值时本进程内不触发——所以失败原因会打成 warn（B10）。
