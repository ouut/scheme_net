# scheme_net API Reference

`scheme_net` 提供内置 Steel Scheme 模块 `"net"` 及配套 `scheme/prelude.scm`，支持独立无头运行与嵌入 [`scheme_3d`](https://github.com/ouut/scheme_3d)。

---

## 1. 连接生命周期与轮询

所有连接由宿主 [`NetContext`](../src/context.rs) 按命名槽位（`slot`，可传字符串或符号）托管：
- **幂等复用**：同名槽位且目标地址/配置一致时直接复用，支持 `scheme_3d` 双缓冲热重载不断线、不报 UDP 端口占用。
- **返回值**：`net-server-start!` 与 `net-client-connect!` 返回槽位名称字符串，既可直接按名调用，也可存成变量当句柄传参。

| 函数 | 参数 | 返回值 | 说明 |
| :--- | :--- | :--- | :--- |
| `net-server-start!` | `(slot bind-addr max-clients)` | `string` (slot) | 启动 UDP 权威服务器（`bind-addr` 支持 `"127.0.0.1:0"` 随机端口） |
| `net-client-connect!` | `(slot server-addr client-id)` | `string` (slot) | 连接服务器，`client-id` 为非负整数 |
| `net-poll!` | `(slot dt)` | `void` | 驱动单个槽位收发包、心跳、状态同步刷新（`dt` 单位秒） |
| `net-poll-all!` | `(dt)` | `void` | 驱动当前 `NetContext` 下所有槽位 |
| `net-local-addr` | `(slot)` | `string` | 服务端返回实际绑定地址（如 `"127.0.0.1:54321"`）；客户端返回目标地址 |
| `net-connected?` | `(slot)` | `bool` | 客户端是否已连接（服务端始终返回 `#t`） |
| `net-has-slot?` | `(slot)` | `bool` | 槽位是否存在 |
| `net-clients` | `(slot)` | `(list int ...)` | 服务端当前已连接的客户端 ID 列表 |
| `net-disconnect!` | `(slot client-id)` | `void` | 服务端主动断开指定客户端 |
| `net-stats` | `(slot)` | `hash` | 返回统计信息：`is-server`、`connected`、`client-count`、`rtt-ms`、`packet-loss`、`bytes-sent-per-sec`、`bytes-received-per-sec` |
| `net-close!` | `(slot)` | `bool` | 优雅断开并移除槽位 |
| `net-close-all!` | `()` | `void` | 优雅断开并清空所有槽位 |

---

## 2. 连接事件与三通道 Topic 消息

用户消息支持 3 种传输通道（`channel` 可传符号或字符串）：
- `'reliable`（`ReliableOrdered`）：有序可靠，适合聊天、指令、道具、结算。
- `'reliable-unordered`（`ReliableUnordered`）：无序可靠，适合独立事件通知。
- `'unreliable`（`Unreliable`）：不可靠低延迟，适合高频输入、位置、朝向快照。

`payload` 支持任意嵌套的 Scheme 值：`#f`/`#t`、整数、浮点、字符串、符号、`ByteVector`、`List`、`Vector`、`HashMap`。

| 函数 | 参数 | 返回值 | 说明 |
| :--- | :--- | :--- | :--- |
| `net-events` | `(slot)` | `(list event ...)` | 取出并清空本帧连接事件：`'(connected client-id)` 或 `'(disconnected client-id reason)` |
| `net-recv` | `(slot)` | `(list msg ...)` | 取出并清空本帧收到的用户消息：`'(sender-id channel topic payload)`（客户端上 `sender-id` 为 `0`） |
| `net-send!` | `(slot client-id channel topic payload)` | `void` | 服务端向指定客户端发送消息 |
| `net-broadcast!` | `(slot channel topic payload)` | `void` | 服务端向所有已连接客户端广播消息 |
| `net-broadcast-except!` | `(slot except-client-id channel topic payload)` | `void` | 服务端向除指定客户端外的所有客户端广播 |
| `net-client-send!` | `(slot channel topic payload)` | `void` | 客户端向服务端发送消息 |

### Prelude 辅助访问器
- `(net-event-kind ev)` / `(net-event-client-id ev)` / `(net-event-reason ev)`
- `(net-msg-sender msg)` / `(net-msg-channel msg)` / `(net-msg-topic msg)` / `(net-msg-payload msg)`

---

## 3. 实体属性表自动同步（Server-Authoritative Replication）

内置服务端权威实体属性表，使用独立内部通道（不污染 `net-recv`）：
- **脏标记追踪**：仅当属性值真正变化时才标脏并在下一次 `net-poll!` 时增量广播。
- **新人全量快照**：新客户端连入时，服务端自动在可靠通道下发完整当前实体快照。
- **可靠/不可靠分流**：关键状态用 `net-entity-set!`（可靠增量），高频位置/旋转用 `net-entity-set-fast!`（不可靠增量）。

| 函数 | 参数 | 返回值 | 说明 |
| :--- | :--- | :--- | :--- |
| `net-entity-set!` | `(srv eid key val)` | `void` | 服务端设置实体属性（可靠增量同步） |
| `net-entity-set-fast!` | `(srv eid key val)` | `void` | 服务端设置实体属性（不可靠高频增量同步） |
| `net-entity-remove-attr!` | `(srv eid key)` | `bool` | 服务端删除单个属性并可靠同步 |
| `net-entity-remove!` | `(srv eid)` | `bool` | 服务端删除整个实体并广播销毁 |
| `net-entity-get` | `(slot eid key)` | `any \| #f` | 读取实体属性（不存在返回 `#f`） |
| `net-entity-get-or` | `(slot eid key default)` | `any` | Prelude 辅助：不存在时返回 `default` |
| `net-entity-has?` | `(slot eid)` | `bool` | 判断实体是否存在 |
| `net-entities` | `(slot)` | `(list string ...)` | 返回所有实体 ID 列表 |
| `net-entity-attrs` | `(slot eid)` | `hash \| #f` | 返回该实体全部属性的 `HashMap` |
| `net-sync-events` | `(cli)` | `(list ev ...)` | 客户端取出本帧同步事件：`'(snapshot)`、`'(spawned eid)`、`'(updated eid key)`、`'(attr-removed eid key)`、`'(removed eid)` |

### Prelude 同步事件访问器
- `(net-sync-event-kind ev)` / `(net-sync-event-entity ev)` / `(net-sync-event-key ev)`

---

## 4. 紧凑数学类型与自定义类型 Hook（与 `scheme_3d` 互通）

底层线协议内置 4 种紧凑 `f32` 数学 Tag（比普通 `f64` 列表/向量节省一半以上带宽）：
- `NetValue::Vec2([f32; 2])`（8 bytes）
- `NetValue::Vec3([f32; 3])`（12 bytes）
- `NetValue::Color([f32; 4])`（16 bytes）
- `NetValue::Rect([f32; 4])`（16 bytes）

| 函数 | 参数 | 说明 |
| :--- | :--- | :--- |
| `net-vec2` | `(x y)` | 构造紧凑 `Vec2`（若宿主注册了 `CustomValueCodec` 则返回宿主原生类型如 `MqVec2`） |
| `net-vec3` | `(x y z)` | 构造紧凑 `Vec3`（同上） |
| `net-color` | `(r g b a)` | 构造紧凑 `Color`（同上） |
| `net-rect` | `(x y w h)` | 构造紧凑 `Rect`（同上） |
| `net-unpack` | `(val)` | 将 `Vec2`/`Vec3`/`Color`/`Rect`（`NetPacked` 或宿主自定义类型）解包为标准 Scheme 向量 `#(x y ...)` |
| `net-packed-kind` | `(val)` | 返回 `'vec2` / `'vec3` / `'color` / `'rect` / `#f` |
| `net-vec2-x/y`、`net-vec3-x/y/z`、`net-color-r/g/b/a`、`net-rect-x/y/w/h` | `(val)` | 直接读取对应 `f32` 分量（无头端与图形端通用） |

- **图形客户端**（如 `scheme_3d` / `scheme_engine`）：通过 `NetContext::with_custom_codec(...)` 注册 `CustomValueCodec`，可直接发送与接收原生 `MqVec2`/`MqVec3`/`MqColor`/`MqRect`。
- **纯无头服务端**（不注册 hook）：收到上述 4 种 Tag 时保持为 `NetPacked`（支持 `equal?` 比较），**直接透传给 `net-entity-set-fast!` / `net-broadcast!` 时 100% 保留原始紧凑 Tag** 不会退化成普通向量；需要读取分量运算时使用 `net-vec3-x/y/z` 或 `net-unpack`。

---

## 5. 多文件模块、热重载持久化与命令行参数

- **子模块导入**：任意 `.scm` 子文件中写入：
  ```scheme
  (require-builtin net)
  (require "scheme-net/prelude")
  ```
- **独立无头服务端跨热重载状态表**（仅在独立 `scheme_net` CLI 模式下注册，不与 `scheme_3d` 的 `PersistStore` 冲突）：
  - `(state-get key default)` / `(state-try-get key)` / `(state-set! key val)` / `(state-has? key)` / `(state-remove! key)` / `(state-clear!)`
- **生命周期回调**：`(init)`、`(on-reload)`（热重载时替代 `init` 调用）、`(update dt)`（返回 `#f` 或 `'stop` 退出）、`(on-shutdown)`（Ctrl+C / SIGTERM 优雅退出前调用）。
- **工具**：`(net-sleep-ms ms)`。
- **独立无头运行器 CLI**：
  ```text
  Usage: scheme_net [OPTIONS] <SCRIPT>

  Arguments:
    <SCRIPT>  Path to a `.scm` script file or a directory containing `main.scm`

  Options:
        --tick-hz <TICK_HZ>      Fixed simulation tick rate in Hz when `(update dt)` is defined [default: 60]
        --max-ticks <MAX_TICKS>  Optional maximum number of ticks before exiting (0 = unlimited) [default: 0]
        --watch                  Watch `.scm` files in the script directory and hot-reload without dropping connections
        --real-dt                Pass actual elapsed frame delta time to `(update dt)` instead of fixed `1 / tick_hz`
    -h, --help                   Print help
  ```
