# scheme_net

基于 [Renet](https://github.com/lucaspoffo/renet)（UDP + `renet_netcode`）的 **Steel Scheme** 网络通信与状态同步库。

设计目标：
- **完全独立**：零图形/渲染依赖，可作为 Rust 库嵌入任意 Steel Scheme 宿主，也可作为独立 **Headless Scheme 权威服务器**直接运行。
- **无缝配合 [`ouut/scheme_3d`](https://github.com/ouut/scheme_3d)**：对齐 `steel-core = "0.8.3"`、`BuiltInModule` 与 `PRELUDE_SCM` 风格；连接由宿主 `NetContext` 按命名槽位托管，支持 `scheme_3d` 双缓冲热重载不断线、不报 UDP 端口占用。
- **开箱即用的游戏同步能力**：
  - 3 条用户消息通道：`'reliable`（有序可靠）、`'reliable-unordered`（无序可靠）、`'unreliable`（不可靠低延迟），采用 Topic + `SteelVal` 紧凑二进制编解码；
  - 内置**服务端权威实体属性表自动同步**：脏字段增量广播（支持可靠/不可靠分流）+ 新玩家连入自动下发全量快照 + 客户端镜像查询与同步事件；
  - `wasm32` 目标编译安全（UDP 传输按 `#[cfg(not(target_arch = "wasm32"))]` 隔离，不阻塞 `scheme_3d` 的 Web 构建）。

---

## 快速开始（无图形一键测试）

### 1. 运行全套自动化测试（Rust + Scheme 端到端）
```bash
cargo test
```

### 2. 运行单进程无图形回环示例
```bash
cargo run -- examples/loopback_demo
```

### 3. 双进程联机示例（独立无头服务端 + 无头客户端）
```bash
# 终端 1：启动 30Hz 无头权威服务端
cargo run -- examples/headless_server --tick-hz 30

# 终端 2：启动无头客户端（运行 90 tick 后自动退出）
cargo run -- examples/headless_client --tick-hz 30 --max-ticks 90
```

---

## 集成到 `scheme_3d`

在 `scheme_3d`（或自定义宿主）的 `Cargo.toml` 中引入 `scheme_net`（关闭默认 `cli` feature，不引入 `clap`）：

```toml
[dependencies]
scheme_net = { path = "../scheme_net", default-features = false }
```

在宿主初始化时持有 `NetContext`（与 `PersistStore` 同生命周期），并在构建 Steel `Engine` 时注册：

```rust
let net_ctx = scheme_net::NetContext::new();
// 每次创建/热重载 Steel Engine 时：
scheme_net::register_into_engine(&mut engine, &net_ctx)?;
```

或者单独注册模块与 prelude：
```rust
engine.register_module(scheme_net::build_net_module(&net_ctx));
engine.compile_and_run_raw_program(scheme_net::NET_PRELUDE_SCM)?;
```

---

## Scheme API 速查

### 连接生命周期与轮询（命名槽位，热重载幂等复用）
- `(net-server-start! slot bind-addr max-clients)` → 返回 `slot`
- `(net-client-connect! slot server-addr client-id)` → 返回 `slot`
- `(net-poll! slot dt)` / `(net-poll-all! dt)`
- `(net-local-addr slot)` / `(net-connected? slot)` / `(net-has-slot? slot)`
- `(net-clients slot)` / `(net-disconnect! slot client-id)`
- `(net-stats slot)` → `HashMap`（`is-server`、`connected`、`client-count`、`rtt-ms`、`packet-loss` 等）
- `(net-close! slot)` / `(net-close-all!)`

### 事件与三通道 Topic 消息
- `(net-events slot)` → `'((connected client-id) (disconnected client-id reason) ...)`
- `(net-recv slot)` → `'((sender-id channel topic payload) ...)`
- 服务端发送：
  - `(net-send! slot client-id channel topic payload)`
  - `(net-broadcast! slot channel topic payload)`
  - `(net-broadcast-except! slot except-client-id channel topic payload)`
- 客户端发送：
  - `(net-client-send! slot channel topic payload)`
- `channel` 可选：`'reliable` | `'reliable-unordered` | `'unreliable`

### 实体属性表自动同步（脏标记 + 新人全量快照）
- 服务端写入（自动追踪变更，未变化不发包）：
  - `(net-entity-set! srv eid key val)` — 可靠增量同步
  - `(net-entity-set-fast! srv eid key val)` — 不可靠高频增量同步（适合位置/旋转）
  - `(net-entity-remove-attr! srv eid key)`
  - `(net-entity-remove! srv eid)`
- 服务端/客户端读取：
  - `(net-entity-get slot eid key)` / `(net-entity-get-or slot eid key default)`
  - `(net-entity-has? slot eid)` / `(net-entities slot)` / `(net-entity-attrs slot eid)`
  - `(net-sync-events cli)` → `'((snapshot) (spawned eid) (updated eid key) (attr-removed eid key) (removed eid) ...)`
