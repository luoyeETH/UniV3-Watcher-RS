# UniV3-Watcher-RS

一个基于 Rust + Alloy 的高性能、轻量级链上事件索引器，专门用于实时追踪 BSC 网络上 Uniswap V3 Factory 的 `PoolCreated` 事件。

## 特性
- 毫秒级轮询/订阅捕获 `PoolCreated` 事件
- 断点续传：记录 last synced block，重启后自动恢复
- Failover：多 RPC 节点自动切换
- Reorg 处理：确认深度（默认 2）后再入库
- Prometheus 指标：/metrics 暴露索引进度与错误
- 易扩展：解析器与索引器分层，便于添加 Swap/Burn 等事件

## 目录结构
```
.
├── Cargo.toml
├── .env.example
├── migrations/
├── src/
│   ├── abi/
│   ├── config.rs
│   ├── db/
│   ├── indexer/
│   ├── metrics.rs
│   ├── models.rs
│   └── main.rs
```

## 快速开始

### 1. 环境准备
- Rust 1.75+（Edition 2021）
- BSC RPC 节点（HTTP 必须，WS 可选）

### 2. 配置
复制 `.env.example` 并按需填写：
```
cp .env.example .env
```

关键配置：
- `UNIV3__RPC_HTTP_ENDPOINTS`：必填，逗号分隔的 HTTP RPC 列表
- `UNIV3__RPC_WS_ENDPOINTS`：可选，WS 节点用于订阅
- `UNIV3__DATABASE_URL`：默认 sqlite，形如 `sqlite://univ3.db`
- `UNIV3__START_BLOCK`：可选，首次启动的起始块
- `UNIV3__CONFIRMATION_DEPTH`：确认深度，默认 2

### 3. 运行
```
cargo run
```

启动后会自动创建/迁移数据库，并开始索引。默认监听地址：
- Prometheus: `http://0.0.0.0:9090/metrics`

## 部署建议

### 生产环境建议
- 使用稳定的 RPC 提供商（多个节点提高稳定性）
- 设置合理的 `UNIV3__RATE_LIMIT_PER_SEC` 防止被限流
- 结合监控系统抓取 `/metrics`

### systemd 示例
将二进制放到 `/opt/univ3-watcher`，添加 `systemd` 服务：
```
[Unit]
Description=UniV3 Watcher
After=network.target

[Service]
Type=simple
WorkingDirectory=/opt/univ3-watcher
EnvironmentFile=/opt/univ3-watcher/.env
ExecStart=/opt/univ3-watcher/target/release/univ3-watcher-rs
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

## 数据库结构

Table: pools
- id INTEGER (PK)
- token0 VARCHAR(42)
- token1 VARCHAR(42)
- fee INTEGER
- tick_spacing INTEGER
- pool_address VARCHAR(42) UNIQUE
- block_number BIGINT
- tx_hash VARCHAR(66)
- created_at TIMESTAMP

Table: sync_state
- id INTEGER (固定为 1)
- last_synced_block BIGINT

## 扩展事件
在 `src/abi` 添加事件定义，`src/indexer/parser.rs` 实现解码逻辑，
并在 `src/indexer/mod.rs` 中接入新的处理流程即可。

## License
MIT
