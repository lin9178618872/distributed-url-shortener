# Distributed URL Shortener

一个面向系统设计面试的高并发短链服务参考实现。它不是把 URL 写进一个字典，而是把短链读路径、写路径和分析路径拆开，覆盖 Redis、Bloom Filter、Kafka、ClickHouse、限流、缓存、分片、Docker 和 Kubernetes。

## 快速运行

需要 Python 3.12+。

```bash
cd outputs/distributed-url-shortener
python -m venv .venv
# Windows PowerShell
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
uvicorn app.main:app --reload
# 或者：
python -m app
```

默认使用本地 SQLite 分片、进程内缓存、Bloom Filter、事件队列和分析聚合，因此不启动任何中间件也能运行：

```bash
curl -X POST http://localhost:8000/api/v1/urls \
  -H "Content-Type: application/json" \
  -d '{"url":"https://www.example.com/engineering","metadata":{"owner":"demo"}}'

curl -i http://localhost:8000/<short_code>
curl http://localhost:8000/api/v1/urls/<short_code>/analytics
```

Windows PowerShell 中反引号是换行符；也可以把 JSON 保存成文件后使用 `--data-binary`。

运行测试：

```bash
pytest -q
```

创建一个短码后可以运行异步读路径压测：

```bash
python scripts/load_test.py --short-code <short_code> --requests 1000 --concurrency 100
```

## 启用完整基础设施

```bash
docker compose up --build
```

Compose 会启动 Redis、Kafka、ClickHouse 和 API。配置地址参见 `.env.example`。外部服务短暂不可用时，API 会降级到内存缓存/队列，主存储仍可写入；生产环境应使用 Kafka 重放保证分析事件最终送达。

Kubernetes 示例：

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/
```

清单中的 Kafka、Redis、ClickHouse 是单副本演示配置，生产环境应替换为托管服务或多副本 Operator，并为 URL 分片使用持久化卷。

## 架构

```mermaid
flowchart LR
    C[Client] --> G[FastAPI API]
    G --> R{Bloom Filter}
    R -->|possible| L[Redis Cache]
    L -->|miss| S[Shard Router]
    S --> D1[(SQLite/MySQL Shard 0..N)]
    G --> T[Redis Lua Rate Limiter]
    G --> E[Click Event]
    E --> K[Kafka Topic url-clicks]
    K --> W[Analytics Consumer]
    W --> H[(ClickHouse)]
```

### 读路径

1. 通过 Redis Lua 固定窗口限流，按 `client_ip + path` 隔离桶。
2. Bloom Filter 快速拒绝不存在短码，减少随机扫描和数据库打穿。
3. LRU/Redis 两级缓存命中后直接 `307` 跳转；缓存未命中才根据 SHA-256 路由到一个分片。
4. 每次成功跳转把匿名化点击事件放入有界队列，并异步发送到 Kafka，分析不阻塞重定向。

### 写路径

随机短码使用 `secrets` 生成并在目标分片上用主键约束兜底；自定义别名冲突返回 `409`。写入成功后同时更新 Bloom Filter 和缓存。SQLite 只是可执行演示，接口边界可以直接换成 MySQL/PostgreSQL 分片。

### 一致性、CAP 与故障策略

- URL 元数据是强一致写入：主键约束保证别名不重复，创建成功后才返回短码。
- Redis 是可失效的加速层，缓存 miss 会回源；Bloom Filter 只允许 false positive，不会因为误判漏掉真实记录。
- 点击数是事件最终一致：API 优先保证跳转可用，Kafka/ClickHouse 延迟或不可用不会阻塞用户；消费者可以按 `event_id` 做幂等去重。
- 多副本部署时 URL 分片是持久化事实来源，Redis/Kafka/ClickHouse 作为可扩展的派生系统。CAP 取舍是网络分区时优先保持短链读取可用，分析结果允许延迟。

## 面试可展开点

- **高并发**：异步 FastAPI、两级缓存、Bloom Filter、无共享进程状态的短链路、Redis 原子限流。
- **数据库设计**：短码是分片路由键；`urls` 表只放元数据，点击明细按时间和短码排序写入 ClickHouse。
- **消息队列**：Kafka 按短码作为 key 保持局部有序；消费者组可水平扩展，失败事件可重试/进入死信队列。
- **一致性**：创建是强一致，缓存和分析是最终一致；过期链接在读路径二次校验，避免缓存延长生命周期。
- **容量演进**：把 SQLite 适配器替换为 MySQL/PostgreSQL 分片，把单机 Kafka/ClickHouse 替换为集群，并通过一致性哈希降低扩容迁移量。

## 项目结构

```text
app/
  main.py          FastAPI 路由与生命周期
  service.py       短链业务编排
  storage.py       哈希分片 URL 存储
  cache.py         LRU + Redis 两级缓存
  bloom.py         Bloom Filter（Redis SETBIT 可选共享）
  rate_limiter.py  Redis Lua / 内存限流
  events.py        Kafka Producer 与本地分析 worker
  analytics.py     ClickHouse / 内存聚合
tests/             组件和 API 测试
scripts/load_test.py 异步并发读路径压测
docker-compose.yml Redis、Kafka、ClickHouse、API
k8s/               Kubernetes 演示清单
```

## 简历版本

同目录的 [`resume_bullets.md`](resume_bullets.md) 已按截图中的项目标题、技术栈、日期和三条 bullet 排版，可直接粘贴到英文简历中。
