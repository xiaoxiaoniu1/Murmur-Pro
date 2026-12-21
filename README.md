# PulseFeed

**基于 Go 的高并发社交信息流平台与只读 AI 创作系统**

PulseFeed 是一个围绕社交动态全生命周期构建的全栈后端与辅助创作系统，覆盖多实例会话鉴权与吊销、草稿乐观锁并发控制与幂等发布、推拉结合（Push/Pull）Redis 时间线缓存一致性、PostgreSQL 事务 Outbox + RabbitMQ 可靠事件投递、受限工具调用与来源引用核验的只读 AI Studio，以及基于 OpenTelemetry 的跨进程全链路追踪。

## 系统架构

![PulseFeed System Architecture](docs/images/pulsefeed-architecture.jpg)

## 核心工程特性

- **多实例会话鉴权与精细化限流（[`internal/users`](internal/users) · [`internal/ratelimit`](internal/ratelimit)）**
  - 密码采用带盐 `Argon2id` 哈希，服务端仅持久化会话令牌摘要，支持多端独立登录与跨 API 实例即时会话吊销（`POST /logout`）。
  - 基于 Redis 原子更新实现多实例共享令牌桶限流，并对 AI 生成接口按用户维度实施独立突发与速率配额保护。
- **草稿乐观并发控制与幂等发布事务（[`internal/drafts`](internal/drafts) · [`internal/posts`](internal/posts)）**
  - 读取路径通过 `GORM` 复用 `pgx` 主连接池完成结构化投影，写入路径通过 `pgx` 条件更新（`WHERE id = $1 AND user_id = $2 AND version = $3`）拦截多端并发编辑覆盖冲突（返回 `409 Conflict`）。
  - 确认发布通过 `SELECT ... FOR UPDATE` 锁定目标草稿，在同一 PostgreSQL 事务中原子写入正式动态、时间线分发任务与发布回执，保证客户端超时重试或高并发重复提交仅产生唯一动态记录（详见 [数据访问与双库执行计划对照](docs/v2.md)）。
- **推拉结合时间线与防旧回填缓存（[`internal/timeline`](internal/timeline) · [`cmd/worker`](cmd/worker)）**
  - 普通作者动态采用异步写扩散（Push 至活跃粉丝 Redis `ZSET`），高粉大账号动态在读时按需拉取归并（Pull），兼顾写入放大与读取延迟。
  - 集成版本失效、并发重建合并、TTL 随机抖动与数据库回源降级，通过任务领取代数与时间窗口防止慢 Worker 迟到回填已取关作者的过期数据（详见 [缓存一致性设计](docs/v3.md)）。
- **事务 Outbox + RabbitMQ 可靠通知投递（[`internal/outbox`](internal/outbox) · [`internal/notify`](internal/notify)）**
  - 点赞关系、计数增量与 `like_outbox` 事件同事务落库；独立中继进程基于 `FOR UPDATE SKIP LOCKED` 租约领取事件并等待 RabbitMQ `Publisher Confirm` 投递至持久化仲裁队列，异常消息自动转入死信队列（DLQ）。
  - 消费端基于事件 UUID 与唯一约束实现幂等去重落库，配合 SSE 实时流（`Last-Event-ID` 断线补读）实现至少一次投递下的精确单次通知展示（详见 [可靠消息与恢复机制](docs/v4.md)）。
- **零写权限的只读 AI 创作助手（[`internal/ideas`](internal/ideas)）**
  - 支持直接上下文模式与受限 Agent 检索模式（最多 2 轮只读 `search_public_posts` 工具调用、单次请求总超时与累计 Token 硬上限保护）。
  - 服务端强制校验模型返回的引用帖子 ID 是否属于当前候选集，拒绝虚构或越权引用；模型不具备草稿保存或动态发布权限，所有写库动作均须由用户显式确认触发（详见 [只读 Agent 边界与评测](docs/v5.md)）。
- **全链路可观测性与故障恢复演练（[`internal/platform/tracing`](internal/platform/tracing) · [`deploy/`](deploy)）**
  - 通过 OpenTelemetry 将 `traceparent` 从 Gin HTTP 入口透传至 PostgreSQL 任务表、Outbox 表与 RabbitMQ 消息头，在 Jaeger 中串联同步请求与异步消费完整链路，并提供一键混沌与恢复验证脚本 `make drill`（详见 [可观测性与故障演练](docs/v6.md)）。

## 目录结构

```text
PulseFeed/
├── cmd/
│   ├── api/                 # Gin + net/http API 服务入口（本机单独运行时用 18081）
│   ├── worker/              # PostgreSQL 行锁队列分发与计数折算后台进程
│   ├── listen/              # Outbox 中继与通知流监听进程
│   └── seed/                # 测试基准数据初始化工具
├── internal/
│   ├── users/               # Argon2id 认证与服务端会话管理
│   ├── drafts/              # 草稿 CRUD、乐观锁版本控制与确认发布事务
│   ├── posts/               # 动态存储与关联查询
│   ├── timeline/            # Redis ZSET 写扩散、大账号读合并与缓存防回填
│   ├── jobs/                # PostgreSQL 行锁任务领取、超时回收与重试控制
│   ├── likes/               # 点赞事务、增量缓冲与 Outbox 事件写入
│   ├── outbox/              # RabbitMQ Publisher Confirm 投递与幂等消费
│   ├── notify/              # 通知持久化与去重
│   ├── live/                # SSE 实时推送与断线补读流
│   ├── ideas/               # 只读 AI 选题 Agent、引用校验与离线评测集
│   ├── ratelimit/           # Redis 分布式令牌桶限流器
│   └── platform/            # Postgres/读写副本、Redis、Prometheus 指标与 OTel 追踪封装
├── db/
│   ├── migrations/          # 版本化 SQL Schema 迁移脚本
│   └── lab/                 # PostgreSQL vs MySQL 8.4 索引执行计划与行锁对照基准
├── web/                     # React + TypeScript 前端与 AI Studio 工作台
├── load/                    # k6 性能与混合负载压测脚本
├── deploy/                  # Nginx、Prometheus、Jaeger 等容器化部署配置
├── docs/                    # 核心子系统设计与故障演练文档
└── docker-compose.yml       # 全栈本地编排清单
```

## 快速开始

### 1. 环境依赖

- Go（版本见 [`go.mod`](go.mod)）
- Node.js 22+ / 24+
- Docker & Docker Compose
- GNU Make

### 2. 构建并启动全栈服务

```sh
make web
make up
make ps
```

启动后访问 [PulseFeed](http://localhost:18088)。可用 [HTTP 示例](requests/pulsefeed.http) 单独请求 API。

1. **账号与会话**：使用账号名与密码（15–128 字符）注册登录，获取 24 小时有效期 Bearer 会话。
2. **动态与时间线**：在 **Home** 发布公开动态或关注其他账号，验证实时流通知与首页 Feed 分发。
3. **草稿与版本控制**：在 **Studio** 创建并多次编辑草稿（自动递增 `version`），点击 **Review post → Confirm & publish** 原子发布指定版本。

本地 Compose 项目名为 `pulsefeed-local`。所有映射端口只监听本机，容器之间仍使用各服务的内部端口。

| 本机入口 | 默认端口 |
| --- | --- |
| 网页、API、Vite 热更新 | `18088`、`18080`、`15173` |
| PostgreSQL、Redis、RabbitMQ（AMQP） | `15432`、`16379`、`15673` |
| Grafana、Prometheus、Jaeger | `13000`、`19090`、`26686` |
| MySQL 对照实验（`make lab`） | `23306` |

首次启动会创建独立数据卷，浏览器使用 `pulsefeed.session` 保存会话。切换到 V1 分支前，请先执行 `make down` 释放端口。旧环境的数据和待处理消息不会自动迁移。要沿用已有数据，请先在旧环境排空队列并备份，在新库还原、核对后重新登录。**`make seed` 会清空目标库的业务表，仅用于可丢弃的压测环境。**

停止服务并保留数据卷可执行

```sh
make down
```

### 3. 配置 AI 创作助手（可选）

在项目根目录创建 `.env`（已被 `.gitignore` 忽略），填入兼容 OpenAI Chat Completions（支持 JSON 输出与 Tool Calling）的模型服务端点后重新执行 `make up`：

```dotenv
AI_ENDPOINT=https://your-provider.example/v1/chat/completions
AI_MODEL=your-model-name
AI_API_KEY=your-api-key
```

未配置模型服务时，`POST /ideas` 返回 `503 Service Unavailable`，不影响手写草稿、发帖、关注与通知等全部核心业务链路。

## 核心接口一览

直连 API（`:18080`）或经 Web 反向代理（`:18088/api`）访问，鉴权请求携带 `Authorization: Bearer <token>`：

| 方法与路径 | 功能说明 |
| --- | --- |
| `POST /users` · `POST /login` · `POST /logout` | 账号注册、密码会话签发与跨实例即时会话吊销 |
| `POST /posts` · `GET /feed` | 直接发布公开动态、游标分页读取混合时间线 Feed |
| `POST /ideas` | 提交选题生成创作建议与来源引用（支持 `direct` 与 `agent` 检索模式） |
| `POST /drafts` · `GET /drafts` · `GET /drafts/:id` | 创建私有草稿、查询未发布草稿列表及带引用原文的草稿详情 |
| `PUT /drafts/:id` | 携带预期 `version` 乐观锁更新草稿（版本不匹配返回 `409`） |
| `POST /drafts/:id/publish` | 锁定并原子发布指定版本草稿（并发或超时重复确认幂等返回同一帖子 ID） |

## 自动化测试与故障演练

以下命令从仓库根目录运行。集成测试需要先完成 `make web` 和 `make up`，会重置 `pulsefeed_test` 中的业务表，并清理 Redis 1 号库中以 `pulsefeed:` 开头的键。

```sh
# Go 单元与集成测试（含 RabbitMQ Outbox 恢复测试）
RABBITMQ_TEST_URL='amqp://pulsefeed:pulsefeed@127.0.0.1:15673/' make test

# 只读 Agent 工具调度与引用核验离线评测
make eval
go vet ./...

# 前端静态检查、单测与生产构建
(cd web && npm run lint && npm test -- --run && npm run build)

# 独立临时环境全链路压测与中间件故障恢复演练（PostgreSQL/MySQL/Redis/RabbitMQ/Jaeger）
make down  # 先释放日常环境的端口和网段，保留数据卷
make drill
```

## 许可证

本项目采用 [MIT License](LICENSE)。
