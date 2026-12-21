# PulseFeed

**基于 Go 的高并发社交信息流平台与只读 AI 创作系统**

PulseFeed 提供发布、关注、时间线、点赞和通知服务。用户可在 Studio 根据公开动态生成带来源的建议，编辑私有草稿并确认发布。API 处理同步请求，Worker 负责任务分发、消息投递与数据清理。

## 系统架构

![PulseFeed System Architecture](docs/images/pulsefeed-architecture.jpg)

## 核心工程特性

- **[多实例会话与写后读](docs/v2.md)**
  - [账号模块](internal/users)用带盐 Argon2id 校验密码，会话表只保存令牌摘要、用户 ID 和到期时间。Redis 分布式会话缓存沿用主库的绝对到期时间，未命中时回源主库。`POST /logout` 成功后，当前会话在所有 API 实例上即时吊销。只有旧式密钥使用有界本地缓存，最多 8192 条、有效期 1 分钟。
  - [共享令牌桶](internal/ratelimit)按 IP 和用户限流，注册登录和 AI 生成有独立配额。发帖、关注与点赞前同步设置 10 秒主库路由标记，标记读写各有 250 ms 超时。
- **[草稿乐观锁与幂等发布](internal/drafts)**
  - GORM 复用 pgx 主连接池读取私有草稿。保存时按所有者和版本条件更新，冲突返回 409。
  - 确认发布时锁定草稿并复核会话，在同一事务写入[帖子](internal/posts)、分发任务和发布回执。同版本重试返回同一帖子 ID。
- **[推拉结合时间线与二级水合缓存](docs/v3.md)**
  - [时间线](internal/timeline)对普通作者分批写扩散，每批至多 500 名粉丝。大账号的帖子在读时按需拉取归并，发帖时仍向粉丝发送 SSE 提示。ZSET 与 `{pulsefeed:timeline:<id>}:state` 对齐 Redis Cluster 槽位，版本校验、`singleflight` 与 Lua 重建标记防止旧快照覆盖新数据。
  - [Feed](internal/feed) 的分片 LRU 只复用不可变帖子内容。点赞总数和当前用户是否点赞仍从主库读取。
- **[事务 Outbox 与 RabbitMQ 批量确认](docs/v4.md)**
  - 点赞关系、计数增量和通知事件同事务提交。[Worker 中继](internal/outbox)通过 `FOR UPDATE SKIP LOCKED` 每批领取至多 64 条事件，使用 AMQP Pipelined Publisher Confirm 向仲裁队列投递，批量回写确认结果。消费端使用独立连接，依靠事件 UUID、消费回执与[通知唯一约束](internal/notify)保证重投幂等。
  - [`likes.Fold`](internal/likes/likes.go) 分批汇总增量，多个 Worker 按帖子 ID 升序加锁，避免交叉更新死锁。每个 [Worker](cmd/worker) 每 5 分钟分别清理至多 1000 条过期会话和 1000 条已处理超过 7 天的事件。
- **[SSE 分片投递与长连接](internal/live)**
  - Redis Pub/Sub 按用户 ID 划分 16 个通道，API 跳过本机没有活跃连接的分片。点赞通知支持 `Last-Event-ID` 补读。
  - [Nginx](deploy/nginx.conf) 启用 HTTP/1.1 上游 Keepalive 连接复用，`/live` 和 `/api/live` 独立配置，关闭代理缓冲。
- **[零写权限 AI 创作 Agent](docs/v5.md)**
  - [创作助手](internal/ideas)支持直接取材和最多两轮 `search_public_posts` 检索。PostgreSQL 在 `lower(body)` 上建立 [`pg_trgm` GIN 三元组索引](db/migrations/0015_posts_search_trgm.up.sql)。
  - 服务端只接受实际候选帖的引用，模型没有保存草稿或发布权限。检索和生成共享 8 秒超时，Agent 按服务商回报的累计用量限制后续调用。
- **[全链路追踪与恢复演练](docs/v6.md)**
  - [Gin 路由](cmd/api/router.go)捕获处理器 panic，记录结构化日志与失败 Span，响应尚未提交时返回统一的 500 JSON。Prometheus 按路由模板计数，队列指标复用 2 秒快照。
  - [OpenTelemetry](internal/platform/tracing) 通过 `traceparent` 串联 API、PostgreSQL 任务和 RabbitMQ 消费。`make drill` 验证故障恢复、追踪和异库还原。

## 目录结构

```text
PulseFeed/
├── cmd/
│   ├── api/                 # Gin + net/http API 服务入口（本机单独运行时用 18081）
│   ├── worker/              # 任务分发、Outbox 中继与消费、计数折叠和过期数据清理
│   ├── listen/              # SSE 实时流并发订阅与断线补读（Last-Event-ID）压测验证客户端
│   └── seed/                # 测试基准数据初始化工具
├── internal/
│   ├── users/               # Argon2id 认证与服务端会话管理
│   ├── drafts/              # 草稿 CRUD、乐观锁版本控制与确认发布事务
│   ├── posts/               # 动态存储与关联查询
│   ├── timeline/            # Redis ZSET 写扩散、大账号读合并与缓存防回填
│   ├── feed/                # 首页游标分页与不可变帖子内容的分片 LRU 缓存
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
- Node.js（推荐与 [CI](.github/workflows/ci.yml) 一致的 24.x，至少 24.15.0。22.x 需至少 22.22.2）
- Docker & Docker Compose
- GNU Make

### 2. 构建并启动全栈服务

```sh
make web
make up
make ps
```

启动后访问 [PulseFeed](http://localhost:18088)。可用 [HTTP 示例](requests/pulsefeed.http) 单独请求 API。

1. 使用账号名与密码（15–128 字符）注册登录，获取 24 小时有效期的 Bearer 会话。
2. 在 **Home** 发布公开动态或关注其他账号，查看实时流通知与首页 Feed。
3. 在 **Studio** 创建并编辑草稿。每次保存时 `version` 自动递增，点击 **Review post → Confirm & publish** 发布指定版本。

本地 Compose 项目名为 `pulsefeed-local`。所有映射端口只监听本机，容器之间仍使用各服务的内部端口。

| 本机入口 | 默认端口 |
| --- | --- |
| 网页、API、Vite 热更新 | `18088`、`18080`、`15173` |
| PostgreSQL、Redis、RabbitMQ（AMQP） | `15432`、`16379`、`15673` |
| Grafana、Prometheus、Jaeger | `13000`、`19090`、`26686` |
| MySQL 对照实验（`make lab`） | `23306` |

首次启动会创建独立数据卷，浏览器使用 `pulsefeed.session` 保存会话。**`make seed` 会清空目标库的业务表，仅用于可丢弃的压测环境。**

以下命令停止服务并保留数据卷。

```sh
make down
```

### 3. 配置 AI 创作助手（可选）

在项目根目录创建 `.env`（已被 `.gitignore` 忽略），按下方格式填入兼容 OpenAI Chat Completions（支持 JSON 输出与 Tool Calling）的模型服务配置，然后重新执行 `make up`。

```dotenv
AI_ENDPOINT=https://your-provider.example/v1/chat/completions
AI_MODEL=your-model-name
AI_API_KEY=your-api-key
```

未配置模型服务时，`POST /ideas` 返回 `503 Service Unavailable`，不影响手写草稿、发帖、关注与通知等全部核心业务链路。

## 核心接口一览

通过 API 入口（`:18080`）或 Web 反向代理（`:18088/api`）访问，鉴权请求携带 `Authorization: Bearer <token>`。

| 方法与路径 | 功能说明 |
| --- | --- |
| `POST /users` · `POST /login` · `POST /logout` | 账号注册、密码会话签发与跨实例即时会话吊销 |
| `POST /users/:handle/follow` · `DELETE /users/:handle/follow` | 关注与取关（联动粉丝计数、读写扩散阈值切换与时间线版本失效） |
| `POST /posts` · `GET /feed` | 直接发布公开动态、游标分页读取混合时间线 Feed |
| `POST /posts/:id/like` · `DELETE /posts/:id/like` | 幂等点赞与取消点赞，只有新增对他人帖子的点赞才产生通知事件 |
| `GET /notifications` · `POST /notifications/read` · `GET /live` | 通知游标分页、已读水位推进与支持 `Last-Event-ID` 补读的 SSE 实时流 |
| `POST /ideas` | 提交选题生成创作建议与来源引用（支持 `direct` 与 `agent` 检索模式） |
| `POST /drafts` · `GET /drafts` · `GET /drafts/:id` | 创建私有草稿、查询未发布草稿列表及带引用原文的草稿详情 |
| `PUT /drafts/:id` | 携带预期 `version` 乐观锁更新草稿（版本不匹配返回 `409`） |
| `POST /drafts/:id/publish` | 锁定并原子发布指定版本草稿（并发或超时重复确认幂等返回同一帖子 ID） |

## 自动化测试与故障演练

以下命令从仓库根目录运行。构建、静态检查和离线回归无需外部数据库。

```sh
CGO_ENABLED=0 go build ./...
go vet ./...
go test -race ./cmd/api ./internal/platform/health
make eval

# 前端首次运行时先在 web 目录执行 npm ci
(cd web && npm run lint && npm test -- --run && npm run build)
```

完整集成测试需要先完成 `make web` 和 `make up`。测试会重置 `pulsefeed_test` 中的业务表，并清理 Redis 1 号库中以 `pulsefeed:` 开头的键。`internal/ratelimit` 的共享令牌桶测试也依赖 Redis。

```sh
# Go 单元与集成测试（含 RabbitMQ Outbox 恢复测试）
RABBITMQ_TEST_URL='amqp://pulsefeed:pulsefeed@127.0.0.1:15673/' make test

# 独立临时环境全链路压测与中间件故障恢复演练（PostgreSQL/MySQL/Redis/RabbitMQ/Jaeger）
make down  # 先释放日常环境的端口和网段，保留数据卷
make drill
```

## 许可证

本项目采用 [MIT License](LICENSE)。
