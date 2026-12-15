# Murmur Pro

**基于 Go 的社交内容平台与 AI 创作助手**

Murmur Pro 从[课程原版](https://github.com/xiaoxiaoniu1/Murmur-Original/tree/d271d17325375bd8ae28c3115f00f58fde6d050b)出发，围绕一条帖子的生命周期学习后端工程。在 V1 的密码会话和私有草稿上，V2–V6 加入了数据库对照、缓存一致性、可靠消息、只读检索 Agent 和可重复的部署演练。未配置模型时也能手写草稿、发布、关注和点赞。

[原版各集分支](https://github.com/xiaoxiaoniu1/Murmur-Original/branches/all) · [Go API](cmd/api) · [Worker](cmd/worker) · [Studio](web/src/features/studio/Studio.tsx) · [测试流程](.github/workflows/ci.yml) · [课程原文](README.upstream.md)

## 六个阶段怎样配合学习

| 阶段 | 代码和实验 | 要解释的问题 |
| --- | --- | --- |
| [V1 · 业务基础](https://github.com/xiaoxiaoniu1/Murmur-Pro/tree/codex/murmur-pro-v1) | Gin、密码会话、私有草稿、发布事务 | 为什么重复确认只发一条？ |
| [V2 · 数据访问](docs/v2.md) | GORM 读取草稿，pgx 处理并发写入。`make lab` 比较 PostgreSQL 和 MySQL 8.4 | 为何同样的分页查询，加索引后两库的排序步骤仍然不同？ |
| [V3 · 缓存](docs/v3.md) | Redis 有序集合、版本失效、合并重建、TTL 抖动和故障回源 | 旧的重建任务晚到时，会把刚取关的作者重新写回首页吗？ |
| [V4 · 消息](docs/v4.md) | PostgreSQL 事务 Outbox、RabbitMQ 确认投递、消费去重、死信 | 如果通知已经写入，消费者来不及 ACK 就断开了会怎样？ |
| [V5 · AI Agent](docs/v5.md) | Studio 的只读搜索、受限工具调用、引用校验和 `make eval` | 模型多搜一次，多花了几次请求？引用是否真的支持结论？ |
| [V6 · 运行与恢复](docs/v6.md) | OpenTelemetry、Jaeger、自动化部署、压测、故障演练和备份恢复 | 能否从 API 找到异步消费记录，并在中间件故障后恢复？ |

```mermaid
flowchart LR
  UI[Studio] --> API[Go · Gin]
  API -->|人工确认| PG[(PostgreSQL)]
  API -->|按需检索公开帖| AI[只读 Agent]
  AI -->|建议和引用| UI
  PG -->|发帖任务| W[Worker]
  W -->|分发| R[(Redis 时间线)]
  API -->|读取 Feed| R
  PG -->|点赞 Outbox| MQ[RabbitMQ]
  MQ -->|同一事件只处理一次| N[通知消费者]
  N --> PG
  API -. OTLP .-> J[Jaeger]
  W -. OTLP .-> J
  N -. OTLP .-> J
```

日常运行使用 PostgreSQL，MySQL 只参与独立实验。帖子分发和点赞通知故意保留两条不同的队列路径，便于观察事务边界和重试成本。

## 先跑通一条帖子

准备 Docker Compose、Make 和 Node.js 24。在仓库根目录执行以下命令，前端构建完成后打开 [localhost:8088](http://localhost:8088)。

```sh
make web
make up
make ps
```

1. 注册一个账号。密码为 15–128 个字符，登录会话有效期 24 小时。留空会创建课程版永久 key，需自行保存。
2. 在 **Home** 写一条公开动态，例如“今天给 Go 后台任务加了重试”。用另一个浏览器的测试账号关注作者，稍后可查收新帖。
3. 进入 **Studio**，写一条短文，点击 **Save draft**。刷新后从 **Recent drafts** 重新打开，修改保存到 v2。
4. 点击 **Review post** 核对正文和版本，再点 **Confirm & publish**。只有正文公开，来源列表留给作者查阅。可在作者主页和关注者的首页核对结果。

`make down` 会停止容器并保留数据卷。**`make seed` 会清空账号、会话、草稿和帖子等数据**，初次体验无需执行。运行过 `make lab` 后可用 `docker compose --profile lab stop mysql` 停止独立实验数据库。原版和进阶版使用相同的默认端口，请分别启动并使用独立数据卷。升级已有数据前先备份。回退 0013 会删除未处理的点赞事件，回退 0011 会删除草稿表，仍有密码账号时 0010 会拒绝回退。先读 [恢复说明](docs/v6.md)。

## 可选的 AI 创作助手

在仓库根目录新建已忽略的 `.env`，填写支持 Chat Completions 和 JSON 对象输出的模型服务。下面的地址仅作示例，需替换为完整端点。使用本地模型时请确保 API 容器能访问该地址。修改后重新执行 `make up`。

```dotenv
AI_ENDPOINT=https://your-provider.example/v1/chat/completions
AI_MODEL=your-model-name
AI_API_KEY=
```

点击 **Ask AI** 才会调用模型。默认模式发送选题、最多 12 条关注对象的近期公开帖子和 4 条自己的近期公开帖子。勾选 **Use Agent search** 后，模型可在本人及关注对象各自最近 50 条公开帖子中以关键词搜索两次，每次最多获得 4 条匹配结果。此模式需要模型支持工具调用，详见 [Agent 运行与评测](docs/v5.md)。每条只包含帖子 ID、正文和是否本人所写。草稿、用户 key 和账号名字段不会发送，正文和选题中的个人信息仍可能被模型看到。

服务端核对返回的 1–3 个引用 ID 是否来自本次候选集。阅读原文后点击 **Use suggestion** 才会填入编辑区。引用存在并不能证明观点正确，仍需人工判断。模型没有保存或发布权限。

| 调用结果 | 如何处理 |
| --- | --- |
| `503` 未配置模型 | 直接使用手写草稿，或检查模型地址和名称 |
| `422` 没有相关材料 | 先发帖或关注有内容的用户，再换个选题 |
| `429` 请求过快 | 按 `Retry-After` 等待。AI 单独按用户限流，默认突发 3 次，每分钟补充 6 次 |
| `502` 响应无效或上游失败，`504` 模型超时 | 检查模型配置、输出和来源。单次请求预算为 8 秒 |

## 第二遍怎样学 Go 和后端

第一遍跟着视频在 [Murmur-Original](https://github.com/xiaoxiaoniu1/Murmur-Original) 从 `ep01` 到 `ep26` 跑通注册、关注、发帖、时间线和通知。第二遍先对照原版 `POST /posts` 与进阶版 `POST /drafts/:id/publish`，两条路径共用 [posts.Insert](internal/posts/posts.go)。沿着下面的问题读代码，每次只改变一个条件。

| 顺序 | 读哪些代码 | 动手验证 |
| --- | --- | --- |
| 1 · HTTP 和 Go 函数 | [路由](cmd/api/router.go) · [路由测试](cmd/api/router_test.go) | 跟踪 Gin 路径参数怎样进入 `net/http` 处理函数。确认不同用户共用一个 Prometheus 路由标签，实时流能立即送达首条消息 |
| 2 · 身份与上下文 | [认证中间件](internal/users/users.go) · [密码与会话](internal/users/sessions.go) | 同一账号登录两次，退出其中一次。旧会话在另一实例请求 `GET /me` 得到 401，第二次登录仍有效 |
| 3 · SQL 与并发 | [草稿表](db/migrations/0011_drafts.up.sql) · [草稿处理](internal/drafts/drafts.go) | 两个标签页打开同一版草稿。先保存的升版，另一个得到 409 并保留本地编辑。换账号读取得到 404 |
| 4 · 事务与重试 | [发布测试](internal/drafts/drafts_test.go) · [任务队列](internal/jobs/jobs.go) | 同一版本并发确认 8 次，首次返回 201，重试返回 200 和同一个帖子 ID。让入队失败，检查帖子和发布标记一起回滚 |
| 5 · Worker 与 Redis | [超时回收测试](internal/jobs/retry_test.go) · [时间线](internal/timeline/timeline.go) | 让旧 Worker 在任务被重新领取后返回，观察领取次数和时间如何保护新任务。再追踪帖子 ID 如何进入粉丝时间线 |
| 6 · 模型调用与边界 | [选题接口](internal/ideas/ideas.go) · [模拟模型测试](internal/ideas/ideas_test.go) | 让模型返回重复或虚构的来源 ID，检查错误响应和数据库行数。测试无需模型密钥 |

### 用接口复现版本冲突

可在浏览器开发者工具中观察以下请求。直连 API 端口为 `8080`，通过 Web 端口 `8088` 时路径前加 `/api`。登录后使用 `Authorization: Bearer <token>`。

| 方法与路径 | 请求或结果 |
| --- | --- |
| `POST /users`、`POST /login` | 提交 `handle` 和 `password` 获取当前会话。注册省略密码可创建旧式 key |
| `POST /ideas` | `{"topic":"Go 后台任务如何重试"}` 返回建议、理由和来源 |
| `POST /drafts` | `{"body":"第一次尝试","source_ids":[]}` 返回草稿 ID 和 `version=1` |
| `GET /drafts`、`GET /drafts/:id` | 列出最近 50 条未发布草稿，或按 ID 获取自己的草稿和来源 |
| `PUT /drafts/:id` | `{"version":1,"body":"修改后再发布","source_ids":[]}` 保存为 v2，再发送相同请求得到 409 |
| `POST /drafts/:id/publish` | 先发 `{"version":1}` 得到 409，改发 `{"version":2}` 发布。服务端只用已保存的正文 |
| `POST /logout` | 吊销当前密码会话。永久 key 退出只清除本机登录状态 |

## 回归测试与适用范围

本机 Go 版本见 [go.mod](go.mod)。先确保端口 5432 和 6379 连接的是本项目的练习实例。测试会重置 `murmur_test` 数据库内的业务表和 Redis 1 号库，各 Go 包串行执行。

```sh
RABBITMQ_TEST_URL='amqp://murmur:murmur@127.0.0.1:15672/' make test
make eval
go vet ./...
cd web
npm run lint
npm test -- --run
npm run build
```

当前版本适合本地学习。密码使用带盐的 Argon2id，数据库存储令牌摘要，浏览器沿用课程的 localStorage，已建立的实时连接会在断开或到期后重新认证。面向公网部署前还要评估浏览器凭据保护、实时连接主动撤销、HTTPS、备份恢复和负载上限。

## 故障演练

在端口空闲的独立练习环境中，先运行 `make web` 再运行 `make drill`。脚本启动临时 Compose 项目，检查双库计划、跨进程追踪、首页压测、Redis 失联、RabbitMQ 停机补发、Worker 重启和异库恢复，结束时清理临时卷。完整步骤和验收标准见 [V6](docs/v6.md)。

## 来源

本项目基于 [dev-marker/murmur](https://github.com/dev-marker/murmur) 的 [Go System Design 课程](https://www.fiston.dev/courses/go-system-design-build-a-social-network-backend)，保留上游提交历史、[原始说明](README.upstream.md) 和 [MIT 许可证](LICENSE)。

Copyright (c) 2026 dev-marker
