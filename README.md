# PulseFeed V1

**基于 Go 的社交信息流平台与 AI 创作助手**

PulseFeed 支持直接发帖，也可以先在 Studio 保存私有草稿，核对版本后再发布。两种方式都会在同一个 PostgreSQL 事务中写入帖子和分发任务。Worker 异步更新关注者的 Redis 时间线。可选的 AI 创作助手根据近期公开帖子提供带引用的建议，只有作者能确认发布。

[Go API](cmd/api) · [Worker](cmd/worker) · [Studio](web/src/features/studio/Studio.tsx) · [测试流程](.github/workflows/ci.yml)

## 本地启动

准备 Docker Compose、Make 和 Node.js 24。在仓库根目录执行以下命令，服务启动后打开 [PulseFeed](http://localhost:18088)。

```sh
make web
make up
make ps
```

1. 注册一个账号。密码为 15–128 个字符，登录会话有效期 24 小时。注册时留空会生成仅显示一次的永久密钥，请妥善保存。
2. 在 **Home** 写一条公开动态，例如“今天给 Go 后台任务加了重试”。用另一个浏览器的测试账号关注作者，稍后可查收新帖。
3. 进入 **Studio**，写一条短文，点击 **Save draft**。刷新后从 **Recent drafts** 重新打开，修改保存到 v2。
4. 点击 **Review post** 核对正文和版本，再点 **Confirm & publish**。只有正文公开，来源列表留给作者查阅。可在作者主页和关注者的首页核对结果。

Compose 项目名为 `pulsefeed-v1`。切换到占用相同端口的其他版本前，使用 `make down` 停止容器并保留数据卷。

**`make seed` 会清空账号、会话、草稿和帖子等数据**，初次体验无需执行。升级已有数据前先备份，回退 0011 会删除草稿表，仍有密码账号时 0010 会拒绝回退。

## 可选的 AI 创作助手

在仓库根目录新建已忽略的 `.env`，填写支持 Chat Completions 和 JSON 对象输出的模型服务。下面的地址仅作示例，需替换为完整端点。使用本地模型时请确保 API 容器能访问该地址。修改后重新执行 `make up`。

```dotenv
AI_ENDPOINT=https://your-provider.example/v1/chat/completions
AI_MODEL=your-model-name
AI_API_KEY=
```

只有点击 **Ask AI** 才会向配置的服务发送选题和候选材料，包括最多 12 条关注对象的近期公开帖子、4 条自己的近期公开帖子。每条只包含帖子 ID、正文和是否本人所写。草稿、用户 key 和账号名字段不会发送，正文和选题中的个人信息仍可能被模型看到。

服务端核对返回的 1–3 个引用 ID 是否来自本次候选集。阅读原文后点击 **Use suggestion** 才会填入编辑区。引用存在并不能证明观点正确，仍需人工判断。模型没有保存或发布权限。

| 调用结果 | 如何处理 |
| --- | --- |
| `503` 未配置模型 | 直接使用手写草稿，或检查模型地址和名称 |
| `422` 没有相关材料 | 先发帖或关注有内容的用户，再换个选题 |
| `429` 请求过快 | 按 `Retry-After` 等待。AI 单独按用户限流，默认突发 3 次，每分钟补充 6 次 |
| `502` 响应无效或模型服务调用失败，`504` 模型超时 | 检查模型配置、输出和来源。单次请求预算为 8 秒 |

## 发布流程与代码验证

直接发帖的 `POST /posts` 和草稿发布的 `POST /drafts/:id/publish` 都调用 [posts.Insert](internal/posts/posts.go)。草稿发布还会锁定草稿行并检查作者、版本和发布记录。若客户端未收到成功响应，使用同一版本重试即可取回原帖子 ID。

| 顺序 | 读哪些代码 | 动手验证 |
| --- | --- | --- |
| 1 · HTTP 和 Go 函数 | [路由](cmd/api/router.go) · [路由测试](cmd/api/router_test.go) | 跟踪 Gin 路径参数怎样进入 `net/http` 处理函数。确认不同用户共用一个 Prometheus 路由标签，实时流能立即送达首条消息 |
| 2 · 身份与上下文 | [认证中间件](internal/users/users.go) · [密码与会话](internal/users/sessions.go) | 同一账号登录两次，退出其中一次。旧会话在另一实例请求 `GET /me` 得到 401，第二次登录仍有效 |
| 3 · SQL 与并发 | [草稿表](db/migrations/0011_drafts.up.sql) · [草稿处理](internal/drafts/drafts.go) | 两个标签页打开同一版草稿。先保存的升版，另一个得到 409 并保留本地编辑。换账号读取得到 404 |
| 4 · 事务与重试 | [发布测试](internal/drafts/drafts_test.go) · [任务队列](internal/jobs/jobs.go) | 同一版本并发确认 8 次，首次返回 201，重试返回 200 和同一个帖子 ID。让入队失败，检查帖子和发布标记一起回滚 |
| 5 · Worker 与 Redis | [超时回收测试](internal/jobs/retry_test.go) · [时间线](internal/timeline/timeline.go) | 让旧 Worker 在任务被重新领取后返回，观察领取次数和时间如何保护新任务。再追踪帖子 ID 如何进入粉丝时间线 |
| 6 · 模型调用与边界 | [选题接口](internal/ideas/ideas.go) · [模拟模型测试](internal/ideas/ideas_test.go) | 让模型返回重复或虚构的来源 ID，检查错误响应和数据库行数。测试无需模型密钥 |

### 用接口复现版本冲突

可在浏览器开发者工具中观察以下请求。直连 API 端口为 `18080`，通过 Web 端口 `18088` 时路径前加 `/api`。登录后使用 `Authorization: Bearer <token>`。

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

本机 Go 版本见 [go.mod](go.mod)。完成本地启动后，确认本机 `15432` 和 `16379` 端口分别连接本项目的 PostgreSQL 和 Redis 实例。**测试会清空 `pulsefeed_test` 数据库内的业务表和 Redis 1 号库中以 `pulsefeed:` 开头的键。** Go 各包串行执行。

```sh
make test
go vet ./...
cd web
npm run lint
npm test -- --run
npm run build
```

V1 面向本地开发。密码使用带盐的 Argon2id 哈希，数据库仅存储令牌摘要，浏览器使用 `localStorage` 保存登录信息。退出账号后，已建立的实时流可能保持到连接断开或会话到期。面向公网部署前还要评估浏览器凭据保护、实时连接主动撤销、HTTPS、备份恢复和负载上限。

## 许可证

[MIT License](LICENSE)

Copyright (c) 2026 dev-marker
