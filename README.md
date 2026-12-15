# Murmur Pro

**基于 Go 的高并发社交内容平台与 AI 智能创作系统**

Murmur Pro 围绕一条帖子的生命周期展开。用户可以从关注的动态中寻找选题，核对引用，编辑草稿，再确认发布。后端负责校验身份和草稿版本、保存帖子、分发到粉丝首页，并在任务中断或客户端重试时保持结果一致。

> **当前阶段 · 原版基线**
>
> 本仓库从 [Murmur 原版](https://github.com/xiaoxiaoniu1/Murmur-Original/tree/d271d17325375bd8ae28c3115f00f58fde6d050b) 起步，当前可查阅课程版 Go API、Worker、数据库迁移、Web 前端及压测脚本。下表右栏是改造计划。AI 功能尚未接入，性能和可靠性数据待实测。

[课程版分支](https://github.com/xiaoxiaoniu1/Murmur-Original/branches/all) · [原版运行说明](README.upstream.md#run-it) · [Go API](cmd/api) · [Worker](cmd/worker) · [前端](web) · [压测脚本](load)

## 两个版本怎样配合学习

第一遍跟随原视频，在 [Murmur-Original](https://github.com/xiaoxiaoniu1/Murmur-Original) 对照 `ep01` 到 `ep26`，把注册、关注、发帖、信息流和通知串起来。每个分支保存该集结束时的代码。第二遍在这里对照业务改动，结合接口测试、故障实验和性能数据，理解每项技术解决的问题。

| 对比项 | Murmur 原版 | Murmur 进阶版目标 |
| --- | --- | --- |
| 开发方式 | 跟随原视频逐集复现 | 在同一代码基线上分模块改造，逐项对照和验证 |
| 学习目标 | 掌握 Go 和后端基础 | 掌握后端架构设计、工程实践与故障处理 |
| HTTP | Go 原生 `net/http` | Gin，先迁单个接口并验证兼容性 |
| 数据访问 | pgx、原生 SQL | GORM 与原生 SQL，复杂查询保留显式 SQL |
| 数据库 | PostgreSQL | PostgreSQL 为主，增加 MySQL 索引、事务与执行计划对照 |
| 缓存 | Redis 时间线 | Redis 缓存、一致性与热点优化 |
| 消息队列 | PostgreSQL 任务队列 | RabbitMQ、事务 Outbox、幂等消费和失败恢复 |
| 用户体系 | 注册和 Bearer Token | 登录、会话过期与吊销、资源权限管理 |
| 工程体系 | 课程自带测试、容器编排、监控与压测 | 分层设计、自动化测试、CI/CD、可观测性与恢复演练 |
| AI | 无 | AI 创作助手、受限工具调用的 Agent、应用评测 |

## 一次 AI 辅助创作

假设用户想写一条关于 Go 后台任务的动态，希望避开上周写过的话题。计划让助手按以下步骤协助创作。

1. **找选题。** 读取当前用户可见的 Feed 和本人历史帖子，推荐新角度，附上能支持判断的站内来源。
2. **改草稿。** 保存正文、来源和版本。用户可以修改内容，也可以只保存草稿。
3. **确认发布。** 用户确认具体版本后，由 Go 服务复核身份、归属和版本。修改草稿后需要重新确认，模型没有直接发布权限。
4. **查结果。** 帖子与分发任务在同一事务内保存。若发布成功后响应丢失，重试应返回原帖子 ID。

## 改造顺序与验收

| 阶段 | 实践内容 | 验收示例 |
| --- | --- | --- |
| 01 · 接口与账号 | Gin 对照、会话管理、草稿归属 | 两个 API 实例使用同一令牌，一端退出后另一端拒绝旧令牌 |
| 02 · 数据与信息流 | GORM 草稿读写、MySQL 对照、Redis 时间线 | 两个窗口同时改同一版本，后提交者不能覆盖新稿。对照 SQL 核验 Feed 顺序与去重 |
| 03 · 可靠消息 | 仅迁移点赞通知，保留原版帖子分发及计数聚合 | 消息服务恢复后能补发，消费者在提交后、确认前退出也不会产生重复通知 |
| 04 · AI 创作 | 只读选题、草稿修改、确认发布、任务恢复 | 来源可核验，未经确认不发布，旧确认失效，重复点击只生成一条帖子 |
| 05 · 工程验证 | 自动化回归、部署与回退、性能分析、Agent 评测 | 固定环境复测延迟和错误率，对比直接提示、固定工作流和 Agent 的成功率、成本与延迟 |

## 本地运行与来源

按 [原版 README](README.upstream.md) 和 [Makefile](Makefile) 启动基线。初次体验可以手动注册两个测试账号。`make seed` 会清空相关业务表并重新生成数据，只在可重建的练习数据库使用。

本项目基于 [dev-marker/murmur](https://github.com/dev-marker/murmur) 的 [Go System Design 课程](https://www.fiston.dev/courses/go-system-design-build-a-social-network-backend)，保留上游提交历史、[原始说明](README.upstream.md) 和 [MIT 许可证](LICENSE)。

Copyright (c) 2026 dev-marker
