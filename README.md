# ZebraJob

[English](./README.en.md) | 中文

ZebraOps 的**薄调度与轻量编排内核**：到点触发、多步编排、风险定档审批、失败重试、并发控制、执行留痕。

**边界（刻意做窄）**：ZebraJob 只负责「按计划、按顺序与门禁把请求打出去」，不承载具体业务语义。
- 不做业务逻辑：任务体在各业务服务（HTTP 接口 / 内建维护函数），调度器不读写任何业务服务表。
- 不做重型通用 DAG 引擎：仅提供轻量运维编排（顺序步骤 + 同名连续并发组 `group` + `when` 条件 + `verify` 验证门禁 + 多人风险定档人工审批），不做可视化拖拽 DAG、循环分支、分布式分片或跨机房主备。

<!-- zebra-platform-map: 各仓库同一份，改一处要跟着改其余 10 个 -->
> **ZebraOps 平台仓库导航（11 个公开仓，Apache-2.0）。** 官网 <https://zops.org.cn> · 系统文档 <https://zops.org.cn/docs> · 一条命令起全套演示见 [zebraops](https://github.com/ZebraOps/zebraops)（源仓 [ZebraDemo](https://github.com/ZebraOps/zebra-demo)）

| 仓库 / 服务 | 职责 | 端口 |
| --- | --- | --- |
| [ZebraGateway](https://github.com/ZebraOps/zebra-gateway) | 唯一入口：JWT 认证、动态路由、白名单、访问日志 | 4121 |
| [ZebraRBAC](https://github.com/ZebraOps/zebra-rbac) | 用户 / 部门 / 角色 / 权限点 / 菜单树 | 4122 |
| [ZebraCICD](https://github.com/ZebraOps/zebra-cicd) | 应用、构建、发布、K8s 集群与主机 | 4123 |
| [ZebraRAG](https://github.com/ZebraOps/zebra-rag) | 知识库、切片、检索、评测 | 4124 |
| [ZebraAgent](https://github.com/ZebraOps/zebra-agent) | 智能体控制面、MCP 工具面、小马助手 | 4125 / 4126 |
| [ZebraAlert](https://github.com/ZebraOps/zebra-alert) | 告警接入、归一、降噪、值班、事件 | 4127 |
| [**ZebraJob**](https://github.com/ZebraOps/zebra-job) | 调度内核、多步编排、审批、重试 | 4128 |
| [ZebraAdmin](https://github.com/ZebraOps/zebra-admin) | 管理控制台（React，唯一前端） | 4120 |
| [ZebraWeb](https://github.com/ZebraOps/zebra-web) | 对外官网与系统文档（静态多页，双语） | — |
| [ZebraDemo](https://github.com/ZebraOps/zebra-demo) | 一键演示栈源仓（13 容器编排、种子、验收） | 8080 (demo) |
| [zebraops](https://github.com/ZebraOps/zebraops) | 项目门面、架构与运维总文档、同步演示栈 | — |

## 📊 现状

| 能力 | 说明 |
|---|---|
| 调度 | cron（5 段，Asia/Shanghai）/ interval / once；租约选主、多副本防双跑、僵尸回收 |
| 执行 | HTTP 与内建任务；失败重试与**指数退避**；同任务并发 forbid/allow/replace；**步骤并发组**；错过 skip/run_once/catch_up |
| 编排 | 顺序 steps、`expect_status`、`verify` 验证门禁、`on_failure` 失败策略、`when` 条件跳过 |
| 重试 | 任务级 `max_retries`（整单重跑）+ **步骤级 `retries` / `retry_backoff_s`**（只重跑这一步，只对瞬时故障） |
| 参数化 | `{{var}}`（by-name 与手动执行都支持；审批挂起期间参数持久化） |
| 审批 | 人工步骤、**多人批准**（同人不可重复计票、单否决）、**风险定档**（声明只能加严）、**超时分级**（升级→宽限→中止） |
| 权限 | 审批身份取网关注入 `X-User-Name`；decide 仅高危角色 |
| 运维 | 执行记录与审批记录 TTL（`jobruns.prune` 默认保留 30 天并顺带清理超期非 pending 审批单；`approvals.prune` 函数默认 30 天，自动补建的 `approvals.prune-daily` 传 `days=90`）；陈旧机器告警判死（`alert.stale`）；失败/恢复/审批升级都进 ZebraAlert |

默认端口 4128（`job-a`；本地做多副本选主测试时可在 4129 起第二副本 `job-b`）；经网关 `/job` 暴露。



## ❓ 解决什么问题

平台里原本有三处各写一套定时逻辑（告警探测 tick、告警升级扫描、CICD 的 K8s CronJob 管理），
没有统一执行历史，出问题只能翻日志。ZebraJob 把「按时触发」这件事收敛成一层。

同时它顺手解决了两个真实痛点：
1. **任务挂了没人知道** → 失败直接灌进 ZebraAlert，走同一套告警去重/静默/升级/推送；恢复时自动发 resolved。
2. **数据没有生命周期** → `alert.prune` 内建任务每天清理已恢复告警与执行记录。

## ⚙️ 核心机制

| 机制 | 做法 | 为什么 |
|---|---|---|
| **选主** | `job_locks` 行级租约（holder + expires_at） | 多副本只让一个调度；宕机后租约过期，另一个立刻接手 |
| **防双跑** | `UPDATE jobs SET next_run_at=新值 WHERE next_run_at=我读到的那一版` | 乐观抢占，比「应该只有一个实例」可靠 |
| **错过执行** | `misfire_policy`：`skip`（默认）/ `run_once` / `catch_up` | 重启后不要把 3 小时前的任务一次性全放出来 |
| **并发策略** | `forbid`（跳过并留痕）/ `allow` / `replace` | 「上一轮还没跑完」必须有明确答案，不能靠运气 |
| **僵尸清理** | running 超过 N 秒（≥120s）自动标 `timeout` | 进程被 `kill -9` 不会写结束状态，否则 forbid 任务会被永久卡死（实测踩到） |
| **重试** | `max_retries` + `retry_backoff_s`，每次尝试单独记 `attempt` | 重试要能看到「第几次」 |
| **cron** | 自研 5 段解析，绑定 `Asia/Shanghai` | 少一个部署期依赖；时区必须显式，否则「每天 3 点」会变成 UTC 3 点 |

## 🗄️ 数据模型

| 表 / 视图 | 用途 |
|---|---|
| `jobs` | 任务定义：cron/interval/once、目标或 `steps`、超时、重试、并发/错过策略、下次执行时间 |
| `job_runs` | 每次执行的记录：实例、scheduled_at、attempt、状态、耗时、输出、错误、`detail.params` |
| `job_locks` | 行级选主租约（holder + expires_at） |
| `job_approvals` | 人工审批单：风险定档人数、业务域快照 `approver_group`、投票明细 `votes`（`jsonb`）、超时升级与宽限状态 |
| `job_approval_rules` | 审批按业务域路由规则（`host` / `method` / `job_name` / `keyword` 全 AND，按 `priority` 升序匹配） |
| `v_job_health` | 24h 成功/失败计数视图（看板用） |
| `v_pending_approvals` | 待处理审批单视图（关联任务名与到期/宽限信息） |

## 🔌 API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/job/health` | 健康检查（含 DB；**注意不是 `/health`**） |
| GET | `/metrics` | Prometheus 文本指标 |
| GET | `/job/api/status` | 当前实例、tick、leader 租约 |
| GET/POST | `/job/api/jobs` | 列出 / 新建任务 |
| PATCH/DELETE | `/job/api/jobs/{id}` | 修改（会重算下次执行时间）/ 删除任务 |
| POST | `/job/api/jobs/{id}/run` | 立即执行一次（同步返回结果，请求体作为 `{{var}}` 注入） |
| POST | `/job/api/jobs/by-name/{name}/run` | 按任务名立即执行（ZebraAlert 的 playbook 用这条，请求体作为 `{{var}}` 注入） |
| GET | `/job/api/jobs/{id}/runs` | 该任务的执行记录 |
| GET | `/job/api/runs` | 全局最近执行记录（带任务名） |
| POST | `/job/api/tick` | 手动跑一次调度（会走选主与抢占） |
| POST | `/job/api/risk/preview` | 评估 `steps[]` 风险分与最低审批人数（前端表单实时提示） |
| GET | `/job/api/approvals` | 审批列表（默认 `status=pending` 查 `v_pending_approvals`，支持 `approved\|rejected\|expired`） |
| POST | `/job/api/approvals/{id}/decide` | 提交审批投票（同人重投返 409；单票否决即中止；凑够票数自动恢复执行） |
| GET/PUT | `/job/api/approval-rules` | 列出 / 新建或覆盖业务域审批路由规则 |
| DELETE | `/job/api/approval-rules/{name}` | 按规则名删除业务域审批路由规则 |
| POST | `/job/api/approval-rules/preview` | 试算某步骤会命中哪条审批路由规则与审批人名单 |

### 示例：每 3 秒探一次告警平台健康

```bash
curl -X POST localhost:4128/job/api/jobs -H 'Content-Type: application/json' -d '{
  "name": "alert-health-ping", "kind": "interval", "interval_s": 3,
  "target_type": "http", "target": "http://127.0.0.1:4127/health", "method": "GET",
  "timeout_s": 5, "severity": "P2", "notify_alert": false, "concurrency": "allow"
}'
```

### 示例：每天 3 点清理告警数据

```bash
curl -X POST localhost:4128/job/api/jobs -H 'Content-Type: application/json' -d '{
  "name": "alert-prune-daily", "kind": "cron", "cron": "0 3 * * *",
  "target_type": "internal", "target": "alert.prune", "body": {"days": 30},
  "severity": "P2", "notify_alert": true
}'
```

## 🚀 运行

```bash
# 建库（一次性）
docker exec zebra-pg psql -U zebra -d postgres -c "CREATE DATABASE zebra_job;"

# 起服务（本机 4128）
export ZEBRA_JOB_DSN="postgresql://zebra:<pwd>@127.0.0.1:15432/zebra_job"
export ZEBRA_JOB_AUTOINIT=1
export ZEBRA_JOB_INSTANCE="job-a"        # 多副本时必须各不一样
python -m uvicorn app.main:app --host 127.0.0.1 --port 4128
```

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `ZEBRA_JOB_DSN` | 本机 zebra_job | 主库 |
| `ZEBRA_JOB_TICK` | 5 | 调度扫描间隔（秒） |
| `ZEBRA_JOB_LEADER_TTL` | 15 | 选主租约（秒），宕机后最多这么久被接管 |
| `ZEBRA_JOB_INSTANCE` | 主机名-pid | 实例标识，多副本必须唯一 |
| `ZEBRA_JOB_MISFIRE_GRACE` | 120 | 迟多少秒算 misfire |
| `ZEBRA_JOB_WORKERS` | 8 | 线程池大小 |
| `ZEBRA_JOB_ALERT_URL` | `http://127.0.0.1:4127` | 失败信号送去哪（ZebraAlert） |
| `ZEBRA_JOB_ALERT_TOKEN` | 空 | ZebraAlert 入站令牌 |
| `ZEBRA_JOB_AUTOINIT` | 0 | 置 `1` 时启动自动执行 Alembic/SQL 建表，并幂等补建 3 条每日 TTL 清理任务（`alert.prune-daily` / `jobruns.prune-daily` / `approvals.prune-daily`） |
| `ZEBRA_JOB_SEED_DEMO` | 0 | 置 `1`（且须同时开启 `ZEBRA_JOB_AUTOINIT=1`）时，若库内尚无任务则自动种入 3 条演示标准任务（`alert.probe.tick` / `alert.escalate` / `alert.digest-daily`） |

## 📦 内建任务

| target | 作用 | 说明 |
|---|---|---|
| `noop` | 空任务 | 验证调度链路 |
| `alert.prune` | 调 ZebraAlert `POST /alert/api/maintenance/prune?days=N` | 清理已恢复告警/事件/通知/探测记录（默认 `days=30`） |
| `alert.stale` | 调 ZebraAlert `POST /alert/api/maintenance/stale?hours=72&force=true&dry=false&kinds=job_failure,probe` | 陈旧机器告警（`job_failure` / `probe`）自动判死，避免事件长期无法自动关闭 |
| `jobruns.prune` | 清理终态 `job_runs` 历史记录（同时清理同窗口前的非 pending `job_approvals`） | 代码与默认每日任务均为 `days=30`（保留 `running` / `blocked`） |
| `approvals.prune` | 专门清理终态 `job_approvals`（`approved` / `rejected` / `expired`） | 代码函数默认 `days=30`；`_seed_ttl_jobs()` 补建的 `approvals.prune-daily` 显式传 `{"days": 90}`（注：若同时启用 `jobruns.prune-daily` 的 30 天窗口，超 30 天的非 pending 审批单也会被其一并回收） |

## 📋 平台标准任务（调度收编）

原本散在 ZebraAlert 里的定时线程（探测 tick 5s、升级扫描 30s）及日常维护作业统一收编为 ZebraJob 任务，
`ZEBRA_ALERT_INTERNAL_SCHED=0` 关掉内置线程，执行历史统一落在 `job_runs`。

```bash
python scripts/bootstrap_platform_jobs.py http://127.0.0.1:4128   # 幂等注册 7 个标准任务，已存在的自动跳过
```

| 任务 | 频率 | 目标 |
|---|---|---|
| `alert.probe.tick` | 5s | HTTP `POST /alert/api/probes/tick`（执行到期探测目标） |
| `alert.escalate` | 30s | HTTP `POST /alert/api/escalate/run?minutes=10`（P0 未确认升级） |
| `alert.prune-daily` | 每天 03:00 | 内建 `alert.prune`（`days=30`，清理已恢复告警/事件/通知/探测记录） |
| `alert.stale-daily` | 每天 03:20 | 内建 `alert.stale`（`hours=72, kinds=job_failure,probe`，陈旧机器告警判死） |
| `jobruns.prune-daily` | 每天 03:30 | 内建 `jobruns.prune`（`days=30`，清理本服务历史执行与非 pending 审批记录） |
| `alert.digest-daily` | 每天 09:00 | HTTP `POST /alert/api/digest/send?hours=24`（推送每日 P2 与抖动告警摘要） |
| `alert.health.ping` | 60s | HTTP `GET /health`（探活 ZebraAlert `:4127/health`，故障回落成告警） |

**为什么值得收编**：线程版调度「这一轮跑没跑、跑了多久、失败几次」在日志里翻；
收编后每次执行都是一行 `job_runs`，带实例、attempt、耗时、输出。
另外探测 tick 从「服务自己起线程」变成「外部驱动」，重启 ZebraAlert 不会再出现
「线程没起来但服务看着是健康的」这种假象。

## 🧩 任务编排（顺序步骤）

一个任务可以有 `steps`：非空时按顺序执行，忽略 `target`。每步可带 `verify`，
用一次检查确认「动作做了」并且「效果达成了」。

```bash
curl -X POST localhost:4128/job/api/jobs -H 'Content-Type: application/json' -d '{
  "name": "nightly-check", "kind": "cron", "cron": "0 2 * * *",
  "target_type": "http", "target": "", "timeout_s": 10, "severity": "P1",
  "steps": [
    {"name": "1-探活", "target": "http://127.0.0.1:4127/health", "method": "GET"},
    {"name": "2-清理", "target": "http://127.0.0.1:4127/alert/api/maintenance/prune?days=30", "method": "POST",
     "verify": {"url": "http://127.0.0.1:4127/health", "expect_status": 200}},
    {"name": "3-汇总", "target": "http://127.0.0.1:4127/alert/api/stats", "method": "GET"}
  ]
}'
```

| 字段 | 说明 |
|---|---|
| `name` | 步骤名（出现在执行记录里） |
| `target` / `method` / `headers` / `body` | 这一步要打的请求 |
| `expect_status` | 期望状态码（默认 2xx） |
| `verify` | 动作之后再做一次检查：`{url, expect_status, contains}`，不通过则算这一步失败 |
| `on_failure` | `stop`（默认，中止后续）或 `continue` |

**三条硬规则**：

1. **默认 fail-fast**：前一步失败，后续步骤记 `skipped` 并注明「前序步骤失败，未执行」。
   「失败了还继续往下走」是自动化事故的头号来源（扩容失败还继续摘流量）。
2. **动作成功 ≠ 效果达成**：只判 HTTP 200 不够，重要步骤要带 `verify`。
   实测：一个返回 200 的动作，验证期望 500 → 记为「验证失败 HTTP 200」。
3. **人工审批必须挂起留痕**：高危步骤前穿插 `type: "approval"` 节点，按受保护步骤自动计算风险定档与业务域审批人，未集齐票数前编排挂起并持久化上下文参数，严禁绕过。

## 🧭 审批按业务域路由

审批原来只记「谁批的」，不判断「谁该批」——P0 删库的审批，任何有权限的人都点得下去，
包括不知道这个库干什么的人。

```json
{"name":"db-prod-delete","priority":10,
 "match":{"host":"db.internal","method":"DELETE"},
 "approvers":["大明"],"min_approvals":2}
```

- **匹配条件是全 AND**：`host` / `method` / `job_name`（支持 `*`）/ `keyword`（任务名+步骤名+地址里包含）。
  空条件不会被保存——一条空规则会吞掉全部审批。
- **priority 小的先匹配，命中即停**。
- **审批人只能是名单里的**（`*` 或空 = 不限）。不做超管绕过：绕过一次就等于没路由。
- **人数只能加严**：`max(步骤声明, 风险定档, 规则 min_approvals)`。
- **建单时快照** `approver_group`：事后改规则不改写历史，复盘要看当时谁有资格批。

页面在「任务调度 → 审批路由」，带**试算**：填一个假设的步骤，看它会命中哪条、该谁批。
改完规则先试算，比等真触发再发现归属错了便宜。

## 🔁 步骤级重试

```json
{"steps":[
  {"name":"重启服务","target":"http://...","method":"POST","retries":2,"retry_backoff_s":5},
  {"name":"健康检查","target":"http://.../health","method":"GET"}
]}
```

`retries` 是**这一步**额外尝试的次数（0–5），`retry_backoff_s` 是间隔秒（默认 5，上限 300）。
执行记录里每步多一个 `attempts`，重试过的还有 `attempt_errors`（每次失败的原因）。

三条规则，都是为了别「越重试越糟」：

1. **只重试瞬时故障**：连接失败 / 超时 / 5xx / 429。4xx 是我们把请求写错了，重试一百次也一样。
2. **验证失败不重试**。动作已经成功（已经扩容了 2 个副本），只是状态还没对上；重放会变成 4 个。
3. **和任务级 `max_retries` 不是一回事**：任务级失败后**整单重跑**，多步骤里会把前面已生效的步骤再做一遍。
   多步骤任务请用步骤级；任务级只适合单目标任务。

## 🔀 条件步骤（when）

任何 HTTP 步骤可以带 `when`：先查一次条件，满足才执行；不满足则**跳过本步**（不是失败）。

```json
{
  "name": "2-仅在服务异常时执行",
  "when": {"url": "http://127.0.0.1:4127/health", "expect_status": 500},
  "target": "http://127.0.0.1:4127/alert/api/alert...", "method": "POST"
}
```

| 字段 | 说明 |
|---|---|
| `when.url` | 条件检查地址（GET） |
| `when.expect_status` | 期望状态码（留空 = 2xx） |
| `when.contains` | 响应体需包含的文本（可选） |
| `on_skip` | `continue`（默认，跳过本步继续） / `stop`（中止整个编排） |

**为什么不做表达式引擎**：运维里九成的条件是「某标记还在不在」「接口是不是还没恢复」，
一个 GET + 断言就够。引入表达式语言只会让它难写、难审、难追溯——真需要复杂判断时，
应该把判断逻辑放进被调用的接口里，而不是塞进调度配置。

**三种结局**（都实测过）：

| 情形 | 本步 | 后续 | run |
|---|---|---|---|
| 条件满足 | 正常执行 | 继续 | 按实际结果 |
| 条件不满足 + `on_skip=continue` | `skipped`（原因：条件不满足） | 继续 | `success` |
| 条件不满足 + `on_skip=stop` | `skipped` | 后续全部 `skipped` | `failed` |

## 🏷️ 参数化编排（{{var}}）

步骤里的 `target` / `body` / `headers` / 审批 `prompt` 都支持 `{{var}}` 占位符，
由触发方通过 `POST /job/api/jobs/by-name/{name}/run` 的 body 注入。

```bash
curl -X POST localhost:4128/job/api/jobs/by-name/runbook-param-demo/run \
  -H 'Content-Type: application/json' \
  -d '{"alert_id": 15, "entity_id": "go-demo", "severity": "P0"}'
```

```json
{"name": "1-读这条告警", "target": "http://127.0.0.1:4127/alert/api/alerts/{{alert_id}}", "method": "GET"}
```

| 约束 | 说明 |
|---|---|
| 缺失变量 → 空串 | 宁可 URL 变错（可观察的失败），也不要抛异常中断编排 |
| 参数随 run 记录持久化 | 审批挂起再恢复后 `{{var}}` 仍然有效（存在 `job_runs.detail.params`，踩过一次：恢复后全变空串） |
| 变量只做字符串替换 | 不做表达式求值，避免配置里出现可执行逻辑 |

ZebraAlert 的 playbook 会自动带上：`alert_id` / `alert_name` / `severity` / `service` /
`entity` / `entity_kind` / `entity_id` / `environment` / `signal_kind` / `summary`。

## 🔐 审批的权限边界

审批不是「谁点都算」。权限由平台既有 RBAC + 网关执行：

| URI | 权限点 | 谁能做 |
|---|---|---|
| `GET /job/api/approvals` | `job 查询 approvals` | 基础设施只读(2) / 运维(3) / 高危(4) |
| `POST /job/api/approvals/{id}/decide` | `job 审批 approve/reject` | **仅 基础设施高危(4)** |

实测：

```
role=3(运维)  GET  /job/api/approvals              -> 200
role=3(运维)  POST /job/api/approvals/12/decide    -> 403 权限不足
role=4(高危)  POST /job/api/approvals/12/decide    -> 200
```

**审批人身份取网关注入的 `X-User-Name` / `X-User-Id`**，不是请求体里的 `actor`：

```
请求体伪造 actor="fake-admin" → 落库 decided_by = zz-risk(939)
```

网关会先剔除客户端传来的同名头再注入，所以这两个头在正常链路里不可伪造。
只有绕过网关直连（本地调试）时才退回请求体里的 actor —— 生产部署必须把所有入口收敛到网关。

## 👥 多级 / 双人审批

审批步骤可声明 `min_approvals`（1–5，默认 1）。**同一人不能重复计票**，任一人否决即刻中止。

```json
{"name": "1-双人确认", "type": "approval", "min_approvals": 2,
 "prompt": "高危操作：清理 {{entity}} 的临时数据，需两人批准", "timeout_minutes": 30}
```

实测（两个不同角色 4 用户，经网关，身份取 `X-User-Name`）：

| 场景 | 结果 |
|---|---|
| A 投第 1 票 | `200 {"status":"pending","votes":1,"need":2,"resume":null}` → 执行**没有**继续 |
| A 再投一次 | `409 你已经投过票，需要另一位审批人` |
| B 投第 2 票 | `200 {"status":"approved","votes":2,"need":2}` → run success |
| A 同意 + B 否决 | `status=rejected` → run failed，后续步骤 `skipped`，两票都留痕 |

**为什么是「单否决权」而不是全票通过才生效**：安全操作的原则是「拦比放容易」——
两人中有一人明确说「先别动」，这时候放行才是错的。反过来要求全票通过，会让
「一个明显错误的操作在三人都点头时才被拦下」，代价太大。

**为什么同一个人不能投两次**：不然「双人审批」只要一个人点两次就破了——这类
规则写在文档里没用，必须写在数据库约束/接口逻辑里。

## ⚖️ 审批人数由风险定档（声明只能加严）

填表的人自己决定「几个人批」，等于把安全等级交给随手一选——总有一天有人把
「删除生产数据」填成 1 人，而那一刻不会有任何报警。所以人数由操作本身算：

| 因素 | 分值 |
|---|---|
| GET / HEAD | 0 |
| POST | +1 |
| PUT / PATCH | +2 |
| DELETE | +3 |
| 目标是生产（prod/prd/生产） | +1 |
| 批量/全量语义（batch/bulk/all/批量/全量） | +1 |
| 内建动作（改平台自身数据） | +2 |

`score ≤1 → 1 人，=2 → 2 人，≥3 → 3 人`；`risk: high|medium|low` 可显式覆盖。
**最终人数 = max(声明值, 风险要求)** —— 声明只能加严，不能放宽。

```
只读 GET        score=0 required=1  ['只读操作']
POST + 批量     score=2 required=2  ['POST 请求 +1', '批量/全量语义']
生产 DELETE     score=4 required=3  ['DELETE 请求 +3', '目标是生产环境']
内建清理        score=2 required=2  ['内建动作，改的是平台自身数据']
```

实测（声明 1 人、受保护步骤是 prod DELETE）：

```
step1 min_approvals_declared=1 → min_approvals=3  risk_raised=true  risk.level=high
zz-a 1 票 → pending 1/3
zz-b 1 票 → pending 2/3
zz-c 1 票 → approved 3/3 → 后续步骤执行 → run success (DELETE 405 命中 expect_status)
```

页面：`POST /job/api/risk/preview` 供表单实时提示（`评分 4 · DELETE 请求 +3、目标是生产环境`），
让人在保存前就看到「这条编排至少 3 人批」。

## ⏰ 审批超时的分级处理

「到期即中止」太粗暴：多数没批不是拒绝，是当事人不在电脑前。所以分两段：

```
pending ──(timeout_minutes 到)──> escalated（发 P1 提醒，进入宽限，仍可批准）
                                   └─(grace 到仍没人批)──> expired（中止执行）
```

| 字段 | 说明 |
|---|---|
| `timeout_minutes` | 到点先升级（默认 60） |
| `on_timeout` | `escalate`（默认，先提醒后宽限）/ `abort`（到点直接中止） |
| `grace_minutes` | 宽限期（默认 15）：这段时间内批准仍然有效 |

实测四条路径：

```
escalate：approval -> pending | escalated=true | grace=true | 超时未审批，已升级提醒
          告警中心收到 ApprovalOverdue P1「审批超时未处理：1-确认（重启 prod-db-01 的数据库）」
宽限内批准：decide approve -> approved，resume success，步骤 1/2 全 success
宽限过期 ：status=expired，run failed，后续步骤 skipped
abort    ：expired | escalated=false | 超时未审批（策略=直接中止）
```

**升级提醒走告警通道而不是只写日志**：日志没人盯，值班看的是告警中心；同一条通道
才能被静默、被升级、被统计。

## 📈 可观测性（Prometheus 指标）

`GET /metrics` 暴露 Prometheus 文本格式指标。代码中**不加鉴权也不做来源 IP 校验**——宿主机运行请绑定 `--host 127.0.0.1`，容器运行请隔离在内部网络由监控栈（VictoriaMetrics）抓取，切勿将端口直接暴露到公网。

- `zebra_http_requests_total{service,method,route,status}` —— `route` 是**路由模板**
  （`/api/users/{id}`），未匹配记 `__unmatched__`；带 ID 的真实路径绝不能当标签（基数爆炸）
- `zebra_http_request_duration_seconds{service,method,route}` —— Histogram

健康检查路径是 `/job/health`（不是 `/health`）。

## 📌 已知限制（诚实清单）

1. **编排是「顺序 + 并发组 + 单步条件 + 审批 + 失败中止」**：并发用「连续同名 `group`」表达，
   没有循环、没有跨步依赖、没有图形化 DAG 编辑器。
2. **cron 只支持 5 段**：不支持秒级、6 段、`L/W/#`。
3. **`replace` 只是标记，不是真杀**：Python 线程无法强杀，只能把旧记录标 `skipped`。
4. **`catch_up` 语义是「立刻补一次」**：不是按历史每个时间点补齐（避免重启后雪崩）。
5. **执行输出截断 4KB**：大日志请落各自系统。
6. **没有任务级配额/租户隔离**：`tenant_id` 字段已占位，未启用。
7. **步骤级重试没有全任务总量上限**：10 步 × `retries=5` 最多会打 60 次请求。
   退避已改成指数（5→10→20→40s，封顶 300s），但总量仍需人估。
8. **审批路由按显示名匹配**：中文名走 HTTP 头有编码风险（`X-User-Name` 需 ASCII），
   生产现在用 ASCII 用户名；将来要支持中文名得改成按工号/ID。
9. **审批记录采用统一全局 TTL**：`prune_approvals()` 代码默认 `days=30`，启动自动补建的 `approvals.prune-daily` 传 `{"days": 90}` 清理终态审批单（`approved` / `rejected` / `expired`），且 `jobruns.prune` 也会顺带清理超期（默认 30 天）的非 pending 审批记录；不支持按业务域分别配置保留时长。


## 🧪 测试

```bash
python -m pytest tests -q      # 35 passed（零数据库依赖，Windows/Linux 开箱即跑）
```

覆盖的是机制而不是接口连通性：5 段 cron 解析（`Asia/Shanghai`）、风险定档（GET 0 / DELETE +3 / 生产 +1 / 批量 +1）、
审批按业务域路由、并发组三条约束（**同名 `group` 必须连续**、组内不放审批节点、组内按原序号归档且已发请求不可撤回）、步骤级重试只在瞬时错误上生效、
并发策略（`forbid` 跳过 / `allow` 允许并发 / `replace` 替代，无排队策略）。
## 🔗 与其它项目的关系

```
ZebraJob（调度）──HTTP──► ZebraAlert（探测 tick / 摘要 / 清理）
            └────HTTP──► ZebraAgent（runbook 触发，P2）
            └────HTTP──► ZebraCICD（定时发布/巡检，P1）

任务失败 ──► POST /alert/api/ingest/generic（signal_kind=job_failure）──► 告警链路
```

## 📄 License

[Apache-2.0](./LICENSE)，署名见 [NOTICE](./NOTICE)。

## 🔗 相关仓库

GitHub [`ZebraOps`](https://github.com/ZebraOps) 组织（11 个公开仓库，Apache-2.0）：

| 仓库 | 角色 |
|---|---|
| [zebraops](https://github.com/ZebraOps/zebraops) | 项目门面 + 平台总文档 + 同步演示栈 |
| [zebra-demo](https://github.com/ZebraOps/zebra-demo) | 一键演示栈源仓（13 容器编排 / 种子 / 验收） |
| [zebra-admin](https://github.com/ZebraOps/zebra-admin) | 前端控制台 |
| [zebra-gateway](https://github.com/ZebraOps/zebra-gateway) | 网关（鉴权 + 反代） |
| [zebra-rbac](https://github.com/ZebraOps/zebra-rbac) | 身份与权限中心 |
| [zebra-cicd](https://github.com/ZebraOps/zebra-cicd) | 发布 / K8s 执行中枢 |
| [zebra-rag](https://github.com/ZebraOps/zebra-rag) | 知识库与检索 |
| [zebra-agent](https://github.com/ZebraOps/zebra-agent) | AI 层：MCP 工具面 + 小马助手 |
| [zebra-alert](https://github.com/ZebraOps/zebra-alert) | 告警接入与响应 |
| [zebra-job](https://github.com/ZebraOps/zebra-job) | 调度与编排（本仓库） |
| [zebra-web](https://github.com/ZebraOps/zebra-web) | 对外官网与系统文档 |
