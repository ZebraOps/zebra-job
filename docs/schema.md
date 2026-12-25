# 数据模型（本仓库）

所属库：`zebra_job`。迁移方式：Alembic。

## 表

| 表 | 说明 |
|---|---|
| `jobs` | 任务定义（cron/interval、策略、`next_run_at`） |
| `job_runs` | 每次执行记录（attempt、状态、耗时、输出、`detail.params`） |
| `job_locks` | 选主租约（多副本安全） |
| `job_approvals` | 审批单（多级/多人/超时状态） |
| `job_approval_rules` | 审批按业务域路由 |
| `v_job_health` | 24h 成功/失败视图（看板） |
| `v_pending_approvals` | 待处理审批单视图（关联任务名与到期/宽限状态） |

## 要点

- 多副本防双跑：`job_locks` 行租约选主 + `next_run_at` 乐观抢占。
- 审批：同人不可重复计票、单否决、风险定档只能加严、超时升级→宽限→中止。


> 平台级数据模型汇总见 `zebraops/docs/data-model.md`。
