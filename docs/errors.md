# 错误码（本仓库）

通用约定（HTTP 语义、信封结构、CORS 空 body 403 等）见 `zebra-ops/docs/errors.md`。以下为本仓库特有：


| 场景 | 返回 | 说明 |
|---|---|---|
| 并发 forbid 且有在跑 | 跳过（200） | `status=skipped reason=concurrency` |
| 审批同人重复投票 | 409 | 需另一位审批人 |
| 审批已过期 | — | 事件落 `expired`，run failed |
| cron/步骤参数错 | 400 | 校验失败 |

> 平台统一错误约定：`zebra-ops/docs/errors.md`。
