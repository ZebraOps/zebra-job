"""注册平台标准任务（幂等）。

把原本散在各服务里的定时线程收编成 ZebraJob 的任务：
    alert.probe.tick   5s   → ZebraAlert 执行到期探测目标
    alert.escalate     30s  → ZebraAlert 扫描 P0 未确认并升级
    alert.prune        03:00 每天 → 清理已恢复告警与执行记录
    self.health.ping   60s  → 自检 ZebraAlert 健康（闭环但低噪）

用法：
    python scripts/bootstrap_platform_jobs.py [base_url]
默认 http://127.0.0.1:4128
已存在同名任务则跳过（409），可重复执行。
"""

from __future__ import annotations

import sys

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:4128"
ALERT = "http://127.0.0.1:4127"

JOBS = [
    {
        "name": "alert.probe.tick", "kind": "interval", "interval_s": 5,
        "target_type": "http", "target": f"{ALERT}/alert/api/probes/tick", "method": "POST",
        "timeout_s": 15, "severity": "P1", "notify_alert": True, "concurrency": "forbid",
    },
    {
        "name": "alert.escalate", "kind": "interval", "interval_s": 30,
        "target_type": "http", "target": f"{ALERT}/alert/api/escalate/run?minutes=10", "method": "POST",
        "timeout_s": 15, "severity": "P1", "notify_alert": False, "concurrency": "forbid",
    },
    {
        # 陈旧告警判死：只碰 job_failure / probe 这类机器告警，72 小时没动静就判过期。
        # 不判死的话事件永远关不掉（成员一直 firing），「进行中事件」会越积越多。
        "name": "alert.stale-daily", "kind": "cron", "cron": "20 3 * * *",
        "target_type": "internal", "target": "alert.stale",
        "body": {"hours": 72, "kinds": "job_failure,probe"},
        "severity": "P2", "notify_alert": True, "concurrency": "forbid",
    },
    {
        "name": "alert.prune-daily", "kind": "cron", "cron": "0 3 * * *",
        "target_type": "internal", "target": "alert.prune", "body": {"days": 30},
        "severity": "P2", "notify_alert": True, "concurrency": "forbid",
    },
    {
        "name": "jobruns.prune-daily", "kind": "cron", "cron": "30 3 * * *",
        "target_type": "internal", "target": "jobruns.prune", "body": {"days": 30},
        "severity": "P2", "notify_alert": True, "concurrency": "forbid",
    },
    {
        "name": "alert.digest-daily", "kind": "cron", "cron": "0 9 * * *",
        "target_type": "http", "target": f"{ALERT}/alert/api/digest/send?hours=24", "method": "POST",
        "timeout_s": 20, "severity": "P2", "notify_alert": True, "concurrency": "forbid",
    },
    {
        "name": "alert.health.ping", "kind": "interval", "interval_s": 60,
        "target_type": "http", "target": f"{ALERT}/health", "method": "GET",
        "timeout_s": 5, "severity": "P1", "notify_alert": True, "concurrency": "allow",
    },
]


def main() -> int:
    c = httpx.Client(base_url=BASE, timeout=20)
    existing = {j["name"] for j in c.get("/job/api/jobs").json()["items"]}
    created = skipped = 0
    for job in JOBS:
        if job["name"] in existing:
            print(f"skip（已存在）: {job['name']}")
            skipped += 1
            continue
        r = c.post("/job/api/jobs", json=job)
        if r.status_code == 201:
            print(f"created: {job['name']} (id={r.json()['id']})")
            created += 1
        else:
            print(f"failed: {job['name']} -> {r.status_code} {r.text[:120]}")
    print(f"\n完成：新建 {created}，跳过 {skipped}，共 {len(JOBS)} 个标准任务")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
