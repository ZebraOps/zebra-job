"""数据访问：作业 CRUD、选主、抢占、执行记录。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import psycopg2.extras
from psycopg2.extras import Json

from .config import settings
from .db import conn

LEADER_LOCK = "scheduler-leader"


# ---------------------------------------------------------------- 选主
def try_become_leader() -> bool:
    """行级租约选主：持有者未过期就抢不到；过期立刻可抢（宕机不会被永久占住）。"""
    now = datetime.now(timezone.utc)
    expires = now + timedelta(seconds=settings.leader_ttl_seconds)
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """INSERT INTO job_locks (name, holder, acquired_at, expires_at)
               VALUES (%s, %s, %s, %s)
               ON CONFLICT (name) DO UPDATE
                 SET holder = EXCLUDED.holder, expires_at = EXCLUDED.expires_at,
                     acquired_at = CASE WHEN job_locks.holder = EXCLUDED.holder
                                        THEN job_locks.acquired_at ELSE EXCLUDED.acquired_at END
                 WHERE job_locks.holder = EXCLUDED.holder OR job_locks.expires_at < now()
               RETURNING holder""",
            (LEADER_LOCK, settings.instance_id, now, expires),
        )
        row = cur.fetchone()
        return bool(row and row[0] == settings.instance_id)


def leader_info() -> dict | None:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM job_locks WHERE name=%s", (LEADER_LOCK,))
        row = cur.fetchone()
        return dict(row) if row else None


def release_leader() -> None:
    with conn() as c, c.cursor() as cur:
        cur.execute("DELETE FROM job_locks WHERE name=%s AND holder=%s", (LEADER_LOCK, settings.instance_id))


# ---------------------------------------------------------------- 作业
def list_jobs() -> list[dict]:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM jobs ORDER BY id")
        return [dict(r) for r in cur.fetchall()]


def get_job(job_id: int) -> dict | None:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM jobs WHERE id=%s", (job_id,))
        row = cur.fetchone()
        return dict(row) if row else None


def get_job_by_name(name: str) -> dict | None:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM jobs WHERE name=%s", (name,))
        row = cur.fetchone()
        return dict(row) if row else None


def create_job(body: dict, next_run_at: datetime | None) -> dict:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """INSERT INTO jobs (name, kind, cron, interval_s, timezone, target_type, target, method,
                                 headers, body, steps, timeout_s, max_retries, retry_backoff_s, concurrency,
                                 misfire_policy, severity, notify_alert, enabled, owner, next_run_at)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
               RETURNING *""",
            (body["name"], body["kind"], body.get("cron", ""), body.get("interval_s", 60),
             body.get("timezone", "Asia/Shanghai"), body.get("target_type", "http"), body["target"],
             body.get("method", "POST"), Json(body.get("headers") or {}), Json(body.get("body") or {}),
             Json(body.get("steps") or []), body.get("timeout_s", 60), body.get("max_retries", 0), body.get("retry_backoff_s", 30),
             body.get("concurrency", "forbid"), body.get("misfire_policy", "skip"),
             body.get("severity", "P1"), body.get("notify_alert", True), body.get("enabled", True),
             body.get("owner", "platform"), next_run_at),
        )
        return dict(cur.fetchone())


def update_job(job_id: int, body: dict, next_run_at: datetime | None = None) -> dict | None:
    allowed = ("name", "kind", "cron", "interval_s", "timezone", "target_type", "target", "method",
               "headers", "body", "steps", "timeout_s", "max_retries", "retry_backoff_s", "concurrency",
               "misfire_policy", "severity", "notify_alert", "enabled")
    sets, args = [], []
    for k in allowed:
        if k in body:
            if k in ("headers", "body", "steps"):
                sets.append(f"{k} = %s::jsonb")
                args.append(Json(body[k] or {}))
            else:
                sets.append(f"{k} = %s")
                args.append(body[k])
    if next_run_at is not None:
        sets.append("next_run_at = %s")
        args.append(next_run_at)
    if not sets:
        return get_job(job_id)
    args.append(job_id)
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(f"UPDATE jobs SET {', '.join(sets)}, updated_at=now() WHERE id=%s RETURNING *", args)
        row = cur.fetchone()
        return dict(row) if row else None


def delete_job(job_id: int) -> bool:
    with conn() as c, c.cursor() as cur:
        cur.execute("DELETE FROM jobs WHERE id=%s", (job_id,))
        return cur.rowcount > 0


def due_jobs(limit: int = 50) -> list[dict]:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """SELECT * FROM jobs
               WHERE enabled AND next_run_at IS NOT NULL AND next_run_at <= now()
               ORDER BY next_run_at ASC LIMIT %s""",
            (limit,),
        )
        return [dict(r) for r in cur.fetchall()]


def claim(job_id: int, expected_next: datetime, new_next: datetime) -> bool:
    """乐观抢占：只有 next_run_at 还是我读到的那一版才成功，多副本不会双跑。"""
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """UPDATE jobs SET next_run_at=%s, last_run_at=now(), updated_at=now()
               WHERE id=%s AND next_run_at=%s AND enabled""",
            (new_next, job_id, expected_next),
        )
        return cur.rowcount == 1


def advance(job_id: int, new_next: datetime) -> None:
    with conn() as c, c.cursor() as cur:
        cur.execute("UPDATE jobs SET next_run_at=%s, updated_at=now() WHERE id=%s", (new_next, job_id))


def set_last_status(job_id: int, status: str) -> None:
    with conn() as c, c.cursor() as cur:
        cur.execute("UPDATE jobs SET last_status=%s, updated_at=now() WHERE id=%s", (status, job_id))


# ---------------------------------------------------------------- 执行记录
def start_run(job_id: int, scheduled_at: datetime | None, attempt: int = 1) -> int:
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """INSERT INTO job_runs (job_id, instance_id, scheduled_at, status, attempt)
               VALUES (%s, %s, %s, 'running', %s) RETURNING id""",
            (job_id, settings.instance_id, scheduled_at, attempt),
        )
        return int(cur.fetchone()[0])


def finish_run(run_id: int, status: str, status_code: int | None = None, output: str = "",
               error: str = "", detail: dict | None = None) -> None:
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """UPDATE job_runs
               SET status=%s, finished_at=now(), status_code=%s, output=%s, error=%s,
                   detail=%s::jsonb,
                   duration_ms = EXTRACT(EPOCH FROM (now() - started_at)) * 1000
               WHERE id=%s""",
            (status, status_code, output[:4000], error[:2000], Json(detail or {}), run_id),
        )


def record_skipped(job_id: int, scheduled_at: datetime | None, reason: str) -> None:
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """INSERT INTO job_runs (job_id, instance_id, scheduled_at, status, attempt, error,
                                     finished_at, duration_ms)
               VALUES (%s, %s, %s, 'skipped', 1, %s, now(), 0)""",
            (job_id, settings.instance_id, scheduled_at, reason[:500]),
        )


def running_count(job_id: int) -> int:
    with conn() as c, c.cursor() as cur:
        cur.execute("SELECT count(*) FROM job_runs WHERE job_id=%s AND status='running'", (job_id,))
        return int(cur.fetchone()[0])


def interrupt_running(job_id: int, reason: str) -> None:
    """replace 并发策略：把还在 running 的记录标成 skipped（线程无法强杀，只能标记 + 记录）。"""
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """UPDATE job_runs SET status='skipped', finished_at=now(),
                      error = COALESCE(NULLIF(error,''), %s)
               WHERE job_id=%s AND status='running'""",
            (reason[:500], job_id),
        )


def recent_runs(job_id: int, limit: int = 20) -> list[dict]:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            "SELECT * FROM job_runs WHERE job_id=%s ORDER BY started_at DESC LIMIT %s",
            (job_id, max(1, min(limit, 200))),
        )
        return [dict(r) for r in cur.fetchall()]


def all_recent_runs(limit: int = 50) -> list[dict]:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """SELECT r.*, j.name AS job_name FROM job_runs r JOIN jobs j ON j.id=r.job_id
               ORDER BY r.started_at DESC LIMIT %s""",
            (max(1, min(limit, 500)),),
        )
        return [dict(r) for r in cur.fetchall()]


# ---- 僵尸执行记录清理 ----
def reap_stale_runs(max_age_s: int = 900) -> int:
    """把失联实例留下的 running 记录标记为 timeout。

    为什么必须有：进程被 kill -9 时不会写结束状态，那条 running 会永久占住
    concurrency=forbid 的槽位，导致该任务从此再也不跑（实测踩到过）。
    """
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """UPDATE job_runs
               SET status='timeout', finished_at=now(),
                   error = CASE WHEN error = '' THEN '实例失联：running 超过 %s 秒未结束' ELSE error END
               WHERE status='running' AND started_at < now() - (%s || ' seconds')::interval""",
            (max_age_s, max_age_s),
        )
        return cur.rowcount


# ---------------------------------------------------------------- 审批
def create_approval(job_id: int, run_id: int, step_index: int, step_name: str, prompt: str,
                    timeout_min: int, min_approvals: int = 1,
                    grace_min: int = 15, on_timeout: str = "escalate",
                    approver_group: list[str] | None = None,
                    route_rule_id: int | None = None, route_name: str = "") -> dict:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """INSERT INTO job_approvals
                 (job_id, run_id, step_index, step_name, prompt, expires_at, min_approvals,
                  grace_minutes, on_timeout, approver_group, route_rule_id, route_name)
               VALUES (%s, %s, %s, %s, %s, now() + (%s || ' minutes')::interval, %s, %s, %s,
                       %s::jsonb, %s, %s)
               RETURNING *""",
            (job_id, run_id, step_index, step_name, prompt, max(1, timeout_min),
             max(1, min(5, min_approvals)), max(0, min(1440, grace_min)),
             "escalate" if on_timeout != "abort" else "abort",
             psycopg2.extras.Json(approver_group or []), route_rule_id, (route_name or "")[:80]),
        )
        return dict(cur.fetchone())


def list_approval_rules() -> list[dict]:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM job_approval_rules ORDER BY priority, id")
        return [dict(r) for r in cur.fetchall()]


def upsert_approval_rule(name: str, priority: int, match: dict, approvers: list[str],
                         min_approvals: int = 0, enabled: bool = True, note: str = "") -> dict:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """INSERT INTO job_approval_rules (name, priority, match, approvers, min_approvals, enabled, note)
               VALUES (%s, %s, %s::jsonb, %s::jsonb, %s, %s, %s)
               ON CONFLICT (name) DO UPDATE SET
                 priority=EXCLUDED.priority, match=EXCLUDED.match, approvers=EXCLUDED.approvers,
                 min_approvals=EXCLUDED.min_approvals, enabled=EXCLUDED.enabled,
                 note=EXCLUDED.note, updated_at=now()
               RETURNING *""",
            (name[:80], priority, psycopg2.extras.Json(match or {}),
             psycopg2.extras.Json([str(x)[:64] for x in (approvers or [])]),
             max(0, min(5, min_approvals)), bool(enabled), (note or "")[:200]),
        )
        return dict(cur.fetchone())


def delete_approval_rule(name: str) -> bool:
    with conn() as c, c.cursor() as cur:
        cur.execute("DELETE FROM job_approval_rules WHERE name=%s", (name[:80],))
        return cur.rowcount > 0


def get_approval(approval_id: int) -> dict | None:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM job_approvals WHERE id=%s", (approval_id,))
        row = cur.fetchone()
        return dict(row) if row else None


def pending_approvals() -> list[dict]:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM v_pending_approvals")
        return [dict(r) for r in cur.fetchall()]


def decide_approval(approval_id: int, approve: bool, actor: str, reason: str = "") -> dict | None:
    """记录一票。

    规则：
    - 只有 pending 能投；已结束的返回 None（重复点击不会二次放行）。
    - **同一个人不能重复计票**（否则「双人审批」一个人点两次就破了）。
    - 任何人否决 → 立即 rejected（单否决权）。
    - 同意票达到 min_approvals → approved；否则保持 pending，等下一票。
    """
    actor = actor[:64]
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM job_approvals WHERE id=%s FOR UPDATE", (approval_id,))
        row = cur.fetchone()
        if not row or row["status"] != "pending":
            return None
        votes = list(row.get("votes") or [])
        if any(v.get("actor") == actor for v in votes):
            # 不更新状态，只回报「已经投过」
            out = dict(row)
            out["duplicate_vote"] = True
            return out
        votes.append({"actor": actor, "approve": bool(approve), "reason": reason[:200]})
        need = int(row.get("min_approvals") or 1)
        approves = [v for v in votes if v.get("approve")]

        if not approve:
            status = "rejected"
        elif len(approves) >= need:
            status = "approved"
        else:
            status = "pending"

        cur.execute(
            """UPDATE job_approvals
               SET votes=%s::jsonb,
                   status=%s,
                   decided_by=CASE WHEN %s = 'pending' THEN '' ELSE %s END,
                   decided_at=CASE WHEN %s = 'pending' THEN NULL ELSE now() END,
                   reason=%s
               WHERE id=%s
               RETURNING *""",
            (Json(votes), status, status, actor, status, reason[:500], approval_id),
        )
        return dict(cur.fetchone())


def expire_approvals() -> dict:
    """审批超时的两阶段处理。

    escalate：到点先提醒 + 进入宽限（状态仍是 pending，还能批），返回 `escalated`；
    expire  ：宽限也过了才判过期并中止执行，返回 `expired`。

    分两步的原因：多数「没人批」不是拒绝，是当事人不在电脑前。直接判死既冤枉流程，
    也丢掉这次处置；但一直挂着又会占住 forbid 任务，所以必须有兜底。
    """
    escalated: list[dict] = []
    expired: list[dict] = []
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        # ① 首次超时 → 升级（on_timeout=abort 的走 ② 直接过期，不进宽限）
        cur.execute(
            """UPDATE job_approvals
               SET escalated_at=now(),
                   grace_until=now() + (grace_minutes || ' minutes')::interval,
                   reason='超时未审批，已升级提醒'
               WHERE status='pending' AND expires_at < now() AND escalated_at IS NULL
                 AND on_timeout='escalate'
               RETURNING *"""
        )
        escalated = [dict(r) for r in cur.fetchall()]

        # ② 宽限结束 → 过期
        cur.execute(
            """UPDATE job_approvals
               SET status='expired', decided_at=now(), decided_by='system',
                   reason=CASE WHEN on_timeout='abort'
                               THEN '超时未审批（策略=直接中止）'
                               ELSE '超时未审批（含宽限期）' END
               WHERE status='pending'
                 AND ((on_timeout='abort' AND expires_at < now())
                   OR (grace_until IS NOT NULL AND grace_until < now()))
               RETURNING *"""
        )
        expired = [dict(r) for r in cur.fetchall()]
    return {"escalated": escalated, "expired": expired}


def set_run_blocked(run_id: int, detail: dict) -> None:
    with conn() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE job_runs SET status='blocked', detail=%s::jsonb WHERE id=%s AND status='running'",
            (Json(detail), run_id),
        )


# ---- 执行记录 TTL ----
def prune_approvals(days: int = 30) -> dict:
    """清理已结束的审批记录。

    只删 ended 状态（approved / rejected / expired）——pending 和 escalated 还在等人，
    删了会让人以为「这件事没人管」。
    blocked 的执行记录同理保留（由 prune_runs 负责）。
    """
    days = max(1, int(days))
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """DELETE FROM job_approvals
               WHERE status IN ('approved', 'rejected', 'expired')
                 AND COALESCE(decided_at, requested_at) < now() - (%s || ' days')::interval""",
            (days,),
        )
        n = cur.rowcount
    return {"approvals": n, "days": days}


def prune_runs(days: int = 30) -> dict:
    """清理历史执行记录。保留 running/blocked（还在流程里）与最近 days 天。

    为什么保留 blocked：它代表「等审批的编排」，删了会让人以为流程消失了。
    """
    days = max(1, int(days))
    with conn() as c, c.cursor() as cur:
        cur.execute(
            """DELETE FROM job_runs
               WHERE status IN ('success', 'failed', 'timeout', 'skipped')
                 AND started_at < now() - (%s || ' days')::interval""",
            (days,),
        )
        runs = cur.rowcount
        cur.execute(
            """DELETE FROM job_approvals
               WHERE status <> 'pending' AND requested_at < now() - (%s || ' days')::interval""",
            (days,),
        )
        approvals = cur.rowcount
    return {"job_runs": runs, "job_approvals": approvals, "days": days}
