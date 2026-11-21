"""任务执行器：超时、重试、并发策略、失败回路。

一条原则：任务失败本身就是一个**信号**，不是日志。
失败 → POST 到 ZebraAlert 走同一套告警（去重/静默/升级/推送），
恢复 → 发 resolved 关闭它。这样「任务挂了没人知道」不需要另建监控。
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone

import httpx

from . import store
from .config import settings

log = logging.getLogger("zebrajob.runner")


# ---------------------------------------------------------------- 内建任务
def _internal_noop(job: dict) -> tuple[bool, int | None, str, dict]:
    return True, None, "noop ok", {}


def _internal_alert_prune(job: dict) -> tuple[bool, int | None, str, dict]:
    """调 ZebraAlert 的维护接口，清理过期数据（P0 的 TTL 落地点）。"""
    days = int((job.get("body") or {}).get("days", 30))
    base = str((job.get("body") or {}).get("alert_url") or settings.alert_ingest_url).rstrip("/")
    with httpx.Client(timeout=float(job["timeout_s"])) as c:
        r = c.post(f"{base}/alert/api/maintenance/prune", params={"days": days})
    ok = r.status_code == 200
    return ok, r.status_code, r.text[:500], {"days": days}


INTERNAL_TASKS = {
    "noop": _internal_noop,
    "alert.prune": _internal_alert_prune,
}


# ---------------------------------------------------------------- 执行
def _run_http(job: dict) -> tuple[bool, int | None, str, dict]:
    url = job["target"]
    method = (job.get("method") or "POST").upper()
    headers = job.get("headers") or {}
    body = job.get("body") or {}
    with httpx.Client(timeout=float(job["timeout_s"])) as c:
        if method in ("GET", "DELETE"):
            r = c.request(method, url, headers=headers)
        else:
            r = c.request(method, url, headers={**headers, "Content-Type": "application/json"},
                          content=json.dumps(body, ensure_ascii=False))
    ok = 200 <= r.status_code < 300
    return ok, r.status_code, r.text[:500], {"url": url, "method": method}


def _execute_once(job: dict) -> tuple[bool, int | None, str, dict]:
    if job["target_type"] == "internal":
        fn = INTERNAL_TASKS.get(job["target"])
        if not fn:
            return False, None, f"未知内建任务: {job['target']}", {}
        return fn(job)
    return _run_http(job)


def _notify_alert(job: dict, kind: str, summary: str, detail: str = "") -> None:
    """把任务失败/恢复送进告警平台。失败不阻断主流程（§7 隔离原则）。"""
    if not settings.alert_ingest_url:
        return
    payload = {
        "name": f"JobFailed: {job['name']}",
        "severity": job.get("severity") or "P1",
        "service": "zebrajob",
        "environment": "",
        "signal_kind": "job_failure",
        "entity_kind": "job",
        "entity_id": job["name"],
        "summary": summary,
        "description": detail[:800],
        "status": kind,
    }
    headers = {}
    if settings.alert_token:
        headers["X-Alert-Token"] = settings.alert_token
    try:
        with httpx.Client(timeout=8) as c:
            r = c.post(f"{settings.alert_ingest_url}/alert/api/ingest/generic", json=payload, headers=headers)
        log.info("任务信号已送告警平台: %s -> %s", job["name"], r.status_code)
    except Exception as exc:  # noqa: BLE001
        log.warning("送告警失败（忽略）: %s", exc)


def execute(job: dict, scheduled_at: datetime | None = None) -> dict:
    """执行一个作业（同步）。调度线程把它扔进线程池，避免长任务卡住 tick。"""
    job_id = int(job["id"])

    # --- 并发策略 ---
    running = store.running_count(job_id)
    if running and job["concurrency"] == "forbid":
        store.record_skipped(job_id, scheduled_at, "concurrency=forbid：上一轮还在运行")
        store.set_last_status(job_id, "skipped")
        return {"job": job["name"], "status": "skipped", "reason": "concurrency"}
    if running and job["concurrency"] == "replace":
        store.interrupt_running(job_id, "concurrency=replace：被新一轮替换")

    attempts = 1 + int(job["max_retries"])
    last_error = ""
    last_code = None
    last_output = ""
    last_detail: dict = {}

    for attempt in range(1, attempts + 1):
        run_id = store.start_run(job_id, scheduled_at, attempt)
        started = time.time()
        try:
            ok, code, output, detail = _execute_once(job)
            last_code, last_output, last_detail = code, output, detail
            if ok:
                store.finish_run(run_id, "success", code, output, "", detail)
                store.set_last_status(job_id, "success")
                # 上一轮是失败，这一轮成功 → 发恢复信号，关掉告警
                if (job.get("last_status") or "") == "failed" and job.get("notify_alert"):
                    _notify_alert(job, "resolved", f"任务恢复：{job['name']}")
                return {"job": job["name"], "status": "success", "attempt": attempt,
                        "status_code": code, "duration_ms": int((time.time() - started) * 1000)}
            last_error = f"HTTP {code}: {output[:300]}" if code else output[:300]
            store.finish_run(run_id, "failed", code, output, last_error, detail)
        except Exception as exc:  # noqa: BLE001
            last_error = f"{type(exc).__name__}: {exc}"[:500]
            store.finish_run(run_id, "failed", None, "", last_error, {})
        if attempt < attempts:
            time.sleep(max(1, int(job["retry_backoff_s"])))

    store.set_last_status(job_id, "failed")
    if job.get("notify_alert"):
        _notify_alert(job, "firing", f"任务失败：{job['name']}（{attempts} 次尝试）", last_error)
    return {"job": job["name"], "status": "failed", "attempts": attempts,
            "status_code": last_code, "error": last_error, "detail": last_detail}
