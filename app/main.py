"""ZebraJob API + 调度循环。

职责边界（写死在代码里，防止长歪）：
- 只负责「到点触发」，不承载业务逻辑；
- 多副本靠 job_locks 行租约选主，靠 next_run_at 乐观抢占防双跑；
- 错过执行按 job 的 misfire_policy 处理，默认 skip 并留痕。
"""

from __future__ import annotations

import logging
import os
import threading

import httpx
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from . import cron as cron_mod
from . import approval_route, db, risk, runner, store
from .config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("zebrajob")

_stop = threading.Event()
_pool = ThreadPoolExecutor(max_workers=settings.max_workers, thread_name_prefix="job")


# ---------------------------------------------------------------- 调度循环
def _compute_next(job: dict, now: datetime) -> datetime | None:
    kind = job["kind"]
    if kind == "interval":
        return now + timedelta(seconds=int(job["interval_s"]))
    if kind == "cron":
        return cron_mod.next_run(job["cron"], now, job.get("timezone") or "Asia/Shanghai")
    return None  # once


def _notify_approval_escalated(ap: dict, job: dict) -> None:
    """审批超时升级：不改流程状态，只确保「有人知道」。

    走告警通道而不是只写日志：日志没人盯，值班看的是告警中心。
    """
    if not settings.alert_ingest_url:
        return
    payload = {
        "name": f"ApprovalOverdue: {job.get('name') or ap.get('job_id')}",
        "severity": "P1",
        "service": "zebrajob",
        "environment": "",
        "signal_kind": "manual",
        "entity_kind": "job",
        "entity_id": str(job.get("name") or ap.get("job_id")),
        "summary": f"审批超时未处理：{ap.get('step_name')}（{ap.get('prompt') or ''}）",
        "description": f"approval #{ap['id']} 已进入宽限期，至 {ap.get('grace_until')} 前仍可批准；"
                       f"宽限结束将自动中止执行。",
        "status": "firing",
    }
    headers = {}
    if settings.alert_token:
        headers["X-Alert-Token"] = settings.alert_token
    try:
        with httpx.Client(timeout=8) as c:
            r = c.post(f"{settings.alert_ingest_url}/alert/api/ingest/generic", json=payload, headers=headers)
        log.info("审批升级提醒已送告警平台: %s -> %s", ap["id"], r.status_code)
    except Exception as exc:  # noqa: BLE001
        log.warning("送审批升级提醒失败（忽略）: %s", exc)


def scheduler_tick() -> dict:
    if not store.try_become_leader():
        return {"leader": False}

    # 先清理僵尸执行记录（kill -9 留下的 running），否则 forbid 策略会把任务永久卡死
    reaped = store.reap_stale_runs(max(120, settings.tick_seconds * 10))
    # 审批超时两阶段：先升级提醒（还能批），宽限过了才判过期并中止
    phase = store.expire_approvals()
    escalated = phase["escalated"]
    expired_rows = phase["expired"]
    for ap in escalated:
        if str(ap.get("on_timeout") or "escalate") == "abort":
            continue
        job = store.get_job(int(ap["job_id"])) or {}
        log.warning("审批超时升级: approval=%s job=%s step=%s", ap["id"], job.get("name"), ap.get("step_name"))
        _notify_approval_escalated(ap, job)
    for ap in expired_rows:
        job = store.get_job(int(ap["job_id"]))
        if job:
            runner.resume_run({**ap, "status": "expired"})

    now = datetime.now(timezone.utc)
    dispatched, skipped, misfired = [], [], []
    for job in store.due_jobs():
        job_id = int(job["id"])
        scheduled = job["next_run_at"]
        nxt = _compute_next(job, now)
        late = (now - scheduled).total_seconds()

        if late > settings.misfire_grace_seconds and job["misfire_policy"] == "skip":
            store.record_skipped(job_id, scheduled, f"misfire：迟 {int(late)}s 超宽限，按 skip 策略跳过")
            store.set_last_status(job_id, "skipped")
            store.advance(job_id, nxt)
            misfired.append(job["name"])
            continue

        if not store.claim(job_id, scheduled, nxt):  # 另一副本已抢到
            continue
        if job["kind"] == "once":
            store.update_job(job_id, {"enabled": False})
        _pool.submit(runner.execute, job, scheduled)
        dispatched.append(job["name"])

    return {"leader": True, "dispatched": dispatched, "misfired": misfired,
            "reaped": reaped, "approvals_escalated": len(escalated),
            "approvals_expired": len(expired_rows)}


def _loop() -> None:
    log.info("调度循环启动：instance=%s tick=%ss ttl=%ss", settings.instance_id,
             settings.tick_seconds, settings.leader_ttl_seconds)
    while not _stop.wait(settings.tick_seconds):
        try:
            scheduler_tick()
        except Exception as exc:  # noqa: BLE001 —— 调度线程不能死
            log.warning("tick 异常: %s", exc)


def _seed_demo_jobs() -> None:
    """演示栈用：库里没有任务时，建三条标准任务（探测 tick / 升级扫描 / 每日摘要）。

    只在 ZEBRA_JOB_SEED_DEMO=1 时执行，且只在「一条任务都没有」时执行——
    演示栈要的是打开就有东西看，不是每次重启都重复灌。
    """
    if os.getenv("ZEBRA_JOB_SEED_DEMO", "0").strip() not in ("1", "true", "yes"):
        return
    try:
        if store.list_jobs():
            return
        alert = settings.alert_ingest_url.rstrip("/")
        jobs = [
            {"name": "alert.probe.tick", "kind": "interval", "interval_s": 10, "target_type": "http",
             "target": f"{alert}/alert/api/probes/tick", "method": "POST", "timeout_s": 10,
             "concurrency": "forbid", "severity": "P2", "notify_alert": True},
            {"name": "alert.escalate", "kind": "interval", "interval_s": 30, "target_type": "http",
             "target": f"{alert}/alert/api/escalate/run?minutes=10", "method": "POST", "timeout_s": 10,
             "concurrency": "forbid", "severity": "P2", "notify_alert": False},
            {"name": "alert.digest-daily", "kind": "cron", "cron": "0 9 * * *", "target_type": "http",
             "target": f"{alert}/alert/api/digest/send?hours=24", "method": "POST", "timeout_s": 20,
             "concurrency": "forbid", "severity": "P2", "notify_alert": True},
        ]
        now = datetime.now(timezone.utc)
        for body in jobs:
            store.create_job(body, _compute_next(body, now))
        log.info("演示任务已创建：%d 条", len(jobs))
    except Exception as exc:  # noqa: BLE001 —— 种子失败不能挡住启动
        log.warning("演示任务创建失败（忽略）：%s", exc)


def _seed_ttl_jobs() -> None:
    """数据生命周期任务：任何环境下都应该有，所以不挂在演示开关后面。

    三张表会无限增长：告警历史、执行记录、审批记录。各自留 30 天，
    每天凌晨跑一次（错开时间，避免同一分钟三个任务抢同一条 DB 连接）。
    """
    try:
        existing = {j["name"] for j in store.list_jobs()}
        alert = settings.alert_ingest_url.rstrip("/")
        plan = [
            {"name": "alert.prune-daily", "kind": "cron", "cron": "0 3 * * *",
             "target_type": "http", "target": f"{alert}/alert/api/maintenance/prune?days=30",
             "method": "POST", "timeout_s": 60, "severity": "P2", "notify_alert": False},
            {"name": "jobruns.prune-daily", "kind": "cron", "cron": "30 3 * * *",
             "target_type": "internal", "target": "jobruns.prune", "method": "POST",
             "body": {"days": 30}, "timeout_s": 60, "severity": "P2", "notify_alert": False},
            # 审批是审计材料（谁批了哪次生产变更），留得比执行记录久
            {"name": "approvals.prune-daily", "kind": "cron", "cron": "0 4 * * *",
             "target_type": "internal", "target": "approvals.prune", "method": "POST",
             "body": {"days": 90}, "timeout_s": 60, "severity": "P2", "notify_alert": False},
        ]
        now = datetime.now(timezone.utc)
        made = 0
        for body in plan:
            if body["name"] in existing:
                continue
            store.create_job(body, _compute_next(body, now))
            made += 1
        if made:
            log.info("TTL 任务已补建：%d 条", made)
    except Exception as exc:  # noqa: BLE001 —— 种子失败不能挡住启动
        log.warning("TTL 任务补建失败（忽略）：%s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    if settings.autoinit:
        db.init_schema()
        _seed_demo_jobs()
        _seed_ttl_jobs()
    t = threading.Thread(target=_loop, name="zebrajob-scheduler", daemon=True)
    t.start()
    yield
    _stop.set()
    store.release_leader()


app = FastAPI(title="ZebraJob", version="0.1.0", lifespan=lifespan)

# Prometheus 指标（/metrics，仅本机 127.0.0.1 可达）
from .metrics import setup_metrics  # noqa: E402

setup_metrics(app, "zebra-job")


# ---------------------------------------------------------------- 健康与状态
@app.get("/job/health")
def health() -> dict:
    try:
        db.ping()
    except Exception as exc:  # noqa: BLE001
        return JSONResponse(status_code=503, content={"status": "degraded", "db": str(exc)})
    return {"status": "ok", "db": True, "service": "zebrajob", "instance": settings.instance_id}


@app.get("/job/api/status")
def status() -> dict:
    return {"instance": settings.instance_id, "tick_seconds": settings.tick_seconds,
            "leader": store.leader_info(), "workers": settings.max_workers}


@app.get("/job/api/jobs")
def list_jobs() -> dict:
    return {"items": store.list_jobs()}


class JobBody(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    kind: str = Field(pattern="^(cron|interval|once)$")
    cron: str = ""
    interval_s: int = Field(default=60, ge=1, le=86400 * 30)
    timezone: str = "Asia/Shanghai"
    target_type: str = Field(default="http", pattern="^(http|internal)$")
    target: str = ""
    method: str = "POST"
    headers: dict[str, str] = Field(default_factory=dict)
    body: dict[str, Any] = Field(default_factory=dict)
    # 编排模式：非空则按步骤顺序执行，忽略 target
    steps: list[dict[str, Any]] = Field(default_factory=list)
    timeout_s: int = Field(default=60, ge=1, le=3600)
    max_retries: int = Field(default=0, ge=0, le=10)
    retry_backoff_s: int = Field(default=30, ge=0, le=3600)
    concurrency: str = Field(default="forbid", pattern="^(allow|forbid|replace)$")
    misfire_policy: str = Field(default="skip", pattern="^(skip|run_once|catch_up)$")
    severity: str = Field(default="P1", pattern="^(P0|P1|P2)$")
    notify_alert: bool = True
    enabled: bool = True
    owner: str = "platform"


def _validate_steps(body: dict) -> None:
    """保存时就把并发组结构校验掉，别等到第一次调度才发现编排写错了。

    校验规则与 runner._plan_units 一致（那边也会再拦一次，防止绕过 API 直接写库）。
    """
    steps = body.get("steps") or []
    if not steps:
        return
    try:
        runner._plan_units(steps)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def _validate_cron(body: dict) -> None:
    if body.get("kind") == "cron":
        try:
            cron_mod.Cron(body["cron"])
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=f"cron 非法: {exc}") from exc
    if body.get("kind") == "internal" and body.get("target_type") != "internal":
        pass


@app.post("/job/api/jobs", status_code=201)
def create_job(body: JobBody) -> dict:
    data = body.model_dump()
    _validate_cron(data)
    _validate_steps(data)
    if data["kind"] == "interval" and data["interval_s"] < 1:
        raise HTTPException(status_code=400, detail="interval_s 必须 >= 1")
    now = datetime.now(timezone.utc)
    nxt = _compute_next({**data, "id": 0}, now) if data["kind"] != "once" else now
    if store.get_job_by_name(data["name"]):
        raise HTTPException(status_code=409, detail="同名任务已存在")
    return store.create_job(data, nxt)


@app.patch("/job/api/jobs/{job_id}")
def update_job(job_id: int, body: dict[str, Any]) -> dict:
    """局部更新。

    校验必须针对**合并后的完整任务**：只改 steps 的请求里没有 kind，
    以前默认成 "cron" 去校验空 cron，导致「interval 任务改不动」（报 cron 非法）。
    """
    current = store.get_job(job_id)
    if not current:
        raise HTTPException(status_code=404, detail="job not found")
    merged = {**current, **body}
    _validate_cron(merged)
    _validate_steps(merged)
    now = datetime.now(timezone.utc)
    nxt = _compute_next(merged, now) if any(k in body for k in ("kind", "cron", "interval_s", "timezone", "enabled")) else None
    row = store.update_job(job_id, body, nxt)
    if not row:
        raise HTTPException(status_code=404, detail="job not found")
    return row


@app.delete("/job/api/jobs/{job_id}")
def delete_job(job_id: int) -> dict:
    if not store.delete_job(job_id):
        raise HTTPException(status_code=404, detail="job not found")
    return {"ok": True, "id": job_id}


@app.post("/job/api/jobs/{job_id}/run")
def run_now(job_id: int, payload: dict[str, Any] | None = None) -> dict:
    """立即执行。payload 作为 {{var}} 变量传给各步骤（与 by-name 一致）。"""
    job = store.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="job not found")
    return runner.execute(job, datetime.now(timezone.utc), params=payload or {})


@app.post("/job/api/jobs/by-name/{name}/run")
def run_by_name(name: str, payload: dict[str, Any] | None = None) -> dict:
    """按任务名启动（供 ZebraAlert 的 playbook 调用），payload 会写进执行记录。"""
    job = store.get_job_by_name(name)
    if not job:
        raise HTTPException(status_code=404, detail=f"job not found: {name}")
    # payload 会作为 {{var}} 变量注入步骤（target/body/headers/prompt）
    result = runner.execute(job, datetime.now(timezone.utc), params=payload or {})
    return {**result, "job_name": name, "payload": payload or {}}


@app.get("/job/api/jobs/{job_id}/runs")
def job_runs(job_id: int, limit: int = Query(default=20, ge=1, le=200)) -> dict:
    return {"items": store.recent_runs(job_id, limit)}


@app.get("/job/api/runs")
def runs(limit: int = Query(default=50, ge=1, le=500)) -> dict:
    return {"items": store.all_recent_runs(limit)}


# ---------------- 人工审批节点 ----------------
@app.post("/job/api/risk/preview")
def risk_preview(body: dict) -> dict:
    """按步骤评估风险，告诉前端「这条编排的审批最少要几个人」。

    表单里实时调用：让人当场看到「你写的 DELETE 会要求 2 人」，而不是事后被拒。
    """
    steps = body.get("steps") or []
    return risk.assess(steps)


@app.get("/job/api/approvals")
def list_approvals(status: str = Query(default="pending")) -> dict:
    if status == "pending":
        return {"items": store.pending_approvals()}
    with db.conn() as c, c.cursor(cursor_factory=__import__("psycopg2").extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM job_approvals WHERE status=%s ORDER BY requested_at DESC LIMIT 100", (status,))
        return {"items": [dict(r) for r in cur.fetchall()]}


class DecideBody(BaseModel):
    approve: bool
    actor: str = Field(default="ops", max_length=64)
    reason: str = ""


class RuleBody(BaseModel):
    name: str
    priority: int = 100
    enabled: bool = True
    match: dict[str, Any] = {}
    approvers: list[str] = []
    min_approvals: int = 0
    note: str = ""


class RulePreviewBody(BaseModel):
    job_name: str = ""
    target: str = ""
    method: str = "GET"
    step_name: str = ""


@app.get("/job/api/approval-rules")
def list_rules() -> dict:
    rows = store.list_approval_rules()
    return {"items": rows, "count": len(rows)}


@app.put("/job/api/approval-rules")
def save_rule(body: RuleBody) -> dict:
    if not body.name.strip():
        raise HTTPException(status_code=400, detail="规则名不能为空")
    if not (body.match or {}):
        raise HTTPException(status_code=400, detail="匹配条件不能为空（空规则会吞掉全部审批）")
    return store.upsert_approval_rule(body.name.strip(), int(body.priority), body.match,
                                      body.approvers, int(body.min_approvals),
                                      bool(body.enabled), body.note)


@app.delete("/job/api/approval-rules/{name}")
def drop_rule(name: str) -> dict:
    return {"ok": store.delete_approval_rule(name)}


@app.post("/job/api/approval-rules/preview")
def preview_rule(body: RulePreviewBody) -> dict:
    """给一条未来的审批算一下：会命中哪条规则、该谁批。"""
    step = {"target": body.target, "method": body.method, "name": body.step_name}
    job = {"name": body.job_name}
    rule = approval_route.pick(store.list_approval_rules(), step, job)
    return {
        "matched": bool(rule),
        "rule": (rule or {}).get("name") or "",
        "approvers": approval_route.approvers_of(rule),
        "min_approvals": int((rule or {}).get("min_approvals") or 0),
    }


@app.post("/job/api/approvals/{approval_id}/decide")
def decide(approval_id: int, body: DecideBody,
           x_user_name: str | None = Header(default=None),
           x_user_id: str | None = Header(default=None)) -> dict:
    """审批决定。

    身份来源：**优先用网关注入的 X-User-Name**（客户端无法伪造，网关会先剔除同名字段）；
    只有绕过网关直连时才退回请求体里的 actor —— 这种情况仅限本地开发。
    """
    actor = x_user_name or body.actor
    if x_user_id:
        actor = f"{actor}({x_user_id})"

    # 业务域路由：这条审批指定了审批人，就只有名单里的人能投。
    # 不做「超管绕过」——绕过一次就等于没路由；名单里写 "*" 才是不限。
    cur_ap = store.get_approval(approval_id)
    if cur_ap and cur_ap.get("status") == "pending":
        group = cur_ap.get("approver_group") or []
        if not approval_route.allows(group, actor):
            raise HTTPException(
                status_code=403,
                detail=f"这条审批属于「{cur_ap.get('route_name') or '指定域'}」，审批人：{'、'.join(group)}",
            )

    ap = store.decide_approval(approval_id, body.approve, actor, body.reason)
    if not ap:
        raise HTTPException(status_code=409, detail="审批不存在或已被处理")
    if ap.get("duplicate_vote"):
        raise HTTPException(status_code=409, detail="你已经投过票，需要另一位审批人")
    need = int(ap.get("min_approvals") or 1)
    got = len([v for v in (ap.get("votes") or []) if v.get("approve")])
    # 票还没凑够：保持挂起，什么都不执行
    if ap["status"] == "pending":
        return {"ok": True, "approval": {"id": ap["id"], "status": "pending"},
                "votes": got, "need": need, "resume": None}
    # 通过后继续执行；拒绝则把剩余步骤标 skipped
    result = runner.resume_run(ap)
    return {"ok": True, "approval": {"id": ap["id"], "status": ap["status"]},
            "votes": got, "need": need,
            "escalated": bool(ap.get("escalated_at")), "resume": result}


@app.post("/job/api/tick")
def tick_once() -> dict:
    """手动跑一次调度（测试/排障用）：会正常走选主与抢占。"""
    return scheduler_tick()
