"""任务执行器：超时、重试、并发策略、失败回路。

一条原则：任务失败本身就是一个**信号**，不是日志。
失败 → POST 到 ZebraAlert 走同一套告警（去重/静默/升级/推送），
恢复 → 发 resolved 关闭它。这样「任务挂了没人知道」不需要另建监控。
"""

from __future__ import annotations

import json
import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import httpx
import psycopg2.extras

from . import approval_route, risk, store
from .config import settings

log = logging.getLogger("zebrajob.runner")

# 步骤里可以用 {{alert_id}} / {{entity_id}} / {{service}} 这类占位符，
# 由触发方（playbook）传进来的 payload 填充。
_VAR = re.compile(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}")


def _render(value, params: dict):
    """把 {{var}} 替换成实际值；缺失的变量替换为空串（宁可 URL 变错也别抛异常中断编排）。"""
    if isinstance(value, str):
        return _VAR.sub(lambda m: str(params.get(m.group(1), "")), value)
    if isinstance(value, dict):
        return {k: _render(v, params) for k, v in value.items()}
    if isinstance(value, list):
        return [_render(v, params) for v in value]
    return value


# ---------------------------------------------------------------- 内建任务


# ---------------------------------------------------------------- 编排：顺序步骤
def _step_http(step: dict, timeout: float, params: dict | None = None) -> tuple[bool, int | None, str, dict]:
    """单步执行：先打 target，再（可选）打 verify 确认效果。"""
    params = params or {}
    url = _render(step.get("target") or "", params)
    method = str(step.get("method") or "GET").upper()
    headers = _render(step.get("headers") or {}, params)
    body = _render(step.get("body") or {}, params)
    out = {"step": step.get("name") or url, "url": url, "method": method}
    with httpx.Client(timeout=timeout, follow_redirects=True) as c:
        if method in ("GET", "DELETE"):
            r = c.request(method, url, headers=headers)
        else:
            r = c.request(method, url, headers={**headers, "Content-Type": "application/json"},
                          content=json.dumps(body, ensure_ascii=False))
    out["status_code"] = r.status_code
    expect = step.get("expect_status")
    ok = (r.status_code == int(expect)) if expect is not None else (200 <= r.status_code < 300)
    if not ok:
        return False, r.status_code, f"HTTP {r.status_code}", out

    verify = step.get("verify") or {}
    if verify.get("url"):
        with httpx.Client(timeout=timeout, follow_redirects=True) as c:
            vr = c.get(verify["url"], headers=verify.get("headers") or {})
        out["verify_status"] = vr.status_code
        vexpect = verify.get("expect_status", 200)
        vok = vr.status_code == int(vexpect) and (not verify.get("contains") or str(verify["contains"]) in vr.text)
        if not vok:
            return False, vr.status_code, f"验证失败 HTTP {vr.status_code}", out
    return True, r.status_code, "", out


def _transient_failure(code: int | None, err: str) -> bool:
    """这次失败是否值得重试。

    只重试「网络抖动 / 5xx / 429」这类瞬时故障；
    4xx 是我们自己把请求写错了，重试一百次也一样——那种应该改配置，不是等它好转。
    验证失败（动作已成功但状态不对）也不算瞬时：重放动作可能造成重复创建/重复扩容。
    """
    if str(err or "").startswith("验证失败"):
        return False
    if code is None:  # 连接失败、超时
        return True
    return int(code) >= 500 or int(code) == 429


def _eval_condition(cond: dict, timeout: float) -> tuple[bool, dict]:
    """条件判定：给一个 URL 和期望（状态码/包含文本），返回是否满足。

    为什么用「查一下再决定」而不是表达式引擎：
    运维场景里 90% 的条件是「某个标记还在不在」「接口是不是还没恢复」，
    一个 GET + 断言就够了；引入表达式语言只会让它难写、难审、难追溯。
    """
    url = cond.get("url") or ""
    if not url:
        return False, {"error": "条件缺少 url"}
    try:
        with httpx.Client(timeout=timeout, follow_redirects=True) as c:
            r = c.get(url, headers=cond.get("headers") or {})
    except Exception as exc:  # noqa: BLE001
        return False, {"error": f"{type(exc).__name__}: {exc}"[:200], "url": url}
    detail = {"url": url, "status_code": r.status_code}
    expect = cond.get("expect_status")
    ok = (r.status_code == int(expect)) if expect is not None else (200 <= r.status_code < 300)
    if ok and cond.get("contains"):
        ok = str(cond["contains"]) in r.text
        detail["contains"] = cond["contains"]
    return ok, detail


MAX_PARALLEL = 4          # 一个并发组最多同时打出去几个请求


def _plan_units(steps: list[dict]) -> list[list[tuple[int, dict]]]:
    """把 steps 切成「执行单元」：默认每步一个单元；连续的同名 group 合成一个并发单元。

    三条约束，都是为了避免「看起来并行、其实不可推理」：
      1. 同名 group 必须连续 —— 中间隔了一个无组步骤，说明作者的心智模型和实际执行不一致。
      2. 并发组里不能放审批节点 —— 审批会让整个 run 挂起，组里其他步骤打完就没人收了。
      3. 组内并发不改变记录顺序：结果一律按 index 排回去。
    """
    units: list[list[tuple[int, dict]]] = []
    seen: set[str] = set()
    i = 0
    while i < len(steps):
        group = str(steps[i].get("group") or "").strip()
        if not group:
            units.append([(i + 1, steps[i])])
            i += 1
            continue
        if group in seen:
            raise ValueError(f"并发组「{group}」的步骤必须连在一起：第 {i + 1} 步之前已经出现过这个组")
        unit: list[tuple[int, dict]] = []
        while i < len(steps) and str(steps[i].get("group") or "").strip() == group:
            unit.append((i + 1, steps[i]))
            i += 1
        if len(unit) > 1 and any(str(x.get("type") or "http") == "approval" for _, x in unit):
            raise ValueError(f"并发组「{group}」里不能有审批步骤：审批要挂起整个任务，并行时无人承接")
        seen.add(group)
        units.append(unit)
    return units


def _backoff_seconds(base: int, attempt: int) -> int:
    """指数退避：base → 2×base → 4×base …，封顶 300s。

    固定间隔在源端「正在恢复」时会持续压着打；指数退避给对端留出恢复窗口。
    """
    if base <= 0:
        return 0
    return min(300, int(base) * (2 ** max(0, attempt - 1)))


def _run_http_step(idx: int, step: dict, params: dict, timeout_s: float) -> dict:
    """跑一个 HTTP 步骤（含重试），返回执行记录。并发组里每步各占一个线程调用它。"""
    max_retries = max(0, min(int(step.get("retries") or 0), 5))
    backoff = max(0, min(int(step.get("retry_backoff_s") or 5), 300))
    attempts = 0
    attempt_errors: list[str] = []
    started = time.monotonic()
    while True:
        attempts += 1
        try:
            ok, code, err, detail = _step_http(step, timeout_s, params)
        except Exception as exc:  # noqa: BLE001
            ok, code, err, detail = False, None, f"{type(exc).__name__}: {exc}"[:300], {"step": step.get("name")}
        if ok or attempts > max_retries or not _transient_failure(code, err):
            break
        attempt_errors.append(err)
        log.warning("步骤重试 step=%s attempt=%s error=%s", idx, attempts, err)
        wait = _backoff_seconds(backoff, attempts)
        if wait:
            time.sleep(wait)

    record = {**detail, "index": idx, "status": "success" if ok else "failed", "error": err,
              "attempts": attempts, "duration_ms": int((time.monotonic() - started) * 1000)}
    if attempt_errors:
        record["attempt_errors"] = attempt_errors
    return record


def _execute_steps(job: dict, run_id: int | None = None, start_index: int = 0,
                   prior: list[dict] | None = None) -> dict:
    """执行 steps。同名 group 的步骤并发，其余按顺序。

    返回 dict：
      ok / code / error / steps / pending_approval(run 挂起时非空)
    """
    steps = job.get("steps") or []
    params = job.get("_params") or {}
    results: list[dict] = list(prior or [])
    timeout_s = float(job["timeout_s"])

    try:
        units = _plan_units(steps)
    except ValueError as exc:
        return {"ok": False, "code": None, "error": str(exc), "steps": results, "pending_approval": None}

    def skip_rest(from_idx: int, reason: str) -> None:
        for offset, rest in enumerate(steps[from_idx - 1:], start=from_idx):
            results.append({"index": offset, "step": rest.get("name") or "?", "status": "skipped",
                            "error": reason})

    for unit in units:
        unit_start = unit[0][0]
        if unit_start <= start_index:
            continue

        # ---------- 单步：保持原来的语义（审批挂起 / 条件跳过 / 失败回路） ----------
        if len(unit) == 1:
            idx, step = unit[0]
            if str(step.get("type") or "http") == "approval":
                if run_id is None:
                    results.append({"index": idx, "step": step.get("name") or f"#{idx}",
                                    "status": "failed", "error": "审批节点必须在有执行记录时使用"})
                    return {"ok": False, "code": None, "error": "审批节点缺少 run_id", "steps": results,
                            "pending_approval": None}
                guarded = steps[idx:]
                ra = risk.assess([x for x in guarded if str(x.get("type") or "http") != "approval"])
                declared = int(step.get("min_approvals") or 1)
                need, raised = risk.effective_approvals(declared, ra["required"])

                route = approval_route.pick(store.list_approval_rules(), step, job)
                approvers = approval_route.approvers_of(route)
                if route and int(route.get("min_approvals") or 0) > 0:
                    need, raised2 = risk.effective_approvals(need, int(route["min_approvals"]))
                    raised = raised or raised2
                approval = store.create_approval(
                    int(job["id"]), run_id, idx, step.get("name") or f"审批 {idx}",
                    _render(step.get("prompt") or "请确认是否继续执行后续步骤", params),
                    int(step.get("timeout_minutes") or 60),
                    need,
                    int(step.get("grace_minutes", 15) or 0),
                    str(step.get("on_timeout") or "escalate"),
                    approver_group=approvers,
                    route_rule_id=(route or {}).get("id"),
                    route_name=(route or {}).get("name") or "",
                )
                results.append({"index": idx, "step": step.get("name") or f"审批 {idx}",
                                "status": "blocked", "approval_id": approval["id"],
                                "prompt": approval["prompt"], "expires_at": str(approval["expires_at"]),
                                "min_approvals": int(approval.get("min_approvals") or 1),
                                "min_approvals_declared": declared,
                                "risk": ra,
                                "risk_raised": raised,
                                "approvers": approvers,
                                "route": (route or {}).get("name") or ""})
                store.set_run_blocked(run_id, {"steps": results, "params": params})
                return {"ok": False, "code": None, "error": "", "steps": results,
                        "pending_approval": approval}

            cond = step.get("when")
            if isinstance(cond, dict) and cond:
                met, cdetail = _eval_condition(cond, timeout_s)
                if not met:
                    results.append({"index": idx, "step": step.get("name") or f"#{idx}", "status": "skipped",
                                    "condition": cdetail, "error": "条件不满足，跳过本步"})
                    if str(step.get("on_skip") or "continue") == "stop":
                        skip_rest(idx + 1, "条件未满足，后续未执行")
                        return {"ok": False, "code": None,
                                "error": f"第 {idx} 步条件不满足，按 on_skip=stop 中止",
                                "steps": results, "pending_approval": None}
                    continue

            if not step.get("target"):
                results.append({"index": idx, "step": step.get("name") or f"#{idx}", "status": "skipped",
                                "error": "缺少 target"})
                return {"ok": False, "code": None, "error": f"第 {idx} 步缺少 target", "steps": results,
                        "pending_approval": None}

            record = _run_http_step(idx, step, params, timeout_s)
            results.append(record)
            if record["status"] != "success":
                if str(step.get("on_failure") or "stop") == "continue":
                    continue
                skip_rest(idx + 1, "前序步骤失败，未执行")
                return {"ok": False, "code": record.get("code"),
                        "error": f"第 {idx} 步失败：{record.get('error')}",
                        "steps": results, "pending_approval": None}
            continue

        # ---------- 并发组：组内同时打，组间串行 ----------
        group_name = str(unit[0][1].get("group") or "").strip()
        runnable: list[tuple[int, dict]] = []
        for idx, step in unit:
            if not step.get("target"):
                results.append({"index": idx, "step": step.get("name") or f"#{idx}", "status": "skipped",
                                "error": "缺少 target"})
                return {"ok": False, "code": None, "error": f"第 {idx} 步缺少 target", "steps": results,
                        "pending_approval": None}
            cond = step.get("when")
            if isinstance(cond, dict) and cond:
                met, cdetail = _eval_condition(cond, timeout_s)
                if not met:
                    results.append({"index": idx, "step": step.get("name") or f"#{idx}", "status": "skipped",
                                    "condition": cdetail, "error": "条件不满足，跳过本步"})
                    continue
            runnable.append((idx, step))

        if runnable:
            group_started = time.monotonic()
            with ThreadPoolExecutor(max_workers=min(MAX_PARALLEL, len(runnable)),
                                    thread_name_prefix=f"job{job.get('id')}-{group_name}") as pool:
                futures = {pool.submit(_run_http_step, idx, step, params, timeout_s): idx
                           for idx, step in runnable}
                finished: list[dict] = []
                for fut in as_completed(futures):
                    try:
                        finished.append(fut.result())
                    except Exception as exc:  # noqa: BLE001
                        finished.append({"index": futures[fut], "step": "?", "status": "failed",
                                         "error": f"{type(exc).__name__}: {exc}"[:300]})
            finished.sort(key=lambda r: int(r.get("index") or 0))
            for rec in finished:
                rec["group"] = group_name
            results.extend(finished)

            failed = [r for r in finished if r.get("status") != "success"]
            if failed:
                # 组内失败：已经打出去的请求没法撤回，只能如实记录；
                # on_failure=continue 的步骤不算硬失败，其余按 fail-fast 处理整组。
                step_by_idx = {i: s for i, s in unit}
                hard = [r for r in failed
                        if str((step_by_idx.get(int(r.get("index") or 0)) or {}).get("on_failure") or "stop") != "continue"]
                if hard:
                    first = hard[0]
                    skip_rest(unit[-1][0] + 1, "并发组内步骤失败，后续未执行")
                    return {"ok": False, "code": first.get("code"),
                            "error": f"并发组「{group_name}」第 {first.get('index')} 步失败：{first.get('error')}",
                            "steps": results, "pending_approval": None}
            log.info("并发组 %s 完成：%s 步，耗时 %dms", group_name, len(finished),
                     int((time.monotonic() - group_started) * 1000))

    return {"ok": True, "code": 200, "error": "", "steps": results, "pending_approval": None}


def resume_run(approval: dict) -> dict:
    """审批通过后从下一步继续执行；拒绝则把剩余步骤标 skipped。"""
    job = store.get_job(int(approval["job_id"]))
    if not job:
        return {"ok": False, "error": "job 已删除"}

    with store.conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM job_runs WHERE id=%s", (approval["run_id"],))
        run = cur.fetchone()
    if not run:
        return {"ok": False, "error": "run 记录不存在"}

    results = list((run["detail"] or {}).get("steps") or [])
    # 审批挂起期间参数必须跟着 run 记录走（存在 detail.params），否则恢复后 {{var}} 全变空串
    job = {**job, "_params": (run["detail"] or {}).get("params") or {}}
    # 把挂起的那一步改写成已决定
    for r in results:
        if r.get("index") == approval["step_index"] and r.get("status") == "blocked":
            if approval["status"] == "approved":
                r["status"] = "success"
            elif approval["status"] == "expired":
                r["status"] = "expired"
            else:
                r["status"] = "rejected"
            r["decided_by"] = approval.get("decided_by") or ""
            r["votes"] = approval.get("votes") or []
            r["decided_at"] = str(approval.get("decided_at") or "")

    if approval["status"] != "approved":
        steps = job.get("steps") or []
        for offset, rest in enumerate(steps[approval["step_index"]:], start=approval["step_index"] + 1):
            results.append({"index": offset, "step": rest.get("name") or "?",
                            "status": "skipped", "error": "审批被拒绝，未执行"})
        if approval.get("status") == "expired":
            err = "审批超时未处理，流程已中止"
        else:
            err = "审批被拒绝：" + (approval.get("reason") or "")
        store.finish_run(run["id"], "failed", None, "", err, {"steps": results})
        store.set_last_status(int(job["id"]), "failed")
        if job.get("notify_alert"):
            _notify_alert(job, "firing", f"任务中止（审批）：{job['name']}", err)
        return {"ok": False, "run_id": run["id"], "status": "failed"}

    outcome = _execute_steps(job, run_id=run["id"], start_index=int(approval["step_index"]), prior=results)
    if outcome["pending_approval"]:
        return {"ok": False, "run_id": run["id"], "status": "blocked"}

    status = "success" if outcome["ok"] else "failed"
    store.finish_run(run["id"], status, outcome["code"], "", outcome["error"], {"steps": outcome["steps"]})
    store.set_last_status(int(job["id"]), status)
    if not outcome["ok"] and job.get("notify_alert"):
        _notify_alert(job, "firing", f"任务失败（审批后）：{job['name']}", outcome["error"])
    return {"ok": outcome["ok"], "run_id": run["id"], "status": status}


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


def _internal_runs_prune(job: dict) -> tuple[bool, int | None, str, dict]:
    """清理本服务的历史执行记录（数据 TTL）。"""
    days = int((job.get("body") or {}).get("days", 30))
    result = store.prune_runs(days)
    return True, None, str(result), result


def _internal_approvals_prune(job: dict) -> tuple[bool, int | None, str, dict]:
    """清理已结束的审批记录（数据 TTL）。"""
    days = int((job.get("body") or {}).get("days", 30))
    result = store.prune_approvals(days)
    return True, None, str(result), result


def _internal_alert_stale(job: dict) -> tuple[bool, int | None, str, dict]:
    """陈旧告警判死（每天）。

    只判死**机器产生**的告警（job_failure / probe）：它们有明确的生命周期，
    长时间没动静就是「这次执行早结束了」。人工与 webhook 进来的不碰——
    那些可能是上游不再重发，不代表问题解决了。
    """
    body = job.get("body") or {}
    hours = int(body.get("hours", 72))
    kinds = str(body.get("kinds") or "job_failure,probe")
    base = str(body.get("alert_url") or settings.alert_ingest_url).rstrip("/")
    with httpx.Client(timeout=float(job["timeout_s"])) as c:
        r = c.post(f"{base}/alert/api/maintenance/stale",
                   params={"hours": hours, "force": "true", "dry": "false", "kinds": kinds})
    ok = r.status_code == 200
    return ok, r.status_code, r.text[:500], {"hours": hours, "kinds": kinds}


INTERNAL_TASKS = {
    "noop": _internal_noop,
    "alert.stale": _internal_alert_stale,
    "approvals.prune": _internal_approvals_prune,
    "alert.prune": _internal_alert_prune,
    "jobruns.prune": _internal_runs_prune,
}


# ---------------------------------------------------------------- 编排：顺序步骤
def _step_http(step: dict, timeout: float, params: dict | None = None) -> tuple[bool, int | None, str, dict]:
    """单步执行：先打 target，再（可选）打 verify 确认效果。"""
    params = params or {}
    url = _render(step.get("target") or "", params)
    method = str(step.get("method") or "GET").upper()
    headers = _render(step.get("headers") or {}, params)
    body = _render(step.get("body") or {}, params)
    out = {"step": step.get("name") or url, "url": url, "method": method}
    with httpx.Client(timeout=timeout, follow_redirects=True) as c:
        if method in ("GET", "DELETE"):
            r = c.request(method, url, headers=headers)
        else:
            r = c.request(method, url, headers={**headers, "Content-Type": "application/json"},
                          content=json.dumps(body, ensure_ascii=False))
    out["status_code"] = r.status_code
    expect = step.get("expect_status")
    ok = (r.status_code == int(expect)) if expect is not None else (200 <= r.status_code < 300)
    if not ok:
        return False, r.status_code, f"HTTP {r.status_code}", out

    verify = step.get("verify") or {}
    if verify.get("url"):
        with httpx.Client(timeout=timeout, follow_redirects=True) as c:
            vr = c.get(verify["url"], headers=verify.get("headers") or {})
        out["verify_status"] = vr.status_code
        vexpect = verify.get("expect_status", 200)
        vok = vr.status_code == int(vexpect) and (not verify.get("contains") or str(verify["contains"]) in vr.text)
        if not vok:
            return False, vr.status_code, f"验证失败 HTTP {vr.status_code}", out
    return True, r.status_code, "", out


def _run_http(job: dict, params: dict | None = None) -> tuple[bool, int | None, str, dict]:
    """单目标任务的执行（非编排模式）。

    注意：这个函数曾被脚本删代码时误删过，导致所有 HTTP 任务报 NameError，
    表现是「任务每分钟都在失败但页面不显眼」——删函数后必须跑一次真实调度验证。
    """
    params = params or {}
    url = _render(job["target"], params)
    method = (job.get("method") or "POST").upper()
    headers = _render(job.get("headers") or {}, params)
    body = _render(job.get("body") or {}, params)
    with httpx.Client(timeout=float(job["timeout_s"]), follow_redirects=True) as c:
        if method in ("GET", "DELETE"):
            r = c.request(method, url, headers=headers)
        else:
            r = c.request(method, url, headers={**headers, "Content-Type": "application/json"},
                          content=json.dumps(body, ensure_ascii=False))
    ok = 200 <= r.status_code < 300
    return ok, r.status_code, r.text[:500], {"url": url, "method": method}


def _execute_once(job: dict, run_id: int | None = None) -> tuple[bool, int | None, str, dict]:
    if job.get("steps"):
        out = _execute_steps(job, run_id=run_id)
        if out["pending_approval"]:
            # 挂起不是失败，也不是成功：由调用方直接返回，不写结束状态
            return (None, None, "__paused__", {"steps": out["steps"],
                                               "approval_id": out["pending_approval"]["id"]})  # type: ignore[return-value]
        return out["ok"], out["code"], out["error"], {"steps": out["steps"]}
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


def execute(job: dict, scheduled_at: datetime | None = None, params: dict | None = None) -> dict:
    """执行一个作业（同步）。params 是触发方传进来的变量（playbook 会带告警上下文）。"""
    job = {**job, "_params": params or {}}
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
            ok, code, output, detail = _execute_once(job, run_id=run_id)  # type: ignore[arg-type]
            if output == "__paused__":
                store.set_last_status(job_id, "blocked")
                return {"job": job["name"], "status": "blocked", "approval_id": detail.get("approval_id")}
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
