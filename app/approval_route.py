"""审批按业务域路由：谁来批，由「改的是什么东西」决定。

为什么需要：审批只记「谁批的」，不判断「谁该批」，结果 P0 数据库删除的审批
任何有权限的人都点得下去——包括不知道这个库干什么的人。

匹配条件全部给定时是 **AND**；只写一个就只按那个。优先级小的先匹配，命中即停
（和告警路由同一套直觉：一条请求同时命中三条规则，等于三条都没生效）。
"""
from __future__ import annotations

import fnmatch
from urllib.parse import urlparse


def _host(target: str) -> str:
    try:
        return (urlparse(target or "").hostname or "").lower()
    except ValueError:
        return ""


def _match(rule: dict, step: dict, job: dict) -> bool:
    m = rule.get("match") or {}
    if not m:
        return False  # 空条件不匹配任何东西：否则一条空规则会吞掉全部审批

    target = str(step.get("target") or "")
    method = str(step.get("method") or "GET").upper()
    name = str(job.get("name") or "")
    step_name = str(step.get("name") or "")

    if m.get("host"):
        if str(m["host"]).lower() != _host(target):
            return False
    if m.get("method"):
        if str(m["method"]).upper() != method:
            return False
    if m.get("job_name"):
        if not fnmatch.fnmatch(name, str(m["job_name"])):
            return False
    if m.get("keyword"):
        hay = f"{name} {step_name} {target}".lower()
        if str(m["keyword"]).lower() not in hay:
            return False
    return True


def pick(rules: list[dict], step: dict, job: dict) -> dict | None:
    """按 priority 升序找第一条命中的启用规则。"""
    for rule in sorted([r for r in rules if r.get("enabled", True)],
                       key=lambda r: (int(r.get("priority") or 100), int(r.get("id") or 0))):
        if _match(rule, step, job):
            return rule
    return None


def approvers_of(rule: dict | None) -> list[str]:
    if not rule:
        return []
    return [str(x) for x in (rule.get("approvers") or [])]


def allows(group: list[str], actor: str) -> bool:
    """actor 是否在审批人名单里。

    名单为空或含 "*" = 不限（保持旧行为，也允许「这个域谁都行」）。
    比较的是去掉 "(工号)" 后缀的显示名。
    """
    if not group or "*" in group:
        return True
    bare = str(actor or "").split("(")[0].strip()
    return bare in {g.strip() for g in group}
