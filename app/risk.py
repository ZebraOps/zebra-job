"""操作风险评分：决定「审批最少要几个人」。

为什么要有这一层：让填表的人自己决定需要几个人批准，等于把安全等级交给随手一选。
总有一天有人把「删除生产数据」填成「1 人」，而那一刻不会有任何报警。

规则（可解释、可争论、不依赖模型）：
- 读操作（GET/HEAD）不计分
- 写操作按方法分级：POST +1，PUT/PATCH +2，DELETE +3
- 目标里出现生产环境特征（prod/prd/生产）再 +1
- 目标里出现批量/全量语义（batch/all/批量）再 +1
- 内建任务（internal）默认 +2：它改的是平台自己的数据
- 显式 `risk: high|medium|low` 可覆盖评分（人工确认为高危时才允许降级）

分数 → 最少审批人数：0-1 → 1，2 → 2，≥3 → 3
最终 min_approvals = max(声明的, 风险要求的)：**声明只能加严，不能放宽**。
"""
from __future__ import annotations

import re

_METHOD_SCORE = {"GET": 0, "HEAD": 0, "OPTIONS": 0, "POST": 1, "PUT": 2, "PATCH": 2, "DELETE": 3}
_PROD_HINTS = re.compile(r"(^|[^a-z])(prod|prd)([^a-z]|$)|生产", re.I)
_BULK_HINTS = re.compile(r"(batch|bulk|all|批量|全量)", re.I)
_EXPLICIT = {"low": 0, "medium": 2, "high": 3}


def _score_step(step: dict) -> tuple[int, list[str]]:
    reasons: list[str] = []
    if str(step.get("type") or "http") == "approval":
        return 0, ["审批步骤本身不计风险"]

    explicit = str(step.get("risk") or "").strip().lower()
    if explicit in _EXPLICIT:
        return _EXPLICIT[explicit], [f"显式声明 risk={explicit}"]

    score = 0
    if str(step.get("target_type") or "") == "internal" or step.get("target_internal"):
        score += 2
        reasons.append("内建动作，改的是平台自身数据")
    method = str(step.get("method") or "GET").upper()
    ms = _METHOD_SCORE.get(method, 2)
    if ms:
        score += ms
        reasons.append(f"{method} 请求 +{ms}")

    target = str(step.get("target") or "")
    if _PROD_HINTS.search(target):
        score += 1
        reasons.append("目标是生产环境")
    if _BULK_HINTS.search(target):
        score += 1
        reasons.append("批量/全量语义")
    if not reasons:
        reasons.append("只读操作")
    return score, reasons


def assess(steps: list[dict]) -> dict:
    """对整条编排评分，并给每个审批步骤算出它「必须挡住多大的风险」。"""
    total = 0
    detail = []
    for idx, st in enumerate(steps, start=1):
        # 审批步骤本身不进明细：它不计风险，出现在原因里只会让提示变吵
        if str(st.get("type") or "http") == "approval":
            continue
        sc, why = _score_step(st)
        total += sc
        detail.append({"index": idx, "name": st.get("name") or f"#{idx}", "score": sc, "reasons": why})

    if total <= 1:
        required = 1
    elif total == 2:
        required = 2
    else:
        required = 3

    level = "high" if required >= 3 else ("medium" if required == 2 else "low")
    return {"score": total, "level": level, "required": required, "steps": detail}


def effective_approvals(declared: int, required: int) -> tuple[int, bool]:
    """返回 (最终人数, 是否被风险上调)。声明只能加严，不能放宽。"""
    declared = max(1, int(declared or 1))
    required = max(1, int(required or 1))
    if declared < required:
        return required, True
    return declared, False
