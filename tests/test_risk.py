"""风险定档的单元测试：这几条规则决定「审批要几个人」，改错了没人会告警。"""
from app import risk


def test_read_only_needs_one():
    r = risk.assess([{"name": "查", "target": "http://x/health", "method": "GET"}])
    assert r["required"] == 1 and r["level"] == "low"


def test_prod_delete_needs_three():
    r = risk.assess([{"name": "删", "target": "http://prod-api/cleanup", "method": "DELETE"}])
    assert r["score"] == 4 and r["required"] == 3 and r["level"] == "high"


def test_batch_post_needs_two():
    r = risk.assess([{"name": "批量重启", "target": "http://api/batch/restart", "method": "POST"}])
    assert r["required"] == 2 and r["level"] == "medium"


def test_internal_action_counts_as_write():
    r = risk.assess([{"name": "清库", "target_type": "internal", "target": "jobruns.prune"}])
    assert r["score"] >= 2


def test_approval_steps_are_not_scored():
    r = risk.assess([
        {"name": "确认", "type": "approval", "min_approvals": 1},
        {"name": "删", "target": "http://x/y", "method": "DELETE"},
    ])
    # 审批步骤自己不产生分数，也不出现在原因明细里
    assert len(r["steps"]) == 1
    assert r["score"] == 3


def test_declared_can_only_get_stricter():
    # 声明 1 人但风险要求 3 人 → 实际 3 人
    need, raised = risk.effective_approvals(1, 3)
    assert need == 3 and raised is True
    # 声明 3 人但风险只要 1 人 → 保留 3 人
    need2, raised2 = risk.effective_approvals(3, 1)
    assert need2 == 3 and raised2 is False


def test_explicit_risk_overrides():
    r = risk.assess([{"name": "特殊", "target": "http://x", "method": "GET", "risk": "high"}])
    assert r["required"] == 3
