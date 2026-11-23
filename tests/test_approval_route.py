"""审批按业务域路由：匹配规则与审批人校验。"""
from app import approval_route as ar

RULES = [
    {"id": 1, "name": "db-prod", "priority": 10, "enabled": True,
     "match": {"host": "db.internal", "method": "DELETE"}, "approvers": ["大明"], "min_approvals": 2},
    {"id": 2, "name": "pg-any", "priority": 50, "enabled": True,
     "match": {"keyword": "pg"}, "approvers": ["小王"], "min_approvals": 0},
    {"id": 3, "name": "off", "priority": 1, "enabled": False,
     "match": {"keyword": "pg"}, "approvers": ["不该命中"], "min_approvals": 0},
    {"id": 4, "name": "empty", "priority": 5, "enabled": True,
     "match": {}, "approvers": ["*"], "min_approvals": 0},
]


def test_priority_order_and_first_hit_wins():
    step = {"target": "http://db.internal/x", "method": "DELETE", "name": "删库"}
    job = {"name": "db-maintain"}
    hit = ar.pick(RULES, step, job)
    assert hit["name"] == "db-prod"


def test_keyword_rule_matches_when_host_does_not():
    step = {"target": "http://app.local/pg/restart", "method": "POST", "name": "重启 pg"}
    assert ar.pick(RULES, step, {"name": "ops"})["name"] == "pg-any"


def test_disabled_and_empty_rules_never_hit():
    step = {"target": "http://nohit/x", "method": "GET", "name": "无关键字"}
    assert ar.pick(RULES, step, {"name": "ops"}) is None


def test_wildcard_allows_anyone():
    assert ar.allows(["*"], "随便谁") is True
    assert ar.allows([], "随便谁") is True


def test_group_restricts_and_strips_employee_id():
    assert ar.allows(["大明"], "大明") is True
    assert ar.allows(["大明"], "大明(1024)") is True   # 网关注入的工号后缀
    assert ar.allows(["大明"], "小王") is False
