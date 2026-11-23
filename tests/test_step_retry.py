"""单步重试的判定规则：只重试瞬时故障。"""
from app.runner import _transient_failure


def test_transient_cases_are_retried():
    assert _transient_failure(None, "ConnectError: connection refused") is True   # 连接失败
    assert _transient_failure(502, "HTTP 502") is True                            # 网关错误
    assert _transient_failure(503, "HTTP 503") is True
    assert _transient_failure(429, "HTTP 429") is True                            # 限流


def test_permanent_cases_are_not_retried():
    assert _transient_failure(400, "HTTP 400") is False                           # 请求写错了
    assert _transient_failure(404, "HTTP 404") is False
    assert _transient_failure(401, "HTTP 401") is False


def test_verify_failure_is_not_retried():
    """动作已成功、只是状态没对上：重放动作可能重复创建/重复扩容。"""
    assert _transient_failure(200, "验证失败 HTTP 200") is False
