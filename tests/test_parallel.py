"""并发组：同名 group 的步骤同时打出去，组间仍串行。

测两件容易写错的事：
1. **结果顺序**：并发完成顺序不代表步骤顺序，记录必须按 index 排回去。
2. **失败回路**：组内一步失败，已经打出去的请求收不回来，但后续组必须停。
"""
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from app import runner


# ---------------- 纯函数 ----------------

def test_plan_units_serial_by_default():
    steps = [{"name": "a"}, {"name": "b"}]
    units = runner._plan_units(steps)
    assert [len(u) for u in units] == [1, 1]


def test_plan_units_groups_consecutive_steps():
    steps = [{"name": "a"}, {"name": "b", "group": "g"}, {"name": "c", "group": "g"}, {"name": "d"}]
    units = runner._plan_units(steps)
    assert [len(u) for u in units] == [1, 2, 1]
    assert [i for i, _ in units[1]] == [2, 3]


def test_plan_units_rejects_non_contiguous_group():
    steps = [{"name": "a", "group": "g"}, {"name": "b"}, {"name": "c", "group": "g"}]
    with pytest.raises(ValueError, match="连在一起"):
        runner._plan_units(steps)


def test_plan_units_rejects_approval_inside_group():
    steps = [{"name": "a", "group": "g"}, {"name": "approve", "group": "g", "type": "approval"}]
    with pytest.raises(ValueError, match="审批"):
        runner._plan_units(steps)


def test_backoff_is_exponential_and_capped():
    assert [runner._backoff_seconds(5, n) for n in (1, 2, 3, 4)] == [5, 10, 20, 40]
    assert runner._backoff_seconds(300, 5) == 300      # 封顶
    assert runner._backoff_seconds(0, 3) == 0          # 不重试就不等


# ---------------- 真跑一遍（本地 HTTP 服务） ----------------

class _Slow(BaseHTTPRequestHandler):
    delay = 0.35

    def _handle(self):
        time.sleep(self.delay)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"ok":true}')

    do_GET = _handle      # 步骤默认 method=GET
    do_POST = _handle

    def log_message(self, *args):  # 静音
        pass


@pytest.fixture()
def slow_server():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Slow)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield f"http://127.0.0.1:{srv.server_address[1]}/hook"
    srv.shutdown()


def _job(steps, timeout_s=5):
    return {"id": 1, "timeout_s": timeout_s, "_params": {}, "steps": steps}


def test_group_runs_concurrently(slow_server):
    steps = [{"name": f"s{i}", "target": slow_server, "group": "fan-out"} for i in range(3)]
    started = time.monotonic()
    out = runner._execute_steps(_job(steps))
    elapsed = time.monotonic() - started
    assert out["ok"] is True
    # 串行要 ~1.05s；并发应该接近单步的 0.35s
    assert elapsed < 0.8, f"并发没有生效，耗时 {elapsed:.2f}s"
    assert [r["index"] for r in out["steps"]] == [1, 2, 3]      # 顺序按 index 还原
    assert all(r["group"] == "fan-out" for r in out["steps"])
    assert all(r["duration_ms"] >= 300 for r in out["steps"])


def test_groups_run_in_sequence(slow_server):
    steps = [
        {"name": "a", "target": slow_server, "group": "g1"},
        {"name": "b", "target": slow_server, "group": "g1"},
        {"name": "c", "target": slow_server, "group": "g2"},
    ]
    started = time.monotonic()
    out = runner._execute_steps(_job(steps))
    elapsed = time.monotonic() - started
    assert out["ok"] is True
    assert elapsed >= 0.6          # 两个组串行：至少两轮延迟
    assert [r["index"] for r in out["steps"]] == [1, 2, 3]


def test_group_failure_stops_following_steps(slow_server):
    steps = [
        {"name": "bad", "target": "http://127.0.0.1:9/nope", "group": "g", "retries": 0},
        {"name": "good", "target": slow_server, "group": "g"},
        {"name": "after", "target": slow_server},
    ]
    out = runner._execute_steps(_job(steps))
    assert out["ok"] is False
    assert "并发组" in out["error"]
    statuses = {r["index"]: r["status"] for r in out["steps"]}
    assert statuses[1] == "failed"
    assert statuses[3] == "skipped"      # 后续步骤没有执行


def test_group_failure_can_continue(slow_server):
    steps = [
        {"name": "bad", "target": "http://127.0.0.1:9/nope", "group": "g", "retries": 0, "on_failure": "continue"},
        {"name": "good", "target": slow_server, "group": "g"},
        {"name": "after", "target": slow_server},
    ]
    out = runner._execute_steps(_job(steps))
    assert out["ok"] is True
    assert [r["status"] for r in out["steps"]] == ["failed", "success", "success"]
