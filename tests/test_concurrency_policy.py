"""execute() 并发策略与失败通知的单测。

DB 层（claim 的 CAS 乐观抢占、try_become_leader 的行级租约选主）是真 SQL，
其多副本语义需要真 Postgres 集成测试覆盖——单测里 mock 出来只是测 mock 本身，
没有意义。这里只测 runner 的决策逻辑：forbid→跳过、replace→打断后执行、
allow→直接执行、失败→告警。store 与 _execute_once 用 mock 隔离。
"""
from unittest.mock import patch

from app.runner import execute


def _job(**over):
    base = {
        "id": 7, "name": "probe-tick", "concurrency": "forbid",
        "max_retries": 0, "retry_backoff_s": 1, "last_status": "",
        "notify_alert": True, "kind": "http", "target": "http://x",
    }
    base.update(over)
    return base


@patch("app.runner._notify_alert")
@patch("app.runner.time.sleep")
@patch("app.runner._execute_once")
@patch("app.runner.store")
def test_forbid_skips_when_running(store, exec_once, _sleep, notify):
    store.running_count.return_value = 1
    exec_once.return_value = (True, 200, "ok", {})

    res = execute(_job(concurrency="forbid"))

    assert res["status"] == "skipped"
    assert res["reason"] == "concurrency"
    store.record_skipped.assert_called_once()
    store.set_last_status.assert_called_once_with(7, "skipped")
    # 并发 forbid 且有在跑：不应再起 run
    store.start_run.assert_not_called()
    notify.assert_not_called()


@patch("app.runner._notify_alert")
@patch("app.runner.time.sleep")
@patch("app.runner._execute_once")
@patch("app.runner.store")
def test_replace_interrupts_then_runs(store, exec_once, _sleep, notify):
    store.running_count.return_value = 1
    exec_once.return_value = (True, 200, "ok", {})

    res = execute(_job(concurrency="replace"))

    assert res["status"] == "success"
    store.interrupt_running.assert_called_once_with(7, "concurrency=replace：被新一轮替换")
    store.start_run.assert_called_once()
    store.finish_run.assert_called_once()
    store.set_last_status.assert_called_once_with(7, "success")
    notify.assert_not_called()  # 成功且上一轮非 failed → 不发恢复信号


@patch("app.runner._notify_alert")
@patch("app.runner.time.sleep")
@patch("app.runner._execute_once")
@patch("app.runner.store")
def test_allow_runs_when_not_running(store, exec_once, _sleep, notify):
    store.running_count.return_value = 0
    exec_once.return_value = (True, 200, "ok", {})

    res = execute(_job(concurrency="forbid"))

    assert res["status"] == "success"
    store.interrupt_running.assert_not_called()
    store.start_run.assert_called_once()


@patch("app.runner._notify_alert")
@patch("app.runner.time.sleep")
@patch("app.runner._execute_once")
@patch("app.runner.store")
def test_failure_notifies_alert(store, exec_once, _sleep, notify):
    store.running_count.return_value = 0
    exec_once.return_value = (False, 500, "boom", {})

    res = execute(_job(max_retries=0))

    assert res["status"] == "failed"
    assert res["attempts"] == 1
    store.set_last_status.assert_called_once_with(7, "failed")
    store.finish_run.assert_called_once()
    notify.assert_called_once()
    job_arg, kind_arg = notify.call_args.args[0], notify.call_args.args[1]
    assert job_arg["name"] == "probe-tick"
    assert kind_arg == "firing"


@patch("app.runner._notify_alert")
@patch("app.runner.time.sleep")
@patch("app.runner._execute_once")
@patch("app.runner.store")
def test_success_after_failure_sends_resolved(store, exec_once, _sleep, notify):
    """上一轮 failed、本轮成功 → 发 resolved 信号关告警。"""
    store.running_count.return_value = 0
    exec_once.return_value = (True, 200, "ok", {})

    execute(_job(last_status="failed", notify_alert=True))

    notify.assert_called_once()
    assert notify.call_args.args[1] == "resolved"
