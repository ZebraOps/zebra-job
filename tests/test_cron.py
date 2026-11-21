"""cron 解析单测（纯函数，不依赖数据库）。"""

from datetime import datetime, timezone
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.cron import Cron, next_run

TZ = "Asia/Shanghai"


def _local(*args) -> datetime:
    from zoneinfo import ZoneInfo

    return datetime(*args, tzinfo=ZoneInfo(TZ))


def test_every_minute():
    c = Cron("* * * * *")
    assert c.match(_local(2026, 11, 21, 9, 30))
    assert c.match(_local(2026, 11, 21, 9, 31))


def test_step_and_range():
    c = Cron("*/15 9-18 * * *")
    assert c.match(_local(2026, 11, 21, 9, 0))
    assert not c.match(_local(2026, 11, 21, 9, 7))
    assert c.match(_local(2026, 11, 21, 18, 45))


def test_weekday_only():
    # 2026-11-21 是周六；2026-11-23 是周一
    c = Cron("0 9 * * 1-5")
    assert not c.match(_local(2026, 11, 21, 9, 0))
    assert c.match(_local(2026, 11, 23, 9, 0))


def test_next_after_respects_timezone():
    start = _local(2026, 11, 21, 9, 7)
    nxt = next_run("30 10 * * *", start, TZ)
    assert (nxt.year, nxt.month, nxt.day, nxt.hour, nxt.minute) == (2026, 11, 21, 10, 30)


def test_sunday_zero_and_seven():
    # 2026-11-22 是周日
    assert Cron("0 8 * * 0").match(_local(2026, 11, 22, 8, 0))
    assert Cron("0 8 * * 7").match(_local(2026, 11, 22, 8, 0))


def test_invalid_expressions():
    for bad in ["* * * *", "60 * * * *", "* 24 * * *", "*/0 * * * *", "5-1 * * * *"]:
        try:
            Cron(bad)
        except ValueError:
            continue
        raise AssertionError(f"应当拒绝: {bad}")
