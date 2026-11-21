"""5 段 cron 解析（分 时 日 月 周）。

为什么自己写：只支持标准 5 段，几十行够用；引 croniter 只是多一个部署期依赖故障点。
支持 `*`、`*/n`、`a-b`、`a-b/n`、逗号列表；周 0-6（0=周日），同时接受 7。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo


def _dow(dt: datetime) -> int:
    """周几，0=周日（cron 语义），Python 是 0=周一。"""
    return (dt.weekday() + 1) % 7


def _parse_field(expr: str, lo: int, hi: int) -> set[int]:
    out: set[int] = set()
    for part in str(expr).split(","):
        part = part.strip()
        if not part:
            continue
        step = 1
        if "/" in part:
            part, step_s = part.split("/", 1)
            step = int(step_s)
            if step <= 0:
                raise ValueError(f"步长非法: {expr}")
        if part in ("*", "?"):
            start, end = lo, hi
        elif "-" in part:
            a, b = part.split("-", 1)
            start, end = int(a), int(b)
        else:
            start = end = int(part)
            if "/" not in part:
                if not (lo <= start <= hi):
                    raise ValueError(f"越界 {start} 不在 [{lo},{hi}]: {expr}")
                out.add(start)
                continue
        if start > end:
            raise ValueError(f"区间非法: {expr}")
        out.update(range(start, end + 1, step))
    if not out:
        raise ValueError(f"空字段: {expr}")
    for v in out:
        if v < lo or v > hi:
            raise ValueError(f"越界 {v} 不在 [{lo},{hi}]: {expr}")
    return out


class Cron:
    def __init__(self, expr: str):
        fields = str(expr).split()
        if len(fields) != 5:
            raise ValueError("cron 必须是 5 段：分 时 日 月 周")
        self.minutes = _parse_field(fields[0], 0, 59)
        self.hours = _parse_field(fields[1], 0, 23)
        self.days = _parse_field(fields[2], 1, 31)
        self.months = _parse_field(fields[3], 1, 12)
        self.dows = {d % 7 for d in _parse_field(fields[4], 0, 7)}
        self.expr = expr

    def match(self, dt: datetime) -> bool:
        # 标准语义：日 与 周 同时受限时取「或」，只有一个受限时取「与」
        day_restricted = self.days != set(range(1, 32))
        dow_restricted = self.dows != set(range(0, 7))
        if day_restricted and dow_restricted:
            day_ok = dt.day in self.days or _dow(dt) in self.dows
        else:
            day_ok = dt.day in self.days and _dow(dt) in self.dows
        return (
            dt.minute in self.minutes
            and dt.hour in self.hours
            and dt.month in self.months
            and day_ok
        )

    def next_after(self, after: datetime, tz: str = "Asia/Shanghai") -> datetime:
        zone = ZoneInfo(tz)
        base = after if after.tzinfo else after.replace(tzinfo=ZoneInfo("UTC"))
        cur = base.astimezone(zone).replace(second=0, microsecond=0) + timedelta(minutes=1)
        limit = cur + timedelta(days=366)  # 写错的表达式（如 2 月 31 日）不会把进程卡死
        while cur <= limit:
            if self.match(cur):
                return cur.astimezone(base.tzinfo)
            cur += timedelta(minutes=1)
        raise ValueError(f"cron 在一年内无匹配时间: {self.expr}")


def next_run(expr: str, after: datetime, tz: str = "Asia/Shanghai") -> datetime:
    return Cron(expr).next_after(after, tz)
