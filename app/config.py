"""配置：默认值面向本机开发栈。"""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, "").strip() or default)
    except ValueError:
        return default


@dataclass
class Settings:
    dsn: str = os.getenv("ZEBRA_JOB_DSN", "postgresql://zebra:zebra@127.0.0.1:15432/zebra_job")
    # 调度循环：每 tick 扫一次到期任务
    tick_seconds: int = _int("ZEBRA_JOB_TICK", 5)
    # 选主租约：谁持有 leader 锁谁调度（多副本安全）
    leader_ttl_seconds: int = _int("ZEBRA_JOB_LEADER_TTL", 15)
    instance_id: str = os.getenv("ZEBRA_JOB_INSTANCE", f"{socket.gethostname()}-{os.getpid()}")
    # 错过执行的宽限：超过 next_run_at + 这个秒数就算 misfire
    misfire_grace_seconds: int = _int("ZEBRA_JOB_MISFIRE_GRACE", 120)
    max_workers: int = _int("ZEBRA_JOB_WORKERS", 8)
    autoinit: bool = os.getenv("ZEBRA_JOB_AUTOINIT", "0").strip() in ("1", "true", "yes")
    # 任务失败后灌进 ZebraAlert 的地址（空 = 不发）
    alert_ingest_url: str = os.getenv("ZEBRA_JOB_ALERT_URL", "http://127.0.0.1:4127").rstrip("/")
    alert_token: str = os.getenv("ZEBRA_JOB_ALERT_TOKEN", "").strip()
    # 入站令牌（仅 P1 开放写接口时需要）
    api_token: str = os.getenv("ZEBRA_JOB_API_TOKEN", "").strip()


settings = Settings()
