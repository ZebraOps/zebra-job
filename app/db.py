"""连接池 + schema 初始化。"""

from __future__ import annotations

import logging
import pathlib
import threading
from contextlib import contextmanager

import psycopg2.extras
from psycopg2 import pool as pg_pool

from .config import settings

log = logging.getLogger("zebrajob.db")

_pool: pg_pool.ThreadedConnectionPool | None = None
_lock = threading.Lock()


def _get_pool() -> pg_pool.ThreadedConnectionPool:
    global _pool
    if _pool is None:
        with _lock:
            if _pool is None:
                _pool = pg_pool.ThreadedConnectionPool(1, 20, dsn=settings.dsn)
    return _pool


@contextmanager
def conn():
    pool = _get_pool()
    c = pool.getconn()
    try:
        yield c
        c.commit()
    except Exception:
        c.rollback()
        raise
    finally:
        pool.putconn(c)


def dict_cursor(c):
    return c.cursor(cursor_factory=psycopg2.extras.RealDictCursor)


def init_schema() -> None:
    sql_dir = pathlib.Path(__file__).resolve().parent.parent / "sql"
    files = sorted(sql_dir.glob("*.sql"))
    with conn() as c, c.cursor() as cur:
        for f in files:
            cur.execute(f.read_text(encoding="utf-8"))
    log.info("schema ensured from %s", ", ".join(f.name for f in files))


def ping() -> bool:
    with conn() as c, c.cursor() as cur:
        cur.execute("select 1")
        return cur.fetchone()[0] == 1
