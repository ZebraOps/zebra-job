"""Prometheus 指标：/metrics 端点 + HTTP 请求计数/耗时中间件。

统一口径（六个服务一致）：
- zebra_http_requests_total{service,method,route,status}
- zebra_http_request_duration_seconds{service,method,route}（Histogram）
route 用路由模板（如 /api/users/{id}），未匹配到路由记为 __unmatched__，
不把带 ID 的真实路径写进标签，避免基数爆炸。
/metrics 只在本机 127.0.0.1 可达，故意不加鉴权；抓取请求本身不计入指标。
"""
from __future__ import annotations

import time

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.routing import Match
from starlette.types import ASGIApp, Message, Receive, Scope, Send

REQUEST_COUNT = Counter(
    "zebra_http_requests",
    "HTTP 请求总数",
    ["service", "method", "route", "status"],
)
REQUEST_DURATION = Histogram(
    "zebra_http_request_duration_seconds",
    "HTTP 请求耗时（秒）",
    ["service", "method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)

UNMATCHED = "__unmatched__"


def _route_template(scope: Scope) -> str:
    """取命中的路由模板；老版本 starlette（<1.0）不回写 scope["route"]，自己匹配一次。"""
    route = scope.get("route")
    if route is not None:
        return getattr(route, "path", None) or UNMATCHED
    router = scope.get("router")
    for r in getattr(router, "routes", None) or ():
        try:
            match, _ = r.matches(scope)
        except Exception:
            continue
        if match == Match.FULL:
            return getattr(r, "path", None) or UNMATCHED
    return UNMATCHED


class PrometheusMiddleware:
    """纯 ASGI 中间件：不缓冲响应体，SSE / 流式接口不受影响。"""

    def __init__(self, app: ASGIApp, service: str) -> None:
        self.app = app
        self.service = service

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope.get("path") == "/metrics":
            await self.app(scope, receive, send)
            return

        start = time.perf_counter()
        method = scope.get("method", "GET")
        status_code = 500

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            elapsed = time.perf_counter() - start
            route = _route_template(scope)
            REQUEST_COUNT.labels(self.service, method, route, str(status_code)).inc()
            REQUEST_DURATION.labels(self.service, method, route).observe(elapsed)


def setup_metrics(app: FastAPI, service: str) -> None:
    """挂指标中间件并注册 GET /metrics（仅 127.0.0.1 可达，不加鉴权）。"""
    app.add_middleware(PrometheusMiddleware, service=service)

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
