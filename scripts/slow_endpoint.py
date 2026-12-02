"""并发组验收用的慢端点：每次请求 sleep DELAY 秒再返回 200。"""
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DELAY = float(sys.argv[1]) if len(sys.argv) > 1 else 1.5
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 4133


class H(BaseHTTPRequestHandler):
    def _ok(self):
        time.sleep(DELAY)
        body = b'{"ok":true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = _ok
    do_POST = _ok

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
