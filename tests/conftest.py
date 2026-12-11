from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest


@pytest.fixture
def local_site():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/robots.txt":
                content = b"User-agent: *\nAllow: /\n"
                content_type = "text/plain"
            elif self.path in ("/", "/about"):
                title = "Home" if self.path == "/" else "About"
                links = '<a href="/about">About</a>' if self.path == "/" else ""
                content = f"""<!doctype html><html lang="en"><head><title>{title}</title></head>
                <body><main><h1>{title} documentation</h1><p>This local fixture explains
                reproducible datasets with meaningful content and source attribution.
                It contains enough words for the crawler to extract useful information.</p>
                <p>Пример данных</p>{links}</main></body></html>""".encode("utf-8")
                content_type = "text/html; charset=utf-8"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()
