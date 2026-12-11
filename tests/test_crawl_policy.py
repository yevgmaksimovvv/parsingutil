import asyncio
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from types import SimpleNamespace

import pytest

from parsingutil.coordinator import SiteCrawler
from parsingutil.urls import extract_links, normalize_url_for_deep_crawl


@contextmanager
def site(responses):
    hits = Counter()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            hits[self.path] += 1
            status, headers, body = responses.get(self.path, (404, {}, b""))
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/", hits
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


HTML = b"<html><head><title>Fixture</title></head><body><main><h1>Local page</h1><p>Useful content for a reproducible dataset.</p></main></body></html>"
OK = (200, {"Content-Type": "text/html; charset=utf-8"}, HTML)
ROBOTS = (200, {"Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n")


def test_query_identity():
    base = "https://example.test/"
    assert normalize_url_for_deep_crawl("/page?b=1&a=2", base) != normalize_url_for_deep_crawl("/page?a=2&b=1", base)


def test_same_origin_link_discovery():
    base = "https://example.test/"
    result = SimpleNamespace(links={"internal": [{"href": "http://example.test/path"}]})
    assert extract_links(result, base, "example.test") == []


@pytest.mark.browser
def test_forbidden_redirect_never_requested(tmp_path):
    with site({"/secret": OK}) as (target, target_hits):
        with site({"/robots.txt": ROBOTS, "/": (302, {"Location": target + "secret"}, b"")}) as (seed, _):
            crawler = SiteCrawler(seed, "fixture", 1, str(tmp_path), "html", 10000, False)
            try:
                asyncio.run(crawler.crawl())
                assert target_hits["/secret"] == 0
                assert crawler.stats["failed"] == 1
            finally:
                for handler in list(crawler.logger.handlers):
                    crawler.logger.removeHandler(handler)
                    handler.close()
