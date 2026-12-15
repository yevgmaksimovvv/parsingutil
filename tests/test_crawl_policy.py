import asyncio
import json
import socket
import subprocess
import sys
import time
from pathlib import Path
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from types import SimpleNamespace

import pytest

from parsingutil.coordinator import SiteCrawler
from parsingutil.urls import RobotsRules, address_allowed, extract_links, normalize_url_for_deep_crawl, validate_seed
from parsingutil.adapter import HTTPFetcher, _retry_delay


@contextmanager
def site(responses, *, tls_context=None):
    hits = Counter()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.reply(send_body=True)

        def do_HEAD(self):
            self.reply(send_body=False)

        def do_POST(self):
            self.reply(send_body=True)

        def reply(self, send_body):
            hits[self.path] += 1
            entry = responses.get(self.path, (404, {}, b""))
            status, headers, body = entry(self.headers) if callable(entry) else entry
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                if send_body:
                    self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    if tls_context is not None:
        server.socket = tls_context.wrap_socket(server.socket, server_side=True)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        scheme = "https" if tls_context is not None else "http"
        yield f"{scheme}://127.0.0.1:{server.server_port}/", hits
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


@pytest.mark.integration
def test_forbidden_redirect_never_requested(tmp_path):
    with site({"/secret": OK}) as (target, target_hits):
        with site({"/robots.txt": ROBOTS, "/": (302, {"Location": target + "secret"}, b"")}) as (seed, _):
            crawler = SiteCrawler(seed, "fixture", 1, str(tmp_path), "html", 10000, False, allow_local=True)
            try:
                asyncio.run(crawler.crawl())
                assert target_hits["/secret"] == 0
                assert crawler.stats["failed"] == 1
            finally:
                for handler in list(crawler.logger.handlers):
                    crawler.logger.removeHandler(handler)
                    handler.close()


@pytest.fixture(autouse=True)
def fast_fixture(monkeypatch):
    # Exercise the actual network; shorten the conservative pacing for fixtures.
    monkeypatch.setattr("parsingutil.adapter.MIN_REQUEST_INTERVAL", 0.01)


def run_crawl(url, tmp_path, *, max_pages=5, timeout=10000, ignore_robots=False, allow_local=True):
    crawler = SiteCrawler(url, "fixture", max_pages, str(tmp_path), "html",
                          timeout, ignore_robots, allow_local=allow_local)
    try:
        status = asyncio.run(crawler.crawl())
        return crawler, status
    finally:
        for handler in list(crawler.logger.handlers):
            crawler.logger.removeHandler(handler)
            handler.close()


@pytest.mark.parametrize("reference,expected", [
    ("../page#section", "https://example.test/page"),
    ("/a//b?z=2&z=1", "https://example.test/a//b?z=2&z=1"),
    ("a//b", "https://example.test/docs/a//b"),
    ("HTTPS://EXAMPLE.TEST:443/docs/", "https://example.test/docs/"),
    ("//EXAMPLE.TEST:443/a", "https://example.test/a"),
    ("?b=1&a=2", "https://example.test/docs/index?b=1&a=2"),
    ("/a%2Fb", "https://example.test/a%2Fb"),
    ("/кириллица", "https://example.test/%D0%BA%D0%B8%D1%80%D0%B8%D0%BB%D0%BB%D0%B8%D1%86%D0%B0"),
])
def test_url_normalization(reference, expected):
    assert normalize_url_for_deep_crawl(reference, "https://example.test/docs/index") == expected


@pytest.mark.parametrize("url", [
    "file:///etc/passwd", "ftp://example.test/", "javascript:alert(1)",
    "https://user:password@example.test/", "http://example.test:0/",
    "http://example.test:65536/", "http://example.test\\@other.test/",
    "http://example.test/%nothex", "http://example.test/a\nb",
    "http://example.test/?", "http://127.0.0.1/", "http://[::1]/",
    "http://localhost/", "http://169.254.169.254/",
])
def test_invalid_seed(url):
    with pytest.raises(ValueError):
        validate_seed(url)


@pytest.mark.parametrize("address,local,expected", [
    ("127.0.0.1", False, False), ("127.0.0.1", True, True),
    ("::1", False, False), ("::1", True, True),
    ("10.0.0.1", False, False), ("10.0.0.1", True, True),
    ("::ffff:127.0.0.1", False, False), ("169.254.169.254", True, False),
    ("224.0.0.1", True, False), ("8.8.8.8", False, True),
    ("2001:4860:4860::8888", False, True),
])
def test_connection_address_policy(address, local, expected):
    assert address_allowed(address, local) is expected


def test_links_preserve_query_and_path_identities():
    html = """<a href="/page?x=1&y=2">a</a>
        <a href="/page?y=2&x=1">b</a>
        <a href="/page?x=1&y=2#top">duplicate</a>
        <a href="/a//b">slashes</a><a href="/a/b">one slash</a>
        <a href="http://example.test/">different scheme</a>
        <a href="https://example.test:444/">different port</a>
        <a href="file:///tmp/x">unsupported</a>"""
    assert extract_links(SimpleNamespace(html=html), "https://example.test/", "https://example.test") == [
        "https://example.test/page?x=1&y=2", "https://example.test/page?y=2&x=1",
        "https://example.test/a//b", "https://example.test/a/b",
    ]


def test_robots_longest_rule_and_user_agent_groups():
    rules = RobotsRules("""User-agent: *
Disallow: /
User-agent: parsingutil
Disallow: /private
Allow: /private/public
Disallow: /*.pdf$
Disallow: /a%2Fb
Disallow: /caf%C3%A9
User-agent: PARSINGUTIL
Disallow: /other
Allow: /other
""")
    base = "https://example.test"
    assert rules.allows(base + "/public")
    assert not rules.allows(base + "/private")
    assert rules.allows(base + "/private/public")
    assert not rules.allows(base + "/guide.pdf")
    assert rules.allows(base + "/guide.pdf?x=1")
    assert not rules.allows(base + "/a%2Fb")
    assert rules.allows(base + "/a/b")
    assert not rules.allows(base + "/caf%C3%A9")
    assert rules.allows(base + "/other")


@pytest.mark.integration
@pytest.mark.parametrize("robots_status,robots_body,expected_status,expected_hits", [
    (200, b"User-agent: *\nDisallow: /\n", 1, 0),
    (404, b"", 0, 1),
    (503, b"", 1, 0),
    (403, b"", 1, 0),
    (401, b"", 1, 0),
    (429, b"", 1, 0),
])
def test_robots_status(tmp_path, robots_status, robots_body, expected_status, expected_hits):
    with site({"/robots.txt": (robots_status, {}, robots_body), "/": OK}) as (url, hits):
        crawler, status = run_crawl(url, tmp_path)
        assert status == expected_status
        assert hits["/"] == expected_hits
        assert hits["/robots.txt"] == (2 if robots_status in (429, 503) else 1)
        if robots_status == 200:
            assert crawler.stats["skipped_by_robots"] == 1
            assert crawler.stats["attempted"] == 0
        elif robots_status in (503, 403, 401, 429):
            assert crawler.stats["failed"] == 1
            assert crawler.stats["attempted"] == 0


@pytest.mark.integration
def test_same_origin_redirect_checks_robots_before_target(tmp_path):
    rules = (200, {}, b"User-agent: parsingutil\nDisallow: /blocked\n")
    with site({"/robots.txt": rules, "/": (302, {"Location": "/blocked"}, b""), "/blocked": OK}) as (url, hits):
        crawler, status = run_crawl(url, tmp_path)
        assert status == 1
        assert hits["/"] == 1
        assert hits["/blocked"] == 0
        assert hits["/robots.txt"] == 1
        assert crawler.stats["failed"] == 1
        assert crawler.stats["persisted"] == 0


@pytest.mark.integration
def test_safe_redirect_and_relative_links(tmp_path):
    body = b"<html><body><p>Useful content for a reproducible dataset.</p><a href='next'>next</a><a href='next#foo'>dup</a></body></html>"
    with site({"/robots.txt": ROBOTS, "/": (302, {"Location": "/docs/index"}, b""),
               "/docs/index": (200, {"Content-Type": "text/html"}, body), "/docs/next": OK}) as (url, hits):
        crawler, status = run_crawl(url, tmp_path)
        assert status == 0
        assert hits["/docs/index"] == hits["/docs/next"] == 1
        assert set(crawler.registry) == {url, url + "docs/next"}
        assert "URL: " + url + "docs/index" in Path(crawler.registry[url]["path"]).read_text()
        assert crawler.stats["attempted"] == crawler.stats["persisted"] == 2


@pytest.mark.integration
def test_robots_redirect_across_authorities_is_blocked(tmp_path):
    with site({"/rules": (200, {}, b"User-agent: *\nDisallow: /\n")}) as (other, other_hits):
        with site({"/robots.txt": (302, {"Location": other + "rules"}, b""), "/": OK}) as (url, hits):
            crawler, status = run_crawl(url, tmp_path)
            assert status == 1
            assert hits["/"] == 0
            assert other_hits["/rules"] == 0
            assert crawler.stats["failed"] == 1


@pytest.mark.integration
def test_dns_resolved_loopback_blocked_at_socket(tmp_path, monkeypatch):
    with site({"/": OK}) as (local, hits):
        port = int(local.split(":")[-1].strip("/"))
        original = socket.getaddrinfo

        def resolve(host, port, *args, **kwargs):
            if host == "fixture.invalid":
                host = "127.0.0.1"
            return original(host, port, *args, **kwargs)

        monkeypatch.setattr(socket, "getaddrinfo", resolve)
        crawler, status = run_crawl(f"http://fixture.invalid:{port}/", tmp_path,
                                    ignore_robots=True, allow_local=False)
        assert status == 1
        assert hits["/"] == 0
        assert crawler.stats["failed"] == 1


@pytest.mark.integration
@pytest.mark.parametrize("http_status,retry_after,expected_requests", [
    (429, "0", 2), (429, "120", 1), (500, None, 2),
    (503, "0", 2), (304, None, 1), (404, None, 1),
])
def test_http_outcomes(tmp_path, http_status, retry_after, expected_requests):
    headers = {"Retry-After": retry_after} if retry_after is not None else {}
    with site({"/robots.txt": ROBOTS, "/": (http_status, headers, b"")}) as (url, hits):
        crawler, status = run_crawl(url, tmp_path)
        assert status == 1
        assert hits["/"] == expected_requests
        assert crawler.stats["attempted"] == 1
        assert crawler.stats["failed"] == 1
        assert crawler.stats["persisted"] == 0
        assert not Path(crawler.registry_path).exists()


@pytest.mark.integration
def test_retry_after_defers_other_queued_pages(tmp_path):
    root = b"<html><body><p>Useful source content.</p><a href='/busy'>busy</a><a href='/next'>next</a></body></html>"
    with site({"/robots.txt": ROBOTS, "/": (200, {"Content-Type": "text/html"}, root),
               "/busy": (429, {"Retry-After": "120"}, b""), "/next": OK}) as (url, hits):
        crawler, status = run_crawl(url, tmp_path)
        assert status == 1
        assert hits["/busy"] == 1 and hits["/next"] == 0
        assert crawler.stats["persisted"] == 1
        assert crawler.stats["failed"] == 2


@pytest.mark.integration
def test_redirect_loop_is_bounded(tmp_path):
    with site({"/robots.txt": ROBOTS, "/": (302, {"Location": "/again"}, b""),
               "/again": (302, {"Location": "/"}, b"")}) as (url, hits):
        crawler, status = run_crawl(url, tmp_path)
        assert status == 1
        assert hits["/"] == hits["/again"] == 1
        assert crawler.stats["failed"] == 1


@pytest.mark.integration
def test_page_timeout_bounds_retry_wait(tmp_path):
    with site({"/robots.txt": ROBOTS, "/": (429, {"Retry-After": "3"}, b"")}) as (url, hits):
        start = time.monotonic()
        crawler, status = run_crawl(url, tmp_path, timeout=200)
        assert status == 1
        assert hits["/"] == 1
        assert crawler.stats["errors"]["Page timeout"] == 1
        assert time.monotonic() - start < 3


@pytest.mark.integration
def test_fresh_crawl_and_failure_retains_artifact(tmp_path):
    responses = {"/robots.txt": ROBOTS, "/": OK}
    with site(responses) as (url, hits):
        first, status = run_crawl(url, tmp_path)
        assert status == 0
        path = Path(first.registry[url]["path"])
        first_hash = first.registry[url]["hash"]
        responses["/"] = (200, {"Content-Type": "text/html; charset=utf-8"}, HTML.replace(b"Local page", b"Changed page"))
        second, status = run_crawl(url, tmp_path)
        assert status == 0
        assert hits["/"] == 2
        assert "Changed page" in path.read_text(encoding="utf-8")
        assert second.registry[url]["hash"] != first_hash
        last_bytes = path.read_bytes()
        last_registry = Path(second.registry_path).read_bytes()
        responses["/"] = (500, {}, b"")
        third, status = run_crawl(url, tmp_path)
        assert status == 1
        assert hits["/"] == 4
        assert path.read_bytes() == last_bytes
        assert Path(third.registry_path).read_bytes() == last_registry


@pytest.mark.integration
def test_page_budget_counts_robot_skips(tmp_path):
    html = b"<html><body><p>Useful content.</p><a href='/denied'>denied</a><a href='/next'>next</a></body></html>"
    rules = (200, {}, b"User-agent: *\nDisallow: /denied\n")
    with site({"/robots.txt": rules, "/": (200, {"Content-Type": "text/html"}, html),
               "/denied": OK, "/next": OK}) as (url, hits):
        crawler, status = run_crawl(url, tmp_path, max_pages=2)
        assert status == 0
        assert hits["/denied"] == hits["/next"] == 0
        assert crawler.stats["considered"] == 2
        assert crawler.stats["attempted"] == 1
        assert crawler.stats["skipped_by_robots"] == 1
        assert crawler.stats["queue_remaining"] == 1


@pytest.mark.parametrize("args", [
    ["--base-url", "ftp://example.test/"],
    ["--base-url", "https://user:secret@example.test/"],
    ["--base-url", "http://127.0.0.1/"],
    ["--base-url", "https://example.test/", "--max-pages", "0"],
    ["--base-url", "https://example.test/", "--max-pages", "10001"],
    ["--base-url", "https://example.test/", "--page-timeout", "0"],
    ["--base-url", "https://example.test/", "--page-timeout", "301"],
])
def test_cli_validation(args):
    result = subprocess.run([sys.executable, "-c", "from parsingutil.cli import main; main()", *args],
                            capture_output=True, text=True, timeout=15)
    assert result.returncode == 2
    assert "secret" not in result.stderr
    assert "Invalid starting URL" in result.stderr


@pytest.mark.integration
def test_cli_nonzero_and_no_query_token_in_logs(tmp_path):
    with site({"/robots.txt": ROBOTS, "/?token=secret": (404, {}, b"")}) as (url, hits):
        result = subprocess.run(
            [sys.executable, "-c", "from parsingutil.cli import main; main()",
             "--base-url", url + "?token=secret", "--allow-local",
             "--output-dir", str(tmp_path), "--max-pages", "1"],
            capture_output=True, text=True, timeout=20,
        )
        assert result.returncode == 1
        assert hits["/?token=secret"] == 1
        assert "secret" not in result.stdout + result.stderr
        assert "secret" not in next((tmp_path / "logs").glob("*.log")).read_text(encoding="utf-8")


@pytest.mark.browser
def test_playwright_route_redirect_limitation():
    """The upstream route handler cannot enforce every redirect target."""
    from playwright.async_api import async_playwright

    with site({"/target": OK}) as (target, hits):
        with site({"/": (302, {"Location": target + "target"}, b"")}) as (seed, _):
            routed = []

            async def browse():
                async with async_playwright() as playwright:
                    browser = await playwright.chromium.launch(headless=True)
                    context = await browser.new_context(service_workers="block")
                    page = await context.new_page()

                    async def route_request(route):
                        routed.append(route.request.url)
                        if route.request.url.startswith(seed):
                            await route.continue_()
                        else:
                            await route.abort()

                    await page.route("**/*", route_request)
                    await page.goto(seed, wait_until="domcontentloaded")
                    await browser.close()

            asyncio.run(browse())
            assert seed in routed
            assert target + "target" not in routed
            assert hits["/target"] == 1


@pytest.mark.integration
def test_distinct_requested_urls_same_final_document(tmp_path):
    html = b"<html><body><p>Useful data.</p><a href='/one'>one</a><a href='/two'>two</a></body></html>"
    with site({"/robots.txt": ROBOTS, "/": (200, {"Content-Type": "text/html"}, html),
               "/one": (302, {"Location": "/final"}, b""),
               "/two": (302, {"Location": "/final"}, b""), "/final": OK}) as (url, hits):
        crawler, status = run_crawl(url, tmp_path)
        assert status == 0
        assert hits["/final"] == 2
        assert set(crawler.registry) == {url, url + "one", url + "two"}
        assert crawler.registry[url + "one"]["path"] != crawler.registry[url + "two"]["path"]
        for key in ("one", "two"):
            assert "URL: " + url + "final" in Path(crawler.registry[url + key]["path"]).read_text()


@pytest.mark.integration
def test_requested_identity_stable_when_redirect_changes(tmp_path):
    responses = {"/robots.txt": ROBOTS, "/": (302, {"Location": "/first"}, b""),
                 "/first": OK, "/second": OK}
    with site(responses) as (url, hits):
        first, status = run_crawl(url, tmp_path)
        assert status == 0
        previous = first.registry[url]["path"]
        responses["/"] = (302, {"Location": "/second"}, b"")
        second, status = run_crawl(url, tmp_path)
        assert status == 0
        assert set(second.registry) == {url}
        assert second.registry[url]["path"] == previous
        assert "URL: " + url + "second" in Path(previous).read_text()
