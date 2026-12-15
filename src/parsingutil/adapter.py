"""Guarded HTTP acquisition and Crawl4AI extraction without browser networking."""

import asyncio
import codecs
import socket
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import aiohttp
from yarl import URL
from bs4 import UnicodeDammit
from crawl4ai import AsyncWebCrawler, BrowserConfig, CacheMode, CrawlerRunConfig
from crawl4ai import DefaultMarkdownGenerator, PruningContentFilter
from crawl4ai.async_crawler_strategy import AsyncHTTPCrawlerStrategy
from crawl4ai.async_logger import AsyncLogger

from .urls import (
    CRAWLER_USER_AGENT, RobotsRules, address_allowed,
    normalize_url_for_deep_crawl, origin, validate_seed,
)

MAX_REDIRECTS = 5
MAX_BODY_BYTES = 10 * 1024 * 1024
MAX_ROBOTS_BYTES = 512 * 1024
MIN_REQUEST_INTERVAL = 1.0
MAX_RETRY_AFTER = 30.0
REDIRECTS = {301, 302, 303, 307, 308}
MAX_PAGE_REQUESTS = 128
MAX_PAGE_BYTES = 64 * 1024 * 1024
MAX_RUN_REQUESTS = 20000
MAX_RUN_BYTES = 512 * 1024 * 1024


class CrawlError(Exception):
    """A safe, fixed error category (no URL or response content)."""


class RobotsDenied(CrawlError):
    """The policy disallows navigation."""


class BudgetExceeded(CrawlError):
    """The page or run network budget is exhausted."""


@dataclass
class RequestBudget:
    max_requests: int = MAX_PAGE_REQUESTS
    max_bytes: int = MAX_PAGE_BYTES
    requests: int = 0
    received: int = 0

    @property
    def remaining(self) -> int:
        return max(0, self.max_bytes - self.received)

    def reserve(self) -> None:
        if self.requests >= self.max_requests:
            raise BudgetExceeded("Request budget exceeded")
        self.requests += 1

    def charge(self, size: int) -> None:
        self.received += size
        if self.received > self.max_bytes:
            raise BudgetExceeded("Response byte budget exceeded")


@dataclass
class HTTPResponse:
    status: int
    headers: dict
    body: bytes
    charset: str | None
    header_items: tuple[tuple[str, str], ...] = ()


@dataclass
class FetchedPage:
    url: str
    status: int
    headers: dict
    html: str


def _retry_delay(value: str | None) -> float | None:
    if value is None:
        return MIN_REQUEST_INTERVAL
    try:
        if value.isascii() and value.isdigit():
            seconds = float(int(value))
        else:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            seconds = max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return None
    return seconds


class HTTPFetcher:
    """Sequential requests; check the actual socket address, not a DNS preflight."""

    def __init__(self, base_url: str, timeout_ms: int, ignore_robots: bool, allow_local: bool):
        self.base_origin = origin(base_url)
        self.timeout = timeout_ms / 1000
        self.ignore_robots = ignore_robots
        self.allow_local = allow_local
        self.robots = {}
        self.last_request = {}
        self.next_allowed = {}
        self.blocked_origins = set()
        self.run_budget = RequestBudget(MAX_RUN_REQUESTS, MAX_RUN_BYTES)
        self._broker_lock = asyncio.Lock()

    def _socket(self, info):
        family, kind, proto, _, sockaddr = info
        if not address_allowed(sockaddr[0], self.allow_local):
            raise OSError("Destination address is not allowed")
        return socket.socket(family, kind, proto)

    async def __aenter__(self):
        connector = aiohttp.TCPConnector(
            socket_factory=self._socket, use_dns_cache=False, force_close=True, limit=1
        )
        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=self.timeout),
            trust_env=False,
            cookie_jar=aiohttp.DummyCookieJar(),
            auto_decompress=False,
            headers={
                "User-Agent": CRAWLER_USER_AGENT,
                "Accept": "text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.1",
                "Accept-Encoding": "identity",
                "Cache-Control": "no-cache, no-store",
                "Pragma": "no-cache",
            },
        )
        # aiohttp 3.14.5 retries disconnected idempotent requests internally.
        # Disable that pinned implementation detail so every retry is reserved
        # and paced by this broker rather than hidden inside ClientSession.
        self.session._retry_connection = False
        return self

    async def __aexit__(self, *exc):
        await self.session.close()

    async def _request(
        self, url: str, limit: int, *, method: str = "GET",
        budget: RequestBudget | None = None, include_error_body: bool = False,
    ) -> HTTPResponse:
        if method not in ("GET", "HEAD"):
            raise CrawlError("HTTP method blocked")
        try:
            url = validate_seed(url, self.allow_local)
            transport = URL(url, encoded=True)
            if str(transport) != url or origin(url) != self.base_origin:
                raise ValueError("URL mismatch")
        except (ValueError, UnicodeError):
            raise CrawlError("Destination blocked") from None
        clock = asyncio.get_running_loop()
        key = origin(url)
        budgets = (self.run_budget,) if budget is None else (self.run_budget, budget)
        # One explicit retry for transient server errors. No auto-redirects.
        for attempt in range(2):
            if key in self.blocked_origins:
                raise CrawlError("Origin deferred by Retry-After")
            due = max(self.last_request.get(key, float("-inf")) + MIN_REQUEST_INTERVAL,
                      self.next_allowed.get(key, float("-inf")))
            await asyncio.sleep(max(0, due - clock.time()))
            if any(item.requests >= item.max_requests for item in budgets):
                raise BudgetExceeded("Request budget exceeded")
            for item in budgets:
                item.reserve()
            self.last_request[key] = clock.time()
            try:
                async with self.session.request(method, transport, allow_redirects=False) as response:
                    items = tuple((k.lower(), v) for k, v in response.headers.items())
                    headers = dict(items)
                    status = response.status
                    if status == 429 or 500 <= status < 600:
                        delay = _retry_delay(headers.get("retry-after"))
                        if delay is not None:
                            if delay > MAX_RETRY_AFTER:
                                self.blocked_origins.add(key)
                            else:
                                self.next_allowed[key] = clock.time() + delay
                                if attempt == 0:
                                    continue
                    if status == 206:
                        raise CrawlError("Unexpected partial response")
                    read_body = (
                        method == "GET" and status not in REDIRECTS
                        and status not in (204, 205, 304)
                        and (200 <= status < 300 or include_error_body)
                    )
                    if not read_body:
                        return HTTPResponse(status, headers, b"", response.charset, items)
                    if headers.get("content-encoding", "identity").lower() != "identity":
                        raise CrawlError("Unsupported content encoding")
                    allowed = min(limit, *(item.remaining for item in budgets))
                    if response.content_length is not None and response.content_length > allowed:
                        raise BudgetExceeded("Response too large")
                    chunks = bytearray()
                    while True:
                        # Read at most one byte beyond the limit to detect an
                        # oversized chunked response; charge failed reads too.
                        chunk = await response.content.read(min(65536, allowed - len(chunks) + 1))
                        if not chunk:
                            break
                        chunks.extend(chunk)
                        for item in budgets:
                            item.received += len(chunk)
                        if any(item.received > item.max_bytes for item in budgets):
                            raise BudgetExceeded("Response byte budget exceeded")
                        if len(chunks) > allowed:
                            raise BudgetExceeded("Response too large")
                    return HTTPResponse(status, headers, bytes(chunks), response.charset, items)
            except (aiohttp.ClientError, OSError):
                raise CrawlError("Network error") from None
        raise AssertionError("unreachable")

    async def broker_request(
        self, browser_url: str, method: str, budget: RequestBudget,
    ) -> HTTPResponse:
        """Authorize one paused browser request, never follow redirects here."""
        if method not in ("GET", "HEAD"):
            raise CrawlError("HTTP method blocked")
        try:
            url = validate_seed(browser_url, self.allow_local)
            if url != browser_url or origin(url) != self.base_origin:
                raise ValueError("URL mismatch")
        except (ValueError, UnicodeError):
            raise CrawlError("Browser URL or origin blocked") from None
        async with self._broker_lock:
            await self.check_robots(url, budget=budget)
            return await self._request(
                url, MAX_BODY_BYTES, method=method, budget=budget, include_error_body=True,
            )

    async def broker_redirect(self, current: str, response: HTTPResponse) -> str:
        """Validate redirect identity before delivering Location to Chromium."""
        target = self._redirect(current, response)
        if origin(target) != self.base_origin:
            raise CrawlError("Redirect outside seed origin")
        await self._redirect_wait(response)
        return target

    def _redirect(self, current: str, response: HTTPResponse) -> str:
        if sum(name == 'location' for name, _ in response.header_items) > 1:
            raise CrawlError('Ambiguous redirect')
        try:
            return validate_seed(
                normalize_url_for_deep_crawl(response.headers["location"], current),
                self.allow_local,
            )
        except (KeyError, ValueError, UnicodeError):
            raise CrawlError("Invalid or blocked redirect") from None

    async def _redirect_wait(self, response: HTTPResponse) -> None:
        if "retry-after" in response.headers:
            delay = _retry_delay(response.headers["retry-after"])
            if delay is None or delay > MAX_RETRY_AFTER:
                raise CrawlError("Redirect deferred by Retry-After")
            await asyncio.sleep(delay)

    async def check_robots(self, url: str, *, budget: RequestBudget | None = None) -> None:
        if origin(url) != self.base_origin:
            raise CrawlError('Robots origin blocked')
        if self.ignore_robots:
            return
        key = origin(url)
        if key not in self.robots:
            current = key + "/robots.txt"
            try:
                async with asyncio.timeout(self.timeout):
                    for step in range(MAX_REDIRECTS + 1):
                        response = await self._request(current, MAX_ROBOTS_BYTES, budget=budget)
                        if response.status not in REDIRECTS:
                            break
                        if step == MAX_REDIRECTS:
                            raise CrawlError("Robots redirect limit")
                        # The product deliberately applies stricter origin scope
                        # to robots redirects than RFC 9309's recommendation.
                        current = self._redirect(current, response)
                        if origin(current) != key:
                            raise CrawlError('Robots redirect outside origin')
                        await self._redirect_wait(response)
                if 200 <= response.status < 300:
                    self.robots[key] = RobotsRules(response.body.decode("utf-8-sig", errors="replace"))
                elif 400 <= response.status < 500 and response.status not in (401, 403, 429):
                    self.robots[key] = RobotsRules("")
                else:
                    self.robots[key] = None
            except BudgetExceeded:
                raise
            except (CrawlError, TimeoutError):
                self.robots[key] = None
        rules = self.robots[key]
        if rules is None:
            raise CrawlError("Robots unavailable (fail closed)")
        if not rules.allows(url):
            raise RobotsDenied("Robots disallow")

    async def fetch(self, url: str) -> FetchedPage:
        current = url
        seen = set()
        try:
            async with asyncio.timeout(self.timeout):
                for step in range(MAX_REDIRECTS + 1):
                    if origin(current) != self.base_origin:
                        raise CrawlError("Redirect outside seed origin")
                    if current in seen:
                        raise CrawlError("Redirect loop or limit")
                    seen.add(current)
                    try:
                        await self.check_robots(current)
                    except RobotsDenied:
                        raise CrawlError("Redirect destination disallowed") from None
                    response = await self._request(current, MAX_BODY_BYTES)
                    if response.status in REDIRECTS:
                        if step == MAX_REDIRECTS:
                            raise CrawlError("Redirect limit")
                        current = self._redirect(current, response)
                        await self._redirect_wait(response)
                        continue
                    if not 200 <= response.status < 300:
                        raise CrawlError(f"HTTP {response.status}")
                    media = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                    if media not in ("text/html", "application/xhtml+xml"):
                        raise CrawlError("Non-HTML response")
                    encoding = response.charset
                    if encoding:
                        try:
                            codecs.lookup(encoding)
                        except LookupError:
                            encoding = None
                    html = UnicodeDammit(
                        response.body, known_definite_encodings=[encoding] if encoding else [],
                        is_html=True,
                    ).unicode_markup
                    if not html:
                        raise CrawlError("Empty response")
                    return FetchedPage(current, response.status, response.headers, html)
        except TimeoutError:
            raise CrawlError("Page timeout") from None
        raise CrawlError("Redirect limit")


def create_extraction_config() -> CrawlerRunConfig:
    """Shared extraction settings, independent of acquisition/rendering."""
    return CrawlerRunConfig(
        cache_mode=CacheMode.BYPASS,
        markdown_generator=DefaultMarkdownGenerator(
            content_filter=PruningContentFilter(
                threshold=0.5, threshold_type="fixed", min_word_threshold=10
            )
        ),
        exclude_external_links=True,
        simulate_user=False,
        verbose=False,
    )


class HTMLExtractor:
    """Use Crawl4AI's supported HTML processing path, with no browser launch."""

    def __init__(self):
        # The HTTP strategy is never started or asked to fetch. aprocess_html
        # only processes the already validated HTML; it does not navigate.
        logger = AsyncLogger(log_file=None, verbose=False)
        self.crawler = AsyncWebCrawler(
            crawler_strategy=AsyncHTTPCrawlerStrategy(logger=logger),
            config=BrowserConfig(verbose=False, enable_stealth=False),
            logger=logger,
        )
        self.config = create_extraction_config()

    async def extract(self, page: FetchedPage):
        result = await self.crawler.aprocess_html(
            url=page.url, html=page.html, extracted_content=None,
            config=self.config, screenshot_data=None, pdf_data=None,
            verbose=False, is_raw_html=True, redirected_url=page.url,
        )
        # aprocess_html itself has no HTTP status; preserve the verified result.
        result.status_code = page.status
        result.redirected_url = page.url
        result.response_headers = page.headers
        if not result.success:
            raise CrawlError("Extraction failed")
        return result
