"""Sequential crawl orchestration and run statistics."""

import asyncio
import logging
import os
import time
from collections import defaultdict, deque

from .adapter import CrawlError, HTTPFetcher, HTMLExtractor, RobotsDenied, RequestBudget
from .renderer import RenderFailure, open_renderer
from .urls import extract_links, origin, validate_seed
from .extraction import extract_content, extract_title, format_page
from .persistence import PersistenceError, resolve_site_code, prepare_output, load_dataset, persist_page

MAX_PAGES = 10000
MAX_PAGE_TIMEOUT_MS = 300000
MAX_RUN_SECONDS = 3600


def setup_logging(output_dir: str, site_code: str) -> logging.Logger:
    """Настраивает логирование: файл (DEBUG) и консоль (INFO)."""
    log_file = prepare_output(output_dir, site_code)

    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

    logger = logging.Logger('crawler')
    logger.setLevel(logging.DEBUG)

    try:
        file_handler = logging.FileHandler(log_file, encoding='utf-8')
    except OSError as exc:
        raise PersistenceError(f'Cannot open dataset log: {exc}') from exc
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    return logger



def validate_limits(max_pages: int, page_timeout_ms: int) -> None:
    if not isinstance(max_pages, int) or not 1 <= max_pages <= MAX_PAGES:
        raise ValueError(f"max-pages must be between 1 and {MAX_PAGES}")
    if not isinstance(page_timeout_ms, int) or not 1 <= page_timeout_ms <= MAX_PAGE_TIMEOUT_MS:
        raise ValueError("page-timeout must be positive and at most 300 seconds")


class SiteCrawler:
    def __init__(
        self, base_url: str, site_code: str | None, max_pages: int, output_dir: str,
        content_format: str, page_timeout_ms: int, ignore_robots: bool,
        allow_local: bool = False,
    ):
        self.requested_url = base_url
        self.base_url = validate_seed(base_url, allow_local)
        validate_limits(max_pages, page_timeout_ms)
        if content_format not in ("html", "raw-md", "filtered-md"):
            raise ValueError("Invalid content format")
        self.site_code = resolve_site_code(base_url, site_code)
        self.max_pages = max_pages
        self.output_dir = os.path.normpath(output_dir)
        if not site_code or not site_code.strip():
            canonical_code = resolve_site_code(self.base_url, None)
            if canonical_code != self.site_code and os.path.lexists(os.path.join(self.output_dir, canonical_code)):
                raise PersistenceError('Conflicting dataset folder; specify --site-code explicitly')
        self.content_format = content_format
        self.page_timeout_ms = page_timeout_ms
        self.ignore_robots = ignore_robots
        self.allow_local = allow_local
        self.site_output_dir = os.path.join(self.output_dir, self.site_code)
        self.logger = logging.Logger('crawler')
        self.registry_path = os.path.join(self.site_output_dir, "registry.json")
        self.registry = {}
        self.stats = {
            "start_time": time.monotonic(), "end_time": None,
            "considered": 0, "attempted": 0, "success": 0, "persisted": 0,
            "failed": 0, "persistence_failed": 0, "errors": defaultdict(int), "saved_files": [],
            "links_found": 0, "links_added": 0, "queue_remaining": 0,
            "queue_limited": 0, "skipped_unchanged": 0,
            "skipped_by_robots": 0, "skipped_duplicate": 0,
            "rendered_complete": 0, "rendered_degraded": 0, "policy_blocked": 0,
            "background_skipped": 0,
            "render_observations": defaultdict(int), "run_failed": 0, "renderer_failed": 0,
        }
        self.visited = set()
        self.queue = deque([self.base_url])
        self.discovered = {self.base_url}

    def _record_error(self, error_type: str) -> None:
        self.stats["failed"] += 1
        self.stats["errors"][error_type] += 1
        self.logger.warning("Page %d failed: %s", self.stats["considered"], error_type)

    async def _crawl_page(self, fetcher: HTTPFetcher, renderer, extractor: HTMLExtractor, url: str):
        self.visited.add(url)
        self.stats["considered"] += 1
        try:
            try:
                budget = RequestBudget()
                await fetcher.check_robots(url, budget=budget)
            except RobotsDenied:
                self.stats["skipped_by_robots"] += 1
                return
            self.stats["attempted"] += 1
            page = await renderer.render(
                url, requested_url=self.requested_url if url == self.base_url else url,
                budget=budget,
            )
            self.stats["policy_blocked"] += page.blocked_resources
            self.stats["background_skipped"] += page.background_skipped
            for reason, count in page.observations.items():
                self.stats["render_observations"][reason] += count
            if page.observations:
                # The legacy artifact envelope cannot identify partial output.
                # Preserve prior artifacts instead of persisting degraded HTML
                # as complete. Issue #7 owns the versioned provenance envelope.
                self.stats["rendered_degraded"] += 1
                raise CrawlError("Degraded render not persisted")
            self.stats["rendered_complete"] += 1
            result = await extractor.extract(page)
            links = extract_links(page, page.url, origin(self.base_url))
            self.stats["links_found"] += len(links)
            for link in links:
                if link in self.discovered:
                    continue
                # Bound pending discovery even on link-heavy pages.
                if len(self.queue) >= self.max_pages:
                    self.stats["queue_limited"] += 1
                    continue
                self.discovered.add(link)
                self.queue.append(link)
                self.stats["links_added"] += 1
            content, ext = extract_content(result, self.content_format)
            if not content:
                raise CrawlError("No content")
            file_content = format_page(content, ext, page.url, extract_title(result))
            unchanged, file_path = persist_page(
                self.requested_url if url == self.base_url else url, url,
                self.site_code, self.site_output_dir, ext,
                file_content, self.registry, self.registry_path, self.logger,
                canonical_identity=True,
            )
            self.stats["success"] += 1
            self.stats["persisted"] += 1
            if unchanged:
                self.stats["skipped_unchanged"] += 1
            else:
                self.stats["saved_files"].append(file_path)
            self.logger.info("Page %d persisted%s", self.stats["considered"], " (unchanged)" if unchanged else "")
        except PersistenceError:
            self.stats['persistence_failed'] += 1
            self._record_error('Persistence error')
        except RenderFailure as error:
            self.stats["policy_blocked"] += error.blocked_resources
            self.stats["background_skipped"] += error.background_skipped
            for reason, count in error.observations.items():
                self.stats["render_observations"][reason] += count
            if error.fatal:
                self.stats["renderer_failed"] += 1
            self._record_error(str(error))
        except CrawlError as error:
            self._record_error(str(error))
        except asyncio.CancelledError:
            self._record_error("Page cancelled")
            raise
        except Exception as error:
            # Do not log exception messages: they may contain URL credentials,
            # query tokens or untrusted page content.
            self._record_error(type(error).__name__)

    async def crawl(self) -> int:
        self.logger = setup_logging(self.output_dir, self.site_code)
        try:
            self.registry = load_dataset(self.registry_path, self.logger)
            return await self._run_crawl()
        finally:
            for handler in list(self.logger.handlers):
                self.logger.removeHandler(handler)
                handler.close()

    async def _run_crawl(self) -> int:
        try:
            extractor = HTMLExtractor()
            async with asyncio.timeout(MAX_RUN_SECONDS):
                async with HTTPFetcher(
                    self.base_url, self.page_timeout_ms, self.ignore_robots, self.allow_local
                ) as fetcher:
                    async with open_renderer(fetcher) as renderer:
                        while self.queue and self.stats["considered"] < self.max_pages:
                            await self._crawl_page(fetcher, renderer, extractor, self.queue.popleft())
                            if self.stats["persistence_failed"] or self.stats["renderer_failed"]:
                                break
                            if (fetcher.run_budget.requests >= fetcher.run_budget.max_requests
                                    or fetcher.run_budget.remaining == 0):
                                self.stats["run_failed"] += 1
                                self.logger.error("Run network budget exhausted")
                                break
        except (CrawlError, TimeoutError) as error:
            self.stats["run_failed"] += 1
            self.logger.error("Crawl stopped: %s", str(error) if isinstance(error, CrawlError) else "Run timeout")
        except Exception as error:
            self.stats["run_failed"] += 1
            self.logger.error("Crawl initialization or cleanup failed: %s", type(error).__name__)
        finally:
            self.stats["end_time"] = time.monotonic()
            self.stats["queue_remaining"] = len(self.queue)
            for reason, count in sorted(self.stats["render_observations"].items()):
                self.logger.info("Render observation: %s (%d)", reason, count)
            print(
                "Considered: {considered}; attempted: {attempted}; persisted: {persisted}; "
                "failed: {failed}; robots skipped: {skipped_by_robots}; duplicates: {skipped_duplicate}; "
                "unchanged: {skipped_unchanged}; pending: {queue_remaining}; "
                "queue limit skips: {queue_limited}; complete renders: {rendered_complete}; "
                "degraded renders: {rendered_degraded}; policy blocked: {policy_blocked}; "
                "background skipped: {background_skipped}; run failures: {run_failed}".format(**self.stats)
            )
        return int(bool(self.stats["failed"] or self.stats["run_failed"] or not self.stats["success"]))


async def crawl_site(
    base_url: str, site_code: str | None, max_pages: int, output_dir: str,
    content_format: str, page_timeout_ms: int, ignore_robots: bool,
    allow_local: bool = False,
) -> int:
    crawler = SiteCrawler(
        base_url, site_code, max_pages, output_dir, content_format,
        page_timeout_ms, ignore_robots, allow_local,
    )
    try:
        return await crawler.crawl()
    finally:
        for handler in list(crawler.logger.handlers):
            crawler.logger.removeHandler(handler)
            handler.close()
