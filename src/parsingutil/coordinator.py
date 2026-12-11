"""Sequential crawl orchestration and run statistics."""

import asyncio
import logging
import os
import random
import time
from collections import deque, defaultdict
from typing import Optional, Set
from urllib.parse import urlparse

from crawl4ai import AsyncWebCrawler, CrawlerRunConfig

from .adapter import create_configs, fetch_with_timeout_handling
from .urls import normalize_url_for_deep_crawl, init_robot_parser, is_allowed_by_robots, extract_links
from .extraction import extract_content, extract_title, format_page
from .persistence import PersistenceError, resolve_site_code, prepare_output, load_dataset, persist_page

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


def print_stats(stats: dict, base_url: str, max_pages: int) -> None:
    """Выводит статистику обхода."""
    total = stats['success'] + stats['failed']
    success_rate = (stats['success'] / total * 100) if total > 0 else 0
    duration = stats['end_time'] - stats['start_time']

    print("\n" + "=" * 60)
    print("СТАТИСТИКА ОБХОДА")
    print("=" * 60)
    print(f"Стартовый URL:     {base_url}")
    print(f"Максимум страниц:  {max_pages}")
    print(f"Обработано:        {total}")
    print(f"Успешно:           {stats['success']} ({success_rate:.1f}%)")
    print(f"Ошибок:            {stats['failed']} ({100-success_rate:.1f}%)")
    print(f"Сохранено файлов:  {len(stats['saved_files'])}")
    if stats.get('skipped_unchanged'):
        print(f"Пропущено (без изменений): {stats['skipped_unchanged']}")
    if stats.get('skipped_by_robots'):
        print(f"Пропущено robots.txt: {stats['skipped_by_robots']}")
    print(f"Ссылок найдено:    {stats.get('links_found', 0)}")
    print(f"Ссылок добавлено:  {stats.get('links_added', 0)}")
    print(f"В очереди осталось:{stats.get('queue_remaining', 0)}")
    print(f"Время работы:      {duration:.1f} сек ({duration/60:.1f} мин)")
    if total > 0:
        print(f"Средняя скорость:   {duration/total:.1f} сек/страница")

    if stats.get('errors'):
        print("\nТипы ошибок:")
        for error, count in sorted(stats['errors'].items(), key=lambda x: x[1], reverse=True)[:5]:
            print(f"  - {error}: {count}")

    print("=" * 60)


class SiteCrawler:
    """Класс для обхода сайта и сохранения контента."""

    def __init__(
        self,
        base_url: str,
        site_code: Optional[str],
        max_pages: int,
        output_dir: str,
        content_format: str,
        page_timeout_ms: int,
        ignore_robots: bool,
    ):
        self.base_url = base_url
        self.site_code = resolve_site_code(base_url, site_code)
        self.max_pages = max_pages
        self.output_dir = os.path.normpath(output_dir)
        self.content_format = content_format  # html | raw-md | filtered-md
        self.page_timeout_ms = page_timeout_ms
        self.ignore_robots = ignore_robots
        self.base_domain_netloc = urlparse(base_url).netloc
        self.site_folder = self.site_code
        self.site_output_dir = os.path.join(self.output_dir, self.site_folder)
        self.logger = logging.Logger('crawler')
        self.registry_path = os.path.join(self.site_output_dir, "registry.json")
        self.registry = {}
        self.robot_parser = None

        self.stats = {
            'start_time': time.time(),
            'end_time': None,
            'success': 0,
            'failed': 0,
            'persistence_failed': 0,
            'errors': defaultdict(int),
            'saved_files': [],
            'links_found': 0,
            'links_added': 0,
            'queue_remaining': 0,
            'skipped_unchanged': 0,
            'skipped_by_robots': 0
        }

        self.visited: Set[str] = set()
        self.queue: deque = deque()

    def _record_error(self, url: str, error_type: str):
        """Записывает ошибку в статистику."""
        self.stats['failed'] += 1
        self.stats['errors'][error_type] += 1
        self.logger.warning(f"FAIL {url}: {error_type}")
        print(f"FAIL {url}: {error_type}")

    async def _crawl_page(
        self,
        crawler: AsyncWebCrawler,
        crawler_config: CrawlerRunConfig,
        fallback_config: CrawlerRunConfig,
        url: str,
    ):
        """Обходит одну страницу."""
        normalized_url = normalize_url_for_deep_crawl(url, self.base_url)

        if not is_allowed_by_robots(self.robot_parser, normalized_url):
            self.stats['skipped_by_robots'] += 1
            self.logger.info(f"SKIP robots.txt {normalized_url}")
            return

        if normalized_url in self.visited:
            return

        self.visited.add(normalized_url)
        self.logger.info(f"[{len(self.visited)}/{self.max_pages}] {normalized_url}")

        try:
            delay = 4.0 if len(self.visited) == 1 else random.uniform(4.0, 7.0)
            self.logger.debug(f"Задержка: {delay:.2f}с")
            await asyncio.sleep(delay)

            self.logger.debug(f"Запрос: {normalized_url}")
            result = await fetch_with_timeout_handling(
                self.logger, crawler, normalized_url, crawler_config, fallback_config
            )
            await asyncio.sleep(0.5)

            if not result.success:
                error_msg = getattr(result, 'error_message', 'Неизвестная ошибка')
                self._record_error(url, error_msg)
                return

            status_code = getattr(result, 'status_code', None)

            if status_code == 403:
                self._record_error(url, "403 Forbidden")
                return
            elif status_code == 404:
                self._record_error(url, "404 Not Found")
                return

            links = extract_links(result, url, self.base_domain_netloc)

            if links:
                self.stats['links_found'] += len(links)
                for link in links:
                    try:
                        normalized_link = normalize_url_for_deep_crawl(link, url)
                        if normalized_link not in self.visited and normalized_link not in self.queue:
                            self.queue.append(normalized_link)
                            self.stats['links_added'] += 1
                    except Exception:
                        pass

            content, ext = extract_content(result, self.content_format)

            if not content:
                self._record_error(url, "Нет контента")
                return

            # Извлекаем заголовок страницы
            page_title = extract_title(result)
            self.logger.debug(f"Заголовок страницы: {page_title}")
            file_content = format_page(content, ext, normalized_url, page_title)
            unchanged, file_path = persist_page(
                url, normalized_url, self.site_code, self.site_output_dir, ext,
                file_content, self.registry, self.registry_path, self.logger,
            )
            if unchanged:
                self.stats['success'] += 1
                self.stats['skipped_unchanged'] += 1
                self.logger.info(f"UNCHANGED {url} -> {file_path}")
                return

            self.stats['success'] += 1
            self.stats['saved_files'].append(file_path)
            self.logger.info(f"OK {url} -> {file_path}")
            print(f"OK {url} -> {file_path}")

        except PersistenceError as e:
            self.stats['persistence_failed'] += 1
            self._record_error(url, str(e))
        except Exception as e:
            self._record_error(url, str(e))

    async def crawl(self) -> None:
        """Основной метод обхода сайта."""
        self.logger = setup_logging(self.output_dir, self.site_code)
        try:
            self.registry = load_dataset(self.registry_path, self.logger)
            self.robot_parser = init_robot_parser(self.base_url, self.ignore_robots, self.logger)
            await self._run_crawl()
        finally:
            for handler in list(self.logger.handlers):
                self.logger.removeHandler(handler)
                handler.close()

    async def _run_crawl(self) -> None:

        self.logger.info("=" * 60)
        self.logger.info("НАЧАЛО ОБХОДА")
        self.logger.info("=" * 60)
        self.logger.info(f"URL: {self.base_url}")
        self.logger.info(f"Site code: {self.site_code}")
        self.logger.info(f"Максимум страниц: {self.max_pages}")
        self.logger.info(f"Формат контента: {self.content_format}")
        self.logger.info(f"Таймаут страницы: {self.page_timeout_ms} мс")
        self.logger.info(f"robots.txt: {'игнорируем' if self.ignore_robots else 'соблюдаем'}")
        self.logger.info(f"Директория: {self.site_output_dir}")

        normalized_base = normalize_url_for_deep_crawl(self.base_url, self.base_url)
        self.logger.debug(f"Домен: {self.base_domain_netloc}, нормализованный URL: {normalized_base}")

        self.queue.append(normalized_base)
        browser_config, crawler_config, fallback_config = create_configs(self.page_timeout_ms)

        async with AsyncWebCrawler(config=browser_config) as crawler:
            self.logger.info("Инициализирован AsyncWebCrawler")

            while self.queue and len(self.visited) < self.max_pages:
                url = self.queue.popleft()
                await self._crawl_page(crawler, crawler_config, fallback_config, url)
                if self.stats['persistence_failed']:
                    break

        self.stats['end_time'] = time.time()
        self.stats['queue_remaining'] = len(self.queue)

        self.logger.info("=" * 60)
        self.logger.info("ЗАВЕРШЕНИЕ ОБХОДА")
        self.logger.info("=" * 60)
        self.logger.info(f"Обработано: {self.stats['success'] + self.stats['failed']} | Успешно: {self.stats['success']} | Ошибок: {self.stats['failed']}")

        duration = self.stats['end_time'] - self.stats['start_time']
        self.logger.info(f"Время: {duration:.1f}с ({duration/60:.1f} мин) | В очереди: {self.stats['queue_remaining']}")

        print_stats(self.stats, self.base_url, self.max_pages)


async def crawl_site(
    base_url: str,
    site_code: Optional[str],
    max_pages: int,
    output_dir: str,
    content_format: str,
    page_timeout_ms: int,
    ignore_robots: bool,
) -> None:
    """Обходит сайт и сохраняет контент страниц в файлы указанного формата."""
    crawler = SiteCrawler(
        base_url,
        site_code,
        max_pages,
        output_dir,
        content_format,
        page_timeout_ms,
        ignore_robots,
    )
    await crawler.crawl()
    if crawler.stats['persistence_failed']:
        raise PersistenceError('Crawl stopped because a page could not be safely persisted')
