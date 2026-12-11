"""Crawl4AI configuration and acquisition."""

import logging

from crawl4ai import (
    AsyncWebCrawler,
    BrowserConfig,
    CrawlerRunConfig,
    CacheMode,
    DefaultMarkdownGenerator,
    PruningContentFilter,
)
from .urls import CRAWLER_USER_AGENT

DEFAULT_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
    "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Cache-Control": "max-age=0"
}

def create_configs(page_timeout_ms: int):
    """Создает конфигурации браузера и краулера."""
    browser_config = BrowserConfig(
        headless=True,
        browser_type="chromium",
        user_agent=CRAWLER_USER_AGENT,
        enable_stealth=True,
        viewport_width=1920,
        viewport_height=1080,
        headers=DEFAULT_HEADERS
    )

    content_filter = PruningContentFilter(threshold=0.5, threshold_type="fixed", min_word_threshold=10)
    markdown_generator = DefaultMarkdownGenerator(content_filter=content_filter)

    crawler_config = CrawlerRunConfig(
        cache_mode=CacheMode.ENABLED,
        markdown_generator=markdown_generator,
        exclude_external_links=True,
        delay_before_return_html=2.5,
        mean_delay=4.0,
        max_range=2.0,
        wait_until="domcontentloaded",
        page_timeout=page_timeout_ms,
        simulate_user=True,
        scroll_delay=1.0,
        max_scroll_steps=2
    )

    # Запасной конфиг на случай таймаутов при навигации
    fallback_crawler_config = CrawlerRunConfig(
        cache_mode=CacheMode.ENABLED,
        markdown_generator=markdown_generator,
        exclude_external_links=True,
        delay_before_return_html=1.5,
        mean_delay=3.0,
        max_range=2.0,
        wait_until="domcontentloaded",
        page_timeout=int(page_timeout_ms * 1.5),
        simulate_user=False,
        scroll_delay=0.5,
        max_scroll_steps=1
    )

    return browser_config, crawler_config, fallback_crawler_config

async def fetch_with_timeout_handling(
    logger: logging.Logger,
    crawler: AsyncWebCrawler,
    url: str,
    primary_config: CrawlerRunConfig,
    fallback_config: CrawlerRunConfig,
):
    """Выполняет загрузку страницы с запасным конфигом при таймауте."""
    try:
        return await crawler.arun(url, config=primary_config)
    except Exception as e:
        if "Page.goto: Timeout" in str(e):
            logger.warning(f"Таймаут при переходе на {url}, повторяю с увеличенным таймаутом")
            return await crawler.arun(url, config=fallback_config)
        raise
