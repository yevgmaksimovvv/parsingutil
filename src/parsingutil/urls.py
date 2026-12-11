"""URL discovery and robots policy."""

import logging
import urllib.robotparser
from typing import Set, List
from urllib.parse import urlparse, urljoin

from crawl4ai.utils import normalize_url_for_deep_crawl

EXCLUDED_FILE_EXTENSIONS: Set[str] = {
    'pdf', 'doc', 'docx', 'xls', 'xlsx', 'zip', 'rar',
    'jpg', 'jpeg', 'png', 'gif', 'svg', 'css', 'js', 'xml'
}

CRAWLER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)


def has_file_extension(url: str, extensions: Set[str]) -> bool:
    """Проверяет наличие расширения файла в URL."""
    try:
        parsed = urlparse(url)
        path = parsed.path.lower()
        if '.' in path:
            ext = path.split('.')[-1].split('/')[0].split('?')[0]
            return ext in extensions
        return False
    except Exception:
        return False


def init_robot_parser(base_url: str, ignore_robots: bool, logger: logging.Logger):
    """Инициализирует парсер robots.txt."""
    if ignore_robots:
        return None
    try:
        parsed_base = urlparse(base_url)
        robots_url = f"{parsed_base.scheme}://{parsed_base.netloc}/robots.txt"
        rp = urllib.robotparser.RobotFileParser()
        rp.set_url(robots_url)
        rp.read()
        logger.info(f"robots.txt: {robots_url} загружен")
        return rp
    except Exception as e:
        logger.warning(f"Не удалось загрузить robots.txt: {e}")
        return None

def is_allowed_by_robots(robot_parser, url: str) -> bool:
    if not robot_parser:
        return True
    try:
        return robot_parser.can_fetch(CRAWLER_USER_AGENT, url)
    except Exception:
        return True

def extract_links(result, current_url: str, base_domain_netloc: str) -> List[str]:
    """Извлекает и фильтрует ссылки из результата."""
    links = []

    if not hasattr(result, 'links') or not isinstance(result.links, dict) or 'internal' not in result.links:
        return links

    for link_item in result.links['internal']:
        href = link_item.get('href') if isinstance(link_item, dict) else link_item
        if not href or not isinstance(href, str):
            continue

        try:
            parsed_netloc = urlparse(urljoin(current_url, href)).netloc

            if parsed_netloc and parsed_netloc != base_domain_netloc:
                continue

            if has_file_extension(href, EXCLUDED_FILE_EXTENSIONS):
                continue

            if href not in links:
                links.append(href)
        except Exception:
            pass

    return links
