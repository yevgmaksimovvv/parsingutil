"""Command-line entry point."""

import argparse
import asyncio

from .coordinator import crawl_site
from .persistence import PersistenceError


def main() -> None:
    """Точка входа скрипта."""
    parser = argparse.ArgumentParser(description="Обход сайта и сохранение контента страниц в .md файлы")
    parser.add_argument("--base-url", "-u", required=True, help="Стартовый URL сайта")
    parser.add_argument(
        "--site-code",
        "-s",
        required=False,
        default=None,
        help="Название для папки/лога и префикса файлов (если не указано, берется из домена сайта)",
    )
    parser.add_argument("--max-pages", "-m", type=int, default=50, help="Максимальное количество страниц (по умолчанию: 50)")
    parser.add_argument(
        "--content-format",
        "-f",
        choices=["filtered-md", "raw-md", "html"],
        default="filtered-md",
        help="Формат сохранения контента: filtered-md (по умолчанию), raw-md или html",
    )
    parser.add_argument(
        "--page-timeout",
        type=int,
        default=60,
        help="Таймаут загрузки страницы в секундах (по умолчанию: 60)",
    )
    parser.add_argument(
        "--ignore-robots",
        action="store_true",
        help="Игнорировать robots.txt (по умолчанию соблюдаем)",
    )
    parser.add_argument("--output-dir", "-o", default="./output", help="Директория для сохранения (по умолчанию: ./output)")

    args = parser.parse_args()
    try:
        asyncio.run(
            crawl_site(
                args.base_url,
                args.site_code,
                args.max_pages,
                args.output_dir,
                args.content_format,
                int(args.page_timeout * 1000),
                args.ignore_robots,
            )
        )
    except (PersistenceError, OSError) as exc:
        parser.exit(1, f"Persistence error: {exc}\n")
