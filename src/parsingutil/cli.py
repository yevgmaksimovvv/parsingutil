"""Command-line entry point."""

import argparse
import asyncio

from .coordinator import MAX_PAGES, crawl_site, validate_limits
from .urls import validate_seed
from .persistence import PersistenceError


def main() -> None:
    parser = argparse.ArgumentParser(description="Collect JavaScript-rendered website content into local datasets",
        epilog="Requires a provisioned Linux Chromium launcher (PARSINGUTIL_CHROMIUM_LAUNCHER).")
    parser.add_argument("--base-url", "-u", required=True, help="Starting HTTP(S) URL")
    parser.add_argument("--site-code", "-s", help="Dataset name (defaults to domain)")
    parser.add_argument("--max-pages", "-m", type=int, default=50,
                        help=f"Maximum considered pages (1–{MAX_PAGES})")
    parser.add_argument("--content-format", "-f", choices=["filtered-md", "raw-md", "html"],
                        default="filtered-md")
    parser.add_argument("--page-timeout", type=int, default=60, help="Page acquisition/render timeout in seconds (1–300)")
    parser.add_argument("--ignore-robots", action="store_true",
                        help="Disable robots.txt checks; only for sites you are authorized to crawl")
    parser.add_argument("--allow-local", action="store_true",
                        help="Allow trusted private/loopback destinations; never use on untrusted inputs")
    parser.add_argument("--output-dir", "-o", default="./output")
    args = parser.parse_args()
    try:
        seed = validate_seed(args.base_url, args.allow_local)
        validate_limits(args.max_pages, args.page_timeout * 1000)
    except (ValueError, UnicodeError) as error:
        # Fixed messages only; do not echo user-supplied URLs.
        parser.error("Invalid starting URL, destination or limits")
    try:
        status = asyncio.run(crawl_site(
            args.base_url, args.site_code, args.max_pages, args.output_dir, args.content_format,
            args.page_timeout * 1000, args.ignore_robots, args.allow_local,
        ))
    except PersistenceError:
        parser.exit(1, 'Persistence error: dataset could not be safely initialized\n')
    except (OSError, ValueError) as error:
        parser.exit(1, f"Crawl initialization failed: {type(error).__name__}\n")
    raise SystemExit(status)
