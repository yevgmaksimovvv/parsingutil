import asyncio
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from parsingutil.coordinator import SiteCrawler
from parsingutil.extraction import extract_content, extract_title, format_page
from parsingutil.urls import extract_links, has_file_extension, normalize_url_for_deep_crawl
from parsingutil.persistence import load_registry, save_registry, resolve_site_code, url_to_file_path, persist_page


@pytest.fixture
def crawler(tmp_path):
    instance = SiteCrawler("https://example.test/", None, 2, str(tmp_path),
                           "raw-md", 10000, True)
    Path(instance.site_output_dir).mkdir()
    try:
        yield instance
    finally:
        for handler in list(instance.logger.handlers):
            instance.logger.removeHandler(handler)
            handler.close()


@pytest.mark.parametrize("format_name,expected", [
    ("html", ("<h1>Title</h1>", "html")),
    ("raw-md", ("# Raw", "md")),
    ("filtered-md", ("# Filtered", "md")),
])
def test_extraction_formats(format_name, expected):
    result = SimpleNamespace(html="<h1>Title</h1>",
                             markdown=SimpleNamespace(raw_markdown="# Raw", fit_markdown="# Filtered"))
    page = extract_content(result, format_name)
    assert (page.content, page.extension) == expected
    assert page.requested_format == page.actual_format == format_name
    assert page.fallback_reason is None


def test_title_metadata_and_html():
    assert extract_title(SimpleNamespace(metadata={"title": " Название "})) == "Название"
    assert extract_title(SimpleNamespace(html="<title> Local title </title>")) == "Local title"


def test_links():
    result = SimpleNamespace(links={"internal": [
        {"href": "/guide"}, {"href": "/guide"}, {"href": "https://example.test/other"},
        {"href": "https://external.test/"}, {"href": "/manual.PDF"}, {"href": None}
    ]})
    assert extract_links(result, "https://example.test/", "example.test") == [
        "/guide", "https://example.test/other"]
    assert has_file_extension("https://example.test/manual.PDF?x=1", {"pdf"})
    assert not has_file_extension("https://example.test/guide", {"pdf"})


def test_file_identity(tmp_path):
    url = "https://example.test/guide"
    digest = hashlib.md5(url.encode("utf-8")).hexdigest()[:12]
    assert resolve_site_code("https://www.example.test/", None) == "example.test"
    assert resolve_site_code(url, "My Site") == "my_site"
    assert Path(url_to_file_path(url, "site", str(tmp_path))).name == f"site_guide_{digest}.md"


def test_registry_round_trip(crawler):
    url = crawler.base_url
    record = {"hash": "abc", "last_crawled": "2026-01-01T00:00:00",
              "path": str(Path(crawler.site_output_dir) / "данные.md")}
    crawler.registry[url] = record
    save_registry(crawler.registry_path, crawler.registry, crawler.logger)
    assert load_registry(crawler.registry_path, crawler.logger) == {url: record}
    assert json.loads(Path(crawler.registry_path).read_text(encoding="utf-8")) == {url: record}


@pytest.mark.browser
def test_local_browser_crawl(local_site, tmp_path):
    instance = SiteCrawler(local_site, "fixture", 2, str(tmp_path), "raw-md", 30000, False)
    try:
        asyncio.run(instance.crawl())
        assert instance.stats["success"] == 2
        assert instance.stats["failed"] == 0
        registry = json.loads(Path(instance.registry_path).read_text(encoding="utf-8"))
        assert set(registry) == {local_site, local_site + "about"}
        for url, record in registry.items():
            content = Path(record["path"]).read_text(encoding="utf-8")
            _, metadata, body = content.split("---\n", 2)
            meta = yaml.safe_load(metadata)
            assert meta["URL"] == url
            assert meta["requested_format"] == meta["actual_format"] == "raw-md"
            assert meta["fallback_reason"] is None
            assert meta["content_sha256"] == hashlib.sha256(body.removeprefix("\n").encode()).hexdigest()
            assert "reproducible datasets" in content
            assert "Пример данных" in content
            assert hashlib.sha256(content.encode("utf-8")).hexdigest() == record["hash"]
    finally:
        for handler in list(instance.logger.handlers):
            instance.logger.removeHandler(handler)
            handler.close()


def test_source_envelope():
    url = "https://example.test/"
    page = extract_content(SimpleNamespace(markdown="# Content"), "raw-md")
    md = format_page(page, url, "Title")
    _, meta, body = md.split("---\n", 2)
    assert yaml.safe_load(meta)["URL"] == url
    assert body == "\n# Content"
    page = extract_content(SimpleNamespace(html="<p>Content</p>"), "html")
    html = format_page(page, url, "Title")
    assert html.startswith("<!--\n---\n")
    assert html.endswith("-->\n<p>Content</p>")


def test_link_normalization():
    assert normalize_url_for_deep_crawl("/guide#intro", "https://example.test/") == "https://example.test/guide"


def test_persist_and_reload(crawler):
    url = crawler.base_url
    content = format_page(extract_content(SimpleNamespace(markdown="Пример"), "raw-md"), url, "Title")
    args = (url, url, crawler.site_code, crawler.site_output_dir, "md", content,
            crawler.registry, crawler.registry_path, crawler.logger)
    unchanged, path = persist_page(*args)
    assert not unchanged
    assert Path(path).read_text(encoding="utf-8") == content
    registry = load_registry(crawler.registry_path, crawler.logger)
    assert registry[url]["hash"] == hashlib.sha256(content.encode("utf-8")).hexdigest()
    assert registry[url]["path"] == path
    assert persist_page(*args) == (True, path)
