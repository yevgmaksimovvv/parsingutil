import json
from types import SimpleNamespace
import asyncio
from pathlib import Path

from bs4 import BeautifulSoup
import pytest
import yaml

from benchmarks.extraction_quality import FIXTURES, measure, tokens
from parsingutil.coordinator import SiteCrawler


def test_fixture_annotations_match_authored_html():
    manifest = json.loads((FIXTURES / "labels.json").read_text(encoding="utf-8"))
    for fixture in manifest["fixtures"]:
        html = (FIXTURES / fixture["html"]).read_text(encoding="utf-8")
        metrics = measure(html, html, fixture, manifest["base_url"])
        assert metrics["recall"] == 1, fixture["id"]
        for metric in ("headings", "code_text", "code_language", "tables", "links", "boilerplate_tokens"):
            assert metrics[metric]["kept"] == metrics[metric]["expected"], (fixture["id"], metric)
    assert tokens("CAFÉ cafe\u0301") == {"café": 2}


@pytest.mark.browser
def test_javascript_fixture_matches_rendered_snapshot():
    from playwright.sync_api import sync_playwright

    source = (FIXTURES / "rendered-source.html").read_text(encoding="utf-8")
    snapshot = BeautifulSoup((FIXTURES / "rendered.html").read_text(encoding="utf-8"), "html.parser")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        try:
            page = browser.new_page()
            page.route("**/*", lambda route: route.abort())
            page.set_content(source)
            actual = BeautifulSoup(page.content(), "html.parser")
            assert actual.main == snapshot.main
        finally:
            browser.close()


def test_coordinator_records_actual_fallback(monkeypatch, tmp_path):
    async def fetch(*args):
        return SimpleNamespace(
            success=True, status_code=200, links={"internal": []},
            metadata={"title": "Ready"}, markdown=SimpleNamespace(raw_markdown="OK", fit_markdown=""),
        )

    async def no_delay(*args):
        pass

    monkeypatch.setattr("parsingutil.coordinator.fetch_with_timeout_handling", fetch)
    monkeypatch.setattr("parsingutil.coordinator.asyncio.sleep", no_delay)
    crawler = SiteCrawler("https://example.test/", "fallback", 1, str(tmp_path), "filtered-md", 10000, True)
    try:
        asyncio.run(crawler._crawl_page(None, None, None, crawler.base_url))
        assert crawler.stats["success"] == 1
        assert crawler.stats["failed"] == 0
        record = crawler.registry[crawler.base_url]
        artifact = Path(record["path"]).read_text(encoding="utf-8")
        meta = yaml.safe_load(artifact.split("---\n", 2)[1])
        assert meta["actual_format"] == "raw-md"
        assert meta["requested_format"] == "filtered-md"
        assert meta["fallback_reason"] == "filtered_empty"
        assert artifact.endswith("\nOK")
    finally:
        for handler in list(crawler.logger.handlers):
            crawler.logger.removeHandler(handler)
            handler.close()


def test_actual_generator_short_page_falls_back():
    from parsingutil.adapter import create_configs
    from parsingutil.extraction import extract_content

    html = (FIXTURES / "short.html").read_text(encoding="utf-8")
    generator = create_configs(30000)[1].markdown_generator
    markdown = generator.generate_markdown(html, base_url="https://fixture.test/", citations=False)
    page = extract_content(SimpleNamespace(markdown=markdown), "filtered-md")
    assert page.status == "ok"
    assert page.actual_format == "raw-md"
    assert page.fallback_reason == "filtered_empty"
    assert "Ready." in page.content


@pytest.mark.parametrize("markdown,status", [
    ("  ", "empty"),
    ("Error converting HTML to markdown: failure", "failed"),
])
def test_coordinator_does_not_save_unusable_extraction(monkeypatch, tmp_path, markdown, status):
    async def fetch(*args):
        return SimpleNamespace(success=True, status_code=200, links={"internal": []}, markdown=markdown)

    async def no_delay(*args):
        pass

    monkeypatch.setattr("parsingutil.coordinator.fetch_with_timeout_handling", fetch)
    monkeypatch.setattr("parsingutil.coordinator.asyncio.sleep", no_delay)
    crawler = SiteCrawler("https://example.test/", "empty", 1, str(tmp_path), "raw-md", 10000, True)
    try:
        asyncio.run(crawler._crawl_page(None, None, None, crawler.base_url))
        assert crawler.stats["success"] == 0
        assert crawler.stats["failed"] == 1
        assert crawler.stats["errors"][f"Extraction {status}: raw-md"] == 1
        assert not crawler.registry
        assert not Path(crawler.registry_path).exists()
    finally:
        for handler in list(crawler.logger.handlers):
            crawler.logger.removeHandler(handler)
            handler.close()
