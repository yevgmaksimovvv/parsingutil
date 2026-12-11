from types import SimpleNamespace
import hashlib

import pytest
import yaml

from parsingutil.extraction import extract_content, extract_title, format_page


def result(raw=None, fit=None, **kwargs):
    return SimpleNamespace(markdown=SimpleNamespace(raw_markdown=raw, fit_markdown=fit), **kwargs)


@pytest.mark.parametrize("fit,reason", [(None, "filtered_missing"), (" \n", "filtered_empty"),
    ("Error generating fit markdown: internal error", "filtered_failed")])
def test_filtered_fallback_is_explicit(fit, reason):
    page = extract_content(result("OK", fit), "filtered-md")
    assert page.requested_format == "filtered-md"
    assert page.actual_format == "raw-md"
    assert page.fallback_reason == reason
    assert page.content == "OK"
    assert page.status == "ok"


def test_raw_never_substitutes_filtered():
    page = extract_content(result(None, "# Filtered"), "raw-md")
    assert page.status == "empty"
    assert page.actual_format is None


def test_empty_and_failed_are_distinct():
    assert extract_content(result(" ", ""), "filtered-md").status == "empty"
    assert extract_content(result("OK", "OK", success=False), "raw-md").status == "failed"
    assert extract_content(result("Error converting HTML to markdown: failure"), "raw-md").status == "failed"
    assert extract_content(result("OK"), "raw-md").status == "ok"


def test_malformed_title_uses_html():
    assert extract_title(SimpleNamespace(metadata={"title": 42}, html="<title>Valid</title>")) == "Valid"


@pytest.mark.parametrize("requested", ["raw-md", "html"])
def test_safe_metadata_and_body_digest(requested):
    title = 'Title: \n---\nspoof: true --> 😃\u2028'
    url = 'https://example.test/?q=-->#x\n---'
    body = "Пример\n  indented code"
    page = extract_content(result(body, html=body), requested)
    artifact = format_page(page, url, title)
    if requested == "html":
        assert artifact.count("-->") == 1
        artifact = artifact.removeprefix("<!--\n").replace("\n-->\n", "\n\n", 1)
    _, meta, content = artifact.split("---\n", 2)
    assert yaml.safe_load(meta) == {
        "schema_version": 2, "URL": url, "Заголовок": title,
        "requested_format": requested, "actual_format": requested,
        "fallback_reason": None, "content_sha256": hashlib.sha256(body.encode()).hexdigest(),
    }
    assert content.removeprefix("\n") == body
    assert page.content_sha256 == extract_content(result(body, html=body), requested).content_sha256
