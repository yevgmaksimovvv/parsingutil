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
        artifact = artifact.removeprefix("<!--\n").replace("-->\n", "\n", 1)
    _, meta, content = artifact.split("---\n", 2)
    assert yaml.safe_load(meta) == {
        "schema_version": 2, "URL": url, "Заголовок": title,
        "requested_format": requested, "actual_format": requested,
        "fallback_reason": None, "content_sha256": hashlib.sha256(body.encode()).hexdigest(),
    }
    assert content.removeprefix("\n") == body
    assert page.content_sha256 == extract_content(result(body, html=body), requested).content_sha256


def test_invalid_format():
    with pytest.raises(ValueError):
        extract_content(result("OK"), "unknown")


def test_digest_is_independent_of_metadata():
    page = extract_content(result("OK"), "raw-md")
    first = format_page(page, "https://one.test", "One")
    second = format_page(page, "https://two.test", "Two")
    assert first != second
    assert page.content_sha256 == hashlib.sha256(b"OK").hexdigest()
    assert yaml.safe_load(first.split("---\n", 2)[1])["content_sha256"] == yaml.safe_load(second.split("---\n", 2)[1])["content_sha256"]


@pytest.mark.parametrize("requested", ["raw-md", "html"])
@pytest.mark.parametrize("character", ["\ufffe", "\uffff", "\x00", "\x1f", "\x7f", "\x85",
                                       "\u2028", "\u2029", "\ufeff", "\U0001f603", "\U0010ffff"])
def test_metadata_unicode_round_trip(requested, character):
    title = f"Title {character} end"
    url = f"https://example.test/?q={character}"
    body = "Original body"
    page = extract_content(result(body, html=body), requested)
    artifact = format_page(page, url, title)
    encoded = artifact.encode("utf-8").decode("utf-8")
    if requested == "html":
        envelope, _, stored_body = encoded.removeprefix("<!--\n").partition("-->\n")
        assert "--" not in envelope.removeprefix("---\n").removesuffix("---\n")
    else:
        envelope, _, stored_body = encoded.partition("\n---\n")
        stored_body = stored_body.removeprefix("\n")
    meta = yaml.safe_load(envelope.removeprefix("---\n").removesuffix("\n---\n"))
    assert meta["URL"] == url
    assert meta["Заголовок"] == title
    assert stored_body == body
    assert meta["content_sha256"] == hashlib.sha256(body.encode()).hexdigest()


@pytest.mark.parametrize("requested", ["raw-md", "html"])
@pytest.mark.parametrize("character", ["\ud800", "\udfff"])
def test_metadata_rejects_lone_surrogate(requested, character):
    page = extract_content(result("OK", html="OK"), requested)
    with pytest.raises(ValueError, match="surrogate"):
        format_page(page, "https://example.test/", f"Title {character}")
    with pytest.raises(ValueError, match="surrogate"):
        format_page(page, f"https://example.test/{character}", "Title")


def test_diagnostic_prefix_is_conservative_and_format_specific():
    diagnostic = "Error generating fit markdown: troubleshooting example"
    # Crawl4AI 0.9.4 has no separate error bit for a generator result.
    # A legitimate page starting with this prefix is indistinguishable.
    page = extract_content(result("Safe raw text", diagnostic), "filtered-md")
    assert page.actual_format == "raw-md"
    assert page.fallback_reason == "filtered_failed"
    assert extract_content(result(diagnostic), "raw-md").status == "failed"
    assert extract_content(result("Documentation\n" + diagnostic), "raw-md").status == "ok"
    assert extract_content(result(html=diagnostic), "html").status == "ok"
