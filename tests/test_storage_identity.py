"""Regression cases for canonical requested identity and legacy datasets."""

import logging
from pathlib import Path

import pytest

from parsingutil import persistence as storage
from parsingutil.coordinator import SiteCrawler


@pytest.fixture
def dataset(tmp_path):
    storage.prepare_output(str(tmp_path), "example.test")
    directory = tmp_path / "example.test"
    registry = {}
    return directory, str(directory / "registry.json"), registry


def persist(dataset, url, content="data", *, canonical=False):
    directory, registry_path, registry = dataset
    return storage.persist_page(
        url, url, directory.name, str(directory), "md", content,
        registry, registry_path, logging.getLogger(__name__),
        canonical_identity=canonical,
    )


def test_unique_equivalent_legacy_key_retains_path(dataset):
    legacy = "https://EXAMPLE.test:443/docs"
    _, old_path = persist(dataset, legacy)
    canonical = "https://example.test/docs"
    _, path = persist(dataset, canonical, "fresh", canonical=True)
    assert path == old_path
    assert set(dataset[2]) == {legacy}
    assert Path(path).read_text() == "fresh"


def test_ambiguous_equivalent_legacy_keys_no_write(dataset):
    a, b = "https://example.test:443/docs", "https://example.test/docs"
    _, one = persist(dataset, a, "one")
    _, two = persist(dataset, b, "two")
    before = Path(dataset[1]).read_bytes()
    with pytest.raises(storage.PersistenceError, match="identity"):
        persist(dataset, b, "new", canonical=True)
    assert Path(dataset[1]).read_bytes() == before
    assert Path(one).read_text() == "one"
    assert Path(two).read_text() == "two"


@pytest.mark.parametrize("requested,legacy", [
    ("https://example.test/docs?utm_source=x", "https://example.test/docs"),
    ("https://example.test/docs?x=", "https://example.test/docs"),
    ("https://example.test/docs?a=1&b=2&a=3", "https://example.test/docs?a=1&a=3&b=2"),
    ("https://example.test/a//b", "https://example.test/a/b"),
    ("https://example.test/docs?q=%2f", "https://example.test/docs?q=%2F"),
])
def test_lossy_legacy_collision_no_write(dataset, requested, legacy):
    _, path = persist(dataset, legacy, "legacy")
    before = Path(dataset[1]).read_bytes()
    with pytest.raises(storage.PersistenceError, match="identity"):
        persist(dataset, requested, "new", canonical=True)
    assert Path(dataset[1]).read_bytes() == before
    assert Path(path).read_text() == "legacy"


@pytest.mark.parametrize("urls", [
    ("https://example.test/docs", "https://example.test/docs?utm_source=x"),
    ("https://example.test/docs?a=1&b=2", "https://example.test/docs?b=2&a=1"),
    ("https://example.test/docs?a=1&a=3&b=2", "https://example.test/docs?a=1&b=2&a=3"),
    ("https://example.test/a/b", "https://example.test/a//b"),
    ("https://example.test/a", "https://example.test/a/"),
    ("https://example.test/a%2Fb", "https://example.test/a/b"),
])
def test_new_known_requested_keys_remain_distinct(dataset, urls):
    first, second = urls
    _, a = persist(dataset, first, "first", canonical=True)
    _, b = persist(dataset, second, "second", canonical=True)
    assert a != b
    assert set(dataset[2]) == set(urls)
    # Re-read from disk, including the recorded identity of newly written entries.
    dataset[2].clear()
    assert persist(dataset, second, "second", canonical=True) == (True, b)
    assert Path(a).read_text() == "first"


def test_conflicting_default_dataset_requires_explicit_code(tmp_path):
    other = tmp_path / "example.test"
    other.mkdir()
    registry = other / "registry.json"
    registry.write_text("{}")
    with pytest.raises(storage.PersistenceError, match="site-code"):
        SiteCrawler("https://example.test:443/", None, 1, str(tmp_path),
                    "raw-md", 10000, False)
    assert not (tmp_path / "example.test_443").exists()
    assert registry.read_text() == "{}"
    explicit = SiteCrawler("https://example.test:443/", "example.test", 1,
                           str(tmp_path), "raw-md", 10000, False)
    assert explicit.site_code == "example.test"


def test_original_default_site_code_retained(tmp_path):
    instance = SiteCrawler("https://example.test:443/", None, 1,
                           str(tmp_path), "raw-md", 10000, False)
    assert instance.site_code == "example.test_443"
