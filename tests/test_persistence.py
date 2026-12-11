"""Regression tests for the existing persistence contract."""
import hashlib
import logging
from pathlib import Path

import pytest

from parsingutil import persistence as storage

URL = "https://example.test/guide"
LOGGER = logging.getLogger(__name__)


@pytest.fixture
def dataset(tmp_path):
    root = tmp_path / "данные с пробелами"
    root.mkdir()
    folder = root / "example.test"
    folder.mkdir()
    registry_path = folder / "registry.json"
    registry = {}
    return folder, registry_path, registry


def persist(dataset, content="Пример данных", url=URL):
    folder, registry_path, registry = dataset
    return storage.persist_page(url, url, folder.name, str(folder), "md",
                                content, registry, str(registry_path), LOGGER)


@pytest.mark.parametrize("code", [".", "..", "CON", "nul.txt", "logs", "site.", "../escape", "a" * 256])
def test_unsafe_site_codes(code):
    with pytest.raises((ValueError, RuntimeError, OSError)):
        storage.resolve_site_code(URL, code)


def test_unsafe_default_site_code():
    with pytest.raises((ValueError, RuntimeError, OSError)):
        storage.resolve_site_code("https://../guide", None)


def test_malformed_registry(dataset):
    _, registry_path, _ = dataset
    registry_path.write_text("{", encoding="utf-8")
    with pytest.raises((ValueError, RuntimeError, OSError)):
        storage.load_registry(str(registry_path), LOGGER)
    assert registry_path.read_text(encoding="utf-8") == "{"


@pytest.mark.parametrize("damage", ["deleted", "modified"])
def test_repair_owned_artifact(dataset, damage):
    _, path = persist(dataset)
    artifact = Path(path)
    if damage == "deleted":
        artifact.unlink()
    else:
        artifact.write_text("corrupt", encoding="utf-8")
    unchanged, repaired = persist(dataset)
    assert not unchanged
    assert repaired == path
    assert artifact.read_text(encoding="utf-8") == "Пример данных"


def test_unowned_collision(dataset):
    folder, _, _ = dataset
    artifact = Path(storage.url_to_file_path(URL, folder.name, str(folder)))
    artifact.write_text("user-owned file", encoding="utf-8")
    with pytest.raises((ValueError, RuntimeError, OSError)):
        persist(dataset)
    assert artifact.read_text(encoding="utf-8") == "user-owned file"


def test_artifact_symlink(dataset, tmp_path):
    folder, _, _ = dataset
    outside = tmp_path / "outside.md"
    outside.write_text("keep", encoding="utf-8")
    artifact = Path(storage.url_to_file_path(URL, folder.name, str(folder)))
    artifact.symlink_to(outside)
    with pytest.raises((ValueError, RuntimeError, OSError)):
        persist(dataset)
    assert outside.read_text(encoding="utf-8") == "keep"


def test_registry_write_failure_is_not_success(dataset):
    folder, registry_path, registry = dataset
    registry_path.mkdir()
    with pytest.raises((ValueError, RuntimeError, OSError)):
        persist(dataset)
    assert registry == {}


def test_unchanged_integrity(dataset):
    _, path = persist(dataset)
    artifact = Path(path)
    before = artifact.stat().st_mtime_ns
    assert persist(dataset) == (True, path)
    assert artifact.stat().st_mtime_ns == before
    assert dataset[2][URL]["hash"] == hashlib.sha256(artifact.read_bytes()).hexdigest()
