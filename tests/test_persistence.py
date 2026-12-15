"""Regression tests for the existing persistence contract."""
import hashlib
import logging
import json
import os
import asyncio
import subprocess
import sys
from types import SimpleNamespace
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
    with pytest.raises(storage.PersistenceError):
        storage.resolve_site_code(URL, code)


def test_unsafe_default_site_code():
    with pytest.raises(storage.PersistenceError):
        storage.resolve_site_code("https://../guide", None)


def test_malformed_registry(dataset):
    _, registry_path, _ = dataset
    registry_path.write_text("{", encoding="utf-8")
    with pytest.raises(storage.PersistenceError):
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
    with pytest.raises(storage.PersistenceError):
        persist(dataset)
    assert artifact.read_text(encoding="utf-8") == "user-owned file"


def test_artifact_symlink(dataset, tmp_path):
    folder, _, _ = dataset
    outside = tmp_path / "outside.md"
    outside.write_text("keep", encoding="utf-8")
    artifact = Path(storage.url_to_file_path(URL, folder.name, str(folder)))
    artifact.symlink_to(outside)
    with pytest.raises(storage.PersistenceError):
        persist(dataset)
    assert outside.read_text(encoding="utf-8") == "keep"


def test_registry_write_failure_is_not_success(dataset):
    folder, registry_path, registry = dataset
    registry_path.mkdir()
    with pytest.raises(storage.PersistenceError):
        persist(dataset)
    assert registry == {}


def test_unchanged_integrity(dataset):
    _, path = persist(dataset)
    artifact = Path(path)
    before = artifact.stat().st_mtime_ns
    assert persist(dataset) == (True, path)
    assert artifact.stat().st_mtime_ns == before
    assert dataset[2][URL]["hash"] == hashlib.sha256(artifact.read_bytes()).hexdigest()


def _registry_bytes(dataset):
    return dataset[1].read_bytes()


def _pending(dataset):
    return dataset[0] / ".pending.json"


@pytest.mark.parametrize("data", [
    "[]", '{"url": null}', '{"url": {"hash": "bad"}}', '{"url": {}, "url": {}}', '{"url": NaN}'
])
def test_invalid_registry_schema(dataset, data):
    dataset[1].write_text(data, encoding="utf-8")
    with pytest.raises(storage.PersistenceError):
        storage.load_registry(str(dataset[1]), LOGGER)
    assert dataset[1].read_text(encoding="utf-8") == data


@pytest.mark.parametrize("path_kind", ["outside", "unrelated", "symlink", "dot_escape", "missing_parent", "internal_alias"])
def test_unsafe_registry_paths(dataset, tmp_path, path_kind):
    folder, registry_path, registry = dataset
    _, generated = persist(dataset)
    outside = tmp_path / "outside.md"
    outside.write_text("outside", encoding="utf-8")
    user_file = folder / "notes.md"
    user_file.write_text("user", encoding="utf-8")
    record = dict(registry[URL])
    if path_kind == "outside":
        record["path"] = str(outside)
    elif path_kind == "unrelated":
        record["path"] = str(user_file)
    elif path_kind == "dot_escape":
        (folder / "alias").symlink_to(tmp_path, target_is_directory=True)
        record["path"] = str(folder / "alias" / ".." / Path(generated).name)
    elif path_kind == "missing_parent":
        record["path"] = str(folder / "missing" / ".." / Path(generated).name)
    elif path_kind == "internal_alias":
        (folder / "alias").symlink_to(folder, target_is_directory=True)
        record["path"] = str(folder / "alias" / Path(generated).name)
    else:
        Path(generated).unlink()
        Path(generated).symlink_to(outside)
    registry_path.write_text(json.dumps({URL: record}), encoding="utf-8")
    before = registry_path.read_bytes()
    with pytest.raises(storage.PersistenceError):
        persist(dataset)
    assert registry_path.read_bytes() == before
    assert outside.read_text() == "outside"
    assert user_file.read_text() == "user"


@pytest.mark.parametrize("kind", ["dataset", "logs", "log_file", "root"])
def test_output_symlink_paths(tmp_path, kind):
    outside = tmp_path / "outside"
    outside.mkdir()
    root = tmp_path / "output"
    if kind == "root":
        root.symlink_to(outside, target_is_directory=True)
    else:
        root.mkdir()
        if kind == "dataset":
            (root / "site").symlink_to(outside, target_is_directory=True)
        elif kind == "logs":
            (root / "logs").symlink_to(outside, target_is_directory=True)
        else:
            (root / "logs").mkdir()
            (outside / "outside.log").write_text("keep")
            (root / "logs" / "site.log").symlink_to(outside / "outside.log")
    with pytest.raises(storage.PersistenceError):
        storage.prepare_output(str(root), "site")
    assert list(outside.iterdir()) == ([outside / "outside.log"] if kind == "log_file" else [])


def test_hardlinked_artifact(dataset, tmp_path):
    folder, _, _ = dataset
    outside = tmp_path / "outside.md"
    outside.write_text("keep")
    target = Path(storage.url_to_file_path(URL, folder.name, str(folder)))
    os.link(outside, target)
    with pytest.raises(storage.PersistenceError):
        persist(dataset)
    assert outside.read_text() == "keep"


@pytest.mark.parametrize("alias", ["uppercase", "trailing_dot", "unicode"])
def test_portable_collision(dataset, alias):
    folder, _, _ = dataset
    url = "https://example.test/é" if alias == "unicode" else URL
    name = Path(storage.url_to_file_path(url, folder.name, str(folder))).name
    other = {"uppercase": name.upper(), "trailing_dot": name + ".",
             "unicode": name.replace("é", "e\u0301")}[alias]
    path = folder / other
    path.write_text("keep")
    with pytest.raises(storage.PersistenceError):
        persist(dataset, url=url)
    assert path.read_text() == "keep"


def test_long_and_control_url_components(dataset):
    for url in ("https://example.test/" + "я" * 200, "https://example.test/a\x01b"):
        with pytest.raises(storage.PersistenceError):
            persist(dataset, url=url)
    assert not dataset[1].exists()


def test_hash_collision_does_not_overwrite(dataset, monkeypatch):
    _, path = persist(dataset)
    old = Path(path).read_bytes()
    before = _registry_bytes(dataset)
    real = storage._artifact_name
    monkeypatch.setattr(storage, "_artifact_name", lambda url, code, ext: real(URL, code, ext))
    with pytest.raises(storage.PersistenceError):
        persist(dataset, "new", url="https://example.test/other")
    assert Path(path).read_bytes() == old
    assert _registry_bytes(dataset) == before


@pytest.mark.parametrize("step", ["journal", "artifact", "registry"])
def test_interrupted_replace_recovery(dataset, monkeypatch, step):
    _, path = persist(dataset, "before")
    artifact = Path(path)
    original_registry = _registry_bytes(dataset)
    old_state = dict(dataset[2])
    real_replace = os.replace
    destination = {"journal": _pending(dataset), "artifact": artifact,
                   "registry": dataset[1]}[step]

    def failing_replace(source, target):
        if Path(target) == destination:
            raise OSError("injected replace failure")
        return real_replace(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(storage.os, "replace", failing_replace)
        with pytest.raises(storage.PersistenceError):
            persist(dataset, "after")
    assert dataset[2] == old_state
    assert _registry_bytes(dataset) == original_registry
    assert artifact.read_text() == ("after" if step == "registry" else "before")
    assert not list(dataset[0].glob(".parsingutil-*.tmp"))
    recovered = storage.load_dataset(str(dataset[1]), LOGGER)
    if step == "registry":
        assert recovered[URL]["hash"] == hashlib.sha256(b"after").hexdigest()
    else:
        assert recovered == old_state
    assert not _pending(dataset).exists()
    unchanged, repaired_path = persist(dataset, "after")
    assert unchanged == (step == "registry")
    assert repaired_path == path
    assert artifact.read_text() == "after"


def test_interruption_after_registry_commit(dataset, monkeypatch):
    _, path = persist(dataset, "before")

    def stop_after_commit(_):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(storage, "_clear_pending", stop_after_commit)
        with pytest.raises(KeyboardInterrupt):
            persist(dataset, "after")
    assert _pending(dataset).exists()
    assert Path(path).read_text() == "after"
    assert storage.load_dataset(str(dataset[1]), LOGGER)[URL]["hash"] == hashlib.sha256(b"after").hexdigest()
    assert not _pending(dataset).exists()


def test_interrupted_new_artifact_recovered(dataset, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(storage, "save_registry", lambda *args: (_ for _ in ()).throw(storage.PersistenceError("stop")))
        with pytest.raises(storage.PersistenceError):
            persist(dataset)
    assert dataset[2] == {}
    assert not dataset[1].exists()
    assert _pending(dataset).exists()
    recovered = storage.load_dataset(str(dataset[1]), LOGGER)
    assert URL in recovered
    assert persist(dataset)[0]


def test_conflicting_pending_preserved(dataset, monkeypatch):
    _, path = persist(dataset, "before")
    with monkeypatch.context() as patch:
        patch.setattr(storage, "save_registry", lambda *args: (_ for _ in ()).throw(storage.PersistenceError("stop")))
        with pytest.raises(storage.PersistenceError):
            persist(dataset, "after")
    Path(path).write_text("unexpected external edit")
    journal = _pending(dataset).read_bytes()
    with pytest.raises(storage.PersistenceError):
        storage.load_dataset(str(dataset[1]), LOGGER)
    assert _pending(dataset).read_bytes() == journal
    assert Path(path).read_text() == "unexpected external edit"


def test_unchanged_registry_failure(dataset, monkeypatch):
    _, path = persist(dataset)
    old_state = dict(dataset[2])
    before = _registry_bytes(dataset)
    with monkeypatch.context() as patch:
        patch.setattr(storage, "_atomic_write", lambda *args: (_ for _ in ()).throw(OSError("disk full")))
        with pytest.raises(storage.PersistenceError):
            persist(dataset)
    assert dataset[2] == old_state
    assert _registry_bytes(dataset) == before
    assert Path(path).read_text() == "Пример данных"


def test_stale_writers_merge_committed_entries(dataset):
    first = dataset
    second = (dataset[0], dataset[1], {})
    persist(first)
    other_url = "https://example.test/other"
    persist(second, "other", url=other_url)
    assert set(second[2]) == {URL, other_url}
    persist(first, "changed")
    assert set(first[2]) == {URL, other_url}


def test_concurrent_process_lock_and_release(dataset):
    folder, _, _ = dataset
    script = (
        "import sys; from parsingutil.persistence import dataset_lock; "
        "from pathlib import Path; "
        "exec('with dataset_lock(Path(sys.argv[1])):\\n print(\\\"locked\\\", flush=True)\\n input()')"
    )
    proc = subprocess.Popen([sys.executable, "-c", script, str(folder)],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True)
    try:
        assert proc.stdout.readline().strip() == "locked"
        with pytest.raises(storage.PersistenceError, match="locked"):
            persist(dataset)
        proc.kill()
        proc.wait(timeout=10)
        assert not persist(dataset)[0]
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.communicate(timeout=10)


def test_format_switch_never_overwrites_orphan(dataset):
    folder, registry_path, registry = dataset
    _, old = persist(dataset)
    _, new = storage.persist_page(URL, URL, folder.name, str(folder), "html", "html",
                                  registry, str(registry_path), LOGGER)
    assert Path(old).read_text() == "Пример данных"
    assert Path(new).read_text() == "html"
    with pytest.raises(storage.PersistenceError):
        persist(dataset)
    assert Path(old).read_text() == "Пример данных"


def test_coordinator_counts_failed_persistence(tmp_path, monkeypatch):
    from parsingutil import coordinator

    instance = coordinator.SiteCrawler(URL, "fixture", 2, str(tmp_path), "raw-md", 10000, True)

    from contextlib import asynccontextmanager

    async def check_robots(*args, **kwargs):
        pass

    async def render(*args, **kwargs):
        return SimpleNamespace(url=URL, status=200, headers={},
                               html="<p>Data</p><a href='/other'>other</a>",
                               blocked_resources=0, observations={}, background_skipped=0)

    @asynccontextmanager
    async def open_renderer(*args):
        yield SimpleNamespace(render=render)

    async def extract(*args):
        return SimpleNamespace(success=True, status_code=200, markdown="# Data",
                               metadata={"title": "Title"}, links={"internal": [{"href": "/other"}]})

    def fail(*args, **kwargs):
        raise storage.PersistenceError("disk full")

    monkeypatch.setattr(coordinator.HTTPFetcher, "check_robots", check_robots)
    monkeypatch.setattr(coordinator, "open_renderer", open_renderer)
    monkeypatch.setattr(coordinator.HTMLExtractor, "extract", extract)
    monkeypatch.setattr(coordinator, "persist_page", fail)
    asyncio.run(instance.crawl())
    assert instance.stats["success"] == 0
    assert instance.stats["failed"] == instance.stats["persistence_failed"] == 1
    assert instance.stats["saved_files"] == []
    assert instance.stats["queue_remaining"] == 1
    from parsingutil.cli import main
    monkeypatch.setattr(sys, "argv", ["parsingutil", "-u", URL, "-s", "fixture",
                                      "-o", str(tmp_path), "--ignore-robots"])
    with pytest.raises(SystemExit) as exit_info:
        main()
    assert exit_info.value.code == 1


def test_cli_persistence_failure_exit(tmp_path):
    result = subprocess.run([sys.executable, "-c", "from parsingutil.cli import main; main()",
                             "-u", URL, "-s", "..", "-o", str(tmp_path)],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 1
    assert "Persistence error:" in result.stderr
    assert not list(tmp_path.iterdir())


def test_valid_legacy_relative_path(dataset, tmp_path, monkeypatch):
    folder, registry_path, registry = dataset
    _, generated = persist(dataset)
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    relative = os.path.join("..", folder.parent.name, folder.name, Path(generated).name)
    entry = dict(registry[URL], path=relative)
    registry_path.write_text(json.dumps({URL: entry}), encoding="utf-8")
    assert storage.load_registry(str(registry_path), LOGGER)[URL] == entry
    assert persist(dataset) == (True, relative)
    assert Path(relative).read_text() == "Пример данных"


@pytest.mark.skipif(os.name == "nt", reason="POSIX directory fsync contract")
@pytest.mark.parametrize("entry_point", ["prepare_output", "url_to_file_path"])
def test_directory_creation_sync_order(tmp_path, monkeypatch, entry_point):
    root = tmp_path / "new-parent" / "output"
    site = root / "example.test"
    events = []
    real_mkdir = Path.mkdir
    real_sync = storage._sync_directory

    def mkdir(path, *args, **kwargs):
        existed = path.exists()
        result = real_mkdir(path, *args, **kwargs)
        if not existed:
            events.append(("mkdir", path))
        return result

    def sync(directory):
        real_sync(directory)
        events.append(("sync", directory))

    monkeypatch.setattr(Path, "mkdir", mkdir)
    monkeypatch.setattr(storage, "_sync_directory", sync)
    if entry_point == "prepare_output":
        storage.prepare_output(str(root), site.name)
        created = [root.parent, root, site, root / "logs"]
    else:
        storage.url_to_file_path(URL, site.name, str(site))
        created = [root.parent, root, site]

    for index, path in enumerate(created):
        made = events.index(("mkdir", path))
        synced = events.index(("sync", path.parent), made + 1)
        if index + 1 < len(created):
            assert synced < events.index(("mkdir", created[index + 1]))


@pytest.mark.skipif(os.name == "nt", reason="POSIX directory fsync contract")
@pytest.mark.parametrize("failed_parent", ["existing", "new-parent", "output"])
def test_first_dataset_parent_sync_failure(tmp_path, monkeypatch, failed_parent):
    from parsingutil.cli import main
    from parsingutil import coordinator

    root = tmp_path / "new-parent" / "output"
    site = root / "example.test"
    failing = {"existing": tmp_path, "new-parent": root.parent, "output": root}[failed_parent]
    real_sync = storage._sync_directory
    entered_crawl = False

    async def run_crawl(self):
        nonlocal entered_crawl
        entered_crawl = True

    def fail_sync(directory):
        if directory == failing:
            raise OSError("injected parent fsync failure")
        real_sync(directory)

    monkeypatch.setattr(coordinator.SiteCrawler, "_run_crawl", run_crawl)
    monkeypatch.setattr(sys, "argv", ["parsingutil", "-u", URL, "-s", site.name,
                                      "-o", str(root), "--ignore-robots"])
    with monkeypatch.context() as patch:
        patch.setattr(storage, "_sync_directory", fail_sync)
        with pytest.raises(SystemExit) as exc:
            main()
        assert exc.value.code == 1

    assert not entered_crawl
    assert not (site / "registry.json").exists()
    assert not list(site.glob("*.md"))
    assert not (site / ".pending.json").exists()

    # mkdir may have succeeded before fsync failed. The next preparation
    # must not mistake the existing entry for a durable one.
    seen = []

    def record_sync(directory):
        real_sync(directory)
        seen.append(directory)

    monkeypatch.setattr(storage, "_sync_directory", record_sync)
    storage.prepare_output(str(root), site.name)
    assert failing in seen
    state = (site, site / "registry.json", {})
    unchanged, path = persist(state)
    assert not unchanged
    assert Path(path).read_text(encoding="utf-8") == "Пример данных"
    assert storage.load_registry(str(state[1]), LOGGER) == state[2]


@pytest.mark.skipif(os.name == "nt", reason="POSIX directory fsync contract")
def test_first_commit_rejects_unsynced_existing_parent(tmp_path, monkeypatch):
    # Direct persistence callers may have created directories themselves.
    root = tmp_path / "output"
    site = root / "example.test"
    site.mkdir(parents=True)
    state = (site, site / "registry.json", {})
    real_sync = storage._sync_directory

    def fail_sync(directory):
        if directory == root:
            raise OSError("injected dataset parent fsync failure")
        real_sync(directory)

    with monkeypatch.context() as patch:
        patch.setattr(storage, "_sync_directory", fail_sync)
        with pytest.raises(storage.PersistenceError):
            persist(state)
    assert state[2] == {}
    assert not state[1].exists()
    assert not list(site.glob("*.md"))
    assert not (site / ".pending.json").exists()
    assert not persist(state)[0]


@pytest.mark.skipif(os.name == "nt", reason="POSIX directory fsync contract")
def test_first_commit_real_directory_fsync_failure(tmp_path, monkeypatch):
    root = tmp_path / "output"
    site = root / "example.test"
    storage.prepare_output(str(root), site.name)
    state = (site, site / "registry.json", {})
    real_fsync = os.fsync
    parent_identity = (root.stat().st_dev, root.stat().st_ino)

    def fail_parent(fd):
        info = os.fstat(fd)
        if (info.st_dev, info.st_ino) == parent_identity:
            raise OSError("injected low-level directory fsync failure")
        real_fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(storage.os, "fsync", fail_parent)
        with pytest.raises(storage.PersistenceError, match="injected low-level"):
            persist(state)
    assert state[2] == {}
    assert not state[1].exists()
    assert not list(site.glob("*.md"))
    assert not (site / ".pending.json").exists()
    assert not persist(state)[0]
