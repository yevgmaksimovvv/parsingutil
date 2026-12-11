"""Flat dataset storage with checked paths and recoverable atomic commits."""

import datetime
import hashlib
import json
import logging
import os
import re
import stat
import tempfile
import unicodedata
from contextlib import contextmanager
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse


class PersistenceError(RuntimeError):
    """The dataset cannot be safely read or committed."""


_RESERVED = {"con", "prn", "aux", "nul", "conin$", "conout$",
             *("com" + x for x in "123456789¹²³"),
             *("lpt" + x for x in "123456789¹²³")}
_REGISTRY = "registry.json"
_PENDING = ".pending.json"
_LOCK = ".dataset.lock"


def _portable_name(name: str) -> str:
    if (not name or name in (".", "..") or name.endswith((".", " "))
            or re.search(r'[<>:"/\\|?*\x00-\x1f\x7f]', name)
            or name.split(".", 1)[0].rstrip(" ").casefold() in _RESERVED
            or len(name.encode("utf-8")) > 255
            or len(name.encode("utf-16-le")) // 2 > 255):
        raise PersistenceError(f"Unsafe filesystem component: {name!r}")
    return name


def _site_name(code: str) -> str:
    _portable_name(code)
    if (not re.fullmatch(r"[a-z0-9._-]+", code)
            or code == "logs" or len(code) > 231):
        raise PersistenceError(f"Unsafe site code: {code!r}")
    return code


def get_site_folder_name(base_url: str, fallback: str) -> str:
    netloc = urlparse(base_url).netloc or fallback
    if netloc.startswith("www."):
        netloc = netloc[4:]
    return _site_name(re.sub(r"[^a-zA-Z0-9._-]", "_", netloc.lower()) or fallback)


def resolve_site_code(base_url: str, site_code: Optional[str]) -> str:
    if not site_code or not site_code.strip():
        return get_site_folder_name(base_url, "site")
    if re.search(r'[/\\:\x00-\x1f\x7f]', site_code):
        raise PersistenceError("Site code must not contain path separators, drive or control characters")
    return _site_name(re.sub(r"[^a-zA-Z0-9._-]", "_", site_code.strip().lower()))


def _artifact_name(url: str, site_code: str, ext: str) -> str:
    _site_name(site_code)
    if ext not in ("md", "html"):
        raise PersistenceError("Unsupported artifact extension")
    digest = hashlib.md5(url.encode("utf-8")).hexdigest()[:12]
    path = urlparse(url).path.strip("/")
    base = "index" if not path else path.split("/")[-1]
    if path:
        base = re.sub(r'[<>:"|?*\\]', "_", base)
        if "." in base:
            base = base.rsplit(".", 1)[0]
    name = f"{site_code}_{base}_{digest}.{ext}" if base else f"{site_code}_{digest}.{ext}"
    return _portable_name(name)


def _absolute(path) -> Path:
    return Path(os.path.abspath(path))


def _stat(path: Path):
    try:
        return path.lstat()
    except FileNotFoundError:
        return None


def _is_link(info) -> bool:
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    )


def _directory(path, *, create=False, sync_parents=False) -> Path:
    """Validate ancestry, optionally creating and durably linking directories."""
    path = _absolute(path)
    for part in (*reversed(path.parents), path):
        info = _stat(part)
        if info is None and create:
            part.mkdir(exist_ok=True)
            info = _stat(part)
        if info is None or _is_link(info) or not stat.S_ISDIR(info.st_mode):
            raise PersistenceError(f"Missing or unsafe directory: {part}")
        if (create or sync_parents) and part != part.parent:
            # Even an existing entry may be left by a failed earlier mkdir/fsync.
            # Persist the parent before creating or committing anything below it.
            _sync_directory(part.parent)
    return path


def _name_key(name: str) -> str:
    return unicodedata.normalize("NFC", name).casefold().rstrip(". ")


def _directory_index(directory: Path) -> dict[str, list[str]]:
    index: dict[str, list[str]] = {}
    for entry in directory.iterdir():
        index.setdefault(_name_key(entry.name), []).append(entry.name)
    return index


def _child(directory, name: str, *, is_directory=False, entries=None) -> Path:
    parent = _directory(directory)
    _portable_name(name)
    if entries is None:
        entries = _directory_index(parent)
    for existing in entries.get(_name_key(name), ()):
        if existing != name:
            raise PersistenceError(f"Portable filename collision: {existing!r} and {name!r}")
    path = parent / name
    info = _stat(path)
    if info is not None:
        valid = stat.S_ISDIR(info.st_mode) if is_directory else (
            stat.S_ISREG(info.st_mode) and info.st_nlink == 1
        )
        if _is_link(info) or not valid:
            raise PersistenceError(f"Unsafe filesystem entry: {path}")
    return path


def prepare_output(output_dir: str, site_code: str) -> Path:
    """Create checked dataset/log directories and return the reserved log path."""
    try:
        root = _directory(output_dir, create=True)
        dataset = _child(root, _site_name(site_code), is_directory=True)
        logs = _child(root, "logs", is_directory=True)
        _directory(dataset, create=True)
        _directory(logs, create=True)
        return _child(logs, f"{site_code}.log")
    except OSError as exc:
        raise PersistenceError(f"Cannot prepare output: {exc}") from exc


def url_to_file_path(url: str, site_code: str, site_output_dir: str, ext: str = "md") -> str:
    name = _artifact_name(url, site_code, ext)
    try:
        _directory(site_output_dir, create=True)
        _child(site_output_dir, name)
        return os.path.normpath(os.path.join(site_output_dir, name))
    except OSError as exc:
        raise PersistenceError(f"Cannot prepare artifact directory: {exc}") from exc


@contextmanager
def dataset_lock(directory):
    """Reject overlapping transactions; OS releases the lock on process exit."""
    try:
        # Direct callers and retries must also establish directory durability.
        directory = _directory(directory, sync_parents=True)
        path = _child(directory, _LOCK)
        fd = os.open(path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
                     | getattr(os, "O_NONBLOCK", 0), 0o600)
    except OSError as exc:
        raise PersistenceError(f"Cannot prepare dataset lock: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size:
            raise PersistenceError(f"Unsafe dataset lock: {path}")
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise PersistenceError(f"Dataset is locked or locking is unavailable: {directory}") from exc
        yield
    finally:
        os.close(fd)


def _sync_directory(directory: Path) -> None:
    if os.name != "nt":
        fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _atomic_write(path: Path, content: bytes) -> None:
    path = _child(path.parent, path.name)
    fd, temporary = tempfile.mkstemp(prefix=".parsingutil-", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        _child(path.parent, path.name)
        os.replace(temporary, path)
        _sync_directory(path.parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _write_json(path: Path, value: dict) -> None:
    _atomic_write(path, json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8"))


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise PersistenceError(f"Duplicate JSON key: {key!r}")
        result[key] = value
    return result


def _invalid_constant(value):
    raise PersistenceError(f"Invalid JSON constant: {value}")


def _read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_pairs,
                      parse_constant=_invalid_constant)


def _valid_hash(value) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _check_record_parent(raw: str, directory: Path) -> None:
    # Preserve genuine legacy relative paths, including a parent directory in
    # --output-dir, but reject lexical aliases that do not exist on disk.
    path = Path(raw)
    if path.anchor and not path.is_absolute():
        raise PersistenceError("Registry contains a drive-relative path")
    if path.is_absolute():
        cursor = _directory(path.anchor)
        parts = path.parts[1:-1]
    else:
        cursor = _directory(Path.cwd())
        parts = path.parts[:-1]
    for part in parts:
        cursor = cursor.parent if part == ".." else cursor / part
        info = _stat(cursor)
        if info is None or _is_link(info) or not stat.S_ISDIR(info.st_mode):
            raise PersistenceError(f"Unsafe registry parent: {cursor}")
    if cursor != directory:
        raise PersistenceError(f"Registry path has an unexpected parent: {raw!r}")


def _record_path(url: str, record: dict, directory: Path, entries=None) -> Path:
    if not isinstance(url, str) or not url or not isinstance(record, dict):
        raise PersistenceError("Invalid registry entry")
    if not _valid_hash(record.get("hash")):
        raise PersistenceError("Invalid registry artifact digest")
    timestamp = record.get("last_crawled")
    if not isinstance(timestamp, str):
        raise PersistenceError("Invalid registry timestamp")
    try:
        datetime.datetime.fromisoformat(timestamp)
    except ValueError as exc:
        raise PersistenceError("Invalid registry timestamp") from exc
    raw = record.get("path")
    if not isinstance(raw, str) or not raw or "\x00" in raw:
        raise PersistenceError("Invalid registry path")
    path = _absolute(raw)
    ext = path.suffix.removeprefix(".")
    expected = _artifact_name(url, directory.name, ext)
    if path != directory / expected:
        raise PersistenceError(f"Registry path does not match the generated artifact: {raw!r}")
    _check_record_parent(raw, directory)
    return _child(directory, expected, entries=entries)


def _validate_registry(registry, directory: Path) -> None:
    if not isinstance(registry, dict):
        raise PersistenceError("Registry must be a JSON object")
    owners = set()
    entries = _directory_index(directory)
    for url, record in registry.items():
        path = _record_path(url, record, directory, entries)
        key = _name_key(path.name)
        if key in owners:
            raise PersistenceError(f"Multiple registry entries own {path.name}")
        owners.add(key)


def _registry_file(registry_path: str) -> Path:
    path = _absolute(registry_path)
    if path.name != _REGISTRY:
        raise PersistenceError("Invalid registry filename")
    return _child(path.parent, _REGISTRY)


def load_registry(registry_path: str, logger: logging.Logger) -> dict:
    """Read legacy records strictly; never silently reset invalid state."""
    try:
        path = _registry_file(registry_path)
        data = _read_json(path) if path.exists() else {}
        _validate_registry(data, path.parent)
        return data
    except (OSError, ValueError) as exc:
        raise PersistenceError(f"Cannot read registry: {exc}") from exc


def save_registry(registry_path: str, registry: dict, logger: logging.Logger) -> None:
    """Atomically commit validated state; caller must hold the dataset lock."""
    try:
        path = _registry_file(registry_path)
        _validate_registry(registry, path.parent)
        _write_json(path, registry)
    except (OSError, ValueError) as exc:
        raise PersistenceError(f"Cannot commit registry: {exc}") from exc


def _digest(path: Path):
    if not path.exists():
        return None
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _clear_pending(path: Path) -> None:
    path.unlink()
    _sync_directory(path.parent)


def _recover(registry_path: str, logger: logging.Logger) -> dict:
    registry = load_registry(registry_path, logger)
    directory = _absolute(registry_path).parent
    pending = _child(directory, _PENDING)
    if not pending.exists():
        return registry

    entry = _read_json(pending)
    if (not isinstance(entry, dict)
            or set(entry) != {"version", "url", "before", "after", "previous_hash"}
            or entry["version"] != 1):
        raise PersistenceError("Invalid pending transaction")
    url, before, after = entry["url"], entry["before"], entry["after"]
    target = _record_path(url, after, directory)
    old_target = _record_path(url, before, directory) if before is not None else None
    previous_hash = entry["previous_hash"]
    if previous_hash is not None and (not _valid_hash(previous_hash) or old_target != target):
        raise PersistenceError("Invalid previous artifact in pending transaction")

    current = registry.get(url)
    if current != before and current != after:
        raise PersistenceError("Registry conflicts with pending transaction")
    updated = dict(registry)
    updated[url] = after
    _validate_registry(updated, directory)
    actual = _digest(target)
    if actual == after["hash"]:
        if current != after:
            save_registry(registry_path, updated, logger)
        registry = updated
    elif current != before or actual != previous_hash:
        raise PersistenceError("Artifact conflicts with pending transaction; recovery requires inspection")
    _clear_pending(pending)
    logger.info("Recovered interrupted dataset transaction")
    return registry


def load_dataset(registry_path: str, logger: logging.Logger) -> dict:
    """Load state and resolve an interrupted transaction before crawling."""
    try:
        with dataset_lock(_absolute(registry_path).parent):
            return _recover(registry_path, logger)
    except (OSError, ValueError) as exc:
        raise PersistenceError(f"Cannot recover dataset: {exc}") from exc


def _select_storage_key(requested_url: str, canonical: str, registry: dict) -> str:
    """Choose a stable requested identity while holding the dataset lock.

    New observations record their known canonical requested identity. Legacy
    records have no such proof; the old lossy normalizer is only a collision
    detector, never a source of equivalence.
    """
    from urllib.parse import urlsplit, urlunsplit
    from crawl4ai.utils import normalize_url_for_deep_crawl as legacy_normalize
    from .urls import normalize_url_for_deep_crawl as normalize

    if normalize(requested_url) != canonical:
        raise PersistenceError("Requested identity disagrees with canonical key")

    possible_legacy = set()
    for candidate in (requested_url, canonical):
        parts = urlsplit(candidate)
        # urllib.parse.urljoin in the old normalizer can collapse repeated
        # slashes in relative paths before the absolute URL was persisted.
        collapsed = urlunsplit(parts._replace(path=re.sub(r"/{2,}", "/", parts.path)))
        for spelling in (candidate, collapsed):
            try:
                possible_legacy.add(normalize(legacy_normalize(spelling, spelling)))
            except (ValueError, UnicodeError, TypeError):
                continue

    equivalent = []
    uncertain = False
    for key, record in registry.items():
        try:
            identity = normalize(key)
        except (ValueError, UnicodeError):
            if key == canonical:
                raise PersistenceError("Invalid stored URL identity") from None
            continue
        if "canonical_requested_url" in record:
            if record["canonical_requested_url"] != identity:
                raise PersistenceError("Invalid recorded canonical requested identity")
            # This entry is a known observation of a distinct requested URL.
        elif identity != canonical and identity in possible_legacy:
            uncertain = True
        if identity == canonical:
            equivalent.append(key)
    if uncertain or len(equivalent) > 1:
        raise PersistenceError("Ambiguous legacy URL identity; no artifact written")
    return equivalent[0] if equivalent else canonical


def persist_page(
    url: str,
    normalized_url: str,
    site_code: str,
    site_output_dir: str,
    ext: str,
    file_content: str,
    registry: dict,
    registry_path: str,
    logger: logging.Logger,
    *, canonical_identity: bool = False,
) -> tuple[bool, str]:
    """Commit a page under an exclusive lock, then update the caller's state."""
    try:
        directory = _directory(site_output_dir)
        if directory.name != site_code or _absolute(registry_path) != directory / _REGISTRY:
            raise PersistenceError("Dataset and registry paths disagree")
        with dataset_lock(directory):
            current = _recover(registry_path, logger)
            canonical = normalized_url
            if canonical_identity:
                normalized_url = _select_storage_key(url, canonical, current)
            name = _artifact_name(normalized_url, site_code, ext)
            target = _child(directory, name)
            before = current.get(normalized_url)
            owned = before is not None and _record_path(normalized_url, before, directory) == target
            for other_url, record in current.items():
                if other_url != normalized_url and _name_key(
                        _absolute(record["path"]).name) == _name_key(name):
                    raise PersistenceError(f"Artifact already owned by another URL: {name}")

            actual = _digest(target)
            if actual is not None and not owned:
                raise PersistenceError(f"Refusing to overwrite an unregistered artifact: {target}")
            content = file_content.encode("utf-8")
            digest = hashlib.sha256(content).hexdigest()
            unchanged = owned and before["hash"] == digest and actual == digest
            file_path = before["path"] if owned else os.path.normpath(os.path.join(site_output_dir, name))
            timestamp = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None).isoformat()
            after = {**(before or {}), "hash": digest, "last_crawled": timestamp, "path": file_path}
            if canonical_identity:
                after["canonical_requested_url"] = canonical
            updated = dict(current)
            updated[normalized_url] = after
            _validate_registry(updated, directory)

            if unchanged:
                save_registry(registry_path, updated, logger)
            else:
                pending = _child(directory, _PENDING)
                _write_json(pending, {"version": 1, "url": normalized_url, "before": before,
                                      "after": after, "previous_hash": actual})
                _atomic_write(target, content)
                if _digest(target) != digest:
                    raise PersistenceError("Artifact verification failed after write")
                save_registry(registry_path, updated, logger)
                _clear_pending(pending)

            registry.clear()
            registry.update(updated)
            return unchanged, file_path
    except (OSError, ValueError) as exc:
        raise PersistenceError(f"Cannot persist page: {exc}") from exc
