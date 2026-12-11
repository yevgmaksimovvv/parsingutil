"""Legacy flat files and registry.json storage."""

import datetime
import hashlib
import json
import logging
import os
import re
from typing import Optional
from urllib.parse import urlparse

def get_site_folder_name(base_url: str, fallback: str) -> str:
    """Возвращает безопасное имя папки на основе домена сайта."""
    netloc = urlparse(base_url).netloc or fallback
    if netloc.startswith("www."):
        netloc = netloc[4:]
    safe_name = re.sub(r'[^a-zA-Z0-9._-]', '_', netloc.lower())
    return safe_name or fallback


def resolve_site_code(base_url: str, site_code: Optional[str]) -> str:
    """Определяет имя папки/лога: приоритет у переданного -s, иначе домен сайта."""
    default_name = get_site_folder_name(base_url, "site")
    if not site_code:
        return default_name
    safe_code = re.sub(r'[^a-zA-Z0-9._-]', '_', site_code.strip().lower())
    return safe_code or default_name


def url_to_file_path(url: str, site_code: str, site_output_dir: str, ext: str = "md") -> str:
    """Преобразует URL в путь к файлу в одной папке."""

    # Создаем уникальное имя файла на основе URL
    url_hash = hashlib.md5(url.encode('utf-8')).hexdigest()[:12]
    parsed = urlparse(url)
    path = parsed.path.strip('/')

    # Берем последнюю часть пути для имени файла
    if path and path != '/':
        path_parts = [p for p in path.split('/') if p]
        if path_parts:
            base_name = path_parts[-1]
            # Убираем расширения и небезопасные символы
            base_name = re.sub(r'[<>:"|?*\\]', '_', base_name)
            if '.' in base_name:
                base_name = base_name.rsplit('.', 1)[0]
            if base_name:
                file_name = f"{site_code}_{base_name}_{url_hash}.{ext}"
            else:
                file_name = f"{site_code}_{url_hash}.{ext}"
        else:
            file_name = f"{site_code}_index_{url_hash}.{ext}"
    else:
        file_name = f"{site_code}_index_{url_hash}.{ext}"

    # Все файлы в одну папку
    os.makedirs(site_output_dir, exist_ok=True)
    return os.path.join(site_output_dir, file_name)


def load_registry(registry_path: str, logger: logging.Logger) -> dict:
    """Загружает реестр страниц с хешами и датами."""
    if not os.path.exists(registry_path):
        return {}
    try:
        with open(registry_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception as e:
        logger.warning(f"Не удалось прочитать registry.json: {e}")
        return {}

def save_registry(registry_path: str, registry: dict, logger: logging.Logger) -> None:
    """Сохраняет реестр страниц."""
    try:
        with open(registry_path, "w", encoding="utf-8") as f:
            json.dump(registry, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.warning(f"Не удалось сохранить registry.json: {e}")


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
) -> tuple[bool, str]:
    """Save a page and return (unchanged, stored path)."""
    file_path = url_to_file_path(url, site_code, site_output_dir, ext)
    content_hash = hashlib.sha256(file_content.encode('utf-8')).hexdigest()
    stored = registry.get(normalized_url, {})
    timestamp = datetime.datetime.utcnow().isoformat()
    if stored.get("hash") == content_hash:
        stored_path = stored.get("path", file_path)
        registry[normalized_url] = {
            "hash": content_hash,
            "last_crawled": timestamp,
            "path": stored_path,
        }
        save_registry(registry_path, registry, logger)
        return True, stored_path

    with open(file_path, 'w', encoding='utf-8') as f:
        f.write(file_content)
    registry[normalized_url] = {
        "hash": content_hash,
        "last_crawled": timestamp,
        "path": file_path,
    }
    save_registry(registry_path, registry, logger)
    return False, file_path
