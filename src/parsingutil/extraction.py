"""Extraction results and versioned source metadata."""

from dataclasses import dataclass
import hashlib
import json

from bs4 import BeautifulSoup


FORMATS = {"html", "raw-md", "filtered-md"}
# Crawl4AI 0.9.4 returns these diagnostic strings instead of raising.
# No per-format error flag is available. Legitimate Markdown beginning with
# a matching prefix is indistinguishable; conservatively classify it as failed.
GENERATION_ERRORS = (
    "Error converting HTML to markdown:",
    "Error generating fit markdown:",
    "Error in markdown generation:",
)


@dataclass(frozen=True)
class Extraction:
    requested_format: str
    actual_format: str | None
    content: str | None
    status: str
    fallback_reason: str | None = None

    @property
    def extension(self) -> str:
        return "html" if self.actual_format == "html" else "md"

    @property
    def content_sha256(self) -> str | None:
        if self.content is None:
            return None
        return hashlib.sha256(self.content.encode("utf-8")).hexdigest()


def extract_title(result) -> str:
    """Choose a valid metadata, HTML or Markdown title."""
    metadata = getattr(result, "metadata", None)
    if isinstance(metadata, dict):
        for key in ("title", "og:title"):
            title = metadata.get(key)
            if isinstance(title, str) and title.strip():
                return title.strip()
    html = getattr(result, "html", None)
    if isinstance(html, str) and html.strip():
        tag = BeautifulSoup(html, "html.parser").find("title")
        if tag and tag.get_text(strip=True):
            return tag.get_text().strip()
    markdown = getattr(result, "markdown", None)
    candidates = (markdown,) if isinstance(markdown, str) else (
        getattr(markdown, "fit_markdown", None),
        getattr(markdown, "raw_markdown", None),
    )
    for candidate in candidates:
        if isinstance(candidate, str):
            for line in candidate.splitlines()[:10]:
                line = line.strip()
                for prefix in ("# ", "## "):
                    if line.startswith(prefix) and line[len(prefix):].strip():
                        return line[len(prefix):].strip()
    return "Без заголовка"


def _state(value, *, markdown: bool) -> str:
    if value is None:
        return "missing"
    if not isinstance(value, str):
        return "failed"
    if not value.strip():
        return "empty"
    if markdown and value.lstrip().startswith(GENERATION_ERRORS):
        return "failed"
    return "ok"


def extract_content(result, content_format: str) -> Extraction:
    """Only filtered Markdown may fall back to raw; never substitute silently."""
    if content_format not in FORMATS:
        raise ValueError(f"Unsupported content format: {content_format}")
    if getattr(result, "success", True) is False:
        return Extraction(content_format, None, None, "failed")

    if content_format == "html":
        content = getattr(result, "html", None)
        state = _state(content, markdown=False)
    else:
        markdown = getattr(result, "markdown", None)
        raw = markdown if isinstance(markdown, str) else getattr(markdown, "raw_markdown", None)
        fit = getattr(markdown, "fit_markdown", None)
        content = fit if content_format == "filtered-md" else raw
        state = _state(content, markdown=True)
        if content_format == "filtered-md" and state != "ok":
            raw_state = _state(raw, markdown=True)
            if raw_state == "ok":
                return Extraction(content_format, "raw-md", raw, "ok", f"filtered_{state}")
            if raw_state == "failed":
                state = "failed"

    if state == "ok":
        return Extraction(content_format, content_format, content, "ok")
    return Extraction(content_format, None, None, "failed" if state == "failed" else "empty")


def _yaml_scalar(value) -> str:
    # YAML 1.2.2 §5.1 excludes literal U+FFFE/U+FFFF and surrogates.
    # Preserve valid Unicode scalar values via escapes; reject lone surrogates.
    if isinstance(value, str) and any(0xd800 <= ord(char) <= 0xdfff for char in value):
        raise ValueError("Metadata contains an invalid Unicode surrogate")
    # JSON double-quoted scalars are YAML-compatible. Escape HTML comment
    # delimiters and YAML line-break/control characters without losing Unicode.
    encoded = json.dumps(value, ensure_ascii=False).replace("--", r"\u002d\u002d")
    return "".join(
        f"\\u{ord(char):04x}" if char in "<>\u2028\u2029\ufeff\ufffe\uffff"
        or 0x7f <= ord(char) <= 0x9f else char
        for char in encoded
    )


def format_page(page: Extraction, normalized_url: str, page_title: str) -> str:
    """Write schema v2 metadata and the exact UTF-8 content, without timestamps."""
    if page.status != "ok" or page.content is None:
        raise ValueError("Cannot serialize unsuccessful extraction")
    metadata = {
        "schema_version": 2,
        "URL": normalized_url,
        "Заголовок": page_title,
        "requested_format": page.requested_format,
        "actual_format": page.actual_format,
        "fallback_reason": page.fallback_reason,
        "content_sha256": page.content_sha256,
    }
    envelope = "---\n" + "\n".join(f"{key}: {_yaml_scalar(value)}" for key, value in metadata.items()) + "\n---\n"
    if page.extension == "html":
        return "<!--\n" + envelope + "-->\n" + page.content
    return envelope + "\n" + page.content
