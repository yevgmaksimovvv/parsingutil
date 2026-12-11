"""HTTP URL identity, origin boundaries and robots rules."""

import ipaddress
import re
from urllib.parse import quote, urlsplit

from bs4 import BeautifulSoup

CRAWLER_USER_AGENT = "parsingutil"
EXCLUDED_FILE_EXTENSIONS = {
    "pdf", "doc", "docx", "xls", "xlsx", "zip", "rar", "jpg", "jpeg",
    "png", "gif", "svg", "css", "js", "xml",
}
MAX_URL_LENGTH = 8192
_UNRESERVED = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~"


def _remove_dot_segments(path: str) -> str:
    """Resolve literal dot segments without collapsing repeated slashes."""
    segments = path.split("/")
    out = []
    for index, part in enumerate(segments):
        last = index == len(segments) - 1
        if part == ".":
            if last:
                out.append("")
        elif part == "..":
            if len(out) > 1:
                out.pop()
            if last:
                out.append("")
        else:
            out.append(part)
    return "/".join(out) or "/"


def normalize_url_for_deep_crawl(url: str, base_url: str | None = None) -> str:
    """Canonical HTTP identity. Keep path case, escaped octets and query order."""
    if not isinstance(url, str) or not url or len(url) > MAX_URL_LENGTH:
        raise ValueError("Invalid URL length")
    if any(ord(c) < 33 or ord(c) == 127 for c in url) or "\\" in url:
        raise ValueError("Invalid URL characters")
    if re.search(r"%(?![0-9a-fA-F]{2})", url):
        raise ValueError("Invalid URL escape")
    ref = urlsplit(url)
    query_present = "?" in url.split("#", 1)[0]
    if not ref.scheme and not ref.netloc:
        if base_url is None or url.startswith("//"):
            raise ValueError("Absolute HTTP(S) URL required")
        base = urlsplit(base_url)
        scheme, authority = base.scheme, base.netloc
        if not ref.path:
            path = base.path
            query = ref.query if query_present else base.query
            query_present = query_present or (not ref.path and "?" in base_url.split("#", 1)[0])
        else:
            path = ref.path if ref.path.startswith("/") else base.path.rsplit("/", 1)[0] + "/" + ref.path
            query = ref.query
    else:
        scheme = ref.scheme or (urlsplit(base_url).scheme if base_url else "")
        authority, path, query = ref.netloc, ref.path, ref.query
    if scheme not in ("http", "https") or not authority or "@" in authority:
        raise ValueError("HTTP(S) URL without credentials required")
    parsed = urlsplit(f"{scheme}://{authority}")
    host = parsed.hostname
    if not host or "%" in host:
        raise ValueError("Invalid host")
    port = parsed.port
    if port == 0:
        raise ValueError("Invalid port")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        host = host.encode("idna").decode("ascii").lower()
        if not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9.])?", host):
            raise ValueError("Invalid hostname")
    else:
        host = f"[{address.compressed}]" if address.version == 6 else str(address)
    if port is not None and port != (443 if scheme == "https" else 80):
        host += f":{port}"
    path = quote(_remove_dot_segments(path or "/"), safe="/%:@!$&'()*+,;=-._~")
    query = quote(query, safe="/?%:@!$&'()*+,;=-._~")
    # aiohttp/yarl cannot transmit an explicitly empty query delimiter without
    # conflating it with no query. Reject rather than silently merge identities.
    if query_present and not query:
        raise ValueError("Empty query delimiter is unsupported")
    normalized = f"{scheme}://{host}{path}" + (f"?{query}" if query else "")
    if len(normalized) > MAX_URL_LENGTH:
        raise ValueError("Invalid URL length")
    return normalized


def origin(url: str) -> str:
    parsed = urlsplit(url)
    return f"{parsed.scheme}://{parsed.netloc}"


def address_allowed(value: str, allow_local: bool) -> bool:
    address = ipaddress.ip_address(value)
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
        address = address.ipv4_mapped
    if address.is_loopback:
        return allow_local
    if address.is_multicast or address.is_unspecified or address.is_reserved or address.is_link_local:
        return False
    # Block IPv6 transition addresses that could route to a non-public IPv4
    # destination even though ipaddress considers the outer address global.
    if isinstance(address, ipaddress.IPv6Address) and (
        address.sixtofour or address.teredo
        or address in ipaddress.ip_network("64:ff9b::/96")
        or address in ipaddress.ip_network("64:ff9b:1::/48")
    ):
        return False
    return address.is_global or (allow_local and address.is_private)


def validate_seed(url: str, allow_local: bool = False) -> str:
    normalized = normalize_url_for_deep_crawl(url)
    host = urlsplit(normalized).hostname
    try:
        ipaddress.ip_address(host)
    except ValueError:
        if not allow_local and (host.rstrip(".") == "localhost" or host.rstrip(".").endswith(".localhost")):
            raise ValueError("Local destinations require --allow-local")
    else:
        if not address_allowed(host, allow_local):
            raise ValueError("Destination address is not allowed")
    return normalized


def has_file_extension(url: str, extensions: set[str]) -> bool:
    path = urlsplit(url).path.lower()
    return "." in path.rsplit("/", 1)[-1] and path.rsplit(".", 1)[-1] in extensions


def extract_links(result, current_url: str, base_origin: str) -> list[str]:
    """Discover anchors from the source HTML, not a possibly normalized URL list."""
    html = getattr(result, "html", None)
    if isinstance(html, str):
        soup = BeautifulSoup(html, "html.parser")
        base = soup.find("base", href=True)
        if base:
            try:
                current_url = normalize_url_for_deep_crawl(base["href"], current_url)
            except ValueError:
                return []
        hrefs = (anchor.get("href") for anchor in soup.find_all("a", href=True))
    else:
        hrefs = (item.get("href") if isinstance(item, dict) else item
                 for item in (getattr(result, "links", None) or {}).get("internal", []))
    # The original internal helper accepted a netloc; keep that call shape
    # while applying the current page's scheme to it.
    if "://" not in base_origin:
        base_origin = urlsplit(current_url).scheme + "://" + base_origin
    links = {}
    for href in hrefs:
        if not isinstance(href, str):
            continue
        try:
            url = normalize_url_for_deep_crawl(href.strip(), current_url)
        except (ValueError, UnicodeError):
            continue
        if origin(url) == base_origin and not has_file_extension(url, EXCLUDED_FILE_EXTENSIONS):
            links[url] = None
    return list(links)


def _robots_octets(value: str) -> str:
    """Normalize UTF-8/percent escapes for REP matching without decoding reserved octets."""
    def escape(match):
        char = chr(int(match.group(1), 16))
        return char if char in _UNRESERVED else "%" + match.group(1).upper()
    value = re.sub(r"%([0-9a-fA-F]{2})", escape, value)
    return quote(value, safe="/%:@!$&'()*+,;=?-._~")


def _matches(pattern: str, path: str) -> bool:
    """Prefix glob with REP '*' and trailing '$', using no regex backtracking."""
    anchored = pattern.endswith("$")
    if anchored:
        pattern = pattern[:-1]
    parts = pattern.split("*")
    if len(parts) == 1:
        return path == pattern if anchored else path.startswith(pattern)
    if not path.startswith(parts[0]):
        return False
    start = len(parts[0])
    stop = len(path)
    if anchored and parts[-1]:
        if not path.endswith(parts[-1]):
            return False
        stop -= len(parts[-1])
        parts.pop()
    elif anchored:
        parts.pop()
    for part in parts[1:]:
        index = path.find(part, start, stop)
        if index < 0:
            return False
        start = index + len(part)
    return start <= stop


class RobotsRules:
    """RFC 9309 user-agent grouping and longest matching rule, cached per origin."""

    def __init__(self, text: str):
        groups = []
        agents, rules = [], []
        saw_rule = False
        for line in text.splitlines():
            field, sep, value = line.split("#", 1)[0].partition(":")
            if not sep:
                continue
            field, value = field.strip().lower(), value.strip()
            if field == "user-agent":
                if saw_rule:
                    groups.append((agents, rules))
                    agents, rules, saw_rule = [], [], False
                agents.append(value.lower())
            elif field in ("allow", "disallow") and agents:
                saw_rule = True
                if value.startswith("/"):
                    rules.append((_robots_octets(value), field == "allow"))
        if agents:
            groups.append((agents, rules))
        exact = [rules for agents, rules in groups if CRAWLER_USER_AGENT.lower() in agents]
        selected = exact or [rules for agents, rules in groups if "*" in agents]
        self.rules = [rule for group in selected for rule in group]

    def allows(self, url: str) -> bool:
        parsed = urlsplit(url)
        path = _robots_octets(parsed.path + ("?" + parsed.query if parsed.query else ""))
        if parsed.path == "/robots.txt":
            return True
        matches = [(len(pattern.encode("ascii")), allow)
                   for pattern, allow in self.rules if _matches(pattern, path)]
        return max(matches, default=(0, True))[1]
