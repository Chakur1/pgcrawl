"""Pure functions: URLs and HTML in, data out. No network, no database."""

import hashlib
from dataclasses import dataclass
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit, urlunsplit

DEFAULT_PORTS = {"http": 80, "https": 443}


def normalize(url, base=None):
    """Return (url, host) in canonical form, or None if it is not crawlable."""
    try:
        parts = urlsplit(urljoin(base, url.strip()) if base else url.strip())
        port = parts.port
    except ValueError:
        return None
    if parts.scheme not in DEFAULT_PORTS or not parts.hostname:
        return None
    host = parts.hostname
    if ":" in host:
        host = f"[{host}]"
    if port and port != DEFAULT_PORTS[parts.scheme]:
        host = f"{host}:{port}"
    url = urlunsplit((parts.scheme, host, parts.path or "/", parts.query, ""))
    if "\0" in url or len(url) > 2000:  # PostgreSQL: no NULs, and index rows have a size limit
        return None
    return url, host


@dataclass
class Page:
    sha256: bytes
    title: str | None
    html: str
    links: dict   # url -> host
    images: dict


class _Extractor(HTMLParser):
    def __init__(self, base):
        super().__init__()
        self.base, self.links, self.images = base, {}, {}
        self.title, self._in_title = None, False

    def _add(self, found, url):
        target = normalize(url, self.base) if url else None
        if target:
            found[target[0]] = target[1]

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "a" and "nofollow" not in (attrs.get("rel") or ""):
            self._add(self.links, attrs.get("href"))
        elif tag == "img":
            self._add(self.images, attrs.get("src"))
        elif tag == "base" and attrs.get("href"):
            base = normalize(attrs["href"], self.base)
            self.base = base[0] if base else self.base
        elif tag == "title" and self.title is None:
            self._in_title, self.title = True, ""

    def handle_endtag(self, tag):
        if tag == "title":
            self._in_title = False

    def handle_data(self, data):
        if self._in_title:
            self.title += data


def parse(url, body, charset="utf-8"):
    try:
        html = body.decode(charset, "replace")
    except LookupError:  # the server named a charset that does not exist
        html = body.decode("utf-8", "replace")
    html = html.replace("\0", "")
    extractor = _Extractor(url)
    extractor.feed(html)
    title = " ".join(extractor.title.split()) if extractor.title else None
    return Page(hashlib.sha256(body).digest(), title, html, extractor.links, extractor.images)
