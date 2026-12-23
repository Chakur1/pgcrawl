import pytest

from pgcrawl.page import normalize, parse


@pytest.mark.parametrize("raw, expected", [
    ("HTTP://Example.COM", "http://example.com/"),
    ("http://example.com:80/a#frag", "http://example.com/a"),
    ("https://example.com:8443/a?b=1", "https://example.com:8443/a?b=1"),
])
def test_equivalent_urls_become_one(raw, expected):
    assert normalize(raw)[0] == expected


@pytest.mark.parametrize("raw", ["mailto:a@b.c", "javascript:void(0)", "http://", "http://x:bad/", "http://[x"])
def test_uncrawlable_urls_are_rejected(raw):
    assert normalize(raw) is None


def test_links_images_title():
    page = parse("http://a.com/dir/x", b"""
        <title> Hello
          world </title><a href="y">1</a><a href="y#top">2</a><a rel="nofollow" href="z">3</a>
        <a href="//b.com/">4</a><img src="/i.png">""")
    assert page.title == "Hello world"
    assert page.links == {"http://a.com/dir/y": "a.com", "http://b.com/": "b.com"}
    assert list(page.images) == ["http://a.com/i.png"]


def test_unknown_charset_and_nul_bytes_do_not_crash():
    assert parse("http://a.com/", b"<title>a\0b</title>", "no-such-charset").title == "ab"
