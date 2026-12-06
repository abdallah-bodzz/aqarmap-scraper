"""Shared fixtures. Nothing here touches the network: `Fetcher.get` is replaced by a fake site."""
import json
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = Path(__file__).resolve().parent / "fixtures"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import aqarmap_scraper as scraper  # noqa: E402

ROBOTS = "User-agent: *\nDisallow: /private/\n"


def listing_page(ids, total, slug="apartment", label="Apartment") -> str:
    cards, payload = [], []
    for i in ids:
        cards.append(
            f'<article class="listing-card" aria-labelledby="listing-{i}-title">'
            f'<a href="/en/listing/{i}-x/"><h2 id="listing-{i}-title">Home {i}</h2></a>'
            f'<data value="9000">EGP 9,000 /month</data>'
            '<ul><li><i class="size-icon"></i><span>90</span></li></ul>'
            '<a href="/en/for-rent/property-type/alexandria/smouha/">Smouha</a></article>')
        payload.append({
            "id": i, "slug": f"home-{i}", "title": f"Home {i}", "price": 9000, "area": 90,
            "location": {"id": 1, "slug": "smouha", "title_full_path": "Alexandria / Smouha", "parent": {"id": 2}},
            "previewDetails": {"propertyTypeSlug": slug, "propertyTypeTitle": label}})
    stream = "9:" + json.dumps({"initialListings": payload, "initialQuery": "section=2"}, separators=(",", ":"))
    return (f"<html><head><title>Results</title></head><body><h1>{total} Properties for rent</h1>{''.join(cards)}"
            f"<script>self.__next_f.push([1,{json.dumps(stream)}])</script></body></html>")


class FakeSite:
    """pages: page number -> html. Unlisted pages return `default(n)`."""

    def __init__(self):
        self.pages, self.default, self.robots, self.status = {}, None, (200, ROBOTS), 200
        self.requested = []

    async def get(self, fetcher, url, guard):
        guard(url)
        if urlparse(url).path == "/robots.txt":
            return scraper.Fetched(self.robots[0], self.robots[1], url)
        n = int(parse_qs(urlparse(url).query).get("page", ["1"])[0])
        self.requested.append(n)
        html = self.pages.get(n) or (self.default(n) if self.default else listing_page([], 10))
        return scraper.Fetched(self.status, html, url)


@pytest.fixture
def mod():
    return scraper


@pytest.fixture
def site(monkeypatch):
    fake = FakeSite()

    async def get(self, url, guard):
        return await fake.get(self, url, guard)

    monkeypatch.setattr(scraper.Fetcher, "get", get)
    return fake


@pytest.fixture
def cli(tmp_path, monkeypatch):
    """Run the real command line inside a temp directory."""
    monkeypatch.chdir(tmp_path)

    def run(*args):
        fast = ["--rps", "1000", "--backoff-base", "0", "--db", "t.db"]
        return scraper.main([*args, *fast])

    return run


@pytest.fixture
def results_html() -> str:
    return (FIXTURES / "results_page_1.html").read_text(encoding="utf-8")
