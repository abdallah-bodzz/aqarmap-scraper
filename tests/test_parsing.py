"""Parser, type mapping, scrubbing and network-policy rules."""
import json

import pytest

from .conftest import listing_page

URL = "https://aqarmap.com.eg/en/for-rent/property-type/"


def test_results_page_is_read_from_the_payload(mod, results_html):
    pp = mod.parse_page(results_html, URL)
    assert (pp.parse_source, pp.id_match) == ("payload", True)
    assert [r["id"] for r in pp.rows] == [7416775, 7298779]
    assert mod.schema_canary(pp) == []


def test_payload_fields(mod, results_html):
    first = mod.parse_page(results_html, URL).rows[0]
    assert (first["daily_rate"], first["price_monthly"], first["governorate"]) == (800, 20000, "Alexandria")
    assert json.loads(first["amenities_codes"]) == ["SECURITY", "ELEVATOR"]
    assert first["lat"] == pytest.approx(31.2765)


def test_phone_numbers_are_not_stored(mod, results_html):
    raw = json.dumps(mod.unzjson(mod.parse_page(results_html, URL).rows[0]["raw_json"]))
    assert "+2011" not in raw


@pytest.mark.parametrize("slug,expected", [
    ("seperate-villa", "villa"), ("duplex-garden", "duplex"), ("rwf", "roof"),
    ("kindergarten", "kindergarten"), ("corporate-branch", "corporate-branch")])
def test_live_slugs_are_classified(mod, slug, expected):
    assert mod.parse_page(listing_page([1], 10, slug, "x"), URL).rows[0]["property_type"] == expected


def test_site_label_is_the_fallback_and_unknown_stays_empty(mod):
    assert mod.parse_page(listing_page([1], 10, "zzz", "Studio"), URL).rows[0]["property_type"] == "studio"
    row = mod.parse_page(listing_page([1], 10, "zzz", "Spaceport"), URL).rows[0]
    assert (row["property_type"], row["property_type_raw"]) == (None, "zzz")


@pytest.mark.parametrize("url", ["http://aqarmap.com.eg/en/", "https://example.com/", "https://aqarmap.com.eg.evil.io/"])
def test_only_the_https_site_is_requested(mod, url):
    with pytest.raises(mod.RobotsDisallowed):
        mod.check_url(url)


@pytest.mark.parametrize("status,headers,kind", [
    (202, {}, "js-challenge"), (405, {"x-amzn-waf-action": "captcha"}, "captcha"),
    (403, {"cf-mitigated": "challenge"}, "js-challenge"), (200, {}, None)])
def test_challenge_classification(mod, status, headers, kind):
    assert mod.challenge_kind(mod.Fetched(status, "ok", URL, headers=headers)) == kind


def test_crawl_delay_also_spaces_the_next_request(mod):
    import asyncio
    import time

    async def go():
        limiter = mod.RateLimiter(1000)
        await limiter.wait()
        limiter.raise_floor(0.2)
        start = time.monotonic()
        await limiter.wait()
        first = time.monotonic() - start
        start = time.monotonic()
        await limiter.wait()
        return first, time.monotonic() - start

    first, second = asyncio.run(go())
    assert first >= 0.19 and second >= 0.19
