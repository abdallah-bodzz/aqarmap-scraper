"""End-to-end runs of the command line against a fake site."""
import csv
import json
import sqlite3

import pytest

from .conftest import listing_page


def last_run():
    with sqlite3.connect("t.db") as db:
        return db.execute("SELECT stopped_reason, complete, seen FROM runs ORDER BY id DESC LIMIT 1").fetchone()


def fresh_pages(total):
    return lambda n: listing_page(range(n * 10, n * 10 + 5), total)


def test_max_pages_reason_has_coverage_context(site, cli, capsys):
    site.default = fresh_pages(100)
    assert cli("crawl", "--max-pages", "3") == 0
    reason = "reached --max-pages 3 (of ~20 expected pages; 15 of ~100 site total, 15.0%)"
    assert last_run() == (reason, 0, 15)
    capsys.readouterr()
    assert cli("status") == 0
    assert reason in capsys.readouterr().out


def test_repeating_ids_end_a_complete_cycle(site, cli):
    last = listing_page(range(10, 20), 20)
    site.pages = {1: listing_page(range(10), 20), 2: last}
    site.default = lambda n: last
    assert cli("crawl", "--stop-after-repeat", "3") == 0
    reason, complete, seen = last_run()
    assert reason.startswith("repeating ids on pages 3-5 (") and (complete, seen) == (1, 20)
    assert max(site.requested) == 5


def test_repeating_ids_far_below_the_total_is_incomplete(site, cli):
    page = listing_page(range(10), 500)
    site.default = lambda n: page
    assert cli("crawl", "--stop-after-repeat", "2") == 7
    assert last_run()[1] == 0


def test_resume_skips_stored_pages(site, cli):
    site.default = fresh_pages(100)
    cli("crawl", "--max-pages", "2")
    site.requested.clear()
    cli("crawl", "--max-pages", "3")
    assert site.requested == [1, 3]


def test_empty_page_ends_the_cycle(site, cli):
    site.pages = {1: listing_page(range(10), 10)}
    assert cli("crawl") == 0
    assert last_run()[0].startswith("empty page 2 (")


def test_passes_flag_is_gone(cli):
    with pytest.raises(SystemExit):
        cli("crawl", "--passes", "2")


def test_offline_commands(site, cli, tmp_path):
    site.default = fresh_pages(100)
    cli("crawl", "--max-pages", "2")
    assert cli("reparse") == 0
    assert cli("validate") == 0
    for fmt in ("csv", "jsonl", "xlsx", "parquet"):
        if fmt in ("xlsx", "parquet"):
            pytest.importorskip({"xlsx": "openpyxl", "parquet": "pyarrow"}[fmt])
        assert cli("export", "--format", fmt, "--out", "out") == 0
        assert (tmp_path / f"out.{fmt}").stat().st_size > 0
    with open("out.csv", encoding="utf-8-sig", newline="") as f:
        assert len(list(csv.reader(f))) == 11
    assert json.loads((tmp_path / "runs" / "1.json").read_text(encoding="utf-8"))["listings_seen"] == 10


@pytest.mark.parametrize("robots,code", [((500, "oops"), 2), ((200, "<html></html>"), 2),
                                         ((200, "User-agent: *\nDisallow: /en/\n"), 2)])
def test_robots_fails_closed(site, cli, robots, code):
    site.robots = robots
    assert cli("crawl", "--max-retries", "1") == code
    assert site.requested == []


def test_changed_page_structure_exits_5_and_stores_nothing(site, cli):
    site.default = lambda n: "<html><body>redesign</body></html>"
    assert cli("crawl") == 5
    with sqlite3.connect("t.db") as db:
        assert db.execute("SELECT COUNT(*) FROM listings").fetchone()[0] == 0


def test_blocked_exits_3(site, cli):
    site.status = 403
    assert cli("crawl", "--block-limit", "2") == 3


def test_older_schema_is_refused(cli):
    assert cli("status") == 0
    with sqlite3.connect("t.db") as db:
        db.execute("UPDATE meta SET value='4' WHERE key='schema_version'")
    assert cli("status") == 1


def test_deep_probe_reports_clamped_pagination_and_type_union(site, cli, capsys):
    def clamped(n):
        n = min(n, 12)
        slug, label = ("zzz", "Spaceport") if n == 3 else ("apartment", "Apartment")
        return listing_page(range(n * 10, n * 10 + 10), 1000, slug, label)

    site.default = clamped
    assert cli("probe", "--deep") == 0
    out = capsys.readouterr().out
    assert "Repetition seems to start near page 12" in out
    assert "30 of 40 listings classified (75.0%" in out and "zzz (Spaceport)" in out


def test_diagnose_reports_the_accepted_transport(mod, monkeypatch, cli, capsys):
    async def get(self, url, guard):
        ok = self.transport == "curl"
        return mod.Fetched(200 if ok else 403, "User-agent: *\n" if ok else "denied", url)

    monkeypatch.setattr(mod.Fetcher, "get", get)
    monkeypatch.setattr(mod.asyncio, "sleep", lambda s, _real=mod.asyncio.sleep: _real(0))
    assert cli("probe", "--diagnose") == 0
    assert "Keep the default --fetcher curl" in capsys.readouterr().out


def test_diagnose_does_not_trust_robots_alone(mod, monkeypatch, cli, capsys):
    async def get(self, url, guard):
        if url.endswith("/robots.txt") and self.transport == "curl":
            return mod.Fetched(200, "User-agent: *\n", url)
        return mod.Fetched(202, "", url, headers={"x-amzn-waf-action": "challenge"})

    monkeypatch.setattr(mod.Fetcher, "get", get)
    monkeypatch.setattr(mod.asyncio, "sleep", lambda s, _real=mod.asyncio.sleep: _real(0))
    assert cli("probe", "--diagnose") == 3
    out = capsys.readouterr().out
    assert "Keep the default" not in out and "JavaScript challenge" in out
