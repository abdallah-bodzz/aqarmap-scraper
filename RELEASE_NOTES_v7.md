# Release v7.0.0 (v5, v6, v7)

## The block

v5's `httpx` client got HTTP 403 on every request, `robots.txt` included. On 2026-12-05 `probe --diagnose` showed `httpx` 403, headless Chromium 403 and `curl_cffi` with browser impersonation 200. That points to a client-fingerprint filter. Why Chromium was refused is an inference (headless detection), not a measurement.

## v5 to v6

- Default transport is `curl_cffi`; `--fetcher`, `--impersonate`, `--challenge-wait`, `probe --diagnose`.
- `robots.txt` fails closed and is checked on every request and redirect. HTTPS to the one host only.
- Challenge classification. A CAPTCHA stops the run.
- Fixed: jitter could undercut `Crawl-delay` by up to 15%.

## v6 to v7

- A cycle ends after `--stop-after-repeat` (5) pages with nothing new. Safety limit +50% to +10%.
- `stopped_reason` carries coverage context.
- Four more property slugs mapped; site-label fallback; `probe --deep` type coverage and repetition report.
- `--passes` removed. v4 `detail_*` columns and old migrations removed. One `Fetcher` class.
- The 22 v4 tests covered detail-page code that no longer exists. Replaced with 32 offline tests.

## What v7 does not do

- Request detail pages.
- Use stealth plugins, proxy rotation, CAPTCHA solving or logins, or offer a `robots.txt` override.
- Migrate a v4 or older database. Use v6 once first ([runbook](docs/RUNBOOK.md#migrating-a-v4-database-to-v7)).
- Shard automatically around a pagination cap.

## Verification

### Offline, run on the release code (Linux, 2026-12-06)

| Check | Result |
|---|---|
| `python -m pytest` | 32 passed |
| `ruff check .` | All checks passed |
| `py_compile` on the v5, v6, v7 scripts | OK |
| Smoke crawl against a fake site, then `status` | `reached --max-pages 3 (of ~20 expected pages; 15 of ~100 site total, 15.0%)`, printed by `status` |
| `reparse`, `validate`, `export` csv/jsonl/xlsx/parquet on fake data | exit 0, files non-empty |
| Database made by v4, opened by v7 | refused, exit 1, message names v6 |
| Same database opened by v6 (or v5), then v7 | migrated with backup, exit 0 |

The tests at the v5 and v6 commits are still the v4 tests and do not pass there. They are replaced in the v7 commit.

### Live, before the final v7 edits (2026-12-06)

A pre-release v7 on the user's machine: schema canary OK, 23 cards per page, site total 65,300. `crawl --max-pages 3`: 69 rows, 0 disagreements, type 78%. Page 1 had 7 unclassified listings, all with slugs the release code now maps.

### Live, on the release code

**Not run when these notes were written.** The commands are in the [runbook](docs/RUNBOOK.md#release-checks). Expected:

| Check | Pass condition |
|---|---|
| `probe --deep` | canary OK, type coverage at least 95% |
| `probe --diagnose` | `curl` accepted, `httpx` refused |
| `crawl --max-pages 3`, fresh database | 69 rows, 0 disagreements, `stopped_reason` with context |
| `status`, `reparse`, `validate`, `export` | clean, files non-empty, type coverage at least 95% |

## Open items

1. **Pagination cap.** In the 2026-12-06 `probe --deep`, page 1420 added 23 new ids, while pages 2839, 2840, 2841 and 3124 added none beyond the earlier samples. A national crawl will probably end on repetition and stay incomplete (exit 7). Probe each governorate and shard.
2. **Type coverage** on pages 2, 3 and last is not yet measured with the new mappings.
3. **Size.** The script is about 3,080 lines. The 2,800 target is not met: v7 added the deep probe, and the three fetchers already shared most of their code, so merging them saved little. Going further means removing features.
