# aqarmap-scraper

A resumable, polite scraper for Aqarmap rental results pages, Egypt-wide. It stores everything in one SQLite file and exports to CSV, XLSX, JSONL and Parquet.

Version 7.0.0. One Python file, `aqarmap_scraper.py`. Author: Abdallah A Khames.

## Contents

- [Why this exists](#why-this-exists)
- [Status](#status)
- [Known limits](#known-limits)
- [Install](#install)
- [Quick start](#quick-start)
- [Commands](#commands)
- [What gets stored](#what-gets-stored)
- [Tests](#tests)
- [Repository layout](#repository-layout)
- [Docs](#docs)
- [License](#license)

## Why this exists

I am building part of **Stay_Hub** (**Sahelly**), an AI-powered vacation-rental marketplace for Egypt's coastal properties, North Coast and Red Sea. It is a team graduation project at the Faculty of Computers and Data Science, Alexandria University, 2026/2027.

My assigned feature is **Feature 1: Dynamic Pricing Suggestion**. It is a classical ML model. It needs a training set of property features and prices per area and season. I scrape Aqarmap to build that set.

This repo is only the data-collection part of my feature. The model code is not here.

What the scraper gives me per listing:

- Property features: type, area in square metres, rooms, baths, floor, finish, governorate, district, area.
- Prices: the headline price, the monthly price, and the daily rate when the listing has a one-day payment plan.
- Price history: every crawl records a price change in the `price_history` table.

The scraper only sees prices as they are today. Seasonal history comes from running `crawl` repeatedly over time and using `diff`.

## Status

- The transport and parser have been run against the live site (v6 and a pre-release of v7, 2026-12-05 and 2026-12-06). Run `probe` before any long crawl.
- The default transport is `curl_cffi` with browser TLS impersonation, because plain `httpx` and headless Chromium got HTTP 403. See `probe --diagnose` and the [v6 changelog entry](CHANGELOG.md#600---2026-12-05).
- 32 tests pass offline.

## Known limits

- **National pagination appears to be capped.** In a live `probe --deep` on 2026-12-06, pages around and past the expected end (about 2,840) returned no ids that earlier sampled pages had not already shown. A single national crawl will probably end on repetition, below the 97% needed to count as complete. Run `probe --deep --governorate <name>` and crawl by region. Large regions may be capped too.
- Detail pages are never requested. Fields that results pages rarely carry (posted date, furnished, coordinates, amenities) are mostly empty.
- Numeric codes such as `status`, `seller_type` and `view_code` are stored as numbers. The site does not publish what they mean.
- The site serves pages past its own total. A cycle ends after `--stop-after-repeat` pages with nothing new, or 10% past the expected last page.
- At the site's 5 second `Crawl-delay`, a full national pass takes more than four hours.
- Phone numbers are never stored.
- Test fixtures are synthetic. The live `probe` is the real check.

## Install

Python 3.10 or newer.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

`requirements.txt` installs `selectolax` and `curl_cffi`, plus `openpyxl` and `pyarrow` for XLSX and Parquet export. The other two transports are optional:

```bash
pip install -r requirements-optional.txt   # httpx and playwright
playwright install chromium                # only for --fetcher playwright
```

Tests and linting: `pip install -r requirements-dev.txt`. From `pyproject.toml`: `pip install -e ".[export,dev]"`.

## Quick start

```bash
python aqarmap_scraper.py probe --deep --governorate alexandria
python aqarmap_scraper.py crawl    --db data/aqarmap.db --governorate alexandria --max-pages 3
python aqarmap_scraper.py status   --db data/aqarmap.db
python aqarmap_scraper.py validate --db data/aqarmap.db
python aqarmap_scraper.py export   --db data/aqarmap.db --format csv --out data/listings
```

`--max-pages 3` is a smoke test: exit 0, `cycle complete: NO`. Remove it for a real crawl. Ctrl-C is safe; the same command resumes.

On Windows, `.\scripts\run_full_pipeline.ps1` runs this sequence. `-DryRun` only prints it.

## Commands

| Command | What it does | Network |
|---|---|---|
| `probe` | Checks page 1: schema canary, page shape, sample rows. `--deep` tests pagination depth and type coverage. `--diagnose` compares transports | yes |
| `crawl` | Walks result pages and writes one row per listing | yes |
| `reparse` | Rebuilds parsed columns from stored data | no |
| `validate` | Data-quality flags and coverage by type and governorate | no |
| `export` | CSV, XLSX, JSONL or Parquet | no |
| `diff` | New, delisted and price-changed listings between two runs | no |
| `status` | Progress, runs, why the latest crawl was incomplete | no |
| `areas` | Lists region and district URLs for sharding | maybe |

Flags you will use most:

| Flag | Default | Meaning |
|---|---|---|
| `--governorate NAME` | all Egypt | Narrow to a region, repeatable |
| `--max-pages N` | 10000 | `crawl`: page cap per source |
| `--stop-after-repeat N` | 5 | `crawl`: end after N pages with nothing new |
| `--fetcher curl\|playwright\|httpx` | `curl` | Transport. Never switched automatically |
| `--impersonate NAME` | `chrome` | Browser profile for `curl` |
| `--challenge-wait SECONDS` | 30 | `playwright`: time for a JavaScript challenge |

Exit codes: 0 ok, 1 error, 2 robots.txt forbids, 3 blocked, 4 missing dependency, 5 page structure changed, 6 export file locked, 7 crawl incomplete, 130 interrupted.

robots.txt is fetched, enforced and fails closed. There is no override. The default rate is 0.5 requests per second, and `Crawl-delay` lowers it further.

## What gets stored

One row per listing, keyed by the Aqarmap listing id. The main column groups:

| Group | Columns |
|---|---|
| Identity and price | id, URL, title, monthly price, listed price and period, daily rate, payment plans, price per m² |
| Property | type, area, beds, baths, floor, finish, year built, amenity codes, description |
| Location | governorate, district, area or compound, address, coordinates when present |
| Advertiser, status and crawl | advertiser and seller fields, promotion flags, photos, update date, first and last seen, active, quality flags |

Results pages are read from the JSON they embed; the HTML cards are parsed too and compared against it. Raw data is stored compressed so `reparse` needs no network. The default transport uses `curl_cffi` browser TLS impersonation; there are no stealth plugins, no proxy rotation and no CAPTCHA solving.

Every column is described in [docs/FIELDS.md](docs/FIELDS.md).

## Tests

```bash
python -m pytest
```

The tests never touch the network. They run the real command line against a fake site and a synthetic fixture generated by `scripts/gen_fixtures.py`. They prove the logic, not that the live site still looks the same.

## Repository layout

```text
aqarmap_scraper.py              the scraper, single file
tests/                          offline tests and a synthetic fixture
docs/RUNBOOK.md                 commands, flags, exit codes, troubleshooting, migration
docs/FIELDS.md                  database and export columns
docs/SPEC.md                    historical detail-page spec (v4)
scripts/gen_fixtures.py         builds the test fixture
scripts/run_full_pipeline.ps1   first-run pipeline for Windows
data/  samples/  legacy/        local only, ignored by git
```

## Docs

- [docs/RUNBOOK.md](docs/RUNBOOK.md): how to run each command and what to do when it fails.
- [docs/FIELDS.md](docs/FIELDS.md): what each column holds.
- [CHANGELOG.md](CHANGELOG.md): what changed in each version.
- [RELEASE_NOTES_v7.md](RELEASE_NOTES_v7.md): the v5 to v7 release in brief.

## License

All rights reserved. See [LICENSE](LICENSE).
