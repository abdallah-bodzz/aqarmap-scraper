# Runbook (v7)

Every command is `python aqarmap_scraper.py <command> [flags]`. Examples use `data/aqarmap.db`, which git ignores. They work as written in PowerShell and bash.

## Contents

- [Exit codes](#exit-codes)
- [Flags shared by every command](#flags-shared-by-every-command)
- [probe](#probe)
- [crawl](#crawl)
- [reparse](#reparse)
- [validate](#validate)
- [export](#export)
- [diff](#diff)
- [status](#status)
- [areas](#areas)
- [Transport troubleshooting](#transport-troubleshooting)
- [What overwrites or deletes data](#what-overwrites-or-deletes-data)
- [Migrating a v4 database to v7](#migrating-a-v4-database-to-v7)
- [Release checks](#release-checks)

## Exit codes

| Code | Meaning |
|---|---|
| 0 | OK. Includes a crawl stopped on purpose by `--max-pages` |
| 1 | Error, including a database with the wrong schema version |
| 2 | robots.txt forbids the URLs or cannot be read. Also what argparse returns for an unknown flag such as the removed `--passes` |
| 3 | Blocked by the site |
| 4 | Missing dependency |
| 5 | Page structure changed (schema canary failed) |
| 6 | Export file locked or not writable |
| 7 | Crawl ended incomplete |
| 130 | Interrupted |

## Flags shared by every command

No flag is required.

| Flag | Default | Notes |
|---|---|---|
| `--db` | `aqarmap_egypt_rent.db` | SQLite file |
| `--url` | `https://aqarmap.com.eg/en/for-rent/property-type/` | Results URL, repeatable. Only `https://aqarmap.com.eg` is requested |
| `--governorate NAME` | none | Narrows each results URL to a region, repeatable: `cairo`, `alexandria`, `north-coast`, `red-sea` |
| `--url-file` | none | One results URL per line. Such runs never delist |
| `--param KEY=VALUE` | none | Extra query parameter on every results URL |
| `--rps` | 0.5 | Requests per second. robots.txt `Crawl-delay` is a floor under it |
| `--timeout` | 30 | Seconds |
| `--max-retries` | 5 | |
| `--backoff-base` | 2.0 | Seconds, doubles per retry |
| `--block-limit` | 4 | Stop after this many blocked responses in a row |
| `--fetcher` | `curl` | `curl`, `playwright` or `httpx`. Never switched automatically |
| `--impersonate` | `chrome` | `curl` only. Any profile name your installed `curl_cffi` accepts, for example `chrome`, `safari`, `firefox`, `edge`. `chrome` is the one tested |
| `--challenge-wait` | 30 | `playwright` only. Seconds a JavaScript challenge gets to clear |
| `--user-agent` | the transport's own | Overriding it with `curl` can contradict the impersonated fingerprint |
| `--proxy` | none | Plain HTTP(S) proxy for your own network setup. No rotation |
| `--samples-dir` | `samples` | Saved HTML |
| `--runs-dir` | `runs` | Run reports, `runs/<id>.json` |
| `--log-file` | `aqarmap_scraper.log` | |
| `--log-json` | off | JSON lines |
| `-v` | off | Verbose |

robots.txt is fetched, enforced and fails closed. A 404 means no rules. There is no override flag.

## probe

Fetches page 1, saves it to `samples/page1.html`, prints the page shape, runs the schema canary and shows sample rows. Writes nothing to the database.

```bash
python aqarmap_scraper.py probe
python aqarmap_scraper.py probe --deep --governorate alexandria
python aqarmap_scraper.py probe --diagnose
```

- Success: `SCHEMA CANARY: OK`.
- `--deep` fetches pages 2, 3, around the middle, around the expected last page and past it. It prints:
  - for each page, how many ids were not in earlier samples;
  - `TYPE COVERAGE` over pages 1, 2, 3 and the expected last page, with the union of unclassified slugs. The target is 95%;
  - a `VERDICT`: no cap visible, or a cap (empty pages early, or pages that only repeat earlier ones, with an estimate of where repetition starts).
- A deep page that adds nothing new matters. It means a crawl of that source cannot reach the whole site total. Shard with `--governorate` and probe each one.
- `--diagnose` requests robots.txt and the results page once per transport, prints status and headers, and gives a verdict. See [Transport troubleshooting](#transport-troubleshooting).
- Failure: exit 5 with the problems under `SCHEMA CANARY: FAILED`. Exit 3 if blocked.

## crawl

Walks result pages and writes one row per listing.

```bash
python aqarmap_scraper.py crawl --db data/aqarmap.db --max-pages 3
python aqarmap_scraper.py crawl --db data/aqarmap.db --governorate alexandria
```

| Flag | Default | Notes |
|---|---|---|
| `--max-pages` | 10000 | Hard cap per source |
| `--stop-after-repeat N` | 5 | End the cycle after N pages in a row with no id unseen in this cycle. 0 turns it off |
| `--refresh` | off | Discard an unfinished or incomplete cycle and start a new snapshot |
| `--delist-after` | 2 | Mark a listing inactive after N complete cycles that missed it |
| `--save-raw` / `--no-save-raw` | on | Store pages gzipped so `reparse` works offline |

**Removed in v7: `--passes`.** Run `crawl` twice. If the first run did not complete, add `--refresh` to the second so it starts over instead of resuming.

**How a cycle ends.** `stopped_reason` is one line, a trigger plus context:

```text
reached --max-pages 3 (of ~2840 expected pages; 69 of ~65300 site total, 0.1%)
```

| Trigger | Meaning |
|---|---|
| `reached --max-pages N` | Your cap. Exit 0, cycle not complete |
| `repeating ids on pages X-Y` | The site is serving only listings already seen |
| `safety limit N pages past the expected last page` | 10% past the expected last page (at least 10 pages) |
| `empty page N` / `HTTP 404 at page N, end of results` | End of results |
| `HTTP X on page 1, check the URL / --governorate` | The source URL is wrong or refused |
| `3 consecutive page errors` | Network or site trouble |

A cycle counts as complete only if it reached an end (empty page, repetition or safety limit), saw at least 97% of the site total and at least 90% of the previous complete cycle. Unless it ended on repetition, it must also have fetched every expected page. Only complete cycles can delist. If a cycle ends on repetition well below the total, the likely cause is a pagination cap: shard.

- Success: `cycle complete: yes`. A smoke test ends with `cycle complete: NO`, which is correct.
- Failure: exit 7 ended incomplete, 5 structure changed, 3 blocked. Progress is committed per page. Run the same command to resume.
- Duration: with a 5 s `Crawl-delay`, a pass of about 2,840 pages takes more than four hours.

## reparse

```bash
python aqarmap_scraper.py reparse --db data/aqarmap.db
```

- `--what all|pages|listings|payload|cards` (default `all`). No network.
- Run it once after upgrading so older rows get the new property types.

## validate

```bash
python aqarmap_scraper.py validate --db data/aqarmap.db --out data/flagged.csv
```

Prints flag counts and coverage by property type and governorate. `--out` writes flagged listings to CSV. Fields that results pages mostly do not carry (posted date, furnished, coordinates, amenities codes) are not flagged.

## export

```bash
python aqarmap_scraper.py export --db data/aqarmap.db --format csv --out data/listings
```

- `--format csv|xlsx|jsonl|parquet|all` (default `all`), `--out` path without extension (default `aqarmap_egypt_rent`), `--active-only`.
- `xlsx` needs `openpyxl`, `parquet` needs `pyarrow`. A missing package exits 4.
- Exit 6: the file is open in another program or the folder is not writable.

## diff

```bash
python aqarmap_scraper.py diff --db data/aqarmap.db --from 1 --to 2 --out data/diff.csv
```

Defaults to the last two complete crawls. Run ids come from `status`.

## status

```bash
python aqarmap_scraper.py status --db data/aqarmap.db
```

Counts, recent runs, rows per governorate, and the full `stopped_reason` of the latest crawl if it was not complete.

## areas

Lists region and district URLs for sharding with `--url-file`. Prefer `--governorate`.

```bash
python aqarmap_scraper.py areas --db data/aqarmap.db
```

## Transport troubleshooting

On 2026-12-05 `httpx` and headless Chromium got HTTP 403 and `curl_cffi` got 200. That can change.

1. `probe` fails with exit 3: run `python aqarmap_scraper.py probe --diagnose`.
2. Read the verdict:

| Verdict | Action |
|---|---|
| httpx refused, curl_cffi accepted | Keep the default. Done. If crawls still fail, wait and retry at a lower `--rps` |
| Only Chromium accepted | `pip install playwright`, `playwright install chromium`, then use `--fetcher playwright` |
| CAPTCHA demanded | Stop. This tool does not solve CAPTCHAs. Ask Aqarmap for access or a data feed |
| Pages answer HTTP 202 `js-challenge` on every transport | The site is challenging the pages. Do not retry in a loop: wait hours, then re-run at `--rps 0.3`. If it persists, ask Aqarmap for a feed |
| Nothing accepted | Stop. Ask Aqarmap for permission or a data feed |
| httpx accepted | The block was temporary or tied to your earlier address |

No stealth plugins, proxy rotation, CAPTCHA solving or logins. Those are out of scope on purpose.

## What overwrites or deletes data

- Every `crawl` overwrites the parsed columns of the listings it sees.
- A new crawl cycle deletes the previous `pages` and `raw_pages` rows of that source. Listings are kept.
- `reparse` overwrites parsed columns from stored data.
- `export` replaces the output file.
- No command deletes listing rows.

## Migrating a v4 database to v7

v7 reads schema 5 only and carries no migration code. A v4 database is refused with exit 1.

Either start a fresh database, or migrate once with v6 and then use v7. From the repo root, in PowerShell or cmd (the `cmd /c` keeps PowerShell 5.1 from rewriting the file as UTF-16):

```powershell
$v6 = git log --format=%h -1 --grep "^feat(v6)"
cmd /c "git show ${v6}:aqarmap_scraper.py > legacy\v6.py"
python legacy\v6.py status --db data\old.db
python aqarmap_scraper.py reparse --db data\old.db
```

v6 writes a backup (`<db>.bak-v4-<timestamp>`) before it changes anything. v4 `detail_*` columns and their data stay in the file; see [FIELDS.md](FIELDS.md#legacy-columns).

## Release checks

Run these against the live site before tagging a release.

```powershell
python aqarmap_scraper.py probe --deep
python aqarmap_scraper.py probe --diagnose
python aqarmap_scraper.py crawl    --db data\smoke.db --max-pages 3
python aqarmap_scraper.py status   --db data\smoke.db
python aqarmap_scraper.py reparse  --db data\smoke.db
python aqarmap_scraper.py validate --db data\smoke.db
python aqarmap_scraper.py export   --db data\smoke.db --format csv --out data\smoke
python aqarmap_scraper.py export   --db data\smoke.db --format parquet --out data\smoke
python -m pytest
```

Delete `data\smoke.db` first so the smoke crawl starts fresh.
