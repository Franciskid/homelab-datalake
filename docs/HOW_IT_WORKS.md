# How the datalake works

Written in ASD-STE100 Simplified Technical English. Short sentences. One idea in each
sentence. Approved words only.

---

## 1. What the system does

The system reads data from five sources in the homelab. It cleans the data. It makes
business tables from the data. It gives the tables to persons and to programs.

The system runs on `fraserv`. Docker starts it. Dagster controls it.

---

## 2. The three layers

The lake keeps the data in an S3 bucket on MinIO. The bucket has three layers. The
first part of each path is the layer.

| Layer | What it holds | Who writes it |
|---|---|---|
| `raw/` | The data as the source gave it. | The ingest assets |
| `curated/` | The same data, cleaned and with more columns. | `lake_curated` |
| `marts/` | Business tables: facts, dimensions and daily totals. | `lake_marts` |

Do not change a `raw/` object. If you must correct it, run its partition again.

Read `curated/` if you want the records. Read `marts/` if you want the answers.

### Why `raw/` has geo columns

The `raw/` layer has the columns `geo_country_code`, `geo_city` and `geo_asn`. These
columns are derived. Usually a derived column goes in `curated/`.

These columns are different. The system finds the geo data from the client address.
The system then deletes the client address in memory. The system does not write the
address to a disk. Thus the system cannot find the geo data later. To move geo to
`curated/` you must keep the addresses. This is not permitted.

The rule is: `raw/` holds what the source told the system, and what the system could
learn only at that moment. `curated/` holds all other derived data.

---

## 3. The path of an object

Each path has this form:

```
<layer>/<domain>/<source>/<dataset>/<partition>/data.parquet
```

A mart has no source. A mart uses data from more than one source.

```
marts/<domain>/<dataset>/<partition>/data.parquet
```

There are four domains:

| Domain | What it is about |
|---|---|
| `infrastructure` | The reverse proxy and the HTTP traffic |
| `media` | The film library |
| `monitoring` | The cameras |
| `ai` | The model calls and their cost |

Examples:

```
raw/infrastructure/npm/access/host=fraserv/dt=2026-08-27/data.parquet
raw/media/jellyfin/titles/dt=2026-08-29/data.parquet
raw/monitoring/camera/events/dt=2026-08-15/data.parquet
curated/infrastructure/npm/requests/partition_date=2026-08-27/data.parquet
marts/ai/agg_llm_spend_daily/partition_date=2026-08-27/data.parquet
```

The file `src/homelab_datalake/layout.py` holds all the paths. Do not write a path
in any other file. If you move a dataset, change `layout.py` and run
`scripts/migrate-lake-layout.sh`.

---

## 4. The datasets

### raw

| Path | Rows | Partition |
|---|---|---|
| `raw/infrastructure/npm/access` | One HTTP request | `host`, `dt` |
| `raw/infrastructure/npm/access_rejects` | One log line that no format matched | `host`, `dt` |
| `raw/ai/litellm/spend` | One model call | `dt` |
| `raw/media/jellyfin/titles` | One film, each day | `dt` |
| `raw/media/jellyfin/title_genres` | One film and one genre | `dt` |
| `raw/media/tmdb/titles` | One TMDB record | none |
| `raw/infrastructure/infra_control/edge_decisions` | One edge block or never-block (a full snapshot each day) | `dt` |
| `raw/infrastructure/infra_control/settings` | One global setting and its value | `dt` |
| `raw/infrastructure/infra_control/config_changes` | One change to a global setting | `dt` |
| `raw/monitoring/camera/events` | One camera event | `dt` |
| `raw/monitoring/camera/clips` | One video clip record | `dt` |
| `raw/monitoring/camera/logs` | One activity log entry | `dt` |
| `raw/official_statistics/publishers/observations` | One version of one official figure (Eurostat, SSMSI, State budget, DREES) | none |

The three `infra_control` tables come from fraserv-infra's infra-control (its export
routes, the lake's own client token), which owns the NPM blocklist and the installation's
global settings since its cutover; see its `docs/control/`. `fct_edge_decision` reads them
first and the AI platform's frozen `edge_blocks` only for decisions infra-control never saw;
`fct_infra_config_change` answers who changed which setting, through what, and why.

`official_stat_observations` holds the Eurostat series and the SSMSI's recorded crime that
politico.fraserv.fr charts. It is a ledger keyed by publisher, dataset, series, place and
period, so a publisher's revision is a new version and the earlier figure stays. The same run
writes `official-statistics.json` into the directory shared with the politico stack
(`OFFICIAL_STATS_EXPORT_HOST_DIR`, default `/home/francois/dev/politico-data`), daily at
05:40 UTC. A source that fails that morning keeps its previous block in the file, marked
`stale`. `fct_official_stat_observation` is the current value of each figure with its
revision count.

### Poll ingestion (`polls_ingestion`)

politico.fraserv.fr's observatory shows the voting-intention polls of every institute. Each morning at 06:10 UTC (after the
official statistics) `polls_ingestion` looks for new reports and writes `polls-export.json` into the same directory as
`official-statistics.json`. The site fetches that file when it loads, so a new poll appears without a redeploy.

1. **Discovery.** The Commission des sondages notices list (every "Pres IV" notice of the last 45 days), the publication pages
   of the institutes (Elabe, Ifop, OpinionWay, Harris/Toluna, Cluster17, Ipsos, Odoxa, Verian, YouGov, BVA: listing, then article,
   then PDF) and the French Wikipedia table of polls, which has no document and so is only a cross-check: a poll it lists that
   no report matched is reported as `wikipedia_only`.
2. **Download and read.** Only https, 60 MB at most, and only through `pdftotext` (poppler-utils in the image). Elabe's full
   report has its own parser; every other report goes through the generic table reader. Both are the code of the politico
   repository's `scripts/pollslib`, **vendored** into `src/homelab_datalake/parsing/polls/` by politico's
   `scripts/vendor-pollslib.py` (the copy carries a header and is not edited here).
3. **Validation.** ISO dates with a fieldwork of at most 20 days, sample size, https source, a page for every hypothesis,
   known candidate ids, scores summing to 100 ± 2 (a duel has exactly two candidates), cross-tab totals equal to the published
   scores, no duplicate (same id, or same institute and fieldwork dates, or the same figures a day apart).
4. **Verdict.** `auto`: every check passes and the reader is trusted (Elabe's full report; Ifop, OpinionWay and YouGov through
   the generic reader, measured against 86 hand-checked reports). Published polls carry `reviewed: false` and
   `ingest.mode: "auto"`; the poll popup says "relevé automatique, non relu". Everything else is `review`: never published,
   listed in `review` with its reasons (`scripts/polls-review.py list` in the politico repository).
5. **Memory.** The previous export is the job's state: a report already read is not downloaded again; a review item stays until
   the site bundles that poll.

The export holds only what is new compared with the polls the site bundles, which the job reads from
`https://politico.fraserv.fr/polls-index.json` (override `POLLS_INDEX_URL`; with the site unreachable it falls back to a
`polls-index.json` next to the export, and without either it refuses to run rather than ingest blind). Its shape is documented
in the politico repository's `docs/polls-data-schema.md`: polls, plus cross-tabs, certainty of choice, camp-leadership and other
questions. A source that fails (or whose page changed) is reported in `job.sources` and the check `sources_answered` warns; the
others still run.

Environment: `POLLS_EXPORT_DIR` (default `OFFICIAL_STATS_EXPORT_DIR`, else `/exports/politico`), `POLLS_INDEX_URL`.

For politico.fraserv.fr's "Dépenses publiques" the same run also reads: French general-government
expenditure by COFOG function (Eurostat `gov_10a_exp`, all 80 codes, 1995 onward, total /
compensation of employees / social benefits, by sub-sector), the social contributions received
(`gov_10a_taxag`, actual and imputed employers' ones), employers' contributions and pay of the
whole government (`nasa_10_nf_tr`), GDP in volume (`nama_10_gdp`); the State budget's personnel
categories by programme (data.economie.gouv.fr, editions 2019, 2023, 2024, 2025); the CAS
Pensions revenue lines; and the DREES "Comptes de la protection sociale" for old age and
survivors by scheme (1959 onward). They are landed as raw inputs only: how pension
contributions are reallocated to functions is an assumption that lives with the method in the
renderer (`donnees/`, politico repository), so changing it never means re-landing history.
Pension pages add: the COR's June report data files (observed series and reference scenario of resources, contributors,
retirees, average pay and pension; read with a stdlib xlsx reader because some COR workbooks defeat openpyxl), the executed
CAS Pensions and its contribution rates (Service des retraites de l'État page), the DREES long series of resources of social
protection (workbook found through data.gouv.fr), employment and the tax wedge (Eurostat), and curated tables read by hand
from PDFs with their page numbers (`parsing/curated_pensions.py`: PAP contributions to the CAS Pensions per programme, CCSS
employer contributions of the CNRACL and the Ircantec). `scripts/export_official_statistics_local.py` runs the same
collectors on a laptop.

Offending by nationality (`parsing/crime_nationality.py`, `assets/crime_nationality.py`, called by the same daily asset, one block
`crime:<code>` per table, each source all-or-nothing and stale-on-failure): Switzerland (OFS SDMX `DF_SUS_NATIONALITIES_LAWS`, persons
convicted *and* the permanent resident population by 178 nationalities, sex, age and population category; `DF_SUS_PERSONS` 2007 onward),
Germany (BKA PKS table T62, suspects by offence and nationality, read after the BKA's cookie redirect), the Netherlands (CBS StatLine
85656NED and 85510NED, one OData request per offence and year because CBS refuses 10 000 records or more), Denmark (Statbank STRAFNA3 and
FOLK2, in chunks of four years), Italy (ISTAT SDMX 73_230), Spain (INE Tempus 25645, 28402, 28305), France (SSMSI "mis en cause" workbook on
data.gouv.fr, statistical secrecy left out) and the Eurostat populations by citizenship and by country of birth for the seven countries.
Country names in six languages map to ISO3 through `parsing/country_names.py` (generated from Natural Earth by politico's
`donnees/scripts/build-world-geo.py`). Nothing is scraped around a protection: the interieur.gouv.fr PDFs are not touched.
`scripts/export_official_statistics_local.py --only crime` runs just these collectors on a laptop and merges them into an existing export.

Phase 7b adds (all public, no key): Insee workbooks on immigrants and descendants of immigrants (stock since 1911, origin, age,
employment, unemployment, diplomas, living standards, housing), on the Maastricht debt, deficit and interest, and on suspects by
nationality, each kept *as a grid* (one row per numeric cell, the text of every text cell as labels), so the renderer picks cells by
their labels and a changed layout withholds a page instead of publishing a wrong cell; Insee's consumer price index (annual mean of
the twelve months); the OECD tax wedge (average wage and 67 % of it, by country); the Banque de France's share of the State's
negotiable debt held by non-residents (through DBnomics); the SSMSI's regional base; the Ministry of Justice's latest monthly prison
workbook; and two more Eurostat queries (`gov_10a_main` revenue and interest, annual 10-year yields). The CNRACL employer rate is
known year by year from 2013 and four more State missions are in the curated PAP table. The workbook URLs are edition-specific
(Insee page ids change each year): `parsing/deeper_series.py` lists them in one place.

Debt history (round 7c): two more Insee workbooks, kept as grids like the others. `insee_dette_longue` (page 2830192) is the
Maastricht debt of the general government by sub-sector, **1978 to the latest year**, in billions of euros and as a share of GDP
(national accounts base 2020; Insee recomputes the whole series at constant definition, so there is no break inside it).
`insee_population_longue` (bilan démographique, tableaux rétrospectifs, page 8721185, file POP1) gives the population at 1 January:
France since 1982 and France métropolitaine since 1901 (the two tabs `FR` and `FM`), which is what turns the debt into a figure per
head before 1994. The two populations do not cover the same territory (about 2.3 % apart in 1982): the renderer says where it
switches. Consumer prices stay from 1990: Insee's BDM index has no earlier annual series.

### Positions collection (`positions_*`)

politico.fraserv.fr's positions pipeline needs the statements, votes and programmes of the 2027 candidates and of the people
close to them (their "orbit"). The datalake collects them on a schedule. It never publishes anything. It gives the Mac a small
delta to pull.

| Job | Schedule (UTC) | What it does |
|---|---|---|
| `positions_votes_daily` | daily 05:10 | Ballots of the Assemblée nationale (17th legislature), the Sénat and the European Parliament (HowTheyVote, 9th and 10th terms). |
| `positions_watch_daily` | daily 06:40 | The programme watcher: each candidate's official page is fetched and hashed, and a new version is stored when it changes materially. Then the candidacy detector (below). |
| `positions_texts_weekly` | Monday 07:30 | New vie-publique speeches (at most 120 pages a run, 3 s apart), then the Assemblée and Sénat debates (comptes rendus intégraux). |
| `positions_backfill_manual` | none (run by hand) | The first full collection, with the history. It takes hours. It is resumable: run it again after an interruption. |

1. **The code** is the politico repository's `scripts/positions`, **vendored** into `src/homelab_datalake/parsing/positions/` by
   politico's `scripts/vendor-positions.py` (it also freezes the list of tracked people, `people-roster.json`). Each step runs as a
   subprocess (`python -I collect.py <step> --people tracked --revalidate`), so these generic module names stay out of the
   Dagster process. To change who is tracked, edit `people.json` in politico, re-vendor and deploy.
2. **State** lives in the `positions-state` volume (`/state/positions`): the SQLite database, the downloaded dumps and the
   extracted texts. One collection runs at a time (a file lock). The volume can be rebuilt: delete it and run the backfill.
3. **Polite.** robots.txt (RFC 9309), a rate limit for each host, a circuit breaker after 8 consecutive 5xx answers from one host,
   and every download cached with its sidecar. A big dump (the Sénat debates are about 550 MB) is fetched again only when its
   ETag or Last-Modified changed (a HEAD request checks).
4. **Export.** After each job, `export_delta.py` writes into `/exports/positions` (host `POSITIONS_EXPORT_HOST_DIR`, default
   `/home/francois/dev/politico-positions-export`): `manifest.json` (sequence number, the deltas kept for 60 days, the new documents
   with their sha256 and provenance), `manifests/`, `deltas/delta-<seq>-<time>.sqlite.gz` (a database with the same schema holding only
   what is new), `files/` (the text of every exported document), `candidacy-proposals.json`, `programme-watch.json`. Raw dumps
   are never exported. The Mac pulls the directory with rsync over ssh (`scripts/positions/pull-positions.sh` in politico) and
   `scripts/positions/sync.py` merges it.
5. **Candidacies.** The detector reads three signals and writes proposals, never people: a candidate id in an ingested poll
   (`polls-export.json`, the site's `polls-index.json`) that the roster does not know; a programme newly published for a tracked
   person; the French Wikipedia page "Candidatures à l'élection présidentielle française de 2027" (new names under "Candidats
   déclarés", names under "Candidatures retirées"). A person decides on the Mac (`candidacies.py review`, `--accept`, `--dismiss`).

Checks (warn only): `steps_succeeded` and `export_written`. A run fails when every step of it failed.
Environment: `POSITIONS_STATE_DIR` (default `/state/positions`), `POSITIONS_EXPORT_DIR` (default `/exports/positions`),
`POLLS_EXPORT_DIR`, `POLLS_INDEX_URL`. `scripts/positions_collect_local.py` runs one cycle on a laptop.

### curated

| Path | dbt model | What the layer adds |
|---|---|---|
| `curated/infrastructure/npm/requests` | `int_npm_requests` | Country, city, network operator, bot or browser, path group |
| `curated/monitoring/camera/events` | `int_camera_events` | Late analysis applied, duplicates marked, duration |
| `curated/ai/litellm/spend` | `stg_litellm_spend` | Workload, provider, self-hosted flag |
| `curated/media/jellyfin/titles` | `stg_jellyfin_titles` | Correct types, decade, resolution class |
| `curated/media/jellyfin/title_genres` | `stg_jellyfin_title_genres` | Correct types, no duplicates |
| `curated/media/tmdb/titles` | `stg_tmdb_titles` | Correct types, revenue to budget ratio |

### marts

| Path | dbt model | Grain |
|---|---|---|
| `marts/infrastructure/fct_http_request` | `fct_http_request` | One HTTP request |
| `marts/infrastructure/agg_traffic_daily` | `agg_traffic_daily` | Day, host, client kind |
| `marts/ai/fct_llm_call` | `fct_llm_call` | One model call |
| `marts/ai/agg_llm_spend_daily` | `agg_llm_spend_daily` | Day, model, provider, workload |
| `marts/monitoring/fct_camera_event` | `fct_camera_event` | One camera event |
| `marts/monitoring/agg_camera_activity_daily` | `agg_camera_activity_daily` | Day, camera, zone, rule |
| `marts/media/fct_library_title` | `fct_library_title` | One film, each day |
| `marts/media/dim_title_scd2` | `dim_title_scd2` | One version of one film |
| `marts/media/dim_genre` | `dim_genre` | One genre |
| `marts/media/bridge_title_genre` | `bridge_title_genre` | One film and one genre |
| `marts/official_statistics/fct_official_stat_observation` | `fct_official_stat_observation` | One official figure, at its current value |

---

## 5. How the data moves

```
source  ->  raw/ (Parquet)  ->  DuckDB raw.*  ->  dbt  ->  curated/ and marts/ (Parquet)
                                                     |
                                                     +->  serving.duckdb  ->  the MCP server
```

1. An ingest asset reads a source. It writes one Parquet object for each partition.
2. `warehouse_tables` reads all the Parquet. It makes the DuckDB tables `raw.*`.
3. dbt makes the staging, intermediate and mart models in DuckDB.
4. `lake_curated` and `lake_marts` write those models back to the lake as Parquet.
5. `warehouse_serving` copies the marts to `serving.duckdb`.

Step 5 is necessary. DuckDB permits one writer only. A reader of the build file gets
an error while the build runs. The copy lets readers work at all times.

### The Dagster assets

The files are in `src/homelab_datalake/assets/`.

| File | Asset | What it writes |
|---|---|---|
| `npm_access.py` | `npm_access_raw` | `raw/infrastructure/npm/access` and `.../access_rejects` |
| `litellm_spend.py` | `litellm_spend_raw` | `raw/ai/litellm/spend` |
| `jellyfin.py` | `jellyfin_library_raw` | `raw/media/jellyfin/*` |
| `tmdb.py` | `tmdb_titles_raw` | `raw/media/tmdb/titles` |
| `camera.py` | `camera_events_raw` | `raw/monitoring/camera/*` |
| `official_statistics.py` | `official_statistics_raw` | `raw/official_statistics/publishers/observations`, and the politico export |
| `polls_ingestion.py` | `polls_ingestion` | `polls-export.json` in the politico export directory (no lake table) |
| `warehouse.py` | `warehouse_tables` | The DuckDB tables `raw.*` |
| `dbt_marts.py` | `dbt_marts` | The DuckDB staging, intermediate and mart models |
| `publish.py` | `lake_curated`, `lake_marts` | `curated/*` and `marts/*` in the lake |
| `warehouse.py` | `warehouse_serving` | `serving.duckdb` |

The job `analytics_hourly` runs steps 2 to 5, every hour at
:55 UTC, after the last hourly source lands.

### What an hourly run redoes

Only what changed, at every step. Until 4 Dec 2026 each hourly run rewrote the whole
history at three of them, and took 20 to 27 minutes for an hour of data.

| Step | What an hourly run touches |
|---|---|
| `warehouse_tables` | A raw table whose objects did not change is left alone. One that did has only its changed partitions (`host=x/dt=y`) deleted and read in again; the table must then hold as many rows as its objects' footers say, or the change is rolled back and the table reloaded whole. Window tables from the AI platform, which keep one copy of a row out of several partitions, always reload whole; they are small. |
| `dbt_marts` | Only the models downstream of a changed raw table. `int_npm_requests` and `fct_http_request` (57M rows) are incremental by day and rebuild their last three days. |
| `lake_curated`, `lake_marts` | Each dataset's `_partitions.json` holds a row count and a hash of every partition. Only a partition whose rows changed, or whose object is missing, is written. |
| `warehouse_serving` | Replaced only if a mart was rebuilt, and then built from a byte copy of the file being served with only the changed partitions replaced (`serving.duckdb.partitions.json` describes what it holds). It is written whole once a day, or when that description is missing. |
| dbt privacy tests on `fct_http_request` | Read only its last three days, the days an hourly run can change; the full build reads them all. |
| `lake_backup` | Not in this job. `lake_backup_hourly` runs it at :25. |

Everything is rebuilt whole on the first run from 03:00 UTC each day and after any
change to the code or to the managed-origin inventory; dbt then runs with
`--full-refresh`. A row that lands more than three days late reaches the two
incremental models at that rebuild.

Everything is still rebuilt on the first run from 03:00 UTC each day and after any
change to the code. To force it:

```bash
docker exec -e DAGSTER_HOME=/dagster_home datalake-daemon dagster job execute -j analytics_hourly -m homelab_datalake.definitions --tags '{"datalake/full_rebuild": "true"}'
```

The state lives in the `build_state` schema of the warehouse. See
`src/homelab_datalake/rebuild_state.py`.

### What one failure costs

Only its own lineage. A model that errors is retried once, alone and on one thread,
with whatever dbt skipped below it: a model that ran out of memory beside three others
usually builds by itself. What still fails keeps its last good table, everything else
is published, and `analytics_build_health` fails the run with the list. The publish
follows what was built, not whether the build was clean (1-4 Dec 2026 it waited for a
clean build and every dataset froze for four days).

### Values of any size

A value from the AI platform has no useful size bound (Postgres allows 255 MB), and
DuckDB holds several times a row's large strings in memory to move it, and about eight
times a JSON document to parse it. So two rules, both enforced by tests:

* **No value over 1 MiB reaches the warehouse.** At landing it is written whole to
  `files/ai_platform/oversized/<table>/dt=<day>/<id>/<column>`, the row keeps its first
  65,536 characters, and the row's `oversized` column names the object and the real
  size (`tests/test_oversized_values.py`). 21 values were that large on 4 Dec 2026.
* **No model parses JSON.** Fields a model needs are read out of the decoded value as
  the row lands (`parsing/derived.py`, `TableSpec.derived`) and models only carry the
  value (`tests/test_no_json_parsing_in_dbt.py`).

A column declared in the registry that no landed object has yet is added to the raw
table as NULL, so a model naming it binds from the first run.

### How a publish replaces

`lake_curated` and `lake_marts` write the changed partitions first. Then they delete
the objects of partitions that no longer exist, and last they write `_partitions.json`,
so a run that dies halfway is redone by the next one. The prefix is never empty. A reader that reads
during a rebuild gets the old data or the new data. The reader never gets nothing.

---

## 6. Privacy

The system never writes a client IP address. The file
`src/homelab_datalake/privacy.py` is the only place an address exists. The address
stays in memory. The system writes only:

* `client_hash`: a salted hash of the address.
* `client_network`: the address made coarse (/24 or /48).
* `client_trust`: `resolved`, `cdn_edge` or `unknown`.
* The geo columns.

A dbt test checks this rule. The test is
`dbt/tests/assert_no_raw_ip_addresses.sql`. The build fails if an address is found.

---

## 7. Commands

Run these from a clone of this repository on your own computer.

Deploy the code and rebuild the marts:

```bash
bash scripts/deploy.sh
```

Deploy only. Do not rebuild:

```bash
bash scripts/deploy.sh --no-run
```

Show what the lake migration would move:

```bash
bash scripts/migrate-lake-layout.sh
```

Move the objects:

```bash
bash scripts/migrate-lake-layout.sh --apply
```

Run the tests:

```bash
.venv/bin/python -m pytest -q
```

---

## 8. If something fails

| Symptom | Cause | What to do |
|---|---|---|
| A dbt model is not found | The image has old code. | Run `scripts/deploy.sh`. It compares checksums. |
| `Conflicting lock is held` | A step opened DuckDB to write. | Only the build writes. Use `read_only_warehouse()`. |
| `Catalog "datalake" does not exist` | DuckDB attached the file with the wrong name. | A view keeps the catalogue name. Attach with the file name. |
| Every dataset stops at the same day, runs say `no mart changed, kept` | The publish is not moving on. | Look for `dbt: N failure(s)` in the run. Since 4 Dec 2026 what built is published anyway; if the serving file is still old, check `/warehouse/serving.duckdb`'s time, which the stale alert reads. |
| `Out of Memory Error` in a model | Usually a neighbour's spike; the retry builds it alone. | If it fails alone too, look for a parse of a large value: `tests/test_no_json_parsing_in_dbt.py` should have caught it. |
| A run failed and nobody knew | `PLATFORM_ALERT_URL` or `PLATFORM_ALERT_TOKEN` is empty, so the sensor logs and delivers nothing. | Set both in `.env`; the token is the platform's `ALERTMANAGER_WEBHOOK_TOKEN`. Failures then open an incident, deduplicated per job and partition. |
