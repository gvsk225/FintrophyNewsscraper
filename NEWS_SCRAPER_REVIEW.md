# FinTropy news scraper and feed review

**Review date** 26 December 2026  
**Scope** Rust ingestion, exchange and media coverage, SQLite, deduplication, notifications, API, deployment, backup, Fintrophy web and mobile reads, and the older Python publishing path.

## Executive summary

The most important question is which database the dashboard reads. The Rust API serves SQLite `news`. The Python scheduler, FastAPI fallback and Supabase Edge Function use `news_articles`. The Rust backup writes a separate `news` table to MotherDuck. A successful Rust scrape can therefore leave the dashboard unchanged.

The local FastAPI environment had MotherDuck settings and lacked the two remote Rust API settings. That observation applies to the development workspace. The production process, deployed environment, timer and warehouse contents remain unverified.

**Recommended order**

1. Confirm the active read path and make the backup usable as a fallback. Align retention before running another long backfill.
2. Expose freshness and coverage for every source. Resolve BSE access and recover missed exchange dates.
3. Correct ticker ambiguity, watchlist truncation, data freshness and date filters across clients.
4. Measure the effect of the current quality and duplicate rules with real examples before considering any tuning.

The recommendations preserve the existing [Rust duplicate-filtering algorithm](src/scraper/dedup.rs). This review proposes changes only. It adds no runtime, configuration or database changes.

## Evidence from local verification

The measurements below come from the earlier local tests and a read-only inspection of their temporary SQLite databases. They describe a targeted test, with the search position set to SUZLON and the NSE equity history window set to 24–25 November. A separate run included 23 November. The six-item screenshot came from a different feed snapshot.

| Check | Observed result | Interpretation |
| --- | --- | --- |
| Targeted Rust cycle | 18.2 seconds, 2,149 exchange candidates and 507 accepted media items | One local cycle on a small database. Production latency depends on source availability and database size. |
| SQLite | 2,352 inserts, 2,352 distinct URLs, 1,350 distinct non-null symbols, 67 untagged rows | 304 candidates were removed by the existing duplicate checks. URL uniqueness alone cannot establish event coverage. |
| Media | 878 raw entries, 117 spam rejections, 254 low-signal rejections and 507 accepted | The quality gate removed about 42% of the entries. A sample of rejected stories is needed to measure false negatives. |
| SUZLON search | 100 results, 61 accepted before deduplication. The 90-day API returned 47 items across 19 source labels, including two NSE filings. | The result includes reporting on the factory launch, cyber incident and October results. Several publishers covered the same event. |
| Separate NSE history test | November 23 cyber disclosure recovered from NSE | The targeted 47-item run covered November 24–25 for historical NSE equity filings. |
| BSE | HTTP 403 in the Rust client. Five saved Suzlon filings parsed successfully, including the October 29 earnings call. | The parser works for these samples. Live BSE delivery remains unresolved. |
| FYERS | 5,714 distinct ISINs, 5,707 distinct ticker strings and 4,993 records with BSE codes | Seven ticker strings represent two different ISINs each. |
| Verification | 17 Rust tests passed. TypeScript passed. Authenticated local single- and multi-symbol reads passed. | The full deployed browser, mobile and backup paths still need an integration check. |

The earlier test showed that targeted media searches increase coverage. It also exposed why an article count alone is a poor success measure. For Suzlon, the strongest check is whether the feed contains the official disclosures and their attachments for each expected date.

## How the feed reaches users

| Component | Current behavior | Source |
| --- | --- | --- |
| Rust startup | Opens SQLite, starts a Tokio worker and serves Axum on loopback. `/news` and `/symbols` require a key. `/health` is public. | [Startup](src/main.rs#L22) · [Router](src/api/mod.rs#L21) |
| Ingestion | Refreshes FYERS, collects NSE and BSE filings and RSS, classifies and deduplicates, then commits rows and progress together. | [Scheduler](src/scraper/mod.rs#L207) · [Transaction](src/db.rs#L291) |
| Website | Next.js forwards `/api/news/*` to FastAPI. The company tab requests up to 200 priority-ranked items, caches them and applies local filters. | [Rewrite](../Fintrophy/apps/frontend/next.config.js#L69) · [News tab](../Fintrophy/apps/frontend/components/analysis/NewsTab.tsx#L280) |
| FastAPI | Uses Rust when both remote settings exist. On failure or missing settings it tries MotherDuck, local DuckDB and local SQLite. A successful empty response ends the search. | [Configuration](../Fintrophy/apps/backend-python/app/features/news/api.py#L165) · [Read sequence](../Fintrophy/apps/backend-python/app/features/news/api.py#L458) |
| Flutter | Uses the Rust API directly when configured, then the Supabase Edge Function, then local cache. | [Mobile service](../FintrophyFlutter/lib/features/news/services/news_api_service.dart#L85) · [Edge query](../Fintrophy/supabase/functions/portfolio-hub/index.ts#L319) |
| Python scheduler | Runs a separate ingestion pipeline with its own article IDs, filtering, sentiment, storage and cloud sync. | [Python service](src/findata/jobs/news/service.py#L129) · [Scheduler](src/findata/jobs/news/scheduler.py#L162) |

## Priority 0 — address before relying on production coverage

### 1. Make the published feed and fallback use the same data

**Finding.** The Rust backup creates `news` with eight columns. The application fallback expects `news_articles` with `headline`, `sentiment`, `category`, `is_important` and `impact_rating`. The default backup database is `news_backup`, while the application defaults to `my_db`. The writer uses `MOTHERDUCK_DB` and the reader uses `MOTHERDUCK_DATABASE`. Even when they point to the same database, the schemas differ.

**Recommendation.** Make Rust the primary publisher. Confirm the FastAPI service has `NEWS_API_BASE_URL` and `NEWS_API_KEY` configured. Mark the Rust backup as archival until an explicit compatibility view or publishing job exposes a complete reader contract. Preserve stable IDs, UTC publication times, source, category, importance and identifiers. Represent unavailable sentiment explicitly. Define a single database setting for the writer and reader, with a migration for existing settings. Record the selected backend and latest successful publication time in diagnostics.

**Acceptance check.** Read the same historical Suzlon filing from Rust, the website and the fallback in staging. Compare URL, timestamp, category and importance. Simulate a Rust outage and verify the fallback either returns the same article or reports an explicit unavailable state.

[Rust backup](deploy/motherduck-sync.sh#L31) · [Ansible backup](../Ansible_Automation/playbooks/apps/deploy-news-scraper.yml#L417) · [Python schema](src/findata/jobs/news/schema.py#L65) · [FastAPI query](../Fintrophy/apps/backend-python/app/features/news/api.py#L472)

### 2. Align retention and backfill checkpoints

**Finding.** The standalone shell script deletes local rows older than seven days after a successful backup. Ansible installs a different script that keeps 365 days locally and 90 days in MotherDuck. Ansible also runs local pruning when the cloud token is missing. The Rust API reads local SQLite. A seven-day prune can remove most of a 90-day backfill while `scrape_progress` continues to record those dates as completed.

**Recommendation.** Use one versioned sync script with explicit retention settings. Keep at least the advertised 90 days online, with a margin for delayed publication. Separate archival retention from the user-facing feed. Verify successful backup before pruning rows that require archival. Track the oldest retained date and reconcile missing windows after restoring a database or changing retention.

**Acceptance check.** On a disposable database with 8-, 60-, 91- and 366-day-old records, run the installed sync job and validate each retention boundary. Confirm that a missing token, failed transfer or interrupted sync cannot silently discard unarchived history.

[Standalone prune](deploy/motherduck-sync.sh#L50) · [Ansible retention](../Ansible_Automation/playbooks/apps/deploy-news-scraper.yml#L458) · [Progress table](schema.sql) · [History cursor](src/scraper/mod.rs#L179)

### 3. Protect credentials and ingestion controls

**Finding.** The Ansible seed includes a known placeholder API key when no override is supplied. The mobile build accepts a shared Rust key through a compile-time setting. The Telegram error path logs the request error, which can contain the token-bearing URL. The FastAPI `/scrape-cycle` and `/sync-motherduck` handlers have no explicit administrator dependency. The application middleware populates an identity context and decodes bearer claims without signature verification. Network-level restrictions need separate verification.

**Recommendation.** Require a provisioned secret before enabling the Rust feed. Route mobile traffic through an authenticated server endpoint and rotate any shared key distributed in a client build. Strip request URLs from Telegram errors and avoid logging credentials. Restrict manual ingestion routes to a verified administrator or internal scheduler. Return generic errors to clients and keep diagnostic context in protected logs.

**Acceptance check.** A missing or placeholder key fails deployment validation. An unauthenticated caller cannot start ingestion. A simulated Telegram timeout produces a useful error without the token. Mobile reads work using the application session.

[Ansible environment](../Ansible_Automation/playbooks/apps/deploy-news-scraper.yml#L206) · [Flutter configuration](../FintrophyFlutter/lib/core/config/api_config.dart#L18) · [Telegram](src/notify.rs#L33) · [Manual routes](../Fintrophy/apps/backend-python/app/features/news/api.py#L425) · [Middleware](../Fintrophy/apps/backend-python/app/main.py#L72)

## Priority 1 — improve coverage and delivery

### 4. Make health reflect actual collection

The Rust health endpoint reports database counts and size. It can return `ok` when BSE has failed repeatedly, every feed is stale or the collector has returned early during initialization. The FastAPI status handler accepts that result and returns before checking the most recent article. The process watchdog only checks whether systemd considers the service active.

Keep a durable timestamp for the last successful cycle, latest publication and last successful request per source. Record the latest error, consecutive failures, oldest pending window and next retry. Separate process liveness from feed readiness. Report degraded status when one source is unavailable. Monitor unexpected worker exit from `main` and make it visible to systemd.

**Test.** Simulate three BSE failures while NSE succeeds. The API should remain readable, report degraded BSE coverage and recover automatically after a successful request. Test an empty trading holiday separately from a failed request.

[Health endpoint](src/api/routes.rs#L50) · [Worker startup](src/main.rs#L45) · [FastAPI status](../Fintrophy/apps/backend-python/app/features/news/api.py#L352) · [Watchdog](../Ansible_Automation/playbooks/apps/deploy-news-scraper.yml#L324)

### 5. Recover exchange gaps after downtime

The recent NSE window defaults to today plus two previous calendar dates and is capped at seven days. The historical cursor moves backward independently. After a long outage, a completed backfill can leave a gap between the last successful live fetch and the next recent window. A successful empty response also advances a historical cursor.

Track successful coverage by exchange, segment, endpoint and date. On startup, schedule missing dates from the last successful live window through today. Validate date ranges and record suspiciously empty or truncated windows for reconciliation. Keep the recent polling path responsive while older dates run under a separate budget.

**Test.** Simulate a five-day outage after the historical cursor has finished. Check every missing day, including a holiday, and restart halfway through the repair. Confirm no date is silently skipped.

[NSE requests](src/scraper/nse.rs#L195) · [History and checkpoints](src/scraper/mod.rs#L179) · [SQLite transaction](src/db.rs#L291)

### 6. Resolve BSE access and preserve partial days

The live Rust request received HTTP 403. The scraper stops BSE requests for that cycle on 403 or 429. A failed page, malformed row or the 80-page safety limit currently discards the entire day's in-memory batch. Unmapped security codes are counted and dropped. The page limit is a useful safeguard, but a repeatedly oversized day can stall the historical cursor.

Confirm access with the exchange or an authorized data provider from the deployment host. Keep NSE and RSS running while access is unavailable. Persist completed pages idempotently, retain unmapped records for later symbol reconciliation and record the expected total and distinct filing IDs. Mark a day complete only when all expected pages have been verified. Check older PDF links and provide an exchange filing page when the live attachment has expired.

**Test.** Replay the five saved Suzlon filings, then a multi-page response with a repeated page, a missing security code and a failed second page. Confirm the first page survives and the completed day has the expected distinct IDs. Verify access from the intended production network.

[BSE pagination](src/scraper/bse.rs#L61) · [BSE mapping and links](src/scraper/bse.rs#L117) · [Source failure handling](src/scraper/mod.rs#L237)

### 7. Use ISIN to resolve ambiguous symbols

The FYERS master merges by ISIN, but the in-memory maps use a single ticker string as the key. The local snapshot contained collisions for `FOCUS`, `GSTL`, `KALYANI`, `MAL`, `RAJPUTANA`, `SEL` and `ZEAL`. For example, the NSE and BSE entries for KALYANI represent different companies. One symbol mapping can overwrite the other. The enrichment step currently prefers the lookup result over the ISIN supplied by NSE.

Use exchange plus ticker for lookup and ISIN for identity. Keep a valid exchange-supplied ISIN, flag disagreements and resolve BSE codes directly to their original records. Preserve exchange suffixes until the identity has been resolved. Choose the preferred series deterministically when multiple FYERS entries represent one ISIN. Track inactive entries separately so a cached restart has the same active universe as a successful refresh.

**Test.** Load the two KALYANI records in both orders. Each filing should retain its own ISIN, company and exchange. A qualified request should return only the intended company.

[FYERS collation](src/scraper/symbols.rs#L125) · [Index construction](src/scraper/symbols.rs#L224) · [Enrichment](src/scraper/mod.rs#L273) · [Symbol cache](src/db.rs#L129)

### 8. Schedule media searches by freshness

The current configuration runs 18 general feeds and up to 12 company searches every 15 minutes. At 5,714 records, a complete company rotation requires 477 cycles, about 4 days and 23 hours under ideal conditions. The SUZLON search returned 100 entries, so a busy company can exhaust a single result page. The company search uses a fixed 90-day window even if exchange history is configured differently.

Keep broad feeds on the regular schedule. Give actively watched symbols and companies with new exchange disclosures a shorter refresh interval. Reserve part of each cycle for the rest of the universe. Record the last successful search by ISIN, use a bounded retry queue and treat saturated results as candidates for smaller date windows. Respect provider limits and retain the current request caps until the workload has been measured.

**Test.** Simulate a changing symbol list, a 429 response, a timeout and a saturated query. Verify that a failing company can be retried without preventing the remaining symbols from being searched.

[Configuration](src/config.rs#L25) · [RSS rotation](src/scraper/rss.rs#L242) · [Company query construction](src/scraper/symbols.rs#L245)

### 9. Improve entity matching and quality decisions

The RSS matcher chooses one company from a headline or summary. It scans company names by substring and then tries ticker tokens. The local database tagged a Mumbai transport story as `ADD` and a general budget story as `SAB`. A single-story, single-symbol model also loses secondary companies in multi-company reports.

Use word boundaries, exchange-qualified aliases and explicit company-name evidence. Separate high-confidence matches from ambiguous mentions. Store additional verified company associations in a separate article-to-ISIN table, preserving one article and the existing duplicate rules. For generic names, require context before assigning the ticker. Validate article links as HTTP or HTTPS before exposing them in the UI.

The quality gate uses source-name substring checks for NSE and BSE. Use explicit exchange provenance instead. A routine `General Updates` label can override an important disclosure in the summary. The sampled Suzlon trading-window notice was classified as regulatory and important because the text included SEBI. Evaluate substantive event text before generic labels and extend routine compliance tests to the actual exchange wording.

**Test.** Review a labeled sample of accepted and rejected items. Include the transport and budget examples, a multi-company headline, a cyber filing under a generic label and an ordinary trading-window closure. Measure precision and missed events independently.

[Symbol matching](src/scraper/rss.rs#L168) · [RSS quality and parsing](src/scraper/rss.rs#L340) · [Quality gate](src/scraper/quality.rs#L283) · [Classification](src/scraper/classify.rs#L70)

### 10. Align API filters, dates and sorting

The Rust API filters by symbol before applying the limit. The market route still fetches a limited global batch and filters untagged items afterward. FastAPI's remote path ignores `include_mentions` and some category values. The fallback accepts extra impact filters and sorts differently. Rust provides importance and category, while FastAPI assigns neutral sentiment to every remote article. The corporate-action parser stores ex-date as publication time, which can move an item into the future.

Define one filter contract for market, symbol, watchlist, category, impact and date. Filter before limiting, including market-only requests. Keep publication time, fetch time and corporate-action effective date distinct. Emit explicit UTC timestamps and use Indian market dates for exchange-day boundaries. Separate unknown sentiment from genuinely neutral analysis. Return a stable secondary sort key, such as article ID, and support pagination.

**Test.** Compare the same requests across Rust, FastAPI and fallback with more than 200 articles, a future ex-date, identical publication times, a market-only story and a company mention in an untagged headline.

[Rust filters](src/db.rs#L350) · [Remote adapter](../Fintrophy/apps/backend-python/app/features/news/api.py#L186) · [Fallback filtering](../Fintrophy/apps/backend-python/app/features/news/api.py#L458) · [Corporate actions](src/scraper/nse.rs#L363)

### 11. Fix website and mobile coverage limits

The website requests 200 priority-ranked rows, then applies all filters and sorting locally. The `All Time` option is limited by 90-day pruning and the initial result set. The manual refresh bypasses the browser cache and rereads published data. It does not start ingestion. An older article can be absent from a date search even if it exists in storage.

Flutter returns nonempty cached results until manual refresh or cache invalidation. A multi-symbol request uses only the first 25 symbols and fetches 25 items per symbol. The Edge Function limits the symbol list to 40, retrieves up to 150 base rows and caps responses at 100. Individual non-200 mobile requests become empty lists, which can conceal partial results.

Use the existing Rust multi-symbol query through the authenticated backend. Apply server-side filtering and pagination. Show the available date range, latest update and partial-result state. Give mobile a short freshness TTL and retain older data for offline access. Make cache keys include normalized symbols, filters and sort order.

**Test.** Use a 50-company watchlist with a single relevant filing for company 50. Check both clients, refresh after a new filing and simulate one failed upstream request. Verify that a 90-day filter can reach an item beyond the first 200 rows.

[Website loading](../Fintrophy/apps/frontend/components/analysis/NewsTab.tsx#L280) · [Website filters](../Fintrophy/apps/frontend/components/analysis/NewsTab.tsx#L353) · [Flutter cache and requests](../FintrophyFlutter/lib/features/news/services/news_api_service.dart#L85) · [Edge limits](../Fintrophy/supabase/functions/portfolio-hub/index.ts#L482)

## Priority 2 — reliability, diagnostics and maintenance

### Preserve the duplicate algorithm and measure its decisions

Keep the existing URL canonicalization, source ranking, entity buckets, title fingerprints, SimHash, lexical similarity, numeric-event checks and cross-entity comparisons. The SQLite unique URL constraint and transactional progress updates are valuable safeguards.

Three behaviors deserve regression tests. The exact fingerprint check runs before the distinct-official-filings guard. Two different PDFs with the same normalized title within 24 hours can therefore collide. BSE is recognized as official but uses the default source rank. Historical lookups load a limited date range, while some duplicate checks use a seven-day window.

Add an opt-in audit at the ingestion boundary with the candidate source, symbol, date, canonical URL hash and counts by rejection stage. For disputed stories, replay a small saved batch against the unchanged algorithm. Record both expected and actual outcomes for an identical filing on two exchanges, two distinct same-day PDFs, rewritten headlines and a repeated story from five days earlier. Discuss any rule changes only after measuring false merges and duplicates.

[Ranking and official handling](src/scraper/dedup.rs#L582) · [Batch processing](src/scraper/dedup.rs#L744) · [Existing tests](src/scraper/dedup.rs#L829) · [Historical SQL](src/db.rs#L241)

### Make logs answer where an article went

Current info logs cover source counts, HTTP status, timing, duplicate totals and inserts. Debug logs show individual RSS decisions and database writes. A source failure can still be followed by a normal cycle-finished message. Telegram counters reset after every send attempt, including a failed send. The first notification reports a partial interval as an hour.

| Stage | Recommended fields |
| --- | --- |
| Cycle | Persistent run ID, start and finish, result, duration, expected sources and successful sources |
| Exchange | Segment, date window, page, reported total, distinct IDs, mapped and unmapped, failed dates and retry time |
| Media | Feed, requested symbol, raw, matched, accepted, stale, malformed, rejection reason and last successful search |
| Storage | Candidates, duplicate totals, URL conflicts, committed inserts by source, important inserts and committed checkpoints |
| Publication | Selected backend, most recent publication, cache age, result count and fallback reason |
| Notifications | Actual time interval, delivery outcome, pending counters and next retry |

Use the default info level for routine operation. For an investigation, use `RUST_LOG=news_scraper=info,news_scraper::scraper::rss=debug,news_scraper::db=debug` for a limited interval. Keep raw headlines and URLs out of routine logs. Include a run ID across all stages and retain diagnostic counters independently of the journal.

[Cycle logging](src/scraper/mod.rs#L117) · [RSS decisions](src/scraper/rss.rs#L432) · [Storage logs](src/db.rs#L291) · [Telegram delivery](src/notify.rs#L33)

### Limit resource use on the small VM

The Rust runtime uses one Tokio thread. Symbol matching, RSS parsing and duplicate filtering perform synchronous work on that thread. The duplicate pass compares candidates against existing articles and the growing batch. The database uses one mutex-protected SQLite connection. A long history cycle can therefore delay API reads even when CPU and storage are otherwise healthy.

Move CPU-intensive work to bounded blocking tasks. Limit response sizes, add a cycle time budget and stop gracefully between pages and batches. Measure API latency during backfill before increasing concurrency. Monitor SQLite WAL size separately from the main file. Check query plans for symbol, BSE code, date and priority queries before adding indexes.

The backup currently scans the entire local table each day. Use an incremental export with acknowledgment and retry. For the older Python sync, a newest-first limit of 1,000 unsynced rows can delay older records during sustained traffic. Track backlog age and drain bounded batches.

[Runtime](src/main.rs#L21) · [Storage setup](src/db.rs#L33) · [Duplicate loop](src/scraper/dedup.rs#L744) · [Backup](deploy/motherduck-sync.sh#L31) · [Python sync](src/findata/jobs/news/service.py#L273)

### Clarify configuration, build and ownership

- Keep a Rust-specific environment example with `SCRAPE_INTERVAL_SECS`, `NSE_LOOKBACK_DAYS`, `NEWS_HISTORY_DAYS`, `NEWS_COMPANY_QUERIES`, HTTP limits and logging. The existing example mixes Python and Rust options.
- `SYMBOLS_CSV_PATH` is read into the configuration but has no Rust consumer. Implement a validated offline master or remove the setting from the Rust deployment documentation.
- The Rust binary reads process environment variables. A local `.env` file requires an external loader. Systemd already supplies an environment file.
- The Python setup script installs the Python scheduler. Keep a separate documented Rust installation procedure and make the active publisher explicit. The Python scheduler defaults to a 15-minute scrape and a 60-minute sync. The standalone Python command syncs every invocation.
- Commit the application lockfile and build with `cargo test --locked` and `cargo build --release --locked`. Record the exact build identifier in health output. Add fixture tests for source failures and a staging API contract check before publishing the binary.
- Update stale references to seven-day Python retention. The Python schema currently prunes at 90 days. Keep the Rust and Python retention settings separate until their publishing paths are consolidated.

[Configuration](src/config.rs) · [Environment example](.env.example) · [Python installer](deploy/setup.sh) · [Python service](deploy/fintropy-news.service) · [Python schema](src/findata/jobs/news/schema.py#L42) · [CI](.woodpecker.yml)

## Production verification checklist

Start with read-only checks on the intended host. Confirm the database path and service names with the operator. The commands below use the repository defaults and avoid printing environment secrets.

```bash
systemctl is-active news-scraper fintropy-news motherduck-sync.timer
systemctl list-timers motherduck-sync.timer
systemctl show news-scraper -p FragmentPath -p ExecStart
systemctl show motherduck-sync.service -p FragmentPath -p ExecStart
journalctl -u news-scraper -n 150 --no-pager
curl -fsS http://127.0.0.1:8080/health
```

Inspect the actual installed backup script for retention values. Compare the following queries with the website and mobile output. Use a read-only SQLite connection.

```sql
SELECT source, COUNT(*) AS articles, MIN(published_at) AS oldest,
       MAX(published_at) AS latest, MAX(fetched_at) AS latest_fetch
FROM news GROUP BY source ORDER BY articles DESC;

SELECT feed, cursor FROM scrape_progress ORDER BY feed;

SELECT symbol, COUNT(DISTINCT isin) AS companies
FROM symbols GROUP BY symbol HAVING COUNT(DISTINCT isin) > 1;

SELECT published_at, source, category, importance, title
FROM news WHERE symbol = 'SUZLON'
ORDER BY published_at DESC, id DESC;
```

Compare the effective FastAPI configuration with the Rust service and the warehouse. Check the names of the configured databases and tables without copying credentials into a report. Verify that the website and app return the same filing URLs for the chosen date and company.

### Release acceptance

| Scenario | Expected result |
| --- | --- |
| Suzlon history | Verify October 29 results and call, November 23 cyber disclosure, November 25 factory announcement and December 24 trading-window notice against the available source records. |
| Wider universe | Include an NSE-only company, a BSE-only company, an SME, an ambiguous dual-exchange ticker and an inactive symbol. |
| Failure and recovery | Simulate a BSE denial, missing FYERS master, RSS timeout, partial page, failed database transaction and restart. Successful feeds continue and incomplete work remains recoverable. |
| Retention and fallback | A 60-day filing remains available after backup. The fallback serves the same article or reports unavailable storage clearly. |
| Client parity | Website and mobile return the same scoped article IDs under the same date, category and sort criteria. A watchlist larger than 40 symbols includes its last company. |
| Logging | A single run can be traced from request through filtering, committed storage and API delivery. No credentials appear in logs. |
| Performance | Record cycle time, peak memory and API latency during simultaneous backfill and user reads. Set deployment limits from these measurements. |

**Suggested first implementation.** Confirm the active publisher and retention script, fix the backup/read contract, then add per-source freshness and gap recovery. These steps make the remaining coverage problems observable and prevent a successful backfill from disappearing after the next scheduled sync.
