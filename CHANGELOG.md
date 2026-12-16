# Changelog

Changes since `1.0.0`. For `0.x` history see `docs/changelog-archive.md`.

## Unreleased

- Raise the minimum pandas version to 2.1.1, the oldest version the full test suite is
  verified against. The previous floor (1.3) could not be installed on supported Python versions.
- Raise the minimum gspread-dataframe version to 3.3.0; earlier versions fail to import with
  the supported gspread versions.
- Declare numpy (>=1.26.0), python-dateutil (>=2.8.2), and requests (>=2.25.0) as direct
  dependencies. They were already imported directly and installed transitively.
- Add `monthly_lag` to retrieve a prior calendar month's value in `megaton.transform`.
- Add Search Analytics performance scope/type/data-state/aggregation options through
  the query CLI and notebook service. Default overall/Web preserves existing requests.
  Reject invalid AI dimensions/metrics/history combinations; never fabricate position.
- Retain per-page pagination/final-state evidence for downstream receipt validation.
- Add calendar-aligned monthly comparisons, rolling totals and coverage, EWMA,
  slope, and consecutive-condition checks for pandas tables in `megaton.transform`.
- Compute each rolling total, mean, and slope from its own window. Reject
  MultiIndex columns, unsupported numeric scalars, and month counts over 1,200.
- Normalize NumPy and pandas integer month counts, consistently reject missing
  month labels, and compute centered slopes with float64 window operations.

## 2.9.0 - 2026-11-22

- Support keyless Workload Identity Federation (`external_account`) via explicit
  credential files/inline configs and `GOOGLE_APPLICATION_CREDENTIALS`. Required
  scopes are passed to google-auth. Automatic ADC environment detection adopts only
  readable external-account configs; other ADC files retain the 2.8.0 selection flow.
  Explicit scopes apply to SA key files and inline configs too; omission restores
  DEFAULT_SCOPES. WIF loads refresh immediately and report safe, actionable errors.
- Support external credentials in the SA store and low-level gspread opener; resolve
  the target SA email from its impersonation URL, with a safe unknown fallback.
  Ephemeral Actions configs never receive a key-import recommendation. Store listings
  distinguish WIF with a text label and JSON credential_type. Unrecognized credential
  warnings report their origin without exposing values.
- Document GitHub Actions WIF setup, explicit scopes, and GA4/BigQuery/Sheets/Docs/Drive
  credential reuse. Service-account refresh logs no longer include raw error details.

## 2.8.0 - 2026-11-21

- Add `auth exec` (default child environment: `GOOGLE_ACCESS_TOKEN`) and
  `auth token --check`; authentication failures prevent child launch.
- Distinguish auth token/exec failures: 2 invalid names/arguments, 3 missing scopes,
  4 unregistered account/token, 5 refresh/network/store failure. Child exit status
  is preserved; launch failures return 126/127. Legacy token stdout stays one line.
- Suggest scope aliases on typos, provide self-contained CLI help, sanitize refresh
  errors, and show package version plus import path with `megaton --version`.
  Sanitized errors keep the OAuth error code or exception type (e.g. `invalid_grant`,
  `TransportError`), corrupt token files name the file with a login hint, and
  `--version` also works from a checkout without installed metadata.
- `auth exec --env` accepts only uppercase names ending in `_TOKEN` (exit code 2
  otherwise), so programs cannot interpret and echo the token (`PATH`, `BASH_ENV`,
  `PYTHONWARNINGS`, ...). Refresh errors echo only standard OAuth error codes.

## 2.7.0 - 2026-11-10

- Add `mg.gs.sheet.worksheet`: a read-only accessor for the selected gspread
  `Worksheet` (or `None`), the worksheet counterpart of `mg.gs.workbook`. Consumers
  that need raw gspread worksheet calls use it instead of the private `_driver`.

## 2.6.2 - 2026-10-19

- The OAuth migration tip now asks for the scopes a legacy session actually uses
  (`analytics,analytics.edit,sheets,drive,webmasters`), so following it does not
  lose Sheets/Drive/Analytics-edit access. Google Cloud scopes stay on service
  accounts (`sa=`), keeping user tokens out of Cloud session control.
- File paths in suggested commands are shell-quoted; paths with spaces no longer
  split into separate arguments.
- The OAuth-client tip is printed only after authentication succeeded, matching the
  documented contract; a failed or pending headless/Colab flow prints none.

## 2.6.1 - 2026-10-19

- Point legacy credential paths at the credential store. After a service-account,
  OAuth-client or BigQuery key file authenticates, print one stderr tip per file
  (never on stdout, so JSON CLIs stay clean): `sa="<name>"` when the same service
  account is already stored, otherwise the `megaton auth import`/`login` command.
  Silent in CI (`CI`, `GITHUB_ACTIONS`) and with `MEGATON_HINTS=0`. Tips never
  change or break authentication.
- `megaton.auth.hints.suppressed()` silences tips for keys a caller selects
  automatically (used by megaton-app's credential router), and the CLI no longer
  suggests `--sa` when it was already given `--sa`.

## 2.6.0 - 2026-10-19

- Credential store: one machine-wide directory (`~/.config/megaton` or
  `$MEGATON_HOME`) holds user OAuth tokens (`users/<email>.json`), service
  account keys (`sa/<name>.json`), the OAuth client and an alias registry
  (`credentials.toml`). `megaton.auth.CredentialStore` resolves credentials by
  identity, refreshes and persists user tokens, and raises
  `CredentialStoreError` whose `hint` is the `megaton auth login` command that
  repairs the token. Requested scopes never expand a grant.
- `megaton auth` CLI: `init`, `list`, `login`, `token`, `check`, `import`,
  `path`, `scopes`. `login` merges new scopes into the user's existing token and
  refuses to save a token for a different signed-in account.
- `Megaton(account=..., sa=..., scopes=...)` authenticates from the store;
  `megaton query` / `megaton resources` accept `--sa NAME` (an unknown name is
  an authentication failure, exit 1).
  See [docs/credential-store.md](docs/credential-store.md).
- Tokens record the scopes Google actually granted; `login` warns (exit 1)
  when a requested scope was not granted; `import --user-token` always
  verifies the owner online; store writes are atomic; names cannot escape
  the store directory; `analytics.edit` no longer implies `analytics.readonly`.
- Post-refresh scope checks and persistence distinguish an explicitly empty
  grant from missing grant metadata; empty grants never restore older scopes.

## 2.5.1 - 2026-10-19

- Mark GA4 empty-on-retry-exhaustion results as unknown with no known total,
  rather than mistaking failed retrieval for a complete zero-row response.
- Clarify that completeness metadata retained after DataFrame transformations
  describes the original API fetch, not the transformed output.

## 2.5.0 - 2026-10-17

- Add `QueryResult.completeness` and the `raw_rows/v1` capability contract.
  Preserve raw fetched-row count, total cap, known GA4 total, discarded GSC rows,
  limit reach and complete/truncated/unknown status before frame transformations.
  GSC reaching its cap is unknown, not necessarily truncated; GA4 exactly at its
  known total is complete. JSON output includes this evidence. Existing fluent
  report/search return types and GA4 notebook page-size semantics remain intact.

## 2.4.0 - 2026-10-15

- Keep internal date-cell carriers out of upsert results and automatic column
  widths; return standard date/time values while writing original serials and
  formats. Distinguish textual keys from numeric/date serial keys. Limit the
  extra date-format read to the populated record rectangle.
  Incoming values are returned unchanged, so result date columns can contain
  both standard date/datetime values and caller-provided strings.
- Match upsert keys using the same numeric serials as cell writes, including
  ISO date strings and subsecond datetimes, without rounding keys to seconds.
  Preserve native date/time serials and formats in all retained columns when
  rows move; upserts now read cell number formats as well as native values.
- Sort numeric upsert columns numerically; normalize only incomparable mixed
  columns. Use Series.map rather than the pandas 2.1-only DataFrame.map API.
- Keep integral GA4 time metrics as integers; decimal time metrics use floats.
- Return decimal GA4 time, currency and distance metrics as numbers rather than
  strings. Keep unknown/malformed values unchanged for existing diagnostics.
- Write pandas nullable integers and NumPy real scalars as Sheets numbers,
  while preserving textual identifiers and their leading zeroes.
- Write Python date scalars as real Sheets dates, including object-dtype
  report columns, rather than turning them into date-looking text.
- Upsert matches keys without stringifying written key values; datetime keys
  match legacy formatted existing dates as well as native serial cells.
- Match missing upsert keys to persisted blank cells without treating literal
  `nan` identifiers as blanks. Repeated identical incomplete-key rows preserve
  existing duplicate history; ambiguous changes stop before writing.
- Read native cell values for upserts with gspread numericising disabled, so
  text such as `nan` and leading-zero identifiers cannot become other keys.
  Interpret native date serial keys using the Sheets epoch.

## 2.3.0 - 2026-10-13

- Add `megaton.query.run_query`, validated GA4/GSC/BQ single requests and
  `QueryResult` with DataFrame, JSON metadata and CSV/JSON output.
- Install `megaton query` and `megaton resources`; support `python -m megaton`.
- Require explicit authentication; permit explicit ADC for BigQuery and
  caller-selected clients. Add the `bigquery` extra for DataFrame conversion.
- Share operations across Python, CLI, Notebook and MCP adapters. Workflows,
  Adobe, job/batch, validation and delivery remain in megaton-app.
- Gate the new contracts with blocking Pyright and installed-wheel CLI smoke CI.
- Propagate GA4 invalid requests and disabled-API failures from Notebook sessions
  and clear previous report data before each execution. Failed requests never
  return a previous successful DataFrame.
- Single-query limits cap source rows; Notebook limits remain page sizes.
  GSC path conversion reaggregates metrics and standalone GSC skips GA4 discovery.
- Support GSC `searchAppearance` grouping and filters in validation and execution;
  keep the supported dimension inventory shared between both layers.

## 2.2.0 - 2026-09-06

- Sheets upsert aborts on read failure without overwriting existing history.
- GA4 permanent errors and GSC query failures propagate; GA4 never returns a
  partial report after a failed page, including explicit empty-on-exhaustion mode.
- Stateful Sheets overwrite now clears and writes in one atomic batch, retains
  grid capacity and formatting, and preserves rows above `start_row`. Values are
  written typed: timezone-naive datetime columns and ISO date strings become Sheets date cells,
  other strings stay text (numeric-looking strings such as `"00123"` are no
  longer coerced to numbers).
- Datetime conversion retains fractional seconds in the numeric serial;
  timezone-aware datetime columns retain their offset as ISO text. Date formats
  apply only to date cells, including columns mixed with text or blanks.
- Stateful worksheet create/delete/duplicate and append capacity growth are
  submitted once, avoiding structural replay after lost responses.
- Sheets save/append return booleans; read/upsert failures raise. Empty upserts
  return existing data without writing. See `docs/reliability.md` for migration.
- OAuth caches are keyed by canonical credential path and written with mode
  0600. Legacy basename-only caches are not reused; OAuth requires reauthorization.
- Sheets namespaces move to `services/sheet_namespace.py`, preserving public
  `Megaton.Sheets` / `Megaton.Sheet` entry points.
- `errors.describe_error` provides JSON-ready operation, target, cause, status,
  and transient-status diagnostics for callers and CLIs.

## 2.1.3 - 2026-08-15

### Fixed

- **`megaton.transform.ga4` no longer emits `SyntaxWarning` on first
  import.** Regex examples in its docstrings are now raw strings; the old
  `"\."` escapes are slated to become errors in a future Python version.

### Changed

- **Python 3.12 and 3.13 are declared supported** (Trove classifiers) and
  exercised in the CI test matrix.

## 2.1.2 - 2026-08-13

### Added

- **`fetch_worksheets_values` batches multi-tab reads** into one Sheets
  `values.batchGet` request after a single metadata lookup. It de-duplicates
  names in input order, supports optional missing tabs, and accepts an already
  known title list so workbook facades can reuse their metadata cache.

## 2.1.1 - 2026-08-10

### Fixed

- **`batch_update_spreadsheet` no longer retries structural mutations**
  (review finding). Batches containing non-idempotent requests
  (`addSheet` / `deleteSheet` / `duplicateSheet` / `appendDimension` /
  `insert/deleteDimension` / `append/insertCells` / `insert/deleteRange` /
  `moveDimension` / `cutPaste`) are submitted once: a lost response no
  longer doubles `appendDimension` growth (`ensure_min_dimensions`) or
  turns an already-applied `addSheet`/`deleteSheet` into a spurious 400 on
  retry. Batches of absolute updates (`updateCells` / `repeatCell` /
  `updateSheetProperties` — e.g. `overwrite_worksheet`'s atomic replace)
  keep retrying as before. `retry=True/False` forces either behavior.
  This honors the module's "non-idempotent calls are submitted once"
  contract, which the batchUpdate path previously violated.

## 2.1.0 - 2026-08-10

Sheets consolidation (S1+S2+S3a of docs/sheets-consolidation.md in
megaton-app): the stateless Sheets stack moves into megaton so ONE
implementation serves both entry styles.

### Added

- **`megaton.gsheet_lowlevel`** — the stateless Sheets entry style
  (spreadsheet id + service-account path, one-shot calls), promoted verbatim
  from megaton-app `megaton_lib/gspread_lowlevel.py`:
  `open_spreadsheet` / `overwrite_worksheet` / `append_rows` /
  `fetch_worksheet_values` / batchUpdate request builders /
  `cell_value` / `cell_data` / `atomic_replace_dataframe_requests` /
  `RetryingSpreadsheet` / `RetryingWorksheet` / A1 & serial helpers, and the
  module-level `call_with_retry` with quota-403 detection, 30s quota floor,
  and nested-retry suppression (ContextVar).
  megaton-app's module is now a re-export shim over this one.

### Changed

- **`MegatonGS.call_with_retry` delegates to the unified core**
  (`gsheet_lowlevel.call_with_retry`). Behavior additions vs 2.0.1: nested
  calls now collapse into the outer retry loop (no attempt multiplication),
  matching the stateless path. Retry classification
  (`_RETRYABLE_STATUS_CODES`, quota-403 tokens) now has a single source of
  truth.

## 2.0.1 - 2026-08-10

### Fixed

- **`MegatonGS.call_with_retry` now retries quota-style 403s** (messages
  containing rate-limit / quota wording such as `userRateLimitExceeded`,
  `Quota exceeded`), with the same 30-second quota floor as HTTP 429.
  Ordinary permission 403s still fail immediately. This restores parity
  with megaton-app's `gspread_lowlevel.call_with_retry` (added there in
  app v0.25), so writes going through the MegatonGS path (e.g. report
  tracker sheet saves) survive Sheets quota bursts the same way.

## 2.0.0 - 2026-07-04

### Removed

- **GA3 / Universal Analytics support removed.** The `megaton/ga3.py` module
  and the `MegatonUA` client are deleted. UA was sunset by Google and the
  support was already deprecated (the `use_ga3=True` deprecation warning
  promised removal in 2.0).
- **`segments` report plumbing removed.** GA4's Data API (`RunReportRequest`)
  has no segment concept, so the `segments=` pass-through in `report.run` and
  the unused `Report.segment` attribute were dead UA-era residue and are gone.
  `mg.report.run(..., segments=...)` now raises `TypeError` (rather than
  silently ignoring it) pointing users to dimension filters / GA4 audiences.
- **`mg.select.sheet()` removed; use `mg.sheets.select()`.** The legacy
  verb-first alias duplicated the canonical `mg.sheets.select(name)` worksheet
  selector. `mg.select` is now purely the interactive picker namespace
  (`mg.select.ga()`).
- **`dates.get_report_range()` removed; use `dates.get_month_window()`.** It
  was a thin compatibility wrapper for a fixed 13-month window
  (`get_month_window(window_months=13)`).
- **`mg.show.ga.properties` renamed to `mg.show.ga.property`** (singular). It
  shows the *current* property's info, not a list, so the plural name was
  misleading and collided with `mg.properties()` (which lists accessible
  properties). Mirrors the `mg.sheets` (all) / `mg.sheet` (current) idiom.

### Changed (breaking)

- `Megaton(...)` no longer accepts the `use_ga3` argument. Passing it now
  raises `TypeError`. Remove `use_ga3=...` from all call sites; GA4 is
  initialized unconditionally.
- `mg.enabled` no longer reports `ga3`; it returns a subset of `ga4`, `gs`, `sc`.
- `mg.ga_ver` now resolves to the single active GA (`'4'`) or `None`; the
  GA3/GA4 tab-switching path is gone.
- **`ipywidgets` is no longer a core dependency.** It moved to a `notebook`
  extra: `pip install megaton[notebook]` for the widget-based auth/selection
  UI. The core install is lighter; headless/programmatic use
  (`Megaton(..., headless=True)`, `for_property`, `for_site`) needs nothing
  extra. In Colab, non-headless `Megaton(...)` auto-installs ipywidgets (same
  mechanism as the GA4 deps) so the picker just works without the extra. The
  widget code paths already raised a clear error when ipywidgets was absent;
  only the packaging default changed.
- **`mg.recipes` replaced by `mg.load.config(url)`.** The deprecated
  `mg.recipes.load_config(url)` accessor is gone; config loading now lives in
  the existing `mg.load` family (alongside `mg.load.csv` / `mg.load.cell`) as
  `mg.load.config(sheet_url)`, returning the same `Config`. Still stateful —
  `mg` holds the sheet connection, so you pass only the URL. The low-level
  `megaton.recipes.load_config(mg, url)` remains available.
- **`mg.report.set_dates()` removed; use `mg.report.set.dates()`.** The flat
  method duplicated the canonical `mg.report.set.dates(...)` namespace (search
  only ever had `mg.search.set.dates()`). One canonical date-setting path now,
  symmetric across report and search. (The low-level `mg.ga["4"].report.set_dates`
  client method is unaffected.)

### Added

- **Unified dimension-filter name across report and search.**
  `mg.search.run(...)` / `mg.search.run.all(...)` now take `filter_d=`, the same
  name report uses (report keeps `filter_d` / `filter_m`). The old
  `dimension_filter=` is a backward-compatible alias; passing both raises
  `TypeError`. (Dimension and metric filters stay separate on purpose — GA4
  requires each in its own request slot, so they are not merged into one
  auto-routed argument.)
- **`mg.sheet.cell.get(cell)`** to read a cell by A1, pairing with
  `mg.sheet.cell.set(...)`.
- **`mg.set.retry(max_retries=, backoff_factor=, timeout=)`** — session-level
  retry config applied across GA4, Sheets, and Search Console, so you set it
  once instead of per call. Resolution order is per-call arg → `mg.set.retry`
  → env (`MEGATON_GS_*` / `MEGATON_GSC_*`) → default. Per-call `max_retries` /
  `backoff_factor` / `timeout` still override (now advanced/escape-hatch).

### Fixed

- **Sheet write retry settings now honor instance configuration.** The
  `mg.save` / `mg.append` / `mg.upsert` / `mg.sheet.*` facades and
  `SheetsService` hardcoded `max_retries=3` / `backoff_factor=2.0`, which
  overrode any instance-level retry config on the way down to
  `_call_with_retry`. These layers now pass `None` and let the single
  resolver decide, so a configured `max_retries` / `backoff_factor` is
  actually used. Default behavior is unchanged (`None` still resolves to
  3 / 2.0).
- **`mg.report.run(...)` now forwards `limit` / `max_retries` /
  `backoff_factor` / `timeout` / `on_exhausted` / `start_date` / `end_date`
  to the GA4 call.** They were silently dropped before reaching
  `MegatonGA4.report.run`, so documented per-call options (e.g. `limit=`) had
  no effect and the defaults (`limit=10000`, etc.) always applied.

### Internal

- **Result objects extracted to `megaton/_result.py`.** `SearchResult`,
  `ReportResult`, `_ResultBase`, `wrap`, and the `KNOWN_GA4_*` sets moved out
  of the ~3900-line `start.py` (now ~2870). Public import paths are unchanged:
  `from megaton.start import SearchResult / ReportResult / wrap` still work
  via re-export.
- **Public API surface declared via `__all__`.** `megaton.start` and
  `megaton._result` now list their stable names
  (`Megaton`, `SearchResult`, `ReportResult`, `MappingRule`, `wrap`).
  Everything else (`_ResultBase`, `_extract_df`, `KNOWN_GA4_*`, service
  classes) is internal and may change without notice.

## 1.5.0 - 2026-07-03

Unified date vocabulary (merged down from megaton-app's megaton_lib date
stack) + deprecation notices. All functional changes are additive.

### Added

- **`dates.resolve_date(expr, *, reference=None, tz=None)`** (strict) — one
  resolver for absolute dates (YYYY-MM-DD / YYYYMMDD), GA-style tokens
  (today / yesterday / NdaysAgo) and calendar tokens (today±Nd,
  month-start/end, year-start/end, week-start, prev-month-start/end,
  prev-prev-month-start/end).
- **`dates.resolve_month(expr)`** — this-month / prev-month /
  prev-prev-month / YYYYMM -> "YYYYMM".
- **Calendar tokens work natively in queries**:
  `mg.report.set.dates("prev-month-start", "prev-month-end")` and
  `mg.search.set.dates(...)` now resolve calendar tokens client-side.
  GA-native tokens (today / NdaysAgo) keep passing through to the API
  unchanged, so existing behavior is untouched.
- **Date-object API**: `today_in_timezone`, `previous_month_window`,
  `month_before_window`, `resolve_period_date`, `resolve_period_month`,
  `previous_month_label`.
- **Month-range / DataFrame helpers**: `month_ranges_for_year`,
  `month_ranges_between`, `months_between`, `previous_month_range`,
  `month_start_months_ago`, `previous_year_start`, `month_suffix_months_ago`,
  `parse_year_month_series`, `drop_current_month_rows`,
  `select_recent_months`, `now_in_tz`.
- **Timezone contract**: new-vocabulary functions resolve tz as
  explicit arg > `MEGATON_TZ` env > Asia/Tokyo (invalid names fall back to
  Asia/Tokyo). Pre-existing functions keep their explicit
  `tz="Asia/Tokyo"` defaults.

### Deprecated

- **`Megaton(use_ga3=True)`** (Universal Analytics support): emits
  `DeprecationWarning`; `ga3.py` will be removed in megaton 2.0.
- **`mg.recipes`** (Sheets config loader): emits `DeprecationWarning` on
  use; will be removed in megaton 2.0 (no known consumers).

## 1.4.3 - 2026-06-12

### Fixed

- **`ReportResult.to_int()` is now robust to object-dtype columns**: uses
  `pd.to_numeric(errors="coerce")` before `astype(int)` (same as
  `transform.fillna_int`), so columns that arrive as object/strings with NaN
  (e.g. GA4 `advertiserAdCost`) convert correctly instead of raising. This
  makes the chain `wrap(df).to_int(cols).group(...)` a true drop-in for the
  legacy `fillna_int(df, cols)` + `groupby(...).sum()` ordering. Verified by
  an all-cells-equal diff on a real shibuya `_ch-m` frame (1141 rows).

## 1.4.2 - 2026-06-12

### Added

- **`ReportResult.group(..., dropna=False, min_count=None)`**: expose pandas
  groupby's `dropna` (keep NaN-key groups) and a `min_count` for sum/prod
  (all-NaN group stays NaN instead of 0). Makes the chain API a drop-in for
  the hand-written `df.groupby(keys, dropna=False)[cols].sum(min_count=1)`
  + `fillna_int` pattern in reports (chain with `.to_int()` for identical
  output).
- **`ReportResult.select(columns, *, strict=True)`**: pick/reorder columns
  (replaces hand-written `df[key_cols]`); updates `dimensions` to the
  surviving subset. `strict=False` skips missing columns.

## 1.4.1 - 2026-06-11

### Fixed

- **GA4 `report.run(timeout=...)`** (default 180s): the per-attempt request
  deadline is now configurable and passed to `run_report`. Previously the
  gRPC client default (~60s) applied, so heavy queries (e.g. 13-month
  windows with `linkUrl` contains-filters) hit client-side
  `DeadlineExceeded` on every retry during slow API periods — retrying could
  never help because each attempt was cut off at the same 60s wall. This was
  initially misdiagnosed as an API outage; light queries were fine all along.

## 1.4.0 - 2026-06-11

Programmatic (script/CI) public API. All changes are additive; no breaking
changes. Goal: scripts and downstream libraries no longer need to reach into
internal attributes (`mg.ga["4"].accounts`, `account.select()`,
`search.get.sites()`).

### Added

- **`Megaton.for_property(property_id, credential=None, *, headless=True)`**:
  classmethod that authenticates and pre-selects a GA4 property in one call.
  Headless by default — safe in scripts and CI.
- **`Megaton.for_site(site_url, credential=None, *, headless=True)`**:
  classmethod that authenticates and pre-selects a Search Console site.
- **`mg.properties(ver=None)`**: flat list of accessible GA properties
  (`{"id", "name", "account_id", "account_name"}`). Replaces iterating
  internal `mg.ga["4"].accounts`.
- **`mg.sites()`**: list of accessible Search Console sites (public wrapper
  of `mg.search.sites`).
- **`mg.use_property(property_id)`**: select account + property by ID.
  Raises `RuntimeError` if GA clients are not initialized, `ValueError`
  (listing accessible IDs) if the property is not accessible.
- **Composite GA4 filters**: `report.run(filter_d=...)` /
  `filter_m=...` now also accept a dict tree for AND/OR/NOT logic, e.g.
  `{"and": ["date==2024-01-01", {"or": ["country==Japan", "country==Taiwan"]}]}`.
  Leaves use the existing legacy string syntax. String filters are unchanged.
- **`megaton.wrap(df, dimensions=None)`**: wrap any DataFrame (BigQuery,
  Sheets, CSV, ...) in a chainable `ReportResult` so all data can use the
  same chain vocabulary (`normalize` / `categorize` / `group` / `to_int` /
  `sort` / `month_key` / ...). Dimensions default to non-numeric columns.
- **Results accepted by save/append/upsert**: `mg.save.to.sheet/csv`,
  `mg.append.to.csv`, `mg.upsert.to.sheet/csv`, and `mg.sheet.save/append/upsert`
  now accept a `ReportResult`/`SearchResult` directly (the underlying
  DataFrame is extracted automatically) — fetch → transform → save in one chain.
- **`ReportResult.month_key(dimension='date', into=None, fmt='%Y-%m')`**:
  standardized month-key derivation from date-like columns.
- **`transform.fillna_int(df, cols)`**: fill NaN + convert to int
  (promoted from megaton-notebooks `lib/pd_utils.py`).
- `megaton.wrap` / `megaton.Megaton` are importable from the package root
  (lazy; `import megaton` stays light).
- **`transform.traffic`**: traffic-source primitives promoted from
  megaton-app `megaton_lib/traffic.py` — `normalize_domain`, `source_host`,
  `is_non_public_dev_source`, `ensure_trailing_slash`,
  `apply_source_normalization` (all exported from `megaton.transform`).

### Changed

- `SearchResult` / `ReportResult` now share `_ResultBase` for
  `normalize` / `categorize` and the value-mapping helpers (internal
  dedup; behavior unchanged).

### Changed (behavior)

- **GA4 retry exhaustion now raises** instead of silently returning an empty
  result. Transient API errors (`ServiceUnavailable` / `DeadlineExceeded` /
  `ResourceExhausted`) are retried with exponential backoff (default attempts
  3 -> 5); when retries are exhausted, the original exception propagates so
  reports fail loudly instead of writing partially-empty data (columns went
  missing silently before). Opt back into the old behavior per call with
  ``report.run(..., on_exhausted='empty')``.

### Error contract

Public query APIs raise exceptions from `megaton.errors` (`BadRequest`,
`ApiDisabled`, `BadPermission`, ...). Downstream code is encouraged to catch
these instead of generic `Exception`.

## 1.3.0 - 2026-05-17

### Added

- **`MegatonGS.call_with_retry(op, func, ...)`**: Public helper that runs any
  callable with exponential-backoff retry on transient Google API errors
  (promoted from the private `_call_with_retry`). HTTP 429 quota retries add a
  minimum 30-second wait before the next attempt when the calculated backoff is
  shorter.
- **`MegatonGS.workbook`**: Public read-only property returning the open
  gspread `Spreadsheet` (window onto the internal `_driver`).

### Changed

- Renamed `_call_with_retry` → `call_with_retry`. No backward-compat alias is
  kept; update any caller that referenced the private name.
- Remaining Sheets network reads now retry internally: `MegatonGS.sheets`
  (`worksheets()`) and `Sheet.last_row` (`range()`). `open()`, `select()`,
  `get_records()` were already retry-wrapped — callers no longer need to
  wrap megaton read methods in `call_with_retry` themselves.

### Fixed

- `Sheet.select()` and `save_data(mode="w")` no longer silently swallow
  unrecognized `APIError`s (e.g. HTTP 429 / 5xx). Errors other than
  `disabled` / `PERMISSION_DENIED` are now re-raised instead of being
  dropped, matching `open()`'s behavior.

## 1.2.0 - 2026-05-17

### Added

- **Sheets formatting helpers**: Added `mg.sheet.freeze()`, `mg.sheet.resize()`,
  `mg.sheet.gridlines.hide()`, `mg.sheet.gridlines.show()`, and
  `mg.sheet.tab.color()` for selected worksheet formatting without direct
  gspread calls.

## 1.1.0 - 2026-04-02

### Added

- **GA4 multi-range helper**: `mg.report.run.ranges()` — run `mg.report.run()` over multiple date ranges and concatenate the results.
- **Sheets read shortcut**: `mg.sheets.read()` — select a worksheet and return its data as a `DataFrame` in one step.
- **Sheets duplicate**: `mg.sheets.duplicate(source, new_name, cell_update={"cell": "B1", "value": "..."})` — duplicate a worksheet and optionally patch a single cell in the copy.

### Changed

- **BigQuery API streamlined**: Replaced legacy scheduled-query helpers with a cleaner `bq.dataset.select/update` and `bq.table.select/update/create` API.
- **Dependency cleanup**: Removed `google-cloud-bigquery-datatransfer` dependency.
- **Search Console site URL fallback**: `mg.search.run()` now retries the same query with trailing-slash/no-slash URL-prefix variants when the first `site_url` returns 400/403/404.
- **Search Console retry hardening**: `mg.search.run()` and `list_sites()` now retry on `TimeoutError` / `ConnectionError` / `BrokenPipeError`; retry parameters configurable via `MEGATON_GSC_MAX_RETRIES` / `MEGATON_GSC_BACKOFF_FACTOR` environment variables.
- **Sheets cell retry**: Cell read/write operations (`cell.data`) now use the retry wrapper.
- **Sheets duplicate follow-up behavior**: `mg.sheets.duplicate()` now treats the sheet copy itself as success even if the optional post-duplicate cell update fails; the cell-update failure is reported separately.

## 1.0.0 - 2026-02-07

### Added

- **GA4 report retry**: Added `max_retries` / `backoff_factor` to `mg.report.run()` for exponential backoff on `ServiceUnavailable`.
- **GA4 user properties**: Added `mg.ga["4"].property.show("user_properties")`.
- **Report prep display control**: Added `mg.report.prep(show=False)`.
- **Sheets save start_row**: Added `start_row` to `mg.save.to.sheet()` / `mg.sheet.save()`.
- **Sheets save/append auto-create**: Added `create_if_missing` to `mg.save.to.sheet()` / `mg.append.to.sheet()`.
- **CSV upsert**: Added `mg.upsert.to.csv()`.
- **Search date templates**: `mg.search.set.dates()` now supports `NdaysAgo` / `yesterday` / `today`.

### Changed

- **pyproject.toml migration**: Replaced `setup.py` / `MANIFEST.in` / `requirements.txt` with PEP 621 `pyproject.toml`.
- **Test coverage**: Added branch tests for `sheets_service` / `gsheet` / `ga4 report`.
- **Documentation**: Updated API reference, cheatsheet, and README to match current implementation.
