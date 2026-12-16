# Megaton API リファレンス

このドキュメントは、Megaton の全 API を網羅的に説明します。クイックリファレンスは [cheatsheet.md](cheatsheet.md) を参照してください。

## Single-query execution (Python / CLI / MCP)

`megaton.query.run_query(params, credential=..., cache_key=..., adc=False,
client=None)` validates one GA4/GSC/BigQuery request and returns
`QueryResult(df, params)`. Its installed CLI is `megaton query`;
`megaton resources` lists properties, sites or datasets. Authentication and
targets are explicit; no app checkout is required. Full request, output and
failure contracts: [cli.md](cli.md).

`QueryResult.completeness` is a `QueryCompleteness` value for GA4/GSC (null for
BigQuery/manual results). `to_dict()`/JSON include its count-only representation:
`status` (`complete`/`truncated`/`unknown`), `fetched_rows`, `row_limit`, `total_rows`,
`discarded_rows`, and computed `limit_reached`. The module advertises
`QUERY_COMPLETENESS_CONTRACT = "raw_rows/v1"`.

Counts describe raw API pagination, before GSC URL/month reaggregation. GA4's
known total distinguishes exact completion at the cap from truncation. GSC has no
total: a full final page at the cap is unknown; exhaustion below the cap establishes
API pagination completion, not the absence of provider privacy/coverage limits.
Missing/invalid metadata is unknown even for a small/empty output frame. Metadata
is also carried in `df.attrs["megaton_query_completeness"]`; arbitrary user pandas
transforms need not preserve attrs, so retain the typed query result for decisions.
When transforms do preserve attrs, the evidence still describes the original API
fetch, not the current DataFrame. For example, filtering five fully fetched rows
down to one leaves `status="complete"` and `fetched_rows=5`; this does not certify
that the filtered frame contains all original rows. `QueryCompleteness.from_frame()`
reads this evidence without recalculating it. Use `len(df)` for the current output
row count and validate downstream transformations separately.

GA4's explicit `on_exhausted="empty"` fallback returns `status="unknown"`,
`fetched_rows=0`, and `total_rows=None` after first-page retry exhaustion. A
successful zero-row response instead has `status="complete"` and `total_rows=0`.
The default exhaustion policy still raises; failures after a fetched page do not
return a partial DataFrame.

Core preserves explicit cap semantics and returns evidence; consumers choose
whether to reject partial/unknown results. Fluent report/search APIs remain
compatible. This additive contract is available starting with Megaton 2.5.0.

---

## 目次

- [初期化](#初期化)
- [Search Console API](#search-console-api)
- [GA4 Analytics API](#ga4-analytics-api)
- [CSV API](#csv-api)
- [Google Sheets API](#google-sheets-api)
- [Google Sheets Advanced](#google-sheets-advanced)
- [BigQuery API](#bigquery-api)
- [Config 管理](#config-管理)
- [DateWindow](#datewindow)
- [SearchResult メソッドチェーン](#searchresult-メソッドチェーン)
- [ReportResult メソッドチェーン](#reportresult-メソッドチェーン)
- [Transform モジュール](#transform-モジュール)
  - [Monthly transformations](#monthly-transformations)
- [ユーティリティ](#ユーティリティ)

---

## 初期化

### `Megaton(credential=None, cache_key=None, headless=False, *, account=None, sa=None, scopes=None)`

Megaton インスタンスを作成します。

**パラメータ:**
- `credential` (str | dict | None) - 認証情報
  - `None`: `MEGATON_CREDS_JSON`、次に `GOOGLE_APPLICATION_CREDENTIALS` を使用（後者は読める `external_account` ファイルのみ採用し、それ以外は無視）
  - `str`: JSON 文字列、ファイルパス、またはディレクトリパス
  - `dict`: 認証情報の辞書
- `cache_key` (str | None) - OAuth 資格情報キャッシュキー（default: None）
- `headless` (bool) - UI なしモード（default: False）
  - `True`: ウィジェット UI を表示せず、コードで明示的に指定
  - `False`: UI で対話的に選択可能
- `account` (str | None) - 認証ストアのユーザー（メールまたは別名）。2.6.0 以降
- `sa` (str | None) - 認証ストアのサービスアカウント名。2.6.0 以降
- `scopes` (list | None) - `account`/`sa`、SA鍵（ファイル・インライン）、または `external_account` 使用時のスコープ（別名 `docs`, `sheets`, `analytics` 等か URL）。`sa` の既定は `DEFAULT_SCOPES`、`account` の既定はトークンに付与済みのスコープ
- `store_home` (str | None) - 認証ストアの場所（既定は `$MEGATON_HOME` または `~/.config/megaton`）

`external_account` のファイル・辞書も受け付けます。必要なスコープを付けてGoogleの汎用ローダーへ渡し、`mg.creds` をGA4・BigQuery・gspread・Docs/Driveクライアントで共有できます。詳細とActions設定例は[鍵なし認証](credential-store.md#github-actions-の鍵なし認証workload-identity-federation)を参照してください。

`account`/`sa` を指定すると `credential` は無視され、[認証ストア](credential-store.md)から識別子で資格情報を取得します。

```python
mg = Megaton(sa="corp-ga", headless=True)            # サービスアカウント
mg = Megaton(account="sim", scopes=["sheets"], headless=True)  # ユーザーのトークン
```

**戻り値:** Megaton インスタンス

### `Megaton.for_property(property_id, credential=None, *, headless=True, cache_key=None)`

認証と GA4 プロパティ選択を 1 回で行うクラスメソッド（スクリプト/CI 向けの推奨入口）。
デフォルトで headless のため、ウィジェット UI は一切表示されません。

```python
mg = Megaton.for_property("254800682", "sa.json")
mg.report.set.dates("2026-05-01", "2026-05-31")
result = mg.report.run(d=["date"], m=["sessions"], show=False)
```

**例外:** 認証情報でプロパティにアクセスできない場合は `ValueError`（アクセス可能な ID 一覧つき）。

### `Megaton.for_site(site_url, credential=None, *, headless=True, cache_key=None)`

認証と Search Console サイト選択を 1 回で行うクラスメソッド。サイトの実在検証はクエリ時に行われます（URL バリアントのフォールバックあり）。

### `mg.properties(ver=None)`

現在の認証情報でアクセスできる GA プロパティの一覧（フラットな dict のリスト:
`{"id", "name", "account_id", "account_name"}`）。クライアント未初期化なら空リスト。

### `mg.sites()`

現在の認証情報でアクセスできる Search Console サイトの一覧（`mg.search.sites` の公開ラッパー）。

### `mg.use_property(property_id, ver=None)`

プロパティ ID からアカウント＋プロパティを選択します。`self` を返すためチェーン可能。

**例外:** GA クライアント未初期化なら `RuntimeError`、アクセス不可なら `ValueError`。

### `mg.auth(credential=None, cache_key=None)`

認証情報を読み込み、利用可能なクライアントを初期化します。

**パラメータ:**
- `credential` (str | dict | None) - 認証情報（コンストラクタと同様）
- `cache_key` (str | None) - OAuth 資格情報キャッシュキー

**戻り値:** None

**環境依存・注意点:**
- `headless=True` では UI 認証フローを表示しません。
- OAuth 認証で `headless=True` の場合、既存キャッシュが必要です（`cache_key` 推奨）。
- Google Colab では認証ソースがディレクトリの場合、必要に応じて Drive マウントを使います。
- 認証に失敗した場合は例外ではなくログ/メッセージで通知され、`self.creds` は未設定のままです。

### `mg.enabled`

現在有効なサービスを返します（`ga4`, `gs`, `sc`）。

**戻り値:** list[str]

### `mg.ga_ver`

現在選択されている GA バージョンを返します。

**戻り値:** str | None

---

## Search Console API

### `mg.sc`

`mg.search` のエイリアスです。

**戻り値:** Search インスタンス

### `mg.launch_sc(site_url=None)`

Search Console クライアントを明示的に初期化します。

**パラメータ:**
- `site_url` (str | None) - 初期選択するサイト URL

**戻り値:** Search Console クライアント | None

**失敗時:**
- 認証未完了、認証フォーマット不正、スコープ不足、初期化例外時は `None`

### `mg.search.sites`

**戻り値:** list[str] - アクセス可能なサイト URL のリスト

初回アクセス時に自動的に取得され、キャッシュされます。

### `mg.search.get.sites()`

サイト一覧を強制的に再取得します。

**戻り値:** list[str]

### `mg.search.use(site_url)`

対象サイトを選択します。

**パラメータ:**
- `site_url` (str) - サイト URL（例: `'https://example.com/'`）
  - URL-prefix プロパティは末尾 `/` あり・なしで不一致になる場合がありますが、`mg.search.run()` 実行時に 400/403/404 が返ると自動でスラッシュ違いの候補も試行します。

**戻り値:** str（選択した `site_url`）

### `mg.search.set.dates(date_from, date_to)`

レポート期間を日付で設定します。

**パラメータ:**
- `date_from` (str) - 開始日（`YYYY-MM-DD` / `NdaysAgo` / `yesterday` / `today`）
- `date_to` (str) - 終了日（`YYYY-MM-DD` / `NdaysAgo` / `yesterday` / `today`）

**戻り値:** tuple[str, str]

**補足:**
- `NdaysAgo` / `yesterday` / `today` は `mg.search.run()` 実行時に `YYYY-MM-DD` へ正規化されます。

### `mg.search.set.months(ago=1, window_months=1, tz='Asia/Tokyo', now=None, min_ymd=None)`

月単位でレポート期間を設定します。

**パラメータ:**
- `ago` (int) - 何ヶ月前から開始するか（default: 1）
- `window_months` (int) - 何ヶ月分取得するか（default: 1）
- `tz` (str) - タイムゾーン（default: 'Asia/Tokyo'）
- `now` (datetime | None) - 基準日時（default: None = 現在時刻）
- `min_ymd` (str | None) - 開始日の最小制約（YYYYMMDD形式）

**戻り値:** DateWindow - 期間情報を含む namedtuple

### `mg.search.run(dimensions, metrics=None, limit=5000, clean=False, filter_d=None, **kwargs)`

Search Console のクエリを実行します。

**パラメータ:**
- `dimensions` (list[str]) - ディメンション（例: `['query', 'page']`）
  - 選択肢: `'date'`, `'hour'`, `'country'`, `'device'`, `'page'`, `'query'`, `'month'`
  - `'month'` を指定すると内部的に `'date'` で取得して月単位に集計
- `metrics` (list[str] | None) - 指標（default: `['clicks', 'impressions', 'ctr', 'position']`）
- `limit` (int) - 取得行数上限（default: 5000）
- `clean` (bool) - URL 正規化と集計を実行（default: False）
  - `True`: `page` 列に対してデコード + パラメータ/フラグメント除去 + 小文字化を行い、必要に応じて集計
- `filter_d` (str | list | tuple | None) - ディメンションフィルタ（AND 条件のみ、GSC に metric filter は無い）。
  `report.run` と同じ引数名。旧 `dimension_filter=` は互換 alias（同時指定は `TypeError`）
  - 形式: `"dimension=~pattern;dimension2=@text"`
  - 演算子: `=~` (RE2 正規表現)、`!~` (正規表現否定)、`=@` (部分一致)、`!@` (部分一致否定)

**戻り値:** SearchResult - メソッドチェーン可能なラッパー（`.df` で DataFrame にアクセス）

**前提条件・例外:**
- `mg.search.use(site_url)` で対象サイトを先に指定（未指定時は `ValueError`）
- 日付は `mg.search.set.*` または `mg.report.set.*` で先に指定（未指定時は `ValueError`）
- `filter_d`（旧 `dimension_filter` alias）の文字列演算子は `=~`, `!~`, `=@`, `!@` のみ（不正時は `ValueError`）

**実行時の補足:**
- `site_url` が URL-prefix（`http://` / `https://`）の場合、最初の候補が 400/403/404 で失敗すると末尾 `/` あり・なしの候補に自動フォールバックします。
- `sc-domain:` プロパティはそのままの値で実行され、スラッシュ違いのフォールバックは行いません。
- `TimeoutError` / `ConnectionError` / `BrokenPipeError` 発生時は自動リトライします。

**環境変数によるリトライ設定:**

| 環境変数 | 説明 | デフォルト |
|---|---|---|
| `MEGATON_GSC_MAX_RETRIES` | 最大リトライ回数 | 3 |
| `MEGATON_GSC_BACKOFF_FACTOR` | 指数バックオフの係数（秒） | 1.0 |

### `mg.search.run.all(items, dimensions, metrics=None, item_key='site', site_url_key='gsc_site_url', item_filter=None, filter_d=None, verbose=True, **kwargs)`

複数サイトのデータを一括取得して結合します。

**パラメータ:**
- `items` (list[dict]) - アイテム設定のリスト
- `dimensions` (list[str]) - GSC ディメンション
- `metrics` (list[str] | None) - GSC 指標
- `item_key` (str) - 結果に含める識別子のキー名（default: 'site'）
  - **自動的に dimensions に追加されます**
- `site_url_key` (str) - アイテム設定内の GSC サイト URL キー（default: 'gsc_site_url'）
  - 空の場合はスキップされます
- `item_filter` (list | callable | None) - アイテムフィルタ
  - `list`: `item[item_key]` がリスト内にあるものを含める
  - `callable`: `item_filter(item)` が True を返すものを含める
  - `None`: すべて含める
- `filter_d` (str | list | tuple | None) - ディメンションフィルタ。`mg.search.run()` と同じ引数名
  - 旧 `dimension_filter=` は互換 alias（同時指定は `TypeError`）
- `verbose` (bool) - 進捗メッセージを表示（default: True）
- `**kwargs` - `mg.search.run()` に渡す追加引数（例: `limit`, `country`, `clean`）

**戻り値:** SearchResult - 結合されたデータと item_key 列

**失敗時の扱い:**
- `site_url_key` が空のアイテムはスキップ
- アイテム単位の取得失敗はそのアイテムのみスキップして継続
- 全件スキップ時は空 DataFrame を持つ `SearchResult` を返します

### `mg.search.filter_by_thresholds(df, site, clicks_zero_only=False)`

サイト設定の閾値を適用してフィルタリングします。

**パラメータ:**
- `df` (pd.DataFrame) - Search Console データ
- `site` (dict) - サイト設定辞書
  - サポートされるキー: `min_impressions`, `max_position`, `min_pv`, `min_cv`
- `clicks_zero_only` (bool) - clicks >= 1 の行を無条件に保持（default: False）

**戻り値:** pd.DataFrame

### `mg.search.data`

**戻り値:** pd.DataFrame | None - 直近の Search Console クエリ結果

---

## GA4 Analytics API

### `mg.report.set.dates(date_from, date_to)`

レポート期間を日付で設定します。

**パラメータ:**
- `date_from` (str) - 開始日（YYYY-MM-DD、GAトークン、またはカレンダートークン）
- `date_to` (str) - 終了日（同上）

**戻り値:** None

**日付テンプレート（v1.5+）:** カレンダートークンをそのまま指定できます:

```python
mg.report.set.dates("prev-month-start", "prev-month-end")   # 先月まるごと
mg.report.set.dates("year-start", "yesterday")              # 年初来
```

対応語彙: `today` / `yesterday` / `NdaysAgo`（GA API側で解釈）、
`today±Nd` / `month-start` / `month-end` / `year-start` / `year-end` /
`week-start` / `prev-month-start` / `prev-month-end` /
`prev-prev-month-start` / `prev-prev-month-end`（クライアント側で解決、
TZは `MEGATON_TZ` env → Asia/Tokyo）。厳密な解決は `dates.resolve_date()`、
月キーは `dates.resolve_month()`（`prev-month` → "YYYYMM"）を参照。

### `mg.report.set.months(ago=1, window_months=13, tz='Asia/Tokyo', now=None, min_ymd=None)`

月単位でレポート期間を設定します。

**パラメータ:** `mg.search.set.months()` と同じ

**戻り値:** DateWindow

### `mg.report.run(d, m, filter_d=None, filter_m=None, sort=None, **kwargs)`

GA4 レポートを実行します。

**パラメータ:**
- `d` (list) - ディメンション（省略形）
  - 文字列または `(api_name, alias)` のタプルのリスト
- `m` (list) - 指標（省略形）
  - 文字列または `(api_name, alias)` のタプルのリスト
  - もしくは `[(metrics, options), ...]` のメトリクスセット配列（`options` は `filter_d` / `filter_m`）
- `filter_d` (str | dict | None) - ディメンションフィルタ（`<field><op><value>`、`;` 区切りで AND）。
  dict 形式で AND/OR/NOT の複合条件も指定可能（下記「複合フィルタ」参照）
- `filter_m` (str | dict | None) - メトリクスフィルタ（`<field><op><value>`、`;` 区切りで AND）。dict 形式も可
- `sort` (str | None) - ソート順（例: `"date,-sessions"`）
- `merge` (str | None) - メトリクスセット一括モードの結合方法（`left` / `outer`）
- `show` (bool) - 実行結果を表示するか（default: True）
- `limit` (int) - 取得行数上限（default: `10000`）
- `max_retries` / `backoff_factor` / `timeout` - **Advanced (escape hatch)**:
  per-call の retry / timeout 上書き。通常は `mg.set.retry(...)`（session）で
  一括設定する。解決順は per-call → `mg.set.retry` → env → 既定
  （`5` / `2.0` / `180`）

**戻り値:** ReportResult - 結果は `mg.report.data` にも格納

#### `mg.set.retry(max_retries=None, backoff_factor=None, timeout=None)`

session の retry 既定を GA4 / Sheets / GSC にまとめて設定します（一度設定すれば
全 call に適用）。渡した引数のみ更新。per-call 引数が優先。`timeout` は GA4 のみ。

```python
mg.set.retry(max_retries=5, backoff_factor=1.5, timeout=300)
```

**`show` オプション:**
- `show=False` を指定すると表示を抑制します（戻り値の `ReportResult` と `mg.report.data` は通常どおり利用可能）。

**名前解決ルール（d / m）:**
- 文字列指定時は `api_name` または `display_name` の**完全一致**のみを受け付けます（前後空白は無視）。
- 部分一致・あいまい一致・自動補完は行いません。
- カスタムディメンション/メトリクスは `parameter_name` 単体では解決されません。`api_name`（例: `customEvent:xxx`, `customUser:xxx`）で指定してください。

**Advanced: `filter_d` / `filter_m` の演算子:**
- `==`, `!=`, `=@`, `!@`, `=~`, `!~`, `>`, `>=`, `<`, `<=`

**Advanced: 複合フィルタ（dict 形式、v1.4+）:**

`filter_d` / `filter_m` は文字列の単純条件（`<field><op><value>`、`;` = AND）が基本です。`and` / `or` / `not` をキーとする dict ツリーで複合条件も指定できます（葉は文字列形式）。

```python
filter_d={"and": [
    "date==2026-05-01",
    {"or": ["country==Japan", "country==Taiwan"]},
    {"not": "pagePath=@/test/"},
]}
```

- `and` / `or` は非空リスト、`not` は単一ノードを取ります（ネスト可）
- dict のキーは 1 つだけ。不正なキーや空リストは `BadRequest`
- 文字列形式の挙動は従来と完全互換（`;` = AND）

**失敗時の扱い:**
- 不正なフィルタや抽出条件ではエラーメッセージを表示し、結果が更新されない場合があります
- `show=False` を指定しない限り、実行後に結果表示を試みます
- GA4 Data API の一時エラー（`ServiceUnavailable` / `DeadlineExceeded` / `ResourceExhausted`）は指数バックオフで再試行します（default: 5回）
- リトライ枯渇時は **デフォルトで例外を送出**します（v1.4+）。`on_exhausted='empty'` を渡すと旧来どおり空結果を返しますが、列欠落など「静かな部分欠損」の原因になるため非推奨

**m の複数セット一括取得（run）**

`mg.report.run()` で同一ディメンションに対して複数のメトリクスセットを一括取得し、Megaton 側で自動マージします。

**API 署名:**

**モード判定:**
- `m` の要素が `(metrics_list, options_dict)` 形式なら **一括モード**
- 一括モードの場合、`m` は全てこの形式に統一（混在はエラー）

**挙動:**
- `m` は `[(metrics, options), ...]` の配列を受け付ける（`metrics` は従来の m リスト）
- `options` は `filter_d` / `filter_m` を受け付け、**`filter_d` は省略可能**
- グローバル `filter_d` / `filter_m` とセットのフィルタは AND 合成
- 取得結果は `d` 列でマージし、**欠損は 0 埋め**（int/float とも 0）
- デフォルトは **left 結合**（1セット目を基準）
- `merge="outer"` を指定すると他セットにしかない行も保持
- 同名メトリクスが複数セットに含まれていたらエラー
- いずれかのセット取得が失敗したら全体を失敗扱い
- `sort` はマージ後に適用

**注意（よくある勘違い）:**
- `mg.report.run()` では `("sessions", "sessions", {"filter_d": ...})` のような **メトリクス定義の options dict は解釈されません**。
  - フィルタをメトリクスごとに分けたい場合は、上の **multi-set**（`m=[([...], {...}), ...]`）を使ってください。

### `mg.report.run.ranges(date_ranges, d, m, filter_d=None, filter_m=None, **kwargs)`

複数の日付範囲で GA4 レポートを実行し、結果を結合して返します。

**パラメータ:**
- `date_ranges` (list[tuple[str, str]]) - 日付範囲のリスト（`(start_date, end_date)`）
- `d` (list) - ディメンション（`mg.report.run()` と同じ）
- `m` (list) - 指標（`mg.report.run()` と同じ）
- `filter_d` (str | None) - ディメンションフィルタ
- `filter_m` (str | None) - メトリクスフィルタ
- `**kwargs` - `mg.report.run()` に渡す追加引数
  - 内部で `show=False` が強制されます

**戻り値:** pd.DataFrame - 各期間の結果を縦結合した DataFrame（取得できる結果がない場合は空 DataFrame）

**挙動:**
- 各期間ごとに `mg.report.run()` を実行し、取得結果を `concat` します
- 実行前の `mg.report.start_date` / `mg.report.end_date` は、処理終了後に復元されます
- 結果が1件以上あれば `mg.report.data` は結合後 DataFrame に更新されます

### `mg.report.run.all(items, d=None, m=None, dimensions=None, metrics=None, item_key='site', property_key='ga4_property_id', item_filter=None, verbose=True, **kwargs)`

複数プロパティのレポートを一括実行して結合します。

**パラメータ:**
- `items` (list[dict]) - アイテム設定のリスト
- `d` (list | None) - ディメンション（省略形）
  - 文字列または `(api_name, alias)` または `(api_name, alias, options)` のタプル
  - `site.<key>` を指定すると `item[<key>]` をディメンションとして使用します
  - `options={'absolute': True}` を指定すると、`item['url']` のドメインで相対パスを絶対URLに変換します
- `m` (list | None) - 指標（省略形）
  - `site.<key>` を指定すると `item[<key>]` をメトリクスとして使用します
  - `(api_name, alias, options)` の `options` に `{'filter_d': ...}` を指定できます（メトリクス別フィルタ）
    - `run.all` のメトリクス別フィルタは **filter_d のみ**をサポート（`filter_m` は未対応）
    - 同一アイテム内で `filter_d` が異なるメトリクスが混在する場合、Megaton は **複数回 API コール**して結果をマージします
- `dimensions` (list | None) - ディメンション（明示形）
- `metrics` (list | None) - 指標（明示形）
- `item_key` (str) - 識別子のキー名（default: 'site'）
- `property_key` (str) - GA4 プロパティ ID のキー名（default: 'ga4_property_id'）
- `item_filter` (list | callable | None) - アイテムフィルタ
- `verbose` (bool) - 進捗メッセージを表示（default: True）
- `**kwargs` - `mg.report.run()` に渡す追加引数
  - `filter_d="site.filter_d"` を指定すると、各 `item['filter_d']` を使用します

**戻り値:** ReportResult - 結合されたデータ（`.df` で DataFrame を取得）

**失敗時の扱い:**
- `property_key` が空のアイテムはスキップ
- アイテム単位の取得失敗はそのアイテムのみスキップして継続
- 全件スキップ時は空 DataFrame を持つ `ReportResult` を返します

### `mg.report.prep(conf, df=None, show=True)`

DataFrame の前処理（列名変更、値置換など）を行います。

**パラメータ:**
- `conf` (dict) - 列ごとの処理設定
  - 各列に対して `cut`, `delete`, `name`, `replace`, `type` を指定
  - 形式:
    - `cut`: `str | list[str]`（正規表現パターンを削除）
    - `delete`: `bool`（truthy なら列削除）
    - `name`: `str`（列名変更）
    - `replace`: `(before, after)` タプル（正規表現置換）
    - `type`: `str` など `DataFrame.astype()` に渡せる型指定
- `df` (pd.DataFrame | None) - 対象 DataFrame（default: `mg.report.data`）
- `show` (bool) - 処理後に結果表示するか（default: `True`）

**戻り値:**
- `show=True`: 表示用オブジェクト
- `show=False`: 処理後の `pd.DataFrame`
- いずれも `mg.report.data` は更新されます

**処理順序:**
1. `cut` / `replace` を列ごとに先に実行
2. `delete` / `type` / `name` を `utils.prep_df()` で適用
3. `mg.report.data` を更新
4. `show=True` なら `mg.report.show()` の戻り値を返却、`show=False` なら `mg.report.data` を返却

**挙動メモ:**
- `cut` / `replace` は regex 置換です（リテラル一致ではありません）。
- `replace` は `(before, after)` タプルのみ有効です（それ以外は無視）。
- 未知のアクションキーは無視されます。

**前提条件・例外:**
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- `type` 指定が不正な場合は `astype` 由来の例外が発生

**例:**
```python
conf = {
    "pagePath": {
        "cut": [r"^https?://[^/]+", r"\?.*$"],  # ドメインとクエリを除去
        "name": "page",
    },
    "sessions": {
        "type": "int64",
    },
    "campaign": {
        "replace": (r"\([^)]*\)", ""),  # 括弧内を削除
    },
    "debug_col": {
        "delete": True,
    },
}

mg.report.prep(conf, show=False)
```

### `mg.report.data`

**戻り値:** pd.DataFrame | None - 直近のレポート結果

### `mg.report.show()`

`mg.report.data` を表示します。

**戻り値:** 表示オブジェクト

**前提条件:**
- `mg.report.data` が DataFrame であること

### `mg.report.download(filename)`

`mg.report.data` を CSV 保存し、Notebook からダウンロードします。

**パラメータ:**
- `filename` (str) - 保存ファイル名

**戻り値:** None

**前提条件:**
- `mg.report.data` が DataFrame であること

### `mg.report.to.csv(filename='report', quiet=False)`

`mg.report.data` を CSV 保存します（`save_df` と同じ日付サフィックス規則）。

**パラメータ:**
- `filename` (str) - ファイル名またはパス
- `quiet` (bool) - メッセージを出力しない（default: False）

**戻り値:** None

**前提条件:**
- `mg.report.data` が DataFrame であること

### `mg.report.to.sheet(sheet_name)`

`mg.report.data` を指定シートへ上書き保存します。

**パラメータ:**
- `sheet_name` (str) - シート名

**戻り値:** None

**前提条件:**
- 先に `mg.open.sheet(url)` でスプレッドシートを開いていること
- `mg.report.data` が DataFrame であること

### `mg.report.dates.to.sheet(sheet, start_cell, end_cell)`

レポート期間をシートに書き込みます。

**パラメータ:**
- `sheet` (str) - シート名
- `start_cell` (str) - 開始日を書き込むセル（A1 表記）
- `end_cell` (str) - 終了日を書き込むセル（A1 表記）

**戻り値:** bool | None

**前提条件・例外:**
- `mg.report.start_date` / `mg.report.end_date` が設定済みであること（未設定時は `ValueError`）
- 先に `mg.open.sheet(url)` でスプレッドシートを開いていること（未接続時は `ValueError`）

### `mg.ga["4"].property.show(me='info')`

GA4 プロパティのメタデータを表示します。

**パラメータ:**
- `me` (str) - 表示対象
  - `info` / `dimensions` / `metrics` / `custom_dimensions` / `user_properties` / `custom_metrics`

**戻り値:** pd.DataFrame

**補足:**
- `user_properties` は、カスタムディメンションのうち `scope == 'USER'` の項目のみを返します。

---

## CSV API

### `mg.save.to.csv(df=None, filename='report', mode='w', include_dates=True, quiet=False)`

DataFrame を CSV に保存します。

**パラメータ:**
- `df` (pd.DataFrame | None) - 保存する DataFrame（default: `mg.report.data`）
- `filename` (str) - ファイル名またはパス（拡張子未指定時は `.csv` を付与）
- `mode` (`'w' | 'a'`) - 書き込みモード（default: `'w'`）
- `include_dates` (bool) - `_<start>-<end>` サフィックスを付与（default: True）
- `quiet` (bool) - メッセージを出力しない（default: False）

**戻り値:** None

**前提条件:**
- `df` を省略する場合は `mg.report.data` が DataFrame であること

### `mg.append.to.csv(df=None, filename='report', include_dates=True, quiet=False)`

DataFrame を CSV の末尾に追記します。

**パラメータ:**
- `df` (pd.DataFrame | None) - 追記する DataFrame（default: `mg.report.data`）
- `filename` (str) - ファイル名またはパス
- `include_dates` (bool) - 日付サフィックスを付与（default: True）
- `quiet` (bool) - メッセージを出力しない（default: False）

**戻り値:** None

**前提条件・例外:**
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- DataFrame 以外を渡した場合は `TypeError`

### `mg.upsert.to.csv(df=None, filename='report', keys, columns=None, sort_by=None, include_dates=True, quiet=False)`

キー列を基準に CSV へアップサート（更新または挿入）します。

**パラメータ:**
- `df` (pd.DataFrame | None) - アップサートする DataFrame（default: `mg.report.data`）
- `filename` (str) - ファイル名またはパス
- `keys` (list[str]) - 重複判定に使うキー列
- `columns` (list[str] | None) - 出力列順（default: 既存列）
- `sort_by` (list[str] | str | None) - ソート列（default: `keys`）
- `include_dates` (bool) - 日付サフィックスを付与（default: True）
- `quiet` (bool) - メッセージを出力しない（default: False）

**戻り値:** pd.DataFrame | None

**前提条件・例外:**
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- DataFrame 以外を渡した場合は `TypeError`
- 読み込み失敗やキー列不整合など、アップサート不能時は `None`

---

## Google Sheets API

未リリース版では read/upsert の失敗を例外で返し、`mg.sheet.save/append` は
書込時 `True`、空入力のスキップ時 `False` を返します。上書きは単一の
batchUpdate で行い、既存のグリッド容量・書式を保持します。
[失敗時の契約と移行手順](reliability.md) を参照してください。

通常利用の canonical path は次の3段階です。

```python
mg.open.sheet(url)          # Spreadsheet を開く
mg.sheets.select("daily")   # Worksheet を選ぶ
mg.sheet.save(df)           # 選択中 Worksheet を操作する
```

- `mg.sheets.*`: Worksheet の選択・作成・複製・削除
- `mg.sheet.*`: 選択中 Worksheet の読み書き・書式操作
- `mg.launch_gs`、`mg.gs.*`、名前指定の one-shot API は
  [Advanced](#google-sheets-advanced) を参照

### `mg.open.sheet(url)`

スプレッドシートを開きます。

**パラメータ:**
- `url` (str) - スプレッドシート URL

**タイムアウト:**
- 既定は 180 秒（接続待ちのみ）
- 環境変数 `MEGATON_GS_TIMEOUT` で上書き可能
  - 0 以下で無効化
- タイムアウト時はメッセージを出して終了します

**Retry（指数バックオフ）:**
- 一時エラー（HTTP 429/5xx）やネットワーク例外に対して指数バックオフで再試行します
- 環境変数で上書き可能:
  - `MEGATON_GS_MAX_RETRIES`（default: `3`）
  - `MEGATON_GS_BACKOFF_FACTOR`（default: `2.0`）
  - `MEGATON_GS_MAX_WAIT`（1回の待機上限、秒。未指定なら上限なし）
  - `MEGATON_GS_MAX_ELAPSED`（総経過時間上限、秒。未指定なら上限なし）
  - `MEGATON_GS_JITTER`（待機時間に jitter を付与。`0 <= jitter < 1`、default: `0`）
- HTTP 429 quota retry は、算出された backoff が短い場合でも次回試行まで
  最低 30 秒待つよう追加待機します

**戻り値:** bool | None

**失敗時:**
- 認証未完了、権限不足、URL不正、API無効、タイムアウト等で `None`

### `mg.sheets.select(sheet_name)`

シートを選択します。

**パラメータ:**
- `sheet_name` (str) - シート名

**戻り値:** str | None

**前提条件・例外:**
- 先に `mg.open.sheet(url)` 済みであること（未接続時は `ValueError`）

### `mg.sheets.read(sheet_name)`

シートを選択し、データを `DataFrame` として返します。

**パラメータ:**
- `sheet_name` (str) - 読み取るシート名

**戻り値:** pd.DataFrame

**挙動:**
- 内部で `mg.sheets.select(sheet_name)` を実行してからデータを取得します
- シートデータが既に `DataFrame` の場合はそのまま返します
- リスト等のデータは `DataFrame` に変換して返します
- データが空、または変換に失敗した場合は空 `DataFrame` を返します

**前提条件・例外:**
- 先に `mg.open.sheet(url)` 済みであること（未接続時は `ValueError`）
- シートが存在しない場合は `mg.sheets.select()` 由来の例外が発生します

### `mg.sheets.create(sheet_name)`

新しいシートを作成します。

**パラメータ:**
- `sheet_name` (str) - 作成するシート名

**戻り値:** str（作成したシート名）

**前提条件・例外:**
- 先に `mg.open.sheet(url)` 済みであること（未接続時は `ValueError`）

### `mg.sheets.duplicate(source_name, new_name, cell_update=None)`

既存シートを複製し、必要であれば複製先の 1 セルを更新します。

**パラメータ:**
- `source_name` (str) - 複製元シート名
- `new_name` (str) - 複製先シート名
- `cell_update` (dict | None) - 複製後に更新するセル指定
  - 形式: `{"cell": "B1", "value": "202402"}`

**戻り値:** bool | None

**挙動:**
- 複製に成功すると、カレントシート状態は `new_name` に更新されます
- `cell_update` 指定時は、複製直後のシートに対してそのままセル更新します
- 複製後の任意セル更新に失敗しても、複製自体は成功として `True` を返します
- 任意セル更新の失敗はメッセージで別途通知されます

**前提条件・例外:**
- 先に `mg.open.sheet(url)` 済みであること（未接続時は `ValueError`）
- 複製元シートが存在しない場合は `None`

### `mg.sheets.delete(sheet_name)`

シートを削除します。

**パラメータ:**
- `sheet_name` (str) - 削除するシート名

**戻り値:** bool

**前提条件・例外:**
- 先に `mg.open.sheet(url)` 済みであること（未接続時は `ValueError`）
- シートが存在しない場合は `ValueError`

### 現在のシートへの操作

選択されたシートに対する操作：

#### `mg.sheet.clear()`

現在のシートをクリアします。

**前提条件・例外:**
- スプレッドシート接続済み、かつ現在シート選択済みであること（未満足時は `ValueError`）

#### `mg.sheet.data`

**戻り値:** list[dict] - 現在のシートのデータ

**前提条件・例外:**
- スプレッドシート接続済み、かつ現在シート選択済みであること（未満足時は `ValueError`）

#### `mg.sheet.cell.set(cell, value)`

単一セルに値を書き込みます。

**パラメータ:**
- `cell` (str) - セル（A1 表記）
- `value` (str | int | float) - 値

**戻り値:** bool | None

**補足:**
- セルの読み書き（`cell.data` プロパティ経由）は Sheets API のリトライラッパーを使用します。

**前提条件・例外:**
- スプレッドシート接続済み、かつ現在シート選択済みであること（未満足時は `ValueError`）

#### `mg.sheet.range.set(a1_range, values)`

範囲に配列を書き込みます。

**パラメータ:**
- `a1_range` (str) - 範囲（A1 表記、例: 'A1:B2'）
- `values` (list[list]) - 2次元配列

**戻り値:** bool | None

**前提条件・例外:**
- スプレッドシート接続済み、かつ現在シート選択済みであること（未満足時は `ValueError`）

#### `mg.sheet.save(df=None, sort_by=None, sort_desc=True, start_row=1, auto_width=False, freeze_header=False, max_retries=3, backoff_factor=2.0)`

現在のシートに DataFrame を保存します。

**パラメータ:**
- `df` (pd.DataFrame | None) - 保存する DataFrame（default: `mg.report.data`）
- `sort_by` (list[str] | str | None) - ソート列（指定時のみソート）
- `sort_desc` (bool) - 降順ソート（default: True）
- `start_row` (int) - ヘッダを書き込む開始行（1始まり、default: 1）
- `auto_width` (bool) - 列幅を自動調整（default: False）
- `freeze_header` (bool) - 1行目を固定（default: False）
- `max_retries` (int) - 一時エラー（HTTP 429/5xx）時の最大再試行回数（default: `3`）
- `backoff_factor` (float) - 再試行待機時間の係数。待機は `backoff_factor * (2**attempt)`（default: `2.0`）

**戻り値:** bool（書込時 True、空入力のスキップ時 False）。失敗は例外。

**前提条件・例外:**
- スプレッドシート接続済み、かつ現在シート選択済みであること（未満足時は `ValueError`）
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- DataFrame 以外を渡した場合は `TypeError`
- `start_row >= 1` であること（`start_row=2` の場合、1行目は保持されます）

#### `mg.sheet.append(df=None, auto_width=False, freeze_header=False, max_retries=3, backoff_factor=2.0)`

現在のシートに追記します。

**パラメータ:**
- `df` (pd.DataFrame | None) - 追記する DataFrame（default: `mg.report.data`）
- `auto_width` (bool) - 列幅を自動調整（default: False）
- `freeze_header` (bool) - 1行目を固定（default: False）
- `max_retries` (int) - 一時エラー（HTTP 429/5xx）時の最大再試行回数（default: `3`）
- `backoff_factor` (float) - 再試行待機時間の係数。待機は `backoff_factor * (2**attempt)`（default: `2.0`）
  - `append` は非冪等になり得るため、retry は主に HTTP 429/5xx を対象にします

**戻り値:** bool（書込時 True、空入力のスキップ時 False）。失敗は例外。

**前提条件・例外:**
- スプレッドシート接続済み、かつ現在シート選択済みであること（未満足時は `ValueError`）
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- DataFrame 以外を渡した場合は `TypeError`

#### `mg.sheet.upsert(df=None, keys, columns=None, sort_by=None, auto_width=False, freeze_header=False)`

現在のシートにアップサートします。

**パラメータ:** `mg.upsert.to.sheet()` と同じ（`max_retries` / `backoff_factor` 含む）

**戻り値:** pd.DataFrame。読込・書込失敗やキー不整合は例外。

**前提条件・例外:**
- スプレッドシート接続済み、かつ現在シート選択済みであること（未満足時は `ValueError`）
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- DataFrame 以外を渡した場合は `TypeError`

#### `mg.sheet.freeze(rows=None, cols=None, max_retries=3, backoff_factor=2.0)`

現在のシートの行・列を固定します。

```python
mg.sheet.freeze(rows=1)
mg.sheet.freeze(rows=1, cols=1)
```

#### `mg.sheet.resize(rows=None, cols=None, shrink=False, max_retries=3, backoff_factor=2.0)`

現在のシートの行数・列数を変更します。デフォルトでは expand-only で、
現在より小さい `rows` / `cols` は無視します。縮小したい場合のみ
`shrink=True` を指定します。変更が不要な場合は API 呼び出しを行わず
`None` を返します。

```python
mg.sheet.resize(rows=1000, cols=20)
mg.sheet.resize(rows=100, cols=10, shrink=True)
```

#### `mg.sheet.gridlines.hide()` / `mg.sheet.gridlines.show()`

現在のシートのグリッド線を非表示 / 表示にします。

```python
mg.sheet.gridlines.hide()
mg.sheet.gridlines.show()
```

#### `mg.sheet.tab.color(color)`

現在のシートのタブ色を設定します。`"#RRGGBB"` または Google Sheets API
形式の color dict を受け取ります。

```python
mg.sheet.tab.color("#2f80ed")
mg.sheet.tab.color({"red": 0.18, "green": 0.50, "blue": 0.93})
```

## Google Sheets Advanced

以下は互換性、名前指定の短縮操作、または高水準 API にない処理のための
escape hatch です。通常は `mg.open.sheet` → `mg.sheets.select` → `mg.sheet.*`
を使用してください。

### 名前指定の one-shot API

#### `mg.save.to.sheet(sheet_name, df=None, sort_by=None, sort_desc=True, start_row=1, create_if_missing=False, auto_width=False, freeze_header=False, max_retries=3, backoff_factor=2.0)`

DataFrame を名前指定したシートに上書き保存します。

**パラメータ:**
- `sheet_name` (str) - シート名
- `df` (pd.DataFrame | None) - 保存する DataFrame（default: `mg.report.data`）
- `sort_by` (list[str] | str | None) - ソート列（指定時のみソート）
- `sort_desc` (bool) - 降順ソート（default: True）
- `start_row` (int) - ヘッダを書き込む開始行（1始まり、default: 1）
- `create_if_missing` (bool) - 対象シートがない場合に自動作成するか（default: False）
- `auto_width` (bool) - 列幅を自動調整（default: False）
- `freeze_header` (bool) - 1行目を固定（default: False）
- `max_retries` (int) - 一時エラー（HTTP 429/5xx）時の最大再試行回数（default: `3`）
- `backoff_factor` (float) - 再試行待機時間の係数。待機は `backoff_factor * (2**attempt)`（default: `2.0`）

**戻り値:** None

**前提条件:**
- 先に `mg.open.sheet(url)` 済みであること
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- `start_row >= 1` であること（`start_row=2` の場合、1行目は保持されます）
- `create_if_missing=False` の場合、対象シートが未作成だと保存されません

#### `mg.append.to.sheet(sheet_name, df=None, create_if_missing=False, auto_width=False, freeze_header=False, max_retries=3, backoff_factor=2.0)`

DataFrame を名前指定したシートの既存データ末尾に追記します。

**パラメータ:**
- `sheet_name` (str) - シート名
- `df` (pd.DataFrame | None) - 追記する DataFrame（default: `mg.report.data`）
- `create_if_missing` (bool) - 対象シートがない場合に自動作成するか（default: False）
- `auto_width` (bool) - 列幅を自動調整（default: False）
- `freeze_header` (bool) - 1行目を固定（default: False）
- `max_retries` (int) - 一時エラー（HTTP 429/5xx）時の最大再試行回数（default: `3`）
- `backoff_factor` (float) - 再試行待機時間の係数。待機は `backoff_factor * (2**attempt)`（default: `2.0`）

**戻り値:** None

**前提条件:**
- 先に `mg.open.sheet(url)` 済みであること
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- `create_if_missing=False` の場合、対象シートが未作成だと追記されません

#### `mg.upsert.to.sheet(sheet_name, df=None, keys, columns=None, sort_by=None, auto_width=False, freeze_header=False, max_retries=3, backoff_factor=2.0)`

名前指定したシートへキー列を基準にアップサート（更新または挿入）します。

**パラメータ:**
- `sheet_name` (str) - シート名
- `df` (pd.DataFrame | None) - アップサートする DataFrame（default: `mg.report.data`）
- `keys` (list[str]) - キー列のリスト
- `columns` (list[str] | None) - 出力する列のリスト（default: すべて）
- `sort_by` (list[str] | None) - ソート列のリスト
- `auto_width` (bool) - 列幅を自動調整（default: False）
- `freeze_header` (bool) - 1行目を固定（default: False）
- `max_retries` (int) - 一時エラー（HTTP 429/5xx）時の最大再試行回数（default: `3`）
- `backoff_factor` (float) - 再試行待機時間の係数。待機は `backoff_factor * (2**attempt)`（default: `2.0`）

**戻り値:** pd.DataFrame。空入力では既存データを返し、書込を行いません。

**前提条件・例外:**
- 先に `mg.open.sheet(url)` 済みであること（未接続時は `ValueError`）
- `df` を省略する場合は `mg.report.data` が DataFrame であること
- DataFrame 以外を渡した場合は `TypeError`
- 読込・書込失敗やキー不整合は例外。読込失敗時は上書きしません。

### `mg.launch_gs(url)`

Google Sheets クライアントを初期化する互換 API です。通常は
`mg.open.sheet(url)` を使用してください。

**パラメータ:**
- `url` (str) - スプレッドシート URL

**戻り値:** bool | None

**失敗時:**
- 認証未完了、権限不足、URL不正、API無効、タイムアウト等で `None`

### `mg.gs.call_with_retry(op, func, max_retries=None, backoff_factor=None, retry_on_requests=False)`

任意の callable を Google API の一時エラーに対する指数バックオフ付きで実行します。

**パラメータ:**
- `op` (str) - retry ログに出す操作名
- `func` (callable) - 実行する関数
- `max_retries` (int | None) - 最大試行回数。`None` の場合は環境変数または既定値
- `backoff_factor` (float | None) - retry 間隔の係数。`None` の場合は環境変数または既定値
- `retry_on_requests` (bool) - `requests` 由来のネットワーク例外も retry 対象に含めるか

**戻り値:** `func()` の戻り値

**挙動:**
- gspread の一時的な `APIError`（HTTP 429/5xx）を retry します
- `retry_on_requests=True` の場合は `requests.exceptions.RequestException` も retry します
- HTTP 429 quota retry は、算出された backoff が短い場合でも次回試行まで最低 30 秒待つよう追加待機します

**前提条件:**
- 先に `mg.open.sheet(url)` または `mg.launch_gs(url)` で `mg.gs` を初期化していること

### `mg.gs.workbook`

開いている gspread `Spreadsheet` を返す read-only property です。

**戻り値:** gspread `Spreadsheet` | None

**用途:**
- megaton の高水準 API にない gspread の Spreadsheet API を直接使う場合
- 未接続時は `None`

**前提条件:**
- 先に `mg.open.sheet(url)` または `mg.launch_gs(url)` で `mg.gs` を初期化していること

### `mg.gs.sheet.worksheet`

選択中の gspread `Worksheet` を返す read-only property です（`mg.gs.workbook` の worksheet 版）。

**戻り値:** gspread `Worksheet` | None

**用途:**
- megaton の高水準 API にない gspread の Worksheet API を直接使う場合
- 未選択時は `None`

**前提条件:**
- 先に `mg.sheets.select(name)` などで worksheet を選択していること

---

## BigQuery API

### `mg.launch_bigquery(project_id)`

BigQuery サービスを起動します。

**パラメータ:**
- `project_id` (str) - GCP プロジェクト ID

**戻り値:** BigQuery クライアント | None

**失敗時:**
- 認証未完了時は `None`

### `bq.run(sql, to_dataframe=True)`

SQL クエリを実行します。

**パラメータ:**
- `sql` (str) - SQL クエリ
- `to_dataframe` (bool) - DataFrame として返す（default: True）

**戻り値:** pd.DataFrame | QueryJob

### `bq.update()`

プロジェクト配下の dataset 一覧を再取得します。

**戻り値:** bool（成功時 `True`）

**副作用:**
- `bq.datasets` が最新化されます

### `bq.dataset.select(dataset_id=None)`

dataset を選択します。`None` または空文字の場合は選択をクリアします。

**パラメータ:**
- `dataset_id` (str | None) - 対象 dataset ID

**戻り値:** bool（成功時 `True`）

**副作用:**
- `bq.dataset.id` / `bq.dataset.ref` / `bq.dataset.instance` / `bq.dataset.tables` を更新
- state 連携時は `state.bq_dataset_id` を更新

**例外:**
- `ValueError` - 指定 dataset がプロジェクトに存在しない場合

### `bq.dataset.update(dataset_id='')`

選択中 dataset（または指定 dataset）のメタデータと table 一覧を再取得します。

**パラメータ:**
- `dataset_id` (str) - 省略時は現在選択中 dataset を使用

**戻り値:** bool（成功時 `True`）

**例外:**
- `ValueError` - dataset 未選択かつ `dataset_id` 未指定
- `ValueError` - 指定 dataset が存在しない

### `bq.table.select(table_id=None)`

table を選択します。`None` または空文字の場合は選択をクリアします。

**パラメータ:**
- `table_id` (str | None) - 対象 table ID

**戻り値:** bool（成功時 `True`）

**前提条件:**
- 先に `bq.dataset.select(dataset_id)` で dataset を選択済みであること

**例外:**
- `ValueError` - dataset 未選択
- `ValueError` - 指定 table が dataset に存在しない

### `bq.table.update(table_id='')`

選択中 table（または指定 table）のメタデータを再取得します。

**パラメータ:**
- `table_id` (str) - 省略時は現在選択中 table を使用

**戻り値:** bool（成功時 `True`）

**前提条件:**
- dataset が選択済みであること

**例外:**
- `ValueError` - dataset 未選択
- `ValueError` - table 未選択かつ `table_id` 未指定
- `ValueError` - 指定 table が存在しない

### `bq.table.create(table_id, schema, description='', partitioning_field='', clustering_fields=None)`

選択中 dataset に table を作成します。

**パラメータ:**
- `table_id` (str) - 作成する table ID
- `schema` (list[bigquery.SchemaField]) - スキーマ
- `description` (str) - テーブル説明（任意）
- `partitioning_field` (str) - 日次パーティション列（任意）
- `clustering_fields` (list[str] | None) - クラスタリング列（任意）

**戻り値:** `google.cloud.bigquery.table.Table`

**前提条件:**
- dataset が選択済みであること

**例外:**
- `ValueError` - dataset 未選択

---

## Config 管理

### `mg.load.config(sheet_url)`

設定シートを読み込んで `Config` を返します。開いているスプレッドシートの
接続は `mg` が保持するので、URL を渡すだけです。

```python
cfg = mg.load.config(sheet_url)
```

（旧 `mg.recipes.load_config(sheet_url)` は 2.0 で `mg.load.config(...)` に統合。
低レベルに直接呼びたい場合は `megaton.recipes.load_config(mg, sheet_url)` も利用可）

**パラメータ:**
- `sheet_url` (str) - Google Sheets の URL

**戻り値:** Config - 設定オブジェクト
- `config.sites` - サイト設定のリスト
- `config.query_map` - クエリ分類マップ
- `config.page_map` - ページ分類マップ
- `config.source_map` - ソース正規化マップ
- `config.group_domains` - チャネル判定用ドメインのセット

---

## DateWindow

### DateWindow namedtuple

`mg.search.set.months()` と `mg.report.set.months()` が返す期間情報。

**フィールド:**
- `start_iso` (str) - 開始日（YYYY-MM-DD）
- `end_iso` (str) - 終了日（YYYY-MM-DD）
- `start_ym` (str) - 開始年月（YYYYMM）
- `end_ym` (str) - 終了年月（YYYYMM）
- `start_ymd` (str) - 開始日（YYYYMMDD、BigQuery 用）
- `end_ymd` (str) - 終了日（YYYYMMDD、BigQuery 用）

---

## SearchResult メソッドチェーン

`mg.search.run()` が返す SearchResult オブジェクトは、メソッドチェーンで段階的な処理が可能です。

詳細は [cookbook.md](cookbook.md) を参照してください。

**主要メソッド:**
- `.df` - DataFrame にアクセス（プロパティ）
- `.decode(group=True)` - URL デコード
- `.remove_params(keep=None, group=True)` - クエリパラメータ削除
- `.remove_fragment(group=True)` - フラグメント削除
- `.clean_url(dimension='page', unquote=True, drop_query=True, drop_hash=True, lower=True, group=True)` - URL 正規化（GSC の position 重み付き平均などがあるため `group` で集約制御可能）
- `.lower(columns=None, group=True)` - 小文字化
- `.normalize(dimension, by, lower=True, strip=True)` - 正規化（上書き、集約なし）
- `.categorize(dimension, by, into=None, default='(other)')` - カテゴリ列追加（集約なし）
- `.classify(dimension, by, lower=True, strip=True)` - 正規化 + 集約（上書き、常に集約）
- `.normalize_queries(mode='remove_all', prefer_by='impressions', group=True)` - クエリ正規化（空白揺れ統一）
- `.filter_clicks(min=None, max=None, sites=None, site_key='site')` - クリック数フィルタ
- `.filter_impressions(min=None, max=None, sites=None, site_key='site', keep_clicked=False)` - インプレッション数フィルタ
- `.filter_ctr(min=None, max=None, sites=None, site_key='site', keep_clicked=False)` - CTR フィルタ
- `.filter_position(min=None, max=None, sites=None, site_key='site', keep_clicked=False)` - ポジションフィルタ
- `.aggregate(by=None)` - 手動集約
- `.apply_if(condition, method_name, *args, **kwargs)` - 条件付きメソッドチェーン

---

## Filtering

SearchResult の `filter_*` 系メソッドに共通する仕様をまとめます。

### 共通仕様

- **対象メソッド**: `filter_clicks`, `filter_impressions`, `filter_ctr`, `filter_position`
- **グローバル閾値（min / max）**:
  - `min` / `max` は **包含的**（`>= min`, `<= max`）
  - `None` の場合、その側の閾値は適用されません
- **サイト別閾値（sites + site_key）**:
  - `sites` は dict のリスト
  - `site_key` 列の値をキーとして、各行に閾値を割り当てます
  - 使用するキー:
    - `clicks`: `min_clicks` / `max_clicks`
    - `impressions`: `min_impressions` / `max_impressions`
    - `ctr`: `min_ctr` / `max_ctr`
    - `position`: `min_position` / `max_position`
- **優先順位（閾値の決まり方）**:
  - `min` / `max` が **明示されている場合はそれが最優先**
  - `min` / `max` が `None` の場合のみ、`sites` の値が使われます
  - `sites` がない、または `site_key` 列がない場合は **サイト別閾値は無視**されます
- **keep_clicked（例外ルール）**:
  - `filter_impressions` / `filter_ctr` / `filter_position` のみ対象
  - `keep_clicked=True` かつ `clicks` 列がある場合:
    - `clicks >= 1` は **無条件に残る**
    - `clicks == 0` のみ閾値が適用される
    - `clicks` が `NaN` の行は **無条件に残る**
  - `clicks` 列がない場合は `keep_clicked` の効果はありません（通常フィルタと同じ）
- **共通エッジケース**:
  - 必要な列が存在しない場合は **KeyError**
  - 閾値が適用される場合、`NaN` は比較に失敗するため **除外される**
  - `sites` の閾値が見つからない行は、その側の閾値が **未設定扱い**になり通過します

### `filter_clicks(min=None, max=None, sites=None, site_key='site')`

**前提条件（必要な列）**
- `clicks`
- `sites` を使う場合は `site_key` 列

**閾値の決まり方**
- `min` / `max` を明示した場合は全行に適用
- `min` / `max` が `None` の場合のみ `sites` の `min_clicks` / `max_clicks` を使用

**優先順位**
- 明示 `min` / `max` → サイト別閾値 → 未設定（フィルタなし）

**挙動の説明**
- `clicks` に対して `>= min` / `<= max` を適用（包含的）
- `min` と `max` の両方を指定した場合は **両方の条件**を満たす行のみ残る

**エッジケース**
- `clicks` が `NaN` の行は、閾値が適用される場合に除外される
- `sites` があるが `site_key` 列がない場合、サイト別閾値は使われない

**最小例**
```python
result.filter_clicks(min=10)
```

### `filter_impressions(min=None, max=None, sites=None, site_key='site', keep_clicked=False)`

**前提条件（必要な列）**
- `impressions`
- `keep_clicked=True` の場合は `clicks`
- `sites` を使う場合は `site_key` 列

**閾値の決まり方**
- `min` / `max` を明示した場合は全行に適用
- `min` / `max` が `None` の場合のみ `sites` の `min_impressions` / `max_impressions` を使用

**優先順位**
- `keep_clicked` が有効な場合、`clicks >= 1` は常に残る
- 閾値の優先順位は **明示 `min` / `max` → サイト別閾値**

**挙動の説明**
- `impressions` に対して `>= min` / `<= max` を適用（包含的）
- `keep_clicked=True` の場合、クリック済み行は閾値を無視

**エッジケース**
- `impressions == 0` の行は `min > 0` で除外される（`keep_clicked=True` で `clicks >= 1` は例外）
- `impressions` が `NaN` の行は、閾値が適用される場合に除外される
- `clicks` 列がない場合、`keep_clicked` は無視される

**最小例**
```python
result.filter_impressions(min=100, keep_clicked=True)
```

### `filter_ctr(min=None, max=None, sites=None, site_key='site', keep_clicked=False)`

**前提条件（必要な列）**
- `ctr`
- `keep_clicked=True` の場合は `clicks`
- `sites` を使う場合は `site_key` 列

**閾値の決まり方**
- `min` / `max` を明示した場合は全行に適用
- `min` / `max` が `None` の場合のみ `sites` の `min_ctr` / `max_ctr` を使用

**優先順位**
- `keep_clicked` が有効な場合、`clicks >= 1` は常に残る
- 閾値の優先順位は **明示 `min` / `max` → サイト別閾値**

**挙動の説明**
- `ctr` に対して `>= min` / `<= max` を適用（包含的）
- `ctr` は **事前に計算済みの列**が必要（`mg.search.run(...).aggregate()` などで生成される想定）

**エッジケース**
- `impressions == 0` の行は、集計経路によって `ctr=0` または `NaN` になり得る
  - `min > 0` を設定すると除外される
- `ctr` が `NaN` の行は、閾値が適用される場合に除外される
- `clicks` 列がない場合、`keep_clicked` は無視される

**最小例**
```python
result.filter_ctr(min=0.02)
```

### `filter_position(min=None, max=None, sites=None, site_key='site', keep_clicked=False)`

**前提条件（必要な列）**
- `position`
- `keep_clicked=True` の場合は `clicks`
- `sites` を使う場合は `site_key` 列

**閾値の決まり方**
- `min` / `max` を明示した場合は全行に適用
- `min` / `max` が `None` の場合のみ `sites` の `min_position` / `max_position` を使用

**優先順位**
- `keep_clicked` が有効な場合、`clicks >= 1` は常に残る
- 閾値の優先順位は **明示 `min` / `max` → サイト別閾値**

**挙動の説明**
- `position` に対して `>= min` / `<= max` を適用（包含的）
- `position` は **数値が小さいほど良い**（`max` を使うのが一般的）

**エッジケース**
- `position` が `NaN` の行は、閾値が適用される場合に除外される
- `clicks` 列がない場合、`keep_clicked` は無視される

**最小例**
```python
result.filter_position(max=10, keep_clicked=True)
```

---

## ReportResult メソッドチェーン

`mg.report.run()` / `mg.report.run.all()` が返す ReportResult オブジェクトは、メソッドチェーンで段階的な処理が可能です。

**任意の DataFrame をチェーンに乗せる（v1.4+）:** BigQuery・Sheets・CSV 由来のデータも `megaton.wrap()` で同じ語彙が使えます。

```python
from megaton import wrap
result = wrap(df).month_key("date", into="month").group("month").to_int().sort("month")
mg.sheets.select("monthly")
mg.sheet.save(result)   # Result をそのまま保存できる
```

- `wrap(df, dimensions=None)`: dimensions 省略時は非数値列をディメンションとして推定
- `mg.sheet.save/append/upsert` は ReportResult / SearchResult を直接受け取ります（`.df` の取り出し不要）。Advanced の名前指定 API と CSV 保存系も同様です

### 主要メソッド

#### `.df`

DataFrame にアクセスするプロパティ。

#### `.month_key(dimension='date', into=None, fmt='%Y-%m')` (v1.4+)

日付系列から月キー列を生成します（`%Y%m` / `%Y/%m/1` などの手書きフォーマット分岐を置き換える標準手段）。

**パラメータ:**
- `dimension` (str) - 元になる日付列（GA4 の `YYYYMMDD` 文字列・datetime・date に対応）
- `into` (str | None) - 出力列名（default: `dimension` を上書き）
- `fmt` (str) - strftime フォーマット（default: `'%Y-%m'`）

**戻り値:** ReportResult

#### `.group(by, metrics=None, method='sum', dropna=True, min_count=None)`

集計キーで集約します。`dropna=False` で集計キーの NaN もグループとして残し、
`min_count=1`（sum/prod のみ）で全要素 NaN のグループを 0 ではなく NaN にします
（旧 `df.groupby(keys, dropna=False)[cols].sum(min_count=1)` の置換。`.to_int()` と
組み合わせると同一出力）。

```python
result.group(["month", "clinic"], dropna=False, min_count=1).to_int().select(key_cols)
```

#### `.select(columns, strict=True)` (v1.4.2+)

列を指定順に選択・並べ替えます（手書きの `df[key_cols]` の置換）。`dimensions` は
選択後に残った元 dimension へ更新。`strict=False` で存在しない列はスキップ。

#### `.normalize(dimension, by, lower=True, strip=True)`

既存ディメンションを正規化して上書きします（集約しません）。

**パラメータ:**
- `dimension` (str) - 対象ディメンション列名
- `by` (dict | callable) - 正規化マッピング
- `lower` (bool) - 小文字化（default: True）
- `strip` (bool) - 前後空白を削除（default: True）

**戻り値:** ReportResult

#### `.categorize(dimension, by, into=None, default='(other)')`

既存ディメンションからカテゴリ列を追加します（集約しません）。

**パラメータ:**
- `dimension` (str) - 対象ディメンション列名
- `by` (dict | callable) - 分類マッピング
- `into` (str | None) - 出力列名（default: `{dimension}_category`）
- `default` (str) - マッチしない場合のデフォルト値（default: `'(other)'`）

**戻り値:** ReportResult

#### `.classify(dimension, by, lower=True, strip=True)`

正規化して常に集約します（ディメンションは上書き）。

**パラメータ:**
- `dimension` (str) - 対象ディメンション列名
- `by` (dict | callable) - 正規化マッピング
- `lower` (bool) - 小文字化（default: True）
- `strip` (bool) - 前後空白を削除（default: True）

**戻り値:** ReportResult

#### `.group(by, metrics=None, method='sum')`

指定した列で集計します。

**パラメータ:**
- `by` (str | list[str]) - グループ化キーとなる列名
- `metrics` (str | list[str] | None) - 集計する指標列（default: 数値列を自動検出）
- `method` (str) - 集計方法（'sum', 'mean', 'min', 'max' など、default: 'sum'）

**戻り値:** ReportResult

#### `.sort(by, ascending=True)`

指定した列でソートします。

**パラメータ:**
- `by` (str | list[str]) - ソートキーとなる列名
- `ascending` (bool | list[bool]) - 昇順（True）または降順（False）

**戻り値:** ReportResult

#### `.fill(to='(not set)', dimensions=None)`

ディメンション列の欠損値を指定した値で埋めます。

**パラメータ:**
- `to` (str) - 埋める値（default: `'(not set)'`）
- `dimensions` (list[str] | None) - 対象のディメンション列名のリスト（default: すべてのディメンション）

**戻り値:** ReportResult

#### `.to_int(metrics=None, *, fill_value=0)`

指標列を整数型に変換します（欠損値は fill_value で埋められます）。

**パラメータ:**
- `metrics` (str | list[str] | None) - 変換する指標列名
  - `str`: 単一の列名
  - `list[str]`: 複数の列名
  - `None`: すべての数値列（自動推論、int64/float64/Int64/Float64のみ、default）
- `fill_value` (int) - 欠損値を埋める値（default: 0、キーワード専用）

**戻り値:** ReportResult

**注意:**
`metrics=None` の場合、int64, float64, Int64, Float64 型の列のみが対象です。int32, float32, UInt64 などは対象外です。

**例:**
```python
# sessions を整数型に変換（省略形）
result.to_int('sessions')

# 複数の指標を変換（省略形）
result.to_int(['sessions', 'users'])

# すべての数値列を変換
result.to_int()

# 後方互換性（明示形）
result.to_int(metrics=['sessions', 'users'])

# fill_value はキーワード専用
result.to_int(['sessions'], fill_value=99)
```

#### `.replace(dimension, by, *, regex=True)`

ディメンション列の値を辞書マッピングで置換します。

**パラメータ:**
- `dimension` (str) - 置換対象のディメンション列名
- `by` (dict) - 置換マッピング辞書 `{old_value: new_value}`
- `regex` (bool) - True の場合、キーを正規表現として扱う（default: True）

**戻り値:** ReportResult

#### `.clean_url(dimension, *, unquote=True, drop_query=True, drop_hash=True, lower=True)`

URL 列を正規化します。**ReportResult は明示的集約（`.group()` / `.classify()` / `.aggregate()`）の設計のため、このメソッドは集約しません。**

**パラメータ:**
- `dimension` (str) - 対象ディメンション列名
- `unquote` (bool) - URL デコード（default: True）
- `drop_query` (bool) - クエリパラメータを削除（default: True）
- `drop_hash` (bool) - フラグメントを削除（default: True）
- `lower` (bool) - 小文字化（default: True）

**戻り値:** ReportResult

### その他のプロパティ

- `.empty` - DataFrame が空かどうか（bool）
- `.columns` - DataFrame の列名リスト（list[str]）
- `len(result)` - データフレームの行数（int）

---

## ユーティリティ

### `mg.select.ga()`

GA アカウント選択 UI を表示します（headless=False のとき）。

**戻り値:** None

**環境依存:**
- `headless=True` では UI を表示しません（コードで明示指定する運用）

### `mg.show.ga.dimensions`

GA4 のディメンション一覧を表示します。

**戻り値:** None（UI で表示）

### `mg.show.ga.metrics`

GA4 の指標一覧を表示します。

**戻り値:** None（UI で表示）

### `mg.show.ga.property`

現在選択中の GA4 プロパティの情報（info）を表示します（単数）。
アクセス可能なプロパティの**一覧**は `mg.properties()`。

**戻り値:** None（UI で表示）

### `mg.show.table(df, rows=10, include_index=False)`

DataFrame を表形式で表示します。

**パラメータ:**
- `df` (pd.DataFrame) - 表示する DataFrame
- `rows` (int) - 表示行数（default: 10）
- `include_index` (bool) - インデックスを含める（default: False）

**戻り値:** 表示オブジェクト | None

**環境依存:**
- Colab では `google.colab.data_table` 表示を利用
- それ以外では `itables`（利用可能時）または通常 `display` を利用

### `mg.load.csv(path)`

CSV ファイルを読み込みます。

**パラメータ:**
- `path` (str) - CSV ファイルのパス

**戻り値:** pd.DataFrame

### `mg.load.cell(row, col, what=None)`

現在選択中のシートの単一セル値を取得します。

**パラメータ:**
- `row` (int) - 行番号
- `col` (int) - 列番号
- `what` (str | None) - 表示ラベル（指定時は `"{what}は{value}"` を出力）

**戻り値:** セル値

**前提条件:**
- 先に `mg.open.sheet(url)` 済みで、対象シートが選択されていること

### `mg.save_df(df, filename, mode='w', include_dates=True, quiet=False)`

DataFrame をローカルファイルに保存します。

**パラメータ:**
- `df` (pd.DataFrame) - 保存する DataFrame
- `filename` (str) - ファイル名（拡張子未指定時は `.csv` を付与）
- `mode` (str) - 書き込みモード（default: 'w'）
- `include_dates` (bool) - ファイル名に `_<start>-<end>` サフィックスを付与（default: True）
- `quiet` (bool) - メッセージを出力しない（default: False）

**戻り値:** str | None（`quiet=True` のとき保存ファイル名）

### `mg.download(df, filename=None)`

Notebook からファイルをダウンロードします。

**パラメータ:**
- `df` (pd.DataFrame) - ダウンロードする DataFrame
- `filename` (str | None) - ファイル名（default: 自動生成）

**戻り値:** None

**環境依存:**
- 実際のブラウザダウンロード処理は Google Colab 実行時のみ有効

---

## Transform モジュール

### Monthly transformations

9関数を `megaton.transform` から import できます。列名は明示し、複数の系列を扱う場合は、準備と各計算に同じ `groups` を渡します。`groups` には1つの列名または列名の並びを指定できます。

| 関数 | 戻り値と動作 |
| --- | --- |
| `prepare_monthly(df, *, month, values, groups=None, bounds=None, gaps="keep", closed_through=None, incomplete="drop")` | 月次の DataFrame。`values` は1列または列名の並び。`bounds` は両端を含む月の組。`gaps="raise"` は範囲内に欠月があればエラー。 |
| `safe_divide(numerator, denominator, *, df=None, denominator_policy="nonzero")` | スカラー同士の商。`df` と2つの列名を渡す場合は Series。 |
| `relative_change(current, previous, *, denominator_policy="nonzero")` | スカラーの変化率 `current / previous - 1`。10%増なら `0.10`。 |
| `monthly_change(df, *, month, value, groups=None, lag=1, denominator_policy="nonzero")` | `lag` 暦月前の同じグループに対する変化率の Series。 |
| `monthly_lag(df, *, month, value, groups=None, lag=1)` | `lag` 暦月前の同じグループの値を返す float64 の Series。その月の行または値がなければ NaN。 |
| `rolling_monthly(df, *, month, value, window, groups=None, agg="sum", min_periods=None)` | 当月を含む `window` か月の `value` と `complete` を持つ DataFrame。`agg="mean"` で平均。 |
| `monthly_ewma(df, *, month, value, halflife, groups=None)` | 月単位の半減期で平滑化した Series。最初の有効値で初期化し、欠損月を経過月として重みに反映しながら、その月の出力を欠損にします。 |
| `monthly_slope(df, *, month, value, window, groups=None, min_periods=None)` | 当月までの窓で一次回帰した月あたりの傾きの Series。欠損を飛ばしても元の月間隔で回帰します。 |
| `consecutive_months(df, *, month, condition, periods, groups=None)` | `condition` 列が `periods` か月以上連続して真なら真の Series。偽と欠損で連続をリセットします。 |

- `prepare_monthly` は `YYYYMM`、`YYYY-MM`、日付、タイムゾーンなしの日時、月次 `Period` を `Period[M]` にそろえます。タイムゾーンつき日時は、利用するカレンダーのタイムゾーンに変換してからタイムゾーン情報を外してください。重複したグループと月の組はエラーです。
- 準備した表はグループと月で並び、新しい RangeIndex を持ちます。補った月は値が欠損で `month_observed=False` です。元からある行は値が欠損でも `month_observed=True` です。月次の計算は月列が `Period[M]` の表を受け取り、入力の行位置と index に結果を合わせます。`monthly_lag` は欠月がある表も受け取り、暦月で比較先を探します。ほかの月次の計算には欠月のない表を渡します。入力の表は変更しません。
- 列が `MultiIndex` の表はエラーになります。先に列を平らにし、列名を一意にしてください。
- 分母がゼロまたは欠損の場合、変化率と商は欠損です。既定の `"nonzero"` は負の分母を許可します。`"positive"` は正の分母だけを使います。数値は整数または浮動小数として渡します。`None`、`pd.NA`、NaN は欠損として扱い、無限大はエラーになります。数値文字列、`Decimal`、`Fraction` の変換は呼び出し側で行います。
- `lag`、`window`、`periods` の上限は、月次報告の想定範囲を超える指定の取り違えを防ぐため、グループの有無にかかわらず1,200か月です。超える指定は `ValueError` になります。NumPy と pandas の整数スカラーは Python の整数に変換します。真偽値や整数以外はエラーになります。
- ローリングと傾きの `min_periods=None` は窓全体に有効値を要求します。部分窓が必要なら `min_periods` を下げます。ローリングの `complete` は窓のすべての月に有効値があるとき真です。EWMA は `adjust=False` と `ignore_na=False` の重みづけに固定しています。ほかの重みづけは pandas の `ewm` を直接使ってください。

`-2` から `-1` に値が上がったときも、`"nonzero"` の変化率は `-1 / -2 - 1` なので **-50%** です。正の基準値に対する率だけを表示したいときは `"positive"` を選びます。

```python
from megaton.transform import relative_change

relative_change(-1, -2, denominator_policy="nonzero")   # -0.5
relative_change(-1, -2, denominator_policy="positive")  # NaN
```

月の締め日は `closed_through` に、その日までの集計が完了したことを表す `datetime.date` を渡します。既定では月末が締め日より後の月を除外します。`incomplete="flag"` で `month_closed` を付け、計算対象を選べます。

```python
from datetime import date

import pandas as pd
from megaton.transform import monthly_change, prepare_monthly

raw = pd.DataFrame({"month": ["2024-01", "2024-02", "2024-03"], "amount": [2, 4, 8]})
grid = prepare_monthly(raw, month="month", values="amount",
                       closed_through=date(2024, 3, 15), incomplete="flag")
closed = grid.loc[grid["month_closed"]].copy()
closed["mom"] = monthly_change(closed, month="month", value="amount")
```

12か月前を末尾とする3か月の合計は、`rolling_monthly` で月ごとの3か月合計を作り、その列を `monthly_lag` に渡すと求められます。

```python
import pandas as pd
from megaton.transform import monthly_lag, prepare_monthly, rolling_monthly

raw = pd.DataFrame({"month": pd.period_range("2023-01", periods=15, freq="M"),
                    "value": range(1, 16)})
grid = prepare_monthly(raw, month="month", values="value")
grid["sum_3m"] = rolling_monthly(grid, month="month", value="value", window=3)["value"]
grid["sum_3m_last_year"] = monthly_lag(grid, month="month", value="sum_3m", lag=12)
```

`min_periods=1` では、3か月のうち有効な値が1つでもあれば合計を返します。たとえば、系列の先頭月に値があれば、その値が合計になり、`complete` は `False` です。`complete=True` の行は3か月すべての値を含みます。

```python
import pandas as pd
from megaton.transform import prepare_monthly, rolling_monthly

raw = pd.DataFrame({"month": ["2024-01", "2024-02", "2024-03"], "value": [2, 4, 8]})
grid = prepare_monthly(raw, month="month", values="value")
partial = rolling_monthly(grid, month="month", value="value", window=3, min_periods=1)
grid["sum_3m_available"] = partial["value"]
grid["sum_3m_complete"] = partial["complete"]
```

CTR などを期間で集計するときは、分子と分母を別々に合計してから割ります。部分窓を使う場合は、片方が欠損した月を両方から除き、合計の対象月をそろえてください。実行例は次を参照してください。[Cookbook](cookbook.md#monthly-transformations)

#### Numeric precision

月次の計算には float64 を使います。桁が15桁以上異なる値を含む計算で相殺が起きると、小さな差が失われることがあります。非正規化数はゼロに丸められる場合があります。たとえば `[1e16, 1, -5e15]` の半減期1か月の EWMA は、厳密な漸化式では末尾が `0.25` ですが、float64 では `0.0` になります。

`monthly_slope` の回帰テストでは、絶対値が1〜1e9の整数・小数と欠損を含む300件以上の窓を厳密な最小二乗解と比較し、非ゼロの参照値に対する相対誤差が `1e-12` 以内であることを確認しています。これはテストした条件での目安です。15桁以上離れた値の相殺はこの精度確認の対象外です。傾きがゼロに近いと、個々の積の丸めで相対誤差が大きくなることがあります。極端な値の計算結果は無限大や NaN になることがあります。

ローリングの合計が `inf` になった場合は、その列を `monthly_change` や `monthly_lag` に渡す前に無限大の扱いを決めてください。無限大の入力はエラーになります。

### GA4 変換関数

#### `ga4.convert_filter_to_event_scope(filter_d)`

session系フィルタディメンションをevent系に変換します。

GA4 APIでは、session系ディメンション（`sessionDefaultChannelGroup`など）とevent系ディメンション（`defaultChannelGroup`など）でフィルタの互換性がありません。この関数は、session系ディメンションを使った`filter_d`をevent系クエリで使用できるように変換します。

**パラメータ:**
- `filter_d` (str | None) - フィルタ文字列（例: `"sessionDefaultChannelGroup==Organic Social"`）
  - None または空文字列の場合はそのまま返します

**戻り値:** str | None - event系に変換されたフィルタ文字列（None/空文字の場合はそのまま）

**変換マッピング:**
- `sessionDefaultChannelGroup` → `defaultChannelGroup`
- `sessionSourceMedium` → `sourceMedium`
- `sessionMedium` → `medium`
- `sessionSource` → `source`
- `sessionCampaignId` → `campaignId`
- `sessionCampaignName` → `campaignName`
- `sessionManualTerm` → `manualTerm`
- `sessionManualSource` → `manualSource`
- `sessionManualMedium` → `manualMedium`
- `sessionManualSourceMedium` → `manualSourceMedium`
- `sessionManualCampaignId` → `manualCampaignId`
- `sessionManualCampaignName` → `manualCampaignName`
- `sessionManualAdContent` → `manualAdContent`

#### `ga4.classify_source_channel(df, channel_col='channel', medium_col='medium', source_col='source', custom_channels=None)`

source正規化とchannel分類を統合して実行します。sourceとchannelの両列を含むDataFrameを返します。

**パラメータ:**
- `df` (pd.DataFrame) - データフレーム
- `channel_col` (str) - チャネル列名（default: 'channel'）
- `medium_col` (str) - メディア列名（default: 'medium'、存在しない場合は空文字として扱う）
- `source_col` (str) - ソース列名（default: 'source'）
- `custom_channels` (dict | None) - プロジェクト固有のチャネル定義
  - **簡易形式（正規表現リスト）**: `{"Group": [r"example\.com", r"test\.com"]}` - detectのみ、正規表現として扱われる
  - **完全形式（normalize + detect）**: `{"Channel Name": {"normalize": {}, "detect": [patterns]}}`

**戻り値:** pd.DataFrame - 2列のDataFrame。列名は`source_col`と`channel_col`パラメータに従います。

**構造化パターン定義:**

関数内部でchannelごとに以下の構造でパターンを定義：

1. **AI**: AIサービスからの流入
   - **normalize**: ChatGPT, Gemini, Claude, Copilot, Perplexity
   - **detect**: bing.com/chat（限定）, aistudio.google.com, makersuite.google.com

2. **Organic Search**: 検索エンジンからの流入
   - **normalize**: docomo, bing, auone
   - **detect**: service.smt.docomo.ne.jp（完全パターン）, \bsearch\b（単語境界）等

3. **Organic Social**: SNSからの流入
   - **normalize**: Facebook, X (Twitter), Instagram, YouTube, TikTok, Threads
   - **detect**: 正規化済み名での判定（誤検出防止）

**custom_channelsの使い方:**

**メリット:**
- source_map辞書の管理が不要（パターン定義がga4.py内で完結）
- 誤判定の防止（正規表現の精密化、単語境界考慮、正規化後の名前チェック）
- 処理の簡潔化（2段階処理→1ステップ）
- 統一インターフェース（プロジェクト間でのパターン共有が容易）

#### `ga4.classify_channel(df, channel_col='channel', medium_col='medium', source_col='source', custom_channels=None)`

GA4のデフォルトチャネルグループを独自ルールで再分類します。内部でclassify_source_channel()を呼び出すラッパー関数です。

**パラメータ:**
- `df` (pd.DataFrame) - データフレーム
- `channel_col` (str) - チャネル列名（default: 'channel'）
- `medium_col` (str) - メディア列名（default: 'medium'）
- `source_col` (str) - ソース列名（default: 'source'）
- `custom_channels` (dict | None) - プロジェクト固有のチャネル定義（classify_source_channel()と同じ形式）

**戻り値:** pd.Series - 再分類されたチャネル

**注意:** source列の正規化も必要な場合は、classify_source_channel()を直接使用してください。

### Text 処理関数

#### `text.infer_site_from_url(url_val, sites, site_key='site', id_key=None)`

URLから所属サイトを推測します（マルチサイト企業向け）。

**パラメータ:**
- `url_val` (str) - 判定対象のURL
- `sites` (list[dict]) - サイト設定リスト（各要素は `site_key` と `domain`/`url` を含む）
- `site_key` (str) - 返り値として使うキー名（例: `'clinic'`, `'brand'`, `'site'`、default: 'site'）
- `id_key` (str | None) - 特殊IDのキー名（例: `'dentamap_id'`）。Noneなら無視

**戻り値:** str - サイト識別子 or "不明"

**判定ロジック:**
1. **特殊IDチェック**: `id_key` が指定されている場合、URLの `?id=XXX` パラメータと sites の `id_key` 値を比較
2. **ドメインマッチング**: sites の `domain`/`url` からドメインリストを生成し、長い順にマッチング（サブドメイン優先）
3. **フォールバック**: マッチしない場合は `"不明"` を返す

#### `text.map_by_regex(series, mapping, default=None, flags=0, lower=True, strip=True)`

Seriesの値を正規表現マッピングで変換します。

**パラメータ:**
- `series` (pd.Series) - 対象Series
- `mapping` (dict) - 変換マッピング辞書 `{pattern: mapped_value}`
- `default` (str | None) - マッチしない場合の値（default: None = 元の値を保持）
- `flags` (int) - 正規表現フラグ（default: 0）
- `lower` (bool) - マッチ前に小文字化（default: True）
- `strip` (bool) - マッチ前にstrip（default: True）

**戻り値:** pd.Series

#### `text.clean_url(series, unquote=True, drop_query=True, drop_hash=True, lower=True)`

URL Seriesをクリーンアップします。

**パラメータ:**
- `series` (pd.Series) - URL Series
- `unquote` (bool) - URLデコード（default: True）
- `drop_query` (bool) - クエリパラメータを削除（default: True）
- `drop_hash` (bool) - フラグメントを削除（default: True）
- `lower` (bool) - 小文字化（default: True）

**戻り値:** pd.Series

#### `text.normalize_whitespace(series, mode='remove_all')`

Seriesの空白文字を正規化します。

**パラメータ:**
- `series` (pd.Series) - 対象Series
- `mode` (str) - 'remove_all'（すべて削除）または 'collapse'（複数空白を1つに）

**戻り値:** pd.Series

#### `text.force_text_if_numeric(series, prefix="'")`

数値のみの文字列に接頭辞を付けます（Sheets での自動数値変換を防止）。

**パラメータ:**
- `series` (pd.Series) - 対象Series
- `prefix` (str) - 接頭辞（default: `"'"`）

**戻り値:** pd.Series

### Classify 関数

#### `classify.classify_by_regex(df, src_col, mapping, out_col, default='other')`

DataFrameの列を正規表現パターンで分類します。

**パラメータ:**
- `df` (pd.DataFrame) - データフレーム
- `src_col` (str) - 分類元の列名
- `mapping` (dict) - 分類マッピング `{pattern: label}`
- `out_col` (str) - 出力列名
- `default` (str) - マッチしない場合のデフォルト値（default: 'other'）

**戻り値:** pd.DataFrame

#### `classify.infer_label_by_domain(series, domain_to_label_map, default='不明')`

URL Seriesからドメインを抽出してラベルを推測します。

**パラメータ:**
- `series` (pd.Series) - URL Series
- `domain_to_label_map` (dict) - ドメイン→ラベルのマッピング
- `default` (str) - マッチしない場合のデフォルト値（default: '不明'）

**戻り値:** pd.Series

### Table ユーティリティ

#### `table.ensure_columns(df, columns, fill=None, drop_extra=True)`

指定した列を必ず持つ DataFrame に整形します。

**パラメータ:**
- `df` (pd.DataFrame) - データフレーム
- `columns` (list[str]) - 期待する列のリスト
- `fill` (Any | None) - 追加列の初期値（default: None）
- `drop_extra` (bool) - 余分な列を削除するか（default: True）

**戻り値:** pd.DataFrame

#### `table.normalize_key_cols(df, cols, to_str=True, strip=True, lower=False, remove_trailing_dot0=True)`

キー列の型・表記を統一します。

**パラメータ:**
- `df` (pd.DataFrame) - データフレーム
- `cols` (list[str]) - 正規化する列名
- `to_str` (bool) - 文字列化するか（default: True）
- `strip` (bool) - 前後空白の除去（default: True）
- `lower` (bool) - 小文字化（default: False）
- `remove_trailing_dot0` (bool) - 末尾の `.0` を除去（default: True）

**戻り値:** pd.DataFrame

#### `table.normalize_thresholds_df(df, min_default=10, max_default=50, ...)`

しきい値 DataFrame を正規化します。

**パラメータ:**
- `df` (pd.DataFrame | None) - しきい値データ
- `min_default` (int) - 最小値のデフォルト（default: 10）
- `max_default` (int) - 最大値のデフォルト（default: 50）

**戻り値:** pd.DataFrame | None

#### `table.dedup_by_key(df, key_cols, prefer_by=None, prefer_ascending=False, keep='first')`

キー列で重複を除去します。

**パラメータ:**
- `df` (pd.DataFrame) - データフレーム
- `key_cols` (list[str]) - キー列名のリスト
- `prefer_by` (str | list[str] | None) - 優先順位を決める列（default: None）
- `prefer_ascending` (bool) - True で最小値を選択、False で最大値を選択（default: False）
- `keep` (str) - 'first' または 'last'（default: 'first'）

**戻り値:** pd.DataFrame

#### `table.group_sum(df, group_cols, sum_cols)`

指定列でグループ化して合計を計算します。

**パラメータ:**
- `df` (pd.DataFrame) - データフレーム
- `group_cols` (list[str]) - グループ化する列
- `sum_cols` (list[str]) - 合計する列

**戻り値:** pd.DataFrame

#### `table.weighted_avg(df, group_cols, value_col, weight_col, out_col=None)`

加重平均を計算します。

**パラメータ:**
- `df` (pd.DataFrame) - データフレーム
- `group_cols` (list[str]) - グループ化する列
- `value_col` (str) - 値列
- `weight_col` (str) - 重み列
- `out_col` (str | None) - 出力列名（default: value_col）

**戻り値:** pd.DataFrame

## 参考資料

- [cheatsheet.md](cheatsheet.md) - クイックリファレンス
- [cookbook.md](cookbook.md) - 実用例集
- [design.md](design.md) - 設計思想

### Search Analytics performance scope

GSC requests accept `scope="overall"` (default) or `scope="generativeAi"`, and
`type="web"` (default), `webMultimodal`, `discover`, `googleNews`, `news`, `image`, `video`.
This `scope` is a report selector, **not an OAuth permission**. Generative AI supports
Web, Web multimodal and Discover, with history from 2026-05-18; grouping supports
`date/page/country/device`, filters support `page/country/device`, and metrics are
`clicks/impressions/ctr`. Query, month/hour/searchAppearance breakdowns and position
are rejected for AI scope. Missing position is never zero-filled.
`data_state` defaults to `final`; `aggregation_type` defaults to `auto`.

```json
{"schema_version":"1.0","source":"gsc","site_url":"https://example.com/",
 "date_range":{"start":"2026-11-01","end":"2026-11-30"},
 "dimensions":["date"],"type":"web","scope":"generativeAi",
 "data_state":"final","aggregation_type":"auto","limit":100000}
```

Save as a request file and run `megaton query --params request.json --sa <approved-name>`.
The same options pass through `mg.search.run(..., scope="generativeAi", type="web")`.
An empty dimensions list requests totals. Zero rows from a successful exhausted
request remain distinct from API/validation errors. Pagination evidence is retained
as `df.attrs["gsc_pagination"]`; API top-row limitations still apply, so consumers
must check independent totals before treating page breakdowns as exhaustive.
See [official announcement](https://developers.google.com/search/blog/2026/12/search-console-api-ai-platforms)
and [request reference](https://developers.google.com/webmaster-tools/v1/searchanalytics/query).
