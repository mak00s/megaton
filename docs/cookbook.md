# Megaton Cookbook

Megaton の実用例をまとめています。API の仕様は [api-reference.md](api-reference.md)、設計意図は [design.md](design.md) を参照してください。

## セットアップ

定期ジョブを2.1.3から更新する場合は [失敗時の契約とCLI診断例](reliability.md)
を確認してください。取得失敗を空データとして処理せず、例外でジョブを停止します。

```python
from megaton.start import Megaton

# サービスアカウント JSON のパスを渡して初期化
mg = Megaton("/path/to/service_account.json")
```

## 前提：よく使う変数

以下のレシピでは `sites`, `query_map`, `page_map` が登場します。

```python
# sites: GA4 / GSC の対象サイト定義（list[dict]）
sites = [
    {
        "clinic": "tokyo",                       # 識別キー
        "ga4_property_id": "properties/123456",   # GA4 プロパティ
        "gsc_site_url": "https://example.com",    # GSC サイト URL（末尾 / あり・なしどちらでも可）
        "min_impressions": 50,                    # フィルタ閾値（任意）
    },
]

# query_map: 正規表現 → カテゴリ名の辞書
# キーは正規表現パターン、値はカテゴリ名。上から順にマッチ。
query_map = {
    r"brand|ブランド名": "Brand",
    r"料金|price":       "Price",
    r".*":               "(other)",
}

# page_map: ページURLの分類用（query_map と同じ形式）
page_map = {
    r"/service/":  "Service",
    r"/blog/":     "Blog",
    r".*":         "(other)",
}
```

## GA4: 基本レポート → Sheets 保存

Sheets 操作は `mg.open.sheet(...)` で Spreadsheet を開き、`mg.sheets.*` で
Worksheet を選択・管理し、`mg.sheet.*` で選択中の Worksheet を操作します。
通常はこの導線だけを使います。

```python
mg.report.set.dates("2024-01-01", "2024-01-31")
mg.report.run(
    d=["date", "eventName"],
    m=["eventCount"],
)

mg.open.sheet("https://docs.google.com/spreadsheets/d/...")
mg.sheets.select("_ga_data")
mg.sheet.save(mg.report.data)
```

## GA4: 複数プロパティをまとめて取得

```python
p = mg.report.set.months(ago=1, window_months=13)

df = mg.report.run.all(
    sites,
    d=[("yearMonth", "month"), ("defaultChannelGroup", "channel")],
    m=["sessions", "activeUsers"],
    item_key="clinic",
    property_key="ga4_property_id",
)
```

## GA4: 同一ディメンションの複数メトリクスセット

```python
df = mg.report.run(
    d=[("yearMonth", "month"), ("landingPage", "page")],
    m=[
        (["sessions"], {"filter_d": "defaultChannelGroup==Organic Search"}),
        ([("totalPurchasers", "cv")], {"filter_d": "defaultChannelGroup==Organic Search"}),
    ],
)
```

## GA4: 複数期間をまとめて取得（`run.ranges`）

```python
df = mg.report.run.ranges(
    date_ranges=[
        ("2024-01-01", "2024-01-31"),
        ("2025-01-01", "2025-01-31"),
    ],
    d=["date", "eventName"],
    m=["eventCount"],
)
```

## Search Console: メソッドチェーンで整形

```python
result = (mg.search
    .run(dimensions=["month", "query", "page"], clean=True)
    .categorize("query", by=query_map, into="query_category")
    .categorize("page", by=page_map)
    .filter_impressions(sites=sites, keep_clicked=True))

df = result.df
```

## Search Console: クエリの空白バリエーション統一

```python
result = (mg.search
    .run(dimensions=["month", "query", "page"], clean=True)
    .normalize_queries(mode="remove_all", prefer_by="impressions")
    .categorize("query", by=query_map)
    .categorize("page", by=page_map))
```

## Search Console: 複数サイトの一括取得

```python
result = mg.search.run.all(
    items=sites,
    dimensions=["query", "page"],
    item_key="clinic",
    site_url_key="gsc_site_url",
)

df = (result
    .categorize("query", by=query_map)
    .categorize("page", by=page_map)
    .df)
```

## Search Console: `site_url` の末尾 `/` 差分を吸収

`mg.search.run()` / `mg.search.run.all()` は URL-prefix の `site_url` で 400/403/404 が返った場合、末尾 `/` あり・なしの候補を自動で再試行します。設定ファイル側の `gsc_site_url` はどちらの表記でも運用できます。

## フィルタリングの使い方

フィルタの仕様は [api-reference.md](api-reference.md) の **Filtering** を参照してください。

### 固定閾値でのフィルタ

```python
result = (mg.search
    .run(dimensions=["month", "query", "page"], clean=True)
    .filter_impressions(min=100)
    .filter_clicks(min=10))
```

### sites + site_key を使ったフィルタ

```python
result = (mg.search
    .run(dimensions=["month", "query", "page"], clean=True)
    .filter_impressions(sites=sites, site_key="clinic"))
```

### keep_clicked を使うケース

```python
result = (mg.search
    .run(dimensions=["month", "query", "page"], clean=True)
    .filter_impressions(sites=sites, site_key="clinic", keep_clicked=True))
```

### CTR フィルタの注意点（impressions == 0）

impressions が 0 の行は CTR が 0 になりやすいため、先に impressions を絞ります。

```python
result = (mg.search
    .run(dimensions=["month", "query", "page"], clean=True)
    .filter_impressions(min=1)
    .filter_ctr(min=0.02))
```

## ReportResult: 集計と列整理

```python
result = mg.report.run(
    d=[("date", "date"), ("sessionSource", "source")],
    m=["sessions", "activeUsers"],
)

summary = (result
    .group(by=["date", "source"], metrics=["sessions", "activeUsers"])
    .to_int(metrics=["sessions", "activeUsers"])
    .df)
```

## ReportResult: 整数型への変換

```python
# 特定の列を整数型に
result.to_int(['sessions', 'users'])

# すべての数値列を整数型に
result.to_int()

# メソッドチェーンで
df = (mg.report.run(d=['date'], m=['sessions', 'users'])
    .to_int()  # 全数値列を整数化
    .df)
```

## Report: `mg.report.prep()` で列を整形

```python
mg.report.run(
    d=[("landingPage", "page"), ("sessionDefaultChannelGroup", "channel")],
    m=["sessions", "activeUsers"],
    show=False,
)

conf = {
    "page": {
        "cut": [r"^https?://[^/]+", r"\?.*$"],  # ドメインとクエリを削除
    },
    "channel": {
        "replace": (r"\s+", " "),  # 連続空白を1つに
        "name": "default_channel",
    },
    "sessions": {
        "type": "int64",
    },
    "activeUsers": {
        "name": "users",
    },
}

mg.report.prep(conf, show=False)
df = mg.report.data
```

## Google Sheets: 追記とアップサート

```python
mg.open.sheet("https://docs.google.com/spreadsheets/d/...")
mg.sheets.select("daily")

mg.sheet.append(df, auto_width=True, freeze_header=True)
mg.sheet.upsert(df, keys=["date", "page"], auto_width=True, freeze_header=True)
```

## Google Sheets: シートを読み込む（`sheets.read`）

```python
mg.open.sheet("https://docs.google.com/spreadsheets/d/...")

daily_df = mg.sheets.read("daily")
```

## Google Sheets: テンプレートを複製してセルを書き換える（`sheets.duplicate`）

```python
mg.open.sheet("https://docs.google.com/spreadsheets/d/...")

mg.sheets.duplicate(
    "template",
    "report_2024_02",
    cell_update={"cell": "B1", "value": "202402"},
)
```

## Google Sheets: 1行目を残して保存（start_row）

```python
mg.open.sheet("https://docs.google.com/spreadsheets/d/...")
mg.sheets.select("daily")

# 1行目（メモや更新日時など）を残し、2行目からヘッダ+データを書き込む
mg.sheet.save(df, start_row=2)
```

## CSV: 追記ではなくアップサート

```python
mg.upsert.to.csv(
    df,
    filename="query_master",
    keys=["clinic", "query", "page"],
    columns=["clinic", "query", "page", "clicks", "impressions"],
    include_dates=False,
)
```

## BigQuery: SQL 実行

```python
bq = mg.launch_bigquery("my-gcp-project")

sql = """
SELECT
  DATE(timestamp) AS date,
  COUNT(*) AS events
FROM `project.dataset.table`
GROUP BY 1
"""

df = bq.run(sql, to_dataframe=True)
```

## BigQuery: dataset / table を選択

```python
bq = mg.launch_bigquery("my-gcp-project")

bq.dataset.select("analytics_work")
bq.table.select("daily_summary")
```

## BigQuery: table を作成（partition / cluster）

```python
from google.cloud import bigquery

bq = mg.launch_bigquery("my-gcp-project")
bq.dataset.select("analytics_work")

schema = [
    bigquery.SchemaField("date", "DATE", description="report date"),
    bigquery.SchemaField("sessions", "INT64"),
    bigquery.SchemaField("users", "INT64"),
]

bq.table.create(
    table_id="daily_summary",
    schema=schema,
    description="Daily GA summary",
    partitioning_field="date",
    clustering_fields=["date"],
)
```

## Transform: source 正規化 + channel 分類

```python
from megaton.transform import ga4

# source と channel を同時に処理
df[['source', 'channel']] = ga4.classify_source_channel(
    df,
    custom_channels={"Group": [r"example\.com", r"sub\.example\.com"]}
)
```

## Monthly transformations

月次の素の表から前月比、前年同月比、直近12か月の合計（TTM）、直近3か月合計の前年同期比（YoY3M）を出します。当年と前年の3か月合計を同じ行に並べます。

```python
import pandas as pd
from megaton.transform import monthly_change, monthly_lag, prepare_monthly, rolling_monthly

raw = pd.DataFrame({"month": pd.period_range("2023-01", periods=24, freq="M"), "amount": range(1, 25)})
grid = prepare_monthly(raw, month="month", values="amount", gaps="keep")
grid["mom"] = monthly_change(grid, month="month", value="amount")
grid["yoy"] = monthly_change(grid, month="month", value="amount", lag=12)
grid["ttm"] = rolling_monthly(grid, month="month", value="amount", window=12)["value"]
grid["sum3"] = rolling_monthly(grid, month="month", value="amount", window=3)["value"]
grid["sum3_last_year"] = monthly_lag(grid, month="month", value="sum3", lag=12)
grid["yoy_3m"] = monthly_change(grid, month="month", value="sum3", lag=12)
comparison = grid[["month", "sum3", "sum3_last_year", "yoy_3m"]]
```

TTM 同士を比べるなら、`monthly_change(grid, month="month", value="ttm", lag=12)` を使います。既定では、最初の11か月の TTM と最初の14か月の YoY3M は欠損です。部分窓を表示する場合は `min_periods` を指定し、`complete` も確認します。複数系列の場合は、準備と各計算に同じ `groups` を指定します。

### 期間の CTR

分子のクリック数と分母の表示回数を別々に合計して割ります。ここでは、どちらかの値が欠損した月を両方から除いて、部分窓でも対象月をそろえます。

```python
from megaton.transform import safe_divide

raw_rates = pd.DataFrame({"month": ["202401", "202402"], "clicks": [1, 3], "impressions": [2, 10]})
rates = prepare_monthly(raw_rates, month="month", values=["clicks", "impressions"])

def period_ctr(frame):
    window = dict(month="month", window=2, min_periods=1)
    totals = frame.assign(
        clicks_total=rolling_monthly(frame, value="clicks", **window)["value"],
        impressions_total=rolling_monthly(frame, value="impressions", **window)["value"],
    )
    return safe_divide("clicks_total", "impressions_total", df=totals).iloc[-1]

full = period_ctr(rates)  # 4 / 12
missing = rates.assign(impressions=rates["impressions"].where(rates["month"].eq(pd.Period("2024-02", "M"))))
paired = missing["clicks"].notna() & missing["impressions"].notna()
aligned = missing.assign(
    clicks=missing["clicks"].where(paired), impressions=missing["impressions"].where(paired)
)
paired_ctr = period_ctr(aligned)  # 3 / 10
unpaired_ctr = period_ctr(missing)  # 4 / 10
```

両月の値がそろっていれば、2月までの CTR は `4/12`（約33.3%）です。1月の表示回数だけが欠損した場合、両方を伏せると2月だけの `3/10`（30%）になります。伏せずに集計すると、分子に1月のクリック数が加わり `4/10`（40%）になります。

## Config: 閾値によるフィルタリング

```python
cfg = mg.load.config(sheet_url)

# サイト設定の閾値を適用
df_filtered = mg.search.filter_by_thresholds(
    df,
    site=cfg.sites[0],
    clicks_zero_only=True
)
```

## 複数サイト: 動的フィルタ解決

```python
df = mg.report.run.all(
    sites,
    d=[('landingPage', 'page')],
    m=['sessions'],
    filter_d="site.filter_d",  # 各サイトの filter_d 列を使用
    item_key='clinic',
)
```

## エラーハンドリング

```python
# 空データのチェック
result = mg.search.run.all(sites, dimensions=['query'])

if result.df.empty:
    print('⚠️ データが取得できませんでした')
else:
    processed = result.categorize('query', by=query_map)
    mg.open.sheet("https://docs.google.com/spreadsheets/d/...")
    mg.sheets.select("_query")
    mg.sheet.save(processed)
```
