# e-Stat Harunobu スコア閲覧サイト構成案

## 前提

- Harunobu は AI 補助なしで実行する。
- XLS は XLSX に変換して採点し、「XLS→XLSX変換後スコア」と明記する。
- 元ファイルと変換後ファイルは保存しない。
- 結果の正本は要約 Parquet とし、GitHub に push する。
- サイトは GitHub Pages 等の静的サイトとし、ブラウザ内の DuckDB-Wasm で Parquet を検索・集計する。
- DB サーバは初期構成では使わない。必要になったら Parquet から SQLite / PostgreSQL を生成する。

## ID の扱い

カタログには少なくとも次の2種類の ID がある。

- `resource_id`: TUNAGU-data カタログの `@id`
- `stat_inf_id`: e-Stat ダウンロード URL の `statInfId`

e-Stat 側のダウンロードリンクから取得しやすいのは `stat_inf_id` なので、詳細ページの主キーは `stat_inf_id` とする。`resource_id` でも検索・遷移できるように索引に保持する。

詳細ページ URL 例:

```text
/#/files/{stat_inf_id}
```

GitHub Pages の静的配信で約100万件分の HTML を生成しないため、SPA のハッシュルーティングまたはクエリパラメータで詳細ページを表示する。

## ページ構成

### 1. トップ / 全体概要

- 評価済みファイル数とカバー率
- L1 / L2 / L3 スコア分布
- 強制0点の割合
- 失敗ルールランキング
- 府省・統計調査別ランキング
- 元形式（XLS / XLSX）と変換有無の内訳

### 2. 統計調査一覧

統計調査ごとに次を表示する。

- 政府統計コード、統計調査名、府省名
- 対象ファイル数、評価済み数、カバー率
- L1 / L2 / L3 の平均・中央値
- 強制0点率
- XLS / XLSX の内訳、変換後スコアの割合
- 最新の調査年月

### 3. 統計調査詳細

- 調査概要スコアとスコア分布
- 調査年月ごとの推移
- 失敗ルールの傾向
- 統計表・ファイル一覧への導線

### 4. 統計表・ファイル一覧

- 表名、調査年月、元形式、変換有無
- L1 / L2 / L3 スコア
- 強制0点の有無
- 主な失敗ルール
- スコア、年月、形式、失敗ルールでの絞り込みと並び替え

同じ表の年度違いを束ねられる場合は、chain 情報を利用して時系列表示する。

### 5. ファイル詳細

`stat_inf_id` 単位で次を表示する。

- 統計調査名、表名、調査年月
- `stat_inf_id`、`resource_id`
- L1 / L2 / L3 スコア、合格数 / 評価対象数、強制0点の有無
  - 合格数 / 評価対象数はルール数ではなく、Harunobu が検出した評価対象エリア単位の合算であることを注記し、検出エリア数も併記する（例: 「合格 39 / 評価対象 48（エリア単位、検出エリア4件）」）。
- 失敗ルール一覧（ルールID、ルール名、重大度、違反件数）
- 元形式、XLS→XLSX変換後かどうか
  - 変換後ファイルでは、L1-01（ファイル形式）の判定行に「変換後ファイルに対する判定。元形式XLS自体はHarunobu対象外」と注記する。失敗ルールランキングや形式別内訳でも、元形式の適合と誤読されないよう同じ区別をする。
- Harunobu バージョン、実行モード、AI補助なし、変換ツール、評価日時
- 元ファイルのハッシュ（元ファイル自体は保存しない）
- e-Stat のランディングページとダウンロード URL へのリンク
- 同じ統計表の他年度・他形式へのリンク

## e-Stat からの導線

- 詳細ページ URL を `stat_inf_id` で安定させる。
- OSHIETE 拡張やブックマークレット等で e-Stat ページ上のダウンロードリンクから `statInfId` を読み取り、スコア表示または詳細ページへのリンクを追加できるようにする。
- 詳細ページから e-Stat のランディングページと元ファイルダウンロードへ戻れるようにする。

## データ構成

### `surveys.parquet`

統計調査ごとの集計。約685行想定。

### `files/statcode={statcode}.parquet`

ファイル単位の要約。統計調査ごとに分割し、追加・更新範囲を限定する。

主な列:

- `statcode`, `statname`, `kikancode`, `kikanname`
- `resource_id`, `stat_inf_id`, `file_kind`
- `table_no`, `table_name`, `survey_date`
- `landing_page`
- `original_format`, `converted`
  - 元形式の絞り込み・内訳は `converted` フラグではなく `original_format` で判定する。
  - `original_format` はカタログの `FORMAT` ではなく、ダウンロードした実ファイルの形式（マジックバイト等）で判定する。試行100件ではカタログ `XLS` 90件のうち実形式が XLSX のものが24件、`XLS_REP` 10件も実形式は XLSX 7件・XLS 3件に分かれた（実形式の内訳は XLS 68件・XLSX 31件・容量上限で未取得1件）。カタログ形式を残す場合は `catalog_format` として別列に持つ。
  - `converted` は実形式が XLS で XLSX 変換して採点した場合にのみ立てる。
- `sheet_count`, `area_count`
- `l1_score`, `l2_score`, `l3_score`
- `l1_passed`, `l1_total`, `l2_passed`, `l2_total`, `l3_passed`, `l3_total`（いずれも評価対象エリア単位の合算）
- `forced_zero`, `failed_rules`
- `harunobu_version`, `mode`, `ai_disabled`, `converter`, `evaluated_at`
- `source_sha256`, `status`, `error`

### `rule_results/statcode={statcode}.parquet`

詳細ページ用のルール単位結果。

主な列:

- `stat_inf_id`, `resource_id`
- `rule_id`, `level`, `passed`, `severity`, `confidence`
- `violation_count`
- 必要に応じて違反箇所の例（上限件数を設ける）

### `file_index.parquet`

`stat_inf_id` / `resource_id` から統計調査コードと分割ファイルへ引くための索引。

主な列:

- `stat_inf_id`, `resource_id`, `statcode`

### `manifest.json`

- データバージョン
- 生成日時
- Harunobu バージョンと実行条件
- 分割ファイル一覧
- 件数とカバー率

## 容量の目安

約100万行の要約 Parquet を合成データで試算した結果:

- 表名・ハッシュ等を含む25列: 約47MB
- 表名・ハッシュを除く22列: 約10MB

実データでは変動するが、要約 Parquet は数十MB級に収まる見込み。ルール単位結果や違反箇所例を加える場合は別途容量を見積もる。

## Git 履歴への配慮

- 1つの巨大 Parquet を毎回書き換えない。
- 統計調査ごと、または実行バッチごとに分割する。
- 基本は追加型とし、再評価時は新しいバージョンとして扱う。
- 元ファイル、変換後ファイル、ファイルごとの詳細 JSON は push しない。
