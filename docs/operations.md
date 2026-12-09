# 評価バッチの運用

## 対象と順序

- カタログは `tsutomu-nagano/TUNAGU-data` の `resource/org/*_catalog.parquet`（スナップショット 2026-08-13）を使います。
- `FORMAT` が `XLS` または `XLS_REP` のリソースを対象とします。
- 統計調査コードの昇順、カタログ内の順序で、未処理のリソースから処理します。
- 処理済み判定は `data/files/**/part-*.parquet.b64` に記録された `resource_id` で行います。失敗したリソースも記録します。一時的な通信・変換・採点の失敗（`failed`、`timeout`）は、24時間以上空けて最大3回まで再試行します。成功、不正な内容、上限超過、その他のHTTPエラーは再試行しません。再試行時は新しい行を追加し、集計ではリソースごとの最新行を使います。

## e-Statへの負荷対策

- ダウンロードは同時実行せず、1件ずつ行います。
- ダウンロード開始間隔は最低2秒空けます（処理時間を含め、実際の間隔はそれ以上になります）。
- 1ファイルの上限は50MiBです。
- HTTP 403、429、503を受けた場合は、そのリソースを処理済みにせず、バッチ全体を停止します。
- User-Agentにはプロジェクト名とリポジトリURLを含めます。

## 採点

- Harunobuは `thorough` モード、AI補助なし（`HARUNOBU_AI_DISABLED=1`）で実行します。
- 元形式はカタログの表示ではなく、ダウンロードしたファイルの実形式で判定します。
- XLSはLibreOfficeでXLSXに変換して採点します。結果は「XLS→XLSX変換後スコア」であり、元のXLS自体の形式適合を表しません。
- 元ファイル、変換後ファイル、ファイルごとの詳細JSONは保存しません。

## データ配置

GitHubへの書き込み経路がUTF-8テキストに限られるため、Parquetはbase64符号化して `*.parquet.b64` として保存します。base64を復号すれば通常のParquetです。

```text
data/
├── manifest.json
├── surveys.parquet.b64
├── files/
│   └── statcode={statcode}/part-{連番}.parquet.b64
└── rule_results/
    └── statcode={statcode}/part-{連番}.parquet.b64
```

- `files`: ファイルごとの要約（スコア、合格数、強制0点、失敗ルール、元形式、変換有無、シート数、検出エリア数、出典ハッシュ等）。
- `rule_results`: ファイル×ルールの集約。合格数等は検出エリア単位です。
- `surveys`: 統計調査ごとの対象数、処理数、カバレッジ、レベル別平均・中央値、強制0点率等。
- `manifest.json`: 対象総数、処理総数、状態別件数、ダウンロード方針、各パートの行数とSHA-256。

## 実行

通常はGitHub Actions（`.github/workflows/evaluate.yml`）が3時間ごとに最大1000件を処理し、結果を `main` へcommitします。手動実行では件数とダウンロード開始間隔を指定できます。HTTP 403、429、503で停止した後は、定期実行では再試行せず、手動実行するまで止まります。

ローカルで実行する場合は次のとおりです。

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
HARUNOBU_AI_DISABLED=1 .venv/bin/python scripts/run_batch.py --limit 500 --min-interval 2
```

カタログの場所が既定と異なる場合は `--catalog-dir` または環境変数 `ESTAT_CATALOG_DIR` で指定します。LibreOffice（`soffice`）も必要です。
