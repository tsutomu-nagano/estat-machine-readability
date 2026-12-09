# estat-machine-readability

e-Stat統計表ファイルの機械可読性評価結果と閲覧サイトのためのリポジトリです。

デジタル庁のHarunobuを用いて、e-Statで公開されている統計表ファイルの機械可読性を評価し、統計調査ごと、統計表・ファイルごと、ファイルID（`statInfId`）ごとのスコアを閲覧できる形に整理します。

## 方針

- HarunobuはAI補助なしで実行します。
- XLSはXLSXに変換して採点し、「XLS→XLSX変換後スコア」と明記します。
- 元ファイル、変換後ファイル、ファイルごとの詳細JSONは保存しません。
- 結果の正本は要約Parquetとし、統計調査ごとに分割して管理します。GitHubへの書き込み経路の制約により、Parquetはbase64符号化した `*.parquet.b64` として保存します。
- 閲覧サイトは静的サイトとし、ブラウザ内のDuckDB-WasmでParquetを検索・集計する構成を想定しています。

## 構成

```text
.
├── data/    # 評価結果の要約Parquet（base64符号化）等
├── docs/    # サイト構成・データ設計・運用
├── scripts/ # 評価バッチ
└── site/    # 閲覧サイト
```

詳しい構成案は [docs/site-design.md](docs/site-design.md)、バッチ運用と負荷対策は [docs/operations.md](docs/operations.md) を参照してください。

## 状態

GitHub Actionsで3時間ごとに最大1000件ずつ、カタログ順に評価を進め、結果を順次追加します。閲覧サイトは今後追加します。
