# data

機械可読性評価結果の要約データを置く場所です。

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

元ファイル、変換後ファイル、ファイルごとの詳細JSONはここに保存しません。
列定義と分割方針は [../docs/site-design.md](../docs/site-design.md)、運用と負荷対策は [../docs/operations.md](../docs/operations.md) を参照してください。
