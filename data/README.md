# data

機械可読性評価結果の要約データを置く場所です。

想定する配置は次のとおりです。

```text
data/
├── surveys.parquet
├── files/
│   └── statcode={statcode}.parquet
├── rule_results/
│   └── statcode={statcode}.parquet
├── file_index.parquet
└── manifest.json
```

元ファイル、変換後ファイル、ファイルごとの詳細JSONはここに保存しません。
列定義と分割方針は [../docs/site-design.md](../docs/site-design.md) を参照してください。
