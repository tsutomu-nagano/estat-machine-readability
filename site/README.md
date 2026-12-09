# site

評価結果を閲覧する静的サイトです。

- 全体概要
- 統計調査一覧・詳細
- 統計表・ファイル一覧
- ファイル詳細（`#/files/{statInfId}`）
- スコア算出ルールの解説

ブラウザ内のDuckDB-WasmでParquetを検索・集計します。DBサーバは使用しません。

ローカルで構築する場合:

```bash
pip install -r requirements-site.txt
npm install --ignore-scripts
python scripts/build_site.py
python -m http.server --directory dist 8000
```

GitHub Pagesでは `.github/workflows/pages.yml` が `dist/` を構築して公開します。
詳しくは [../docs/site-design.md](../docs/site-design.md) を参照してください。
