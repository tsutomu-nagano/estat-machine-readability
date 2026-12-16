const app = document.querySelector("#app");
const BUILD_VERSION = "__BUILD_VERSION__";
const RULE_NAMES = {
  "L1-01": "ファイル形式", "L1-02": "1シート1表", "L1-03": "データの分断",
  "L1-04": "データ範囲外の情報", "L1-05": "列見出し", "L1-06": "整形のための空白・改行",
  "L1-07": "1セル1データ", "L1-08": "機種依存文字", "L1-09": "空白とゼロの区別",
  "L1-10": "オブジェクト", "L1-11": "書式による意味付け", "L1-12": "セル結合",
  "L1-13": "非表示の行・列", "L1-14": "CSV内の改行", "L1-15": "CSVのクォート",
  "L2-01": "数値データの数値型", "L2-02": "項目名の省略", "L2-03": "列名の一意性",
  "L2-04": "選択肢の標準化", "L2-05": "「その他」の詳細分離", "L2-06": "数式の値化",
  "L3-01": "項目名行とデータ行", "L3-02": "コード表", "L3-03": "特殊記号の定義",
  "L3-04": "単位の明記", "L3-05": "時間軸表記の標準化", "L3-06": "地域コード・名称",
  "L3-07": "年度間の形式統一", "L3-08": "定義・更新履歴", "L3-09": "縦持ち形式",
};

const RULE_SEVERITY = {
  "L1-01": ["FATAL"], "L1-02": ["FATAL"], "L1-03": ["CRITICAL"],
  "L1-04": ["MAJOR"], "L1-05": ["CRITICAL"], "L1-06": ["CRITICAL"],
  "L1-07": ["CRITICAL"], "L1-08": ["CRITICAL"], "L1-09": ["MINOR"],
  "L1-10": ["CRITICAL"], "L1-11": ["CRITICAL"],
  "L1-12": ["FATAL", "データ領域の結合のみ。ヘッダー領域のみの結合は合格扱い"],
  "L1-13": ["CRITICAL"], "L1-14": ["FATAL"], "L1-15": ["FATAL"],
  "L2-01": ["FATAL"], "L2-02": ["FATAL"], "L2-03": ["FATAL"],
  "L2-04": ["CRITICAL"], "L2-05": ["MAJOR"], "L2-06": ["MAJOR"],
  "L3-01": ["FATAL / MAJOR", "表の開始位置・空行はFATAL、多段ヘッダーのみはMAJOR"],
  "L3-02": ["CRITICAL"], "L3-03": ["MAJOR"], "L3-04": ["MAJOR"],
  "L3-05": ["MAJOR"], "L3-06": ["CRITICAL"], "L3-07": ["CRITICAL"],
  "L3-08": ["MAJOR"], "L3-09": ["MAJOR"],
};
const SEVERITY_DEDUCTIONS = {
  1: { CRITICAL: 10, MAJOR: 5, MINOR: 2 },
  2: { CRITICAL: 40, MAJOR: 30, MINOR: 10 },
  3: { CRITICAL: 15, MAJOR: 10, MINOR: 5 },
};

let dbPromise;
let overviewPromises = {};
let excludeRep = localStorage.getItem("excludeRep") === "1";
let excludeForcedDist = localStorage.getItem("excludeForcedDist") === "1";
let routeToken = 0;

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}
function num(value) {
  return value == null ? "—" : Number(value).toLocaleString("ja-JP");
}
function pct(value, digits = 1) {
  return value == null ? "—" : `${(Number(value) * 100).toFixed(digits)}%`;
}
function score(value) {
  return value == null ? "—" : `<span class="score">${esc(value)}</span>`;
}
function sqlString(value) {
  return `'${String(value).replaceAll("'", "''")}'`;
}
function dataUrl(path) {
  const url = new URL(path, document.baseURI);
  if (path.startsWith("data/")) url.searchParams.set("v", BUILD_VERSION);
  return url.href;
}
function safeLink(url, label) {
  if (!url || !/^https?:\/\//.test(url)) return esc(label);
  return `<a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${esc(label)}</a>`;
}
function formatBadge(row) {
  const format = esc((row.original_format || "不明").toUpperCase());
  return row.converted
    ? `<span class="badge warning">${format}→XLSX変換後</span>`
    : `<span class="badge">${format}</span>`;
}
function statusBadge(row) {
  return row.status === "succeeded"
    ? '<span class="badge ok">評価済み</span>'
    : `<span class="badge danger">${esc(row.status || "失敗")}</span>`;
}

async function getDb() {
  if (!dbPromise) {
    dbPromise = (async () => {
      const duckdb = await import(`./vendor/duckdb/duckdb-browser.bundle.mjs?v=${BUILD_VERSION}`);
      const worker = new Worker(
        new URL(`./vendor/duckdb/duckdb-browser-mvp.worker.js?v=${BUILD_VERSION}`, import.meta.url),
        { type: "module" },
      );
      const db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(), worker);
      await db.instantiate(
        new URL(`./vendor/duckdb/duckdb-mvp.wasm?v=${BUILD_VERSION}`, import.meta.url).href,
      );
      for (const name of ["surveys.parquet", "surveys_excluding_rep.parquet", "files.parquet", "rule_results.parquet", "file_index.parquet"]) {
        await db.registerFileURL(
          name,
          dataUrl(`data/${name}`),
          duckdb.DuckDBDataProtocol.HTTP,
          false,
        );
      }
      return db;
    })();
  }
  return dbPromise;
}

async function query(sql) {
  const db = await getDb();
  const conn = await db.connect();
  try {
    await conn.query(
      `SET custom_extension_repository = ${sqlString(dataUrl(`duckdb-extensions-${BUILD_VERSION}`))}`,
    );
    const table = await conn.query(sql);
    return table.toArray().map((row) => {
      const obj = row.toJSON();
      for (const [key, value] of Object.entries(obj)) {
        if (typeof value === "bigint") obj[key] = Number(value);
        if (value && typeof value === "object" && typeof value.toArray === "function") {
          obj[key] = value.toArray();
        }
      }
      return obj;
    });
  } finally {
    await conn.close();
  }
}

function parquet(path) {
  return `read_parquet(${sqlString(path.split("/").at(-1))})`;
}
async function getOverview() {
  const name = excludeRep ? "overview_excluding_rep.json" : "overview.json";
  if (!overviewPromises[name]) {
    overviewPromises[name] = fetch(dataUrl(`data/${name}`), { cache: "no-cache" }).then((res) => {
      if (!res.ok) throw new Error(`${name}: HTTP ${res.status}`);
      return res.json();
    });
  }
  return overviewPromises[name];
}
function surveysParquet() {
  return parquet(excludeRep ? "data/surveys_excluding_rep.parquet" : "data/surveys.parquet");
}
function scopeNote() {
  return excludeRep ? "（閲覧用を除く）" : "";
}

function distribution(title, summary) {
  const max = Math.max(1, ...(summary?.buckets || []));
  const rows = (summary?.buckets || []).map((count, i) => `
    <div class="bar-row">
      <span>${i * 10}–${i === 9 ? 100 : i * 10 + 9}</span>
      <span class="bar"><span style="width:${(count / max) * 100}%"></span></span>
      <span>${num(count)}</span>
    </div>`).join("");
  return `<section class="panel"><h2>${esc(title)}</h2>
    <p class="muted">平均 ${esc(summary?.mean ?? "—")} / 中央値 ${esc(summary?.median ?? "—")} / ${num(summary?.count)}件</p>
    ${rows}</section>`;
}

async function renderOverview() {
  const o = await getOverview();
  const ranking = (o.failed_rule_ranking || []).slice(0, 15).map((r) => `
    <tr><td><code>${esc(r.rule_id)}</code></td><td>${esc(RULE_NAMES[r.rule_id] || "")}</td><td>${num(r.count)}</td></tr>`).join("");
  app.innerHTML = `
    <h1>全体概要</h1>
    <p class="lead">e-Statのデータカタログに登録されたExcel統計表${excludeRep ? "（閲覧用を除く）" : "（閲覧用を含む）"}を対象に、Harunobuで順次評価した結果です。CSV・PDF・統計データベースは対象外です。最終更新：${esc(o.updated_at || "—")}</p>
    <div class="cards">
      <section class="card"><div class="label">評価済み</div><div class="value">${num(o.attempted_total)}</div><div class="sub">対象 ${num(o.target_total)}件（${pct(o.coverage, 2)}）</div></section>
      <section class="card"><div class="label">成功 / 失敗</div><div class="value">${num(o.succeeded_total)} / ${num(o.failed_total)}</div><div class="sub">失敗は詳細ページに理由を表示</div></section>
      <section class="card"><div class="label">着手した統計調査</div><div class="value">${num(o.survey_attempted)}</div><div class="sub">全 ${num(o.survey_total)}調査</div></section>
      <section class="card"><div class="label">XLS→XLSX変換後</div><div class="value">${num(o.converted_total)}</div><div class="sub">変換後ファイルのスコア</div></section>
    </div>
    <p><label class="toggle-label"><input type="checkbox" id="exclude-forced-dist" ${excludeForcedDist ? "checked" : ""}> スコア分布から強制0点を除く</label></p>
    <div class="grid-2">
      ${distribution("Level 1 スコア分布", (excludeForcedDist ? o.scores_excluding_forced_zero : o.scores)?.l1)}
      ${distribution("Level 2 スコア分布", (excludeForcedDist ? o.scores_excluding_forced_zero : o.scores)?.l2)}
      ${distribution("Level 3 スコア分布", (excludeForcedDist ? o.scores_excluding_forced_zero : o.scores)?.l3)}
      <section class="panel"><h2>強制0点</h2>
        <p>Level 1：${num(o.forced_zero?.l1)}件<br>Level 2：${num(o.forced_zero?.l2)}件<br>Level 3：${num(o.forced_zero?.l3)}件</p>
        <p class="muted">重大度FATALのルールに違反すると、そのレベルのスコアは0点になります。</p>
      </section>
    </div>
    <h2>失敗ルールランキング</h2>
    <div class="table-wrap"><table><thead><tr><th>ルール</th><th>内容</th><th>ファイル数</th></tr></thead><tbody>${ranking}</tbody></table></div>`;
  document.querySelector("#exclude-forced-dist")?.addEventListener("change", (e) => {
    excludeForcedDist = e.target.checked;
    localStorage.setItem("excludeForcedDist", excludeForcedDist ? "1" : "0");
    renderOverview();
  });
}

function waffleMetric(label, value, display, danger = false) {
  const clamped = value == null ? 0 : Math.max(0, Math.min(100, Number(value)));
  const filled = Math.round(clamped);
  const ratio = clamped / 100;
  const color = `hsl(${danger ? 0 : 173} ${25 + 65 * ratio}% ${82 - 42 * ratio}%)`;
  const cells = Array.from({ length: 100 }, (_, i) => `<i style="background:${i < filled ? color : "#e3e8f0"}"></i>`).join("");
  return `<div class="waffle-metric"><span>${label}</span><strong>${display}</strong><span class="waffle" aria-label="${label} ${display}">${cells}</span></div>`;
}

async function renderMinistries() {
  const o = await getOverview();
  const cards = (o.ministries || []).map((r) => `
    <section class="ministry-card">
      <div class="ministry-head"><h2>${esc(r.kikanname || "—")}</h2><span class="badge">${num(r.survey_count)}調査</span></div>
      <div class="ministry-count">${num(r.attempted_count)}<span> / ${num(r.target_count)}件</span></div>
      <div class="ministry-metrics">
      ${waffleMetric("カバー率", (r.coverage || 0) * 100, pct(r.coverage, 2))}
      ${waffleMetric("L1 表の形", r.l1_mean, esc(r.l1_mean ?? "—"))}
      ${waffleMetric("L2 データの整い", r.l2_mean, esc(r.l2_mean ?? "—"))}
      ${waffleMetric("L3 意味", r.l3_mean, esc(r.l3_mean ?? "—"))}
      ${waffleMetric("強制0点率", (r.forced_zero_rate || 0) * 100, pct(r.forced_zero_rate), true)}
      </div>
      <p class="muted">成功 ${num(r.succeeded_count)}件 / 失敗 ${num(r.failed_count)}件</p>
    </section>`).join("");
  app.innerHTML = `
    <h1>府省別サマリー</h1>
    <p class="lead">府省ごとの評価進捗と平均スコアです${scopeNote()}。最終更新：${esc(o.updated_at || "—")}</p>
    <div class="ministry-grid">${cards}</div>`;
}

async function renderSurveys() {
  const rows = await query(`
    SELECT * FROM ${surveysParquet()}
    ORDER BY attempted_count DESC, statcode
  `);
  const ministries = [...new Set(rows.map((r) => r.kikanname).filter(Boolean))].sort();
  app.innerHTML = `
    <h1>統計調査一覧</h1>
    <p class="lead">評価対象ファイルを持つ統計調査の一覧です${scopeNote()}。最大100件まで表示します。</p>
    <div class="filters">
      <label>キーワード<input id="survey-q" type="search" placeholder="調査名・府省名・コード"></label>
      <label>府省<select id="survey-ministry"><option value="">すべて</option>${ministries.map((m) => `<option>${esc(m)}</option>`).join("")}</select></label>
      <label>カバー率（%以上）<input id="survey-coverage-min" type="number" min="0" max="100" step="1" placeholder="例: 50"></label>
      <label>カバー率（%以下）<input id="survey-coverage-max" type="number" min="0" max="100" step="1" placeholder="例: 50"></label>
      <label>L1平均以上<input id="survey-l1-min" type="number" min="0" max="100" step="1" placeholder="例: 50"></label>
      <label>L2平均以上<input id="survey-l2-min" type="number" min="0" max="100" step="1" placeholder="例: 50"></label>
      <label>L3平均以上<input id="survey-l3-min" type="number" min="0" max="100" step="1" placeholder="例: 50"></label>
      <label>強制0点率（%以下）<input id="survey-forced-max" type="number" min="0" max="100" step="1" placeholder="例: 90"></label>
      <label>並び順<select id="survey-sort">
        <option value="attempted">評価済み件数順</option>
        <option value="coverage">カバー率順</option>
        <option value="l1">L1平均順</option>
        <option value="l2">L2平均順</option>
        <option value="l3">L3平均順</option>
        <option value="forced">強制0点率が低い順</option>
        <option value="name">調査名順</option>
      </select></label>
      <label><input id="survey-attempted-only" type="checkbox"> 評価開始済みのみ</label>
    </div>
    <p id="survey-count" class="muted"></p>
    <div id="survey-cards" class="ministry-grid"></div>`;
  const cards = document.querySelector("#survey-cards");
  const value = (id) => document.querySelector(id).value;
  const minFilter = (id, actual) => {
    const raw = value(id);
    return raw === "" || (actual != null && Number(actual) >= Math.max(0, Math.min(100, Number(raw))));
  };
  const maxFilter = (id, actual) => {
    const raw = value(id);
    return raw === "" || (actual != null && Number(actual) <= Math.max(0, Math.min(100, Number(raw))));
  };
  const draw = () => {
    const q = value("#survey-q").trim().toLowerCase();
    const ministry = value("#survey-ministry");
    const forcedRaw = value("#survey-forced-max");
    let filtered = rows.filter((r) =>
      (!q || [r.statcode, r.statname, r.kikanname].some((v) => String(v || "").toLowerCase().includes(q))) &&
      (!ministry || r.kikanname === ministry) &&
      (!document.querySelector("#survey-attempted-only").checked || r.attempted_count > 0) &&
      minFilter("#survey-coverage-min", (r.coverage || 0) * 100) &&
      maxFilter("#survey-coverage-max", (r.coverage || 0) * 100) &&
      minFilter("#survey-l1-min", r.l1_mean) &&
      minFilter("#survey-l2-min", r.l2_mean) &&
      minFilter("#survey-l3-min", r.l3_mean) &&
      (forcedRaw === "" || (r.attempted_count > 0 && (r.forced_zero_rate || 0) * 100 <= Math.max(0, Math.min(100, Number(forcedRaw))))));
    const sort = value("#survey-sort");
    const desc = (key) => (a, b) => (Number(b[key] ?? -1) - Number(a[key] ?? -1)) || String(a.statcode).localeCompare(String(b.statcode));
    if (sort === "coverage") filtered.sort(desc("coverage"));
    else if (sort === "l1") filtered.sort(desc("l1_mean"));
    else if (sort === "l2") filtered.sort(desc("l2_mean"));
    else if (sort === "l3") filtered.sort(desc("l3_mean"));
    else if (sort === "forced") filtered.sort((a, b) => (Number(a.forced_zero_rate ?? 2) - Number(b.forced_zero_rate ?? 2)) || String(a.statcode).localeCompare(String(b.statcode)));
    else if (sort === "name") filtered.sort((a, b) => String(a.statname).localeCompare(String(b.statname), "ja"));
    else filtered.sort(desc("attempted_count"));
    document.querySelector("#survey-count").textContent =
      `${num(filtered.length)}件中 ${num(Math.min(filtered.length, 100))}件を表示`;
    cards.innerHTML = filtered.slice(0, 100).map((r) => `
      <section class="ministry-card">
        <div class="ministry-head survey-head"><h2><a href="#/surveys/${encodeURIComponent(r.statcode)}">${esc(r.statname)}</a></h2><span class="survey-code">${esc(r.statcode)}</span></div>
        <div class="ministry-count">${num(r.attempted_count)}<span> / ${num(r.target_count)}件</span></div>
        <div class="ministry-metrics">
        ${waffleMetric("カバー率", (r.coverage || 0) * 100, pct(r.coverage, 2))}
        ${waffleMetric("L1 表の形", r.l1_mean, esc(r.l1_mean ?? "—"))}
        ${waffleMetric("L2 データの整い", r.l2_mean, esc(r.l2_mean ?? "—"))}
        ${waffleMetric("L3 意味", r.l3_mean, esc(r.l3_mean ?? "—"))}
        ${waffleMetric("強制0点率", (r.forced_zero_rate || 0) * 100, r.attempted_count ? pct(r.forced_zero_rate) : "—", true)}
        </div>
        <p class="muted">${esc(r.kikanname || "—")}<br>成功 ${num(r.succeeded_count)}件 / 失敗 ${num(r.failed_count)}件</p>
      </section>`).join("") || '<p>該当する統計調査がありません。</p>';
  };
  draw();
  document.querySelectorAll(".filters input, .filters select").forEach((el) => {
    el.addEventListener("input", draw);
    el.addEventListener("change", draw);
  });
}

async function renderSurvey(statcode) {
  const rows = await query(`
    SELECT * FROM ${surveysParquet()}
    WHERE statcode = ${sqlString(statcode)} LIMIT 1
  `);
  if (!rows.length) throw new Error("統計調査が見つかりません。");
  const r = rows[0];
  app.innerHTML = `
    <p><a href="#/surveys">← 統計調査一覧</a></p>
    <h1>${esc(r.statname)}</h1>
    <p class="lead">${esc(r.kikanname || "")} / 政府統計コード ${esc(r.statcode)}</p>
    <div class="cards">
      <section class="card"><div class="label">評価済み</div><div class="value">${num(r.attempted_count)}</div><div class="sub">対象 ${num(r.target_count)}件（${pct(r.coverage)}）</div></section>
      <section class="card"><div class="label">L1 平均 / 中央値</div><div class="value">${esc(r.l1_mean ?? "—")} / ${esc(r.l1_median ?? "—")}</div></section>
      <section class="card"><div class="label">L2 平均 / 中央値</div><div class="value">${esc(r.l2_mean ?? "—")} / ${esc(r.l2_median ?? "—")}</div></section>
      <section class="card"><div class="label">L3 平均 / 中央値</div><div class="value">${esc(r.l3_mean ?? "—")} / ${esc(r.l3_median ?? "—")}</div></section>
      <section class="card"><div class="label">強制0点率</div><div class="value">${r.attempted_count ? pct(r.forced_zero_rate) : "—"}</div><div class="sub">成功 ${num(r.succeeded_count)}件 / 失敗 ${num(r.failed_count)}件</div></section>
      <section class="card"><div class="label">元形式</div><div class="value">XLS ${num(r.original_xls_count)}</div><div class="sub">XLSX ${num(r.original_xlsx_count)}件 / 変換後 ${num(r.converted_count)}件</div></section>
    </div>
    <p><a href="#/files?statcode=${encodeURIComponent(statcode)}">この調査の統計表・ファイルを見る</a></p>`;
}

function fileFiltersFromQuery(params) {
  return {
    q: params.get("q") || "",
    statcode: params.get("statcode") || "",
    status: params.get("status") || "",
    format: params.get("format") || "",
    forced: params.get("forced") || "",
    rule: params.get("rule") || "",
    l1min: params.get("l1min") || "",
    l2min: params.get("l2min") || "",
    l3min: params.get("l3min") || "",
  };
}

async function renderFiles(params, token) {
  const f = fileFiltersFromQuery(params);
  const surveys = await query(`
    SELECT statcode, statname FROM ${surveysParquet()}
    WHERE attempted_count > 0 ORDER BY statcode
  `);
  const surveyOptions = surveys.map((r) =>
    `<option value="${esc(r.statcode)}" ${r.statcode === f.statcode ? "selected" : ""}>${esc(r.statcode)} ${esc(r.statname)}</option>`).join("");
  const ruleOptions = Object.entries(RULE_NAMES).map(([id, name]) =>
    `<option value="${id}" ${id === f.rule ? "selected" : ""}>${id} ${esc(name)}</option>`).join("");
  app.innerHTML = `
    <h1>統計表・ファイル一覧</h1>
    <p class="lead">評価済みファイルを表示します${scopeNote()}。最大100件まで表示します。</p>
    <form id="file-filters" class="filters">
      <label>キーワード<input name="q" value="${esc(f.q)}" placeholder="表名・調査名・ID"></label>
      <label>統計調査<select name="statcode"><option value="">すべて</option>${surveyOptions}</select></label>
      <label>状態<select name="status"><option value="">すべて</option>
        <option value="succeeded" ${f.status === "succeeded" ? "selected" : ""}>評価済み</option>
        <option value="failed" ${f.status === "failed" ? "selected" : ""}>失敗</option></select></label>
      <label>元形式<select name="format"><option value="">すべて</option>
        ${["xlsx", "xls", "xlsm"].map((v) => `<option value="${v}" ${f.format === v ? "selected" : ""}>${v.toUpperCase()}</option>`).join("")}</select></label>
      <label>強制0点<select name="forced"><option value="">すべて</option>
        <option value="yes" ${f.forced === "yes" ? "selected" : ""}>あり</option>
        <option value="no" ${f.forced === "no" ? "selected" : ""}>なし</option></select></label>
      <label>失敗ルール<select name="rule"><option value="">すべて</option>${ruleOptions}</select></label>
      <label>L1スコア以上<input name="l1min" type="number" min="0" max="100" step="1" value="${esc(f.l1min)}" placeholder="例: 80"></label>
      <label>L2スコア以上<input name="l2min" type="number" min="0" max="100" step="1" value="${esc(f.l2min)}" placeholder="例: 80"></label>
      <label>L3スコア以上<input name="l3min" type="number" min="0" max="100" step="1" value="${esc(f.l3min)}" placeholder="例: 80"></label>
      <label><span>&nbsp;</span><button type="submit">絞り込む</button></label>
    </form>
    <p id="file-count" class="muted">読み込み中…</p>
    <div class="table-wrap"><table>
      <thead><tr><th>統計表</th><th>統計調査 / 年月</th><th>形式</th><th>状態</th><th>L1</th><th>L2</th><th>L3</th><th>主な失敗ルール</th></tr></thead>
      <tbody id="file-rows"></tbody>
    </table></div>`;
  document.querySelector("#file-filters").addEventListener("submit", (e) => {
    e.preventDefault();
    const next = new URLSearchParams(new FormData(e.currentTarget));
    for (const [key, value] of [...next.entries()]) if (!value) next.delete(key);
    location.hash = `#/files${next.size ? `?${next}` : ""}`;
  });

  const where = [];
  if (excludeRep) where.push("catalog_format <> 'XLS_REP'");
  if (f.q) {
    const q = sqlString(`%${f.q}%`);
    where.push(`(table_name ILIKE ${q} OR statname ILIKE ${q} OR stat_inf_id ILIKE ${q} OR resource_id ILIKE ${q})`);
  }
  if (f.statcode) where.push(`statcode = ${sqlString(f.statcode)}`);
  if (f.status) where.push(`status = ${sqlString(f.status)}`);
  if (f.format) where.push(`original_format = ${sqlString(f.format)}`);
  if (f.forced === "yes") where.push("(l1_forced_zero OR l2_forced_zero OR l3_forced_zero)");
  if (f.forced === "no") where.push("status = 'succeeded' AND NOT (l1_forced_zero OR l2_forced_zero OR l3_forced_zero)");
  if (f.rule) where.push(`list_contains(failed_rules, ${sqlString(f.rule)})`);
  for (const level of ["l1", "l2", "l3"]) {
    const min = Number(f[`${level}min`]);
    if (f[`${level}min`] !== "" && Number.isFinite(min)) {
      where.push(`${level}_score >= ${Math.min(100, Math.max(0, min))}`);
    }
  }
  const whereSql = where.length ? `WHERE ${where.join(" AND ")}` : "";
  const [countRows, rows] = await Promise.all([
    query(`SELECT count(*) AS count FROM ${parquet("data/files.parquet")} ${whereSql}`),
    query(`SELECT * FROM ${parquet("data/files.parquet")} ${whereSql}
           ORDER BY statcode, survey_date, table_name LIMIT 100`),
  ]);
  if (token !== routeToken) return;
  document.querySelector("#file-count").textContent =
    `${num(countRows[0]?.count)}件中 ${num(rows.length)}件を表示`;
  document.querySelector("#file-rows").innerHTML = rows.map((r) => `<tr>
    <td><a href="#/files/${encodeURIComponent(r.stat_inf_id)}">${esc(r.table_name || "(表名なし)")}</a><br>
      <span class="muted">statInfId ${esc(r.stat_inf_id)}</span></td>
    <td>${esc(r.statname)}<br><span class="muted">${esc(r.survey_date || "")}</span></td>
    <td>${formatBadge(r)}</td><td>${statusBadge(r)}</td>
    <td>${score(r.l1_score)}</td><td>${score(r.l2_score)}</td><td>${score(r.l3_score)}</td>
    <td>${(r.failed_rules || []).slice(0, 6).map((id) => `<code>${esc(id)}</code>`).join(" ") || "—"}</td>
  </tr>`).join("") || '<tr><td colspan="8">該当するファイルがありません。</td></tr>';
}

function levelCard(row, level) {
  const forced = row[`${level}_forced_zero`];
  return `<section class="card">
    <div class="label">${level.toUpperCase()} スコア</div>
    <div class="value">${esc(row[`${level}_score`] ?? "—")}</div>
    <div class="sub">合格 ${num(row[`${level}_passed`])} / 評価対象 ${num(row[`${level}_total`])}
      （エリア単位、検出エリア${num(row.area_count)}件）</div>
    ${forced ? '<p><span class="badge danger">強制0点</span></p>' : ""}
  </section>`;
}

async function renderFileDetail(id) {
  const files = await query(`
    SELECT * FROM ${parquet("data/files.parquet")}
    WHERE stat_inf_id = ${sqlString(id)} OR resource_id = ${sqlString(id)}
    LIMIT 1
  `);
  if (!files.length) throw new Error("ファイルが見つかりません。まだ評価されていない可能性があります。");
  const r = files[0];
  const rules = r.status === "succeeded" ? await query(`
    SELECT * FROM ${parquet("data/rule_results.parquet")}
    WHERE resource_id = ${sqlString(r.resource_id)}
    ORDER BY level, rule_id
  `) : [];
  const ruleRows = rules.map((rule, ruleIndex) => {
    const failed = Number(rule.failed_area_count || 0) > 0;
    const skipped = Number(rule.applicable_area_count || 0) === 0;
    const convertedNote = r.converted && rule.rule_id === "L1-01"
      ? '<br><span class="badge warning">変換後XLSXへの判定</span><br><span class="muted">元形式XLS自体はHarunobu対象外です。</span>'
      : "";
    return `<tr>
      <td><code>${esc(rule.rule_id)}</code></td>
      <td>${esc(RULE_NAMES[rule.rule_id] || "")}${convertedNote}</td>
      <td>${esc(rule.severity || "—")}</td>
      <td>${skipped ? '<span class="badge">対象外</span>' : failed ? '<span class="badge danger">違反</span>' : '<span class="badge ok">合格</span>'}</td>
      <td>${num(rule.passed_area_count)} / ${num(rule.applicable_area_count)}</td>
      <td>${num(rule.violation_count)}</td>
      <td>${(rule.message_examples || []).map(esc).join("<br>")}</td>
      <td>${(rule.violation_examples || []).length ? `<button type="button" class="detail-button" data-rule-index="${ruleIndex}">詳細を見る</button>` : "—"}</td>
    </tr>`;
  }).join("");
  app.innerHTML = `
    <p><a href="#/files?statcode=${encodeURIComponent(r.statcode)}">← ファイル一覧</a></p>
    <h1>${esc(r.table_name || "(表名なし)")}</h1>
    <p class="lead">${esc(r.statname)} / ${esc(r.survey_date || "")}</p>
    <p>${formatBadge(r)} ${statusBadge(r)}</p>
    ${r.converted ? '<p class="notice">このスコアは、XLSをXLSXへ変換したファイルに対する評価です。</p>' : ""}
    ${r.status !== "succeeded" ? `<div class="error"><strong>評価失敗</strong><br>${esc(r.error || "理由は記録されていません。")}</div>` : `
      <div class="cards">${levelCard(r, "l1")}${levelCard(r, "l2")}${levelCard(r, "l3")}</div>
      <p class="muted">合格数／評価対象数はルール数ではなく、Harunobuが検出した評価対象エリア単位の合算です。</p>`}
    <section class="panel"><h2>ファイル情報</h2><dl class="definition-list">
      <dt>statInfId</dt><dd><code>${esc(r.stat_inf_id)}</code></dd>
      <dt>resource_id</dt><dd><code>${esc(r.resource_id)}</code></dd>
      <dt>政府統計コード</dt><dd>${esc(r.statcode)}</dd>
      <dt>府省</dt><dd>${esc(r.kikanname || "—")}</dd>
      <dt>元形式</dt><dd>${esc((r.original_format || "不明").toUpperCase())}${r.converted ? "（XLSXへ変換して評価）" : ""}</dd>
      <dt>シート数 / 検出エリア数</dt><dd>${num(r.sheet_count)} / ${num(r.area_count)}</dd>
      <dt>Harunobu</dt><dd>${esc(r.harunobu_version || "—")} / ${esc(r.harunobu_mode || "—")} / AI補助なし</dd>
      <dt>評価日時</dt><dd>${esc(r.evaluated_at || "—")}</dd>
      <dt>元ファイルSHA-256</dt><dd><code>${esc(r.source_sha256 || "—")}</code></dd>
      <dt>e-Stat</dt><dd>${safeLink(r.landing_page, "ランディングページ")} / ${safeLink(r.download_url, "元ファイル")}</dd>
    </dl></section>
    ${rules.length ? `<h2>全ルールの判定結果</h2>
      <div class="table-wrap"><table>
        <thead><tr><th>ルール</th><th>内容</th><th>重大度</th><th>判定</th><th>合格 / 対象エリア</th><th>違反件数</th><th>メッセージ例</th><th>違反結果詳細</th></tr></thead>
        <tbody>${ruleRows}</tbody>
      </table></div>
      <div id="drawer-backdrop" class="drawer-backdrop" hidden></div>
      <aside id="violation-drawer" class="drawer" hidden aria-label="違反結果詳細">
        <div class="drawer-head"><h2 id="drawer-title">違反結果詳細</h2>
        <button type="button" id="drawer-close" class="detail-button">閉じる</button></div>
        <div id="drawer-body"></div>
      </aside>` : ""}`;
  const drawer = document.querySelector("#violation-drawer");
  const backdrop = document.querySelector("#drawer-backdrop");
  const closeDrawer = () => { if (drawer) drawer.hidden = true; if (backdrop) backdrop.hidden = true; };
  document.querySelector("#drawer-close")?.addEventListener("click", closeDrawer);
  backdrop?.addEventListener("click", closeDrawer);
  document.querySelectorAll("[data-rule-index]").forEach((button) => {
    button.addEventListener("click", () => {
      const rule = rules[Number(button.dataset.ruleIndex)];
      document.querySelector("#drawer-title").textContent =
        `${rule.rule_id} ${RULE_NAMES[rule.rule_id] || ""} の違反結果詳細`;
      const rows = (rule.violation_examples || []).map((example) => {
        const match = String(example).match(/^([^!]*)!(.*?): (.*)$/s);
        return match
          ? `<tr><td>${esc(match[1])}</td><td><code>${esc(match[2])}</code></td><td>${esc(match[3])}</td></tr>`
          : `<tr><td colspan="3">${esc(example)}</td></tr>`;
      }).join("");
      document.querySelector("#drawer-body").innerHTML = `
        <p class="muted">違反件数 ${num(rule.violation_count)}件のうち、最大3件まで表示します。</p>
        <div class="table-wrap"><table>
          <thead><tr><th>シート</th><th>セル範囲</th><th>内容</th></tr></thead>
          <tbody>${rows}</tbody>
        </table></div>`;
      drawer.hidden = false;
      backdrop.hidden = false;
    });
  });
}

function renderRules() {
  const rows = Object.entries(RULE_NAMES).map(([id, name]) => {
    const level = Number(id[1]);
    const [severity, note] = RULE_SEVERITY[id] || ["—"];
    const badgeClass = severity.includes("FATAL") ? "badge danger"
      : severity === "CRITICAL" ? "badge warning" : "badge";
    const deduction = SEVERITY_DEDUCTIONS[level][severity];
    const effect = severity === "FATAL" ? "強制0点"
      : deduction != null ? `−${deduction}点` : "";
    return `<tr><td>Level ${level}</td><td><code>${id}</code></td>
      <td>${esc(name)}${note ? ` <span class="muted">（${esc(note)}）</span>` : ""}</td>
      <td><span class="${badgeClass}">${esc(severity)}</span>${effect ? ` <span class="muted">${effect}</span>` : ""}</td></tr>`;
  }).join("");
  app.innerHTML = `
    <h1>スコアのルール</h1>
    <p class="lead">HarunobuはLevel 1〜3をそれぞれ100点満点で評価します。総合スコアは算出しません。</p>
    <section class="panel"><h2>減点方法</h2>
      <ul>
        <li>重大度FATALのルールに違反すると、そのレベルは強制的に0点になります。</li>
        <li>それ以外は、違反したルールの重大度に応じた固定点数を100点から差し引きます。</li>
        <li>対象外として実行されなかったルールは減点しません。</li>
        <li>AI補助は使用していません。</li>
        <li>XLSはXLSXへ変換して評価し、変換後ファイルのスコアとして表示します。</li>
      </ul>
      <p>詳しくは${safeLink("https://www.digital.go.jp/resources/machine-readability-rule/harunobu", "デジタル庁のHarunobuページ")}を参照してください。</p>
    </section>
    <section class="panel"><h2>ルール一覧</h2>
      <div class="table-wrap"><table class="rules-table"><thead><tr><th>レベル</th><th>ルール</th><th>内容</th><th>重大度</th></tr></thead><tbody>${rows}</tbody></table></div>
    </section>`;
}

async function route() {
  const token = ++routeToken;
  const hash = location.hash || "#/";
  const [path, queryString = ""] = hash.slice(1).split("?");
  const parts = path.split("/").filter(Boolean).map(decodeURIComponent);
  app.innerHTML = '<p class="loading">データを読み込んでいます…</p>';
  try {
    if (parts.length === 0) await renderOverview();
    else if (parts[0] === "ministries" && parts.length === 1) await renderMinistries();
    else if (parts[0] === "surveys" && parts.length === 1) await renderSurveys();
    else if (parts[0] === "surveys" && parts.length === 2) await renderSurvey(parts[1]);
    else if (parts[0] === "files" && parts.length === 1) await renderFiles(new URLSearchParams(queryString), token);
    else if (parts[0] === "files" && parts.length === 2) await renderFileDetail(parts[1]);
    else if (parts[0] === "rules") renderRules();
    else throw new Error("ページが見つかりません。");
  } catch (error) {
    console.error(error);
    app.innerHTML = `<h1>表示できませんでした</h1><div class="error">${esc(error.message || error)}</div>`;
  }
  app.focus({ preventScroll: true });
}

const excludeRepToggle = document.querySelector("#exclude-rep");
excludeRepToggle.checked = excludeRep;
excludeRepToggle.addEventListener("change", () => {
  excludeRep = excludeRepToggle.checked;
  localStorage.setItem("excludeRep", excludeRep ? "1" : "0");
  route();
});
document.querySelector("#id-search").addEventListener("submit", (event) => {
  event.preventDefault();
  const id = document.querySelector("#id-query").value.trim();
  if (id) location.hash = `#/files/${encodeURIComponent(id)}`;
});
window.addEventListener("hashchange", route);
route();
