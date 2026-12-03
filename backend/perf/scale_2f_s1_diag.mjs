// 8A-SCALE-2F diagnostika 2. závazného běhu (jen čte uložená data, nic nespouští).
// S1: po prodejnách způsobilost (vzorkovač, s1.json) -> první dispatch (log dispatcheru, decision RELEASED)
// -> první dokončená operace (log hardware workerů, CONFIRMED/FAILED); přepočet hladovějících oken stejným
// algoritmem jako perf.scale_run.starved_windows. Paměť polling workeru: lineární regrese od 10. minuty.
// Použití: node backend/perf/scale_2f_s1_diag.mjs <backend/perf/results/scale-2f> [výstup.json]
import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";

const BASE = process.argv[2];
const OUT = process.argv[3];
const RUNS = [["binding2-run1", "250000-binding2"], ["binding2-run2", "250000-binding2/run2"],
              ["attempt1-run1", "250000-attempt1"], ["attempt1-run2", "250000-attempt1/run2"]];
const DECISION = /"timestamp": "([^"]+)".*?"message": "hardware_dispatch_decision", "operation_id": "([^"]+)".*?"store_id": "([^"]+)".*?"decision": "([A-Z_]+)"/;
const DONE = /"timestamp": "([^"]+)".*?execute_hardware_operation\[[^\]]+\] succeeded in [^:]+: \{'operation_id': '([^']+)', 'status': '([A-Z_]+)'/;
const TERMINAL = new Set(["CONFIRMED", "FAILED"]);

const pick = (sorted, p) => sorted.length ? sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] : null;
const r1 = (x) => (x == null ? null : Math.round(x * 10) / 10);

async function eachLine(file, fn) {
  const rl = readline.createInterface({ input: fs.createReadStream(file), crlfDelay: Infinity });
  for await (const line of rl) fn(line);
}

function starvedWindows(stores, windows, since, startOf) {
  // perf/scale_run.py starved_windows: okno na pevné mřížce od `since`; počítá se, jen když začíná >= start
  // prodejny, prodejna má práci dokončenou až po konci okna a v okně se nedokončila žádná její operace.
  const out = {};
  for (const [store, s] of Object.entries(stores)) {
    if (s.last == null) continue;
    const start = startOf(store);
    if (start == null) continue;
    for (let w = 0; w < windows; w++) {
      const begin = since + 60000 * w;
      if (begin < start) continue;
      if (s.last >= begin + 60000 && !s.doneWindows.has(w)) (out[store] ||= []).push(w);
    }
  }
  return out;
}

async function s1Run(name, rel) {
  const dir = path.join(BASE, rel);
  const s1 = JSON.parse(fs.readFileSync(path.join(dir, "s1.json"), "utf8"));
  const since = Date.parse(s1.since), until = Date.parse(s1.until);
  const recorded = s1.starvation.store_first_eligible_s || null;
  const raw = path.join(dir, "logs", "raw");
  const files = fs.readdirSync(raw);
  const opStore = new Map(), stores = {};
  const store = (id) => (stores[id] ||= { firstReleased: null, last: null, firstDone: null, doneWindows: new Set(), done: [], released: [] });
  for (const f of files.filter((f) => f.startsWith("celery_worker_dispatch."))) {
    await eachLine(path.join(raw, f), (line) => {
      if (!line.includes("hardware_dispatch_decision")) return;
      const m = DECISION.exec(line);
      if (!m) return;
      const t = Date.parse(m[1]);
      if (t < since || t > until) return;
      opStore.set(m[2], m[3]);
      const s = store(m[3]);
      if (m[4] === "RELEASED") s.released.push(t);
      if (m[4] === "RELEASED" && (s.firstReleased == null || t < s.firstReleased)) s.firstReleased = t;
    });
  }
  let terminal = 0, unmapped = 0;
  for (const f of files.filter((f) => f.startsWith("celery_worker_hardware."))) {
    await eachLine(path.join(raw, f), (line) => {
      if (!line.includes("succeeded in")) return;
      const m = DONE.exec(line);
      if (!m || !TERMINAL.has(m[3])) return;
      const t = Date.parse(m[1]);
      if (t < since || t > until) return;
      terminal++;
      const id = opStore.get(m[2]);
      if (!id) { unmapped++; return; }
      const s = store(id);
      if (s.firstDone == null || t < s.firstDone) s.firstDone = t;
      if (m[3] === "CONFIRMED" && (s.last == null || t > s.last)) s.last = t;
      s.done.push(t);
      s.doneWindows.add(Math.floor((t - since) / 60000));
    });
  }
  const windows = Math.max(0, Math.floor((until - since) / 60000));
  const eligAt = (id) => (recorded && recorded[id] != null ? since + recorded[id] * 1000 : null);
  const fromStart = starvedWindows(stores, windows, since, () => since);
  const current = recorded ? starvedWindows(stores, windows, since, eligAt) : null;
  // attempt1 nemá vzorky způsobilosti: dolní mez = start od prvního dispatche (ten nemůže předejít způsobilost)
  const proxy = starvedWindows(stores, windows, since, (id) => stores[id].firstReleased);
  const rows = Object.entries(stores).map(([id, s]) => {
    const elig = recorded ? recorded[id] ?? null : null;
    const done = s.firstDone == null ? null : (s.firstDone - since) / 1000;
    const ds = s.done.map((t) => (t - since) / 1000).sort((a, b) => a - b);
    const gapIn = (lo, hi) => { let g = 0; for (let i = 1; i < ds.length; i++) if (ds[i] <= hi && ds[i - 1] >= lo) g = Math.max(g, ds[i] - ds[i - 1]); return r1(g); };
    // každé hladovějící okno: poslední dokončení před ním, první po něm, mezera mezi nimi a počet dispatchů v okně
    const detail = (current ? current[id] || [] : []).map((w) => {
      const prev = ds.filter((x) => x < 60 * w).at(-1) ?? null, next = ds.find((x) => x >= 60 * w + 60) ?? null;
      return { window: w, prev_done_s: r1(prev), next_done_s: r1(next), gap_s: prev != null && next != null ? r1(next - prev) : null,
               released_in_window: s.released.filter((t) => t >= since + 60000 * w && t < since + 60000 * (w + 1)).length };
    });
    return { max_gap_first_400s: gapIn(0, 400), max_gap_s1: gapIn(0, Infinity), starved_detail: detail, store: id, eligible_s: elig, first_dispatch_s: s.firstReleased == null ? null : r1((s.firstReleased - since) / 1000),
             first_done_s: r1(done), latency_s: elig != null && done != null ? r1(done - elig) : null,
             dispatch_to_done_s: s.firstReleased != null && done != null ? r1(done - (s.firstReleased - since) / 1000) : null,
             starved_windows_current: current ? current[id] || [] : null,
             starved_windows_proxy_first_dispatch: proxy[id] || [], starved_windows_from_start: fromStart[id] || [] };
  }).sort((a, b) => (a.eligible_s ?? a.first_dispatch_s) - (b.eligible_s ?? b.first_dispatch_s) || a.store.localeCompare(b.store));
  const count = (m) => (m ? Object.values(m).reduce((n, l) => n + l.length, 0) : null);
  const lat = rows.map((r) => r.latency_s).filter((x) => x != null).sort((a, b) => a - b);
  const fromStartDone = rows.map((r) => r.first_done_s).filter((x) => x != null).sort((a, b) => a - b);
  return {
    run: name, since: s1.since, until: s1.until, windows, terminal_ops: terminal, unmapped_ops: unmapped,
    eligibility: recorded ? "recorded (sampler)" : "not recorded",
    reported: { current: s1.starvation.starved_store_windows,
                from_start: s1.starvation.starved_store_windows_from_scenario_start ?? s1.starvation.starved_store_windows },
    recomputed: { current: count(current), from_start: count(fromStart), proxy_first_dispatch: count(proxy) },
    latency: lat.length ? { n: lat.length, max: lat.at(-1), p95: pick(lat, 0.95), median: pick(lat, 0.5),
                            over_60s: lat.filter((x) => x > 60).length } : null,
    stores_gap_over_60s_first_400s: rows.filter((r) => r.max_gap_first_400s > 60).length,
    first_done_from_start: { max: fromStartDone.at(-1), p95: pick(fromStartDone, 0.95), median: pick(fromStartDone, 0.5) },
    stores: rows,
  };
}

function fit(points) {
  // nejmenší čtverce mem_mib ~ minuty; vrací sklon MiB/min, úsek a R²
  const n = points.length;
  if (n < 3) return null;
  const mx = points.reduce((a, p) => a + p[0], 0) / n, my = points.reduce((a, p) => a + p[1], 0) / n;
  let sxy = 0, sxx = 0, syy = 0;
  for (const [x, y] of points) { sxy += (x - mx) * (y - my); sxx += (x - mx) ** 2; syy += (y - my) ** 2; }
  const slope = sxy / sxx;
  return { n, slope_mib_per_min: Math.round(slope * 1000) / 1000, r2: syy ? Math.round((sxy * sxy) / (sxx * syy) * 1000) / 1000 : null,
           from_min: r1(points[0][0]), to_min: r1(points.at(-1)[0]) };
}

function pollingMemory(name, rel) {
  const file = path.join(BASE, rel, "docker-stats.csv");
  const pts = fs.readFileSync(file, "utf8").split(/\r?\n/).slice(1).map((l) => l.split(","))
    .filter((c) => c[1] && c[1].includes("celery_worker_polling")).map((c) => [Number(c[0]) / 60, Number(c[3])])
    .filter((p) => p[0] >= 10).sort((a, b) => a[0] - b[0]);
  const half = Math.floor(pts.length / 2), third = Math.floor(pts.length / 3);
  return { run: name, samples_from_10min: pts.length, at_10min_mib: pts[0]?.[1], end_mib: pts.at(-1)?.[1],
           max_mib: Math.max(...pts.map((p) => p[1])), whole: fit(pts),
           first_half: fit(pts.slice(0, half)), second_half: fit(pts.slice(half)),
           thirds: [fit(pts.slice(0, third)), fit(pts.slice(third, 2 * third)), fit(pts.slice(2 * third))] };
}

const result = { generated_from: BASE, s1: [], polling_memory: [] };
for (const [name, rel] of RUNS) {
  result.s1.push(await s1Run(name, rel));
  result.polling_memory.push(pollingMemory(name, rel));
}
const b1 = result.s1[0];
result.classification_binding2_run1 = b1.stores.flatMap((r) => r.starved_detail.map((d) => ({
  store: r.store, ...d, window_s: [d.window * 60, d.window * 60 + 60], eligible_s: r.eligible_s, first_done_s: r.first_done_s,
  latency_s: r.latency_s, kind: r.latency_s != null && r.latency_s <= 60 ? "a_alignment" : "b_real_wait" })));
const text = JSON.stringify(result, null, 1);
if (OUT) fs.writeFileSync(OUT, text + "\n");
for (const r of result.s1) {
  const { stores, ...head } = r;
  console.log(JSON.stringify(head));
}
console.log(JSON.stringify(result.polling_memory));
const kinds = {};
for (const c of result.classification_binding2_run1) kinds[c.kind] = (kinds[c.kind] || 0) + 1;
console.log("classification", JSON.stringify(kinds));

// Markdown vedle JSON: tabulka S1 po prodejnách (4 běhy), klasifikace oken běhu 1, regrese paměti polling workeru
const v = (x) => (x == null ? "—" : String(x).replace(".", ","));
const md = ["# 8A-SCALE-2F — diagnostika 2. závazného běhu (S1, paměť polling workeru)", "",
  `Vygenerováno skriptem \`backend/perf/scale_2f_s1_diag.mjs\` z uložených dat \`${BASE}\` (s1.json, logs/raw, docker-stats.csv).`,
  "Časy v s od `since` scénáře S1. Způsobilost = první vzorek vzorkovače (s1.json `store_first_eligible_s`); první dispatch =",
  "první `hardware_dispatch_decision` RELEASED; první dokončení = první CONFIRMED/FAILED v logu hardware workerů.", ""];
for (const r of result.s1) {
  md.push(`## ${r.run} (${r.since} – ${r.until})`, "",
    `Okna: ${r.windows}; dokončených operací: ${r.terminal_ops} (bez prodejny: ${r.unmapped_ops}); způsobilost: ${r.eligibility}.`,
    `Hladovějící okna — nahlášeno: ${r.reported.current} (od startu ${r.reported.from_start}); přepočet: ${v(r.recomputed.current)} ` +
    `(od startu ${r.recomputed.from_start}; se startem od prvního dispatche ${r.recomputed.proxy_first_dispatch}).`,
    r.latency ? `Latence způsobilost→dokončení: max ${v(r.latency.max)} s, p95 ${v(r.latency.p95)} s, medián ${v(r.latency.median)} s, > 60 s: ${r.latency.over_60s}.`
              : "Latence způsobilost→dokončení: nelze (běh nezaznamenal způsobilost po prodejnách).",
    `První dokončení od startu S1: max ${v(r.first_done_from_start.max)} s, p95 ${v(r.first_done_from_start.p95)} s, medián ${v(r.first_done_from_start.median)} s. ` +
    `Prodejen s mezerou mezi dokončeními > 60 s v prvních 400 s: ${r.stores_gap_over_60s_first_400s}.`, "",
    "| prodejna | způsobilost | první dispatch | první dokončení | latence | hladovějící okna |", "|---|---|---|---|---|---|");
  for (const s of r.stores) md.push(`| ${s.store.slice(0, 8)} | ${v(s.eligible_s)} | ${v(s.first_dispatch_s)} | ${v(s.first_done_s)} | ${v(s.latency_s)} | ` +
    (s.starved_windows_current ? `${s.starved_windows_current.length}${s.starved_windows_current.length ? " (" + s.starved_windows_current.join(", ") + ")" : ""}` : "—") + " |");
  md.push("");
}
md.push("## Klasifikace hladovějících oken binding2-run1", "",
  "(a) = první dokončená operace do 60 s od způsobilosti, (b) = latence > 60 s. Mezera = poslední dokončení před oknem → první po něm.", "",
  "| prodejna | okno (s) | způsobilost | první dokončení | latence | dokončení před oknem | po okně | mezera | dispatchů v okně | třída |", "|---|---|---|---|---|---|---|---|---|---|");
for (const c of result.classification_binding2_run1) md.push(`| ${c.store.slice(0, 8)} | ${c.window_s.join("–")} | ${v(c.eligible_s)} | ${v(c.first_done_s)} | ${v(c.latency_s)} | ` +
  `${v(c.prev_done_s)} | ${v(c.next_done_s)} | ${v(c.gap_s)} | ${c.released_in_window} | ${c.kind === "a_alignment" ? "a" : "b"} |`);
md.push("", `Počty: ${JSON.stringify(kinds)}`, "", "## Paměť celery_worker_polling-1 od 10. minuty (lineární regrese, MiB/min)", "",
  "| běh | vzorků | 10. min MiB | konec MiB | max MiB | celé: sklon / R² | 1. polovina | 2. polovina | třetiny (sklon) |", "|---|---|---|---|---|---|---|---|---|");
const f2 = (x) => (x ? `${v(x.slope_mib_per_min)} / ${v(x.r2)}` : "—");
for (const p of result.polling_memory) md.push(`| ${p.run} | ${p.samples_from_10min} | ${v(p.at_10min_mib)} | ${v(p.end_mib)} | ${v(p.max_mib)} | ${f2(p.whole)} | ` +
  `${f2(p.first_half)} | ${f2(p.second_half)} | ${p.thirds.map((t) => v(t?.slope_mib_per_min)).join(" → ")} |`);
if (OUT) fs.writeFileSync(OUT.replace(/\.json$/, "") + ".md", md.join("\n") + "\n");
