// Diagnostika 2: způsobilost po prodejnách rekonstruovaná z logu dispatcheru ([retry_at, rozhodnutí] = QUEUED a
// splatná), průchody pollu kolem S1, simulace upravené definice hladovění. Jen čte uložená data.
import fs from "node:fs"; import path from "node:path"; import readline from "node:readline";
const [BASE, OUT] = process.argv.slice(2);
const RUNS = [["binding2-run1", "250000-binding2"], ["binding2-run2", "250000-binding2/run2"], ["attempt1-run1", "250000-attempt1"], ["attempt1-run2", "250000-attempt1/run2"]];
const DEC = /"timestamp": "([^"]+)".*?"message": "hardware_dispatch_decision", "operation_id": "([^"]+)".*?"store_id": "([^"]+)".*?"decision": "([A-Z_]+)".*?"retry_at": (null|"[^"]+")/;
const q = (a, p) => a.length ? a[Math.min(a.length - 1, Math.floor(a.length * p))] : null;
const r1 = (x) => x == null ? null : Math.round(x * 10) / 10;
const each = async (f, fn) => { for await (const l of readline.createInterface({ input: fs.createReadStream(f) })) fn(l); };
const out = { runs: [] };
const diag1 = JSON.parse(fs.readFileSync(path.join(BASE, "diag-binding2", "s1-diag.json"), "utf8"));
const starved29 = new Set(diag1.classification_binding2_run1.map((c) => c.store));
for (const [name, rel] of RUNS) {
  const dir = path.join(BASE, rel), raw = path.join(dir, "logs", "raw"), files = fs.readdirSync(raw);
  const s1 = JSON.parse(fs.readFileSync(path.join(dir, "s1.json"), "utf8"));
  const since = Date.parse(s1.since), until = Date.parse(s1.until), T = (until - since) / 1000;
  const iv = {}, rel_ = {}, lag = []; let parked = 0, nullRetry = 0;
  for (const f of files.filter((f) => f.startsWith("celery_worker_dispatch."))) await each(path.join(raw, f), (l) => {
    if (!l.includes("hardware_dispatch_decision")) return;
    const m = DEC.exec(l); if (!m) return;
    const t = (Date.parse(m[1]) - since) / 1000; if (t < -120 || t > T) return;
    if (m[4] !== "RELEASED") { parked++; return; }
    if (m[5] === "null") { nullRetry++; return; }
    const due = (Date.parse(m[5].slice(1, -1)) - since) / 1000;
    (iv[m[3]] ||= []).push([due, t]); (rel_[m[3]] ||= []).push(t); lag.push(t - due);
  });
  // polling: průchody poll_device_states (konec = timestamp, začátek = konec - duration)
  const passes = [];
  for (const f of files.filter((f) => f.startsWith("celery_worker_polling."))) await each(path.join(raw, f), (l) => {
    if (!l.includes('"periodic_task_finished"') || !l.includes("poll_device_states")) return;
    const ts = /"timestamp": "([^"]+)"/.exec(l)[1], d = Number(/"duration_ms": (\d+)/.exec(l)[1]);
    const end = (Date.parse(ts) - since) / 1000; passes.push([r1(end - d / 1000), r1(end)]);
  });
  passes.sort((a, b) => a[0] - b[0]);
  const starts = passes.map((p) => p[0]), gaps = starts.slice(1).map((s, i) => s - starts[i]).sort((a, b) => a - b);
  const stores = Object.keys(iv);
  const eligAt = (s, t) => iv[s].filter(([a, b]) => a <= t && t < b).length;   // počet způsobilých operací v čase t
  const samples = []; for (let t = 0; t < T; t += 5) samples.push(t);
  const firstElig = {}; for (const s of stores) firstElig[s] = Math.min(...iv[s].map((x) => x[0]));
  // bod 1: okno 1 (60–120 s), 12 vzorků
  const w1 = (set) => { const b = { "0": 0, "1-3": 0, "4+": 0 }, ops = []; for (const s of set) {
    const n = samples.filter((t) => t >= 60 && t < 120 && eligAt(s, t) > 0).length; b[n === 0 ? "0" : n <= 3 ? "1-3" : "4+"]++;
    ops.push(Math.max(0, ...samples.filter((t) => t >= 60 && t < 120).map((t) => eligAt(s, t)))); }
    ops.sort((a, b) => a - b); return { stores: set.length, samples_eligible: b, max_eligible_ops_in_window: { median: q(ops, .5), max: ops.at(-1) } }; };
  const isB1 = name === "binding2-run1";
  const window1 = isB1 ? { starved_29: w1(stores.filter((s) => starved29.has(s))), other_121: w1(stores.filter((s) => !starved29.has(s))) } : { all: w1(stores) };
  // validace: počet způsobilých prodejen v rekonstrukci vs sloupec eligible_stores v s1-samples.csv (vzorky po 5 s)
  const csv = fs.readFileSync(path.join(dir, "s1-samples.csv"), "utf8").trim().split(/\r?\n/), hdr = csv[0].split(","), ci = hdr.indexOf("eligible_stores");
  const rows = csv.slice(1).map((l) => l.split(",")).map((c) => [Number(c[0]), Number(c[ci])]);
  const diffs = []; for (let i = 1; i < rows.length; i++) if (rows[i][1] !== rows[i - 1][1] || i % 5 === 0) {
    const t = rows[i][0]; if (t > T) break; diffs.push(Math.abs(stores.filter((s) => eligAt(s, t) > 0).length - rows[i][1])); }
  diffs.sort((a, b) => a - b);
  // bod 3: okno hladoví = prodejna způsobilá v >= 2 vzorcích uvnitř okna a žádná její operace v okně nedostala dispatch
  const starvedIn = (s, a, b) => samples.filter((t) => t >= a && t < b && eligAt(s, t) > 0).length >= 2 && !rel_[s].some((t) => t >= a && t < b);
  const fixed = {}, slide = {}, episodes = {};
  for (const s of stores) {
    for (let a = 0; a + 60 <= T; a += 60) if (starvedIn(s, a, a + 60)) (fixed[s] ||= []).push(a);
    let prev = -1e9; for (const a of samples) if (a + 60 <= T && starvedIn(s, a, a + 60)) { (slide[s] ||= []).push(a); if (a - prev > 60) episodes[s] = (episodes[s] || 0) + 1; prev = a; }
  }
  const cnt = (m) => Object.values(m).reduce((n, v) => n + (Array.isArray(v) ? v.length : v), 0);
  const rec = { run: name, since: s1.since, released_decisions: lag.length, parked_or_other: parked, null_retry_at: nullRetry,
    due_to_release_s: { median: r1(q(lag.sort((a, b) => a - b), .5)), p95: r1(q(lag, .95)), max: r1(lag.at(-1)), negative: lag.filter((x) => x < -0.01).length },
    validation_eligible_store_count_abs_diff: { samples: diffs.length, median: q(diffs, .5), p95: q(diffs, .95), max: diffs.at(-1) },
    first_eligible_reconstructed_s: { median: r1(q(Object.values(firstElig).sort((a, b) => a - b), .5)), max: r1(Math.max(...Object.values(firstElig))) },
    window1, poll_passes_s_from_since: passes.filter((p) => p[1] > -60 && p[0] < 400),
    poll_pass_start_interval_s: { n: gaps.length, median: r1(q(gaps, .5)), p95: r1(q(gaps, .95)) },
    poll_pass_duration_s: (() => { const d = passes.map((p) => p[1] - p[0]).sort((a, b) => a - b); return { median: r1(q(d, .5)), p95: r1(q(d, .95)) }; })(),
    simulated: { fixed_grid: { windows: cnt(fixed), stores: Object.keys(fixed).length, detail: fixed },
                 sliding_60s_step5: { positions: cnt(slide), stores: Object.keys(slide).length, episodes: cnt(episodes) } } };
  out.runs.push(rec);
  const { simulated, ...head } = rec; console.log(JSON.stringify({ ...head, simulated: { fixed: [simulated.fixed_grid.windows, simulated.fixed_grid.stores], sliding: simulated.sliding_60s_step5 } }));
}
if (OUT) fs.writeFileSync(OUT, JSON.stringify(out, null, 1) + "\n");
