// 8A-SCALE-2F diagnostika 2: mezery > 60 s mezi dokončeními po prodejnách v prvních 400 s S1 a jejich poloha vůči 120 s.
// Jen čte uložená data. Použití: node backend/perf/scale_2f_gap2.mjs <results/scale-2f/250000-binding2[/run2]> <diag-binding2/s1-diag.json> <0|1>
import fs from "node:fs"; import path from "node:path"; import readline from "node:readline";
const [dir, diagFile, idx] = process.argv.slice(2);
const d = JSON.parse(fs.readFileSync(diagFile, "utf8")); const run = d.s1[Number(idx)];
const since = Date.parse(run.since), lim = since + 400000;
const raw = path.join(dir, "logs", "raw"); const files = fs.readdirSync(raw);
const opStore = new Map(), rel = {}, done = {};
const each = async (f, fn) => { for await (const l of readline.createInterface({ input: fs.createReadStream(path.join(raw, f)) })) fn(l); };
for (const f of files.filter(f => f.startsWith("celery_worker_dispatch."))) await each(f, l => {
  if (!l.includes("hardware_dispatch_decision")) return;
  const m = /"timestamp": "([^"]+)".*?"operation_id": "([^"]+)".*?"store_id": "([^"]+)".*?"decision": "([A-Z_]+)"/.exec(l); if (!m) return;
  const t = Date.parse(m[1]); if (t < since || t > lim) return; opStore.set(m[2], m[3]);
  if (m[4] === "RELEASED") (rel[m[3]] ||= []).push((t - since) / 1000); });
for (const f of files.filter(f => f.startsWith("celery_worker_hardware."))) await each(f, l => {
  if (!l.includes("succeeded in")) return;
  const m = /"timestamp": "([^"]+)".*?'operation_id': '([^']+)', 'status': '(CONFIRMED|FAILED)'/.exec(l); if (!m) return;
  const t = Date.parse(m[1]); if (t < since || t > lim) return; const s = opStore.get(m[2]); if (s) (done[s] ||= []).push((t - since) / 1000); });
const starved = new Set(run.stores.filter(s => (s.starved_windows_current || []).length).map(s => s.store));
const gaps = []; const spans = [];
for (const s of run.stores) {
  const ds = (done[s.store] || []).sort((a, b) => a - b); const rs = (rel[s.store] || []).sort((a, b) => a - b);
  let g = 0, at = null; for (let i = 1; i < ds.length; i++) { if (ds[i] - ds[i - 1] > 60) spans.push([ds[i - 1], ds[i]]); if (ds[i] - ds[i - 1] > g) { g = ds[i] - ds[i - 1]; at = ds[i - 1]; } }
  const prev = ds.filter(x => x < 60).at(-1), next = ds.find(x => x >= 120);
  gaps.push({ store: s.store.slice(0, 8), starved: starved.has(s.store), first_done: ds[0], done_lt60: ds.filter(x => x < 60).length,
    done_60_120: ds.filter(x => x >= 60 && x < 120).length, rel_lt60: rs.filter(x => x < 60).length, rel_60_120: rs.filter(x => x >= 60 && x < 120).length,
    prev_before_60: prev, next_after_120: next, max_gap_s_first400s: Math.round(g * 10) / 10, gap_starts_at: at });
}
const st = gaps.filter(g => g.starved);
console.log(JSON.stringify(st.map(g => [g.store, g.first_done, g.done_lt60, g.rel_lt60, g.rel_60_120, g.prev_before_60, g.next_after_120, g.max_gap_s_first400s])));
const sum = (a, k) => a.reduce((n, g) => n + g[k], 0);
console.log("starved n", st.length, "rel_60_120", sum(st, "rel_60_120"), "done_60_120", sum(st, "done_60_120"));
const ot = gaps.filter(g => !g.starved);
console.log("others n", ot.length, "rel_60_120", sum(ot, "rel_60_120"), "with done in 60-120", ot.filter(g => g.done_60_120).length);
const all = gaps.map(g => g.max_gap_s_first400s).sort((a, b) => a - b);
console.log("max inter-completion gap (first 400 s) all stores: max", all.at(-1), "p95", all[Math.floor(all.length * .95)], "median", all[Math.floor(all.length / 2)], ">60:", all.filter(x => x > 60).length);
const sg = st.map(g => g.max_gap_s_first400s).sort((a, b) => a - b); console.log("starved gap min/median/max", sg[0], sg[Math.floor(sg.length / 2)], sg.at(-1));
const b = {}; for (const [a, z] of spans) { const k = z <= 130 ? "ends<=130s" : a >= 120 ? "starts>=120s" : "spans_120s"; b[k] = (b[k] || 0) + 1; }
console.log("gaps>60s (first 400 s):", spans.length, JSON.stringify(b), "earliest start", Math.min(...spans.map((s) => s[0])).toFixed(1), "latest end", Math.max(...spans.map((s) => s[1])).toFixed(1));
