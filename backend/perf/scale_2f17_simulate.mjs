// 8A-SCALE-2F ADR 2F/17 — nezávislá kontrola nové definice no_starved_store REKONSTRUKCÍ z logu dispatcheru (ne ze
// vzorků harnessu). Způsobilost operace = [retry_at, rozhodnutí RELEASED] (QUEUED a splatná), vzorky po 5 s od since;
// pokus = rozhodnutí RELEASED. Definice: okno 60 s začíná vzorkem, ve kterém je prodejna způsobilá, prodejna je
// způsobilá ve >= 2 po sobě jdoucích vzorcích od jeho začátku a žádná její operace v [t, t+60) nedostala pokus.
// Pauza scénáře (S4: s4_redis.txt, od "down" do redis_started_at) vylučuje okna, která ji protínají.
// Použití: node backend/perf/scale_2f17_simulate.mjs <results/scale-2f> [výstup.json] [fixture-dir]
import fs from "node:fs"; import path from "node:path"; import readline from "node:readline"; import zlib from "node:zlib";
const [BASE, OUT, FIXTURE] = process.argv.slice(2);
const RUNS = [["binding2-run1", "250000-binding2"], ["binding2-run2", "250000-binding2/run2"], ["attempt1-run1", "250000-attempt1"], ["attempt1-run2", "250000-attempt1/run2"]];
const SCEN = ["s1", "s2", "s4", "s5", "s3", "s9"];
const DEC = /"timestamp": "([^"]+)".*?"message": "hardware_dispatch_decision", "operation_id": "[^"]+".*?"store_id": "([^"]+)".*?"decision": "RELEASED".*?"retry_at": "([^"]+)"/;
// ADR 2F/18: MIN_ELIGIBLE_S=15 -> souvislá způsobilost v sekundách (krok rekonstrukce je přesně STEP); bez něj 2F/17 (2 vzorky).
const STEP = 5, WINDOW = 60, MIN_S = process.env.MIN_ELIGIBLE_S ? Number(process.env.MIN_ELIGIBLE_S) : null;
const MIN = MIN_S === null ? 2 : Math.ceil(MIN_S / STEP) + 1, DEFINITION = MIN_S === null ? "ADR 8A-SCALE-2F/17" : "ADR 8A-SCALE-2F/18";

function pauseOf(dir, tag) {
  if (tag !== "s4") return [];
  const f = path.join(dir, "s4_redis.txt"); if (!fs.existsSync(f)) return null;
  const t = fs.readFileSync(f, "utf8"), stop = /redis_stopped_at (\S+)/.exec(t), start = /redis_started_at (\S+)/.exec(t), down = /^down (\S+)/m.exec(t);
  if (!stop || !start) return null;
  const from = Math.min(Date.parse(stop[1] + "Z"), down ? Date.parse(stop[1].slice(0, 11) + down[1] + "Z") : Infinity);
  return [[from / 1000, Date.parse(start[1] + "Z") / 1000]];
}

export function starved(samples, attempts, until, pauses) {
  // samples: [[utc, Map(store -> eligible_ops)]], attempts: Map(store -> sorted utc[]); vrací {positions, windows, stores, longest_s}
  const res = { positions: 0, windows: 0, stores: new Set(), longest_s: 0, excluded_by_pause: 0 };
  const stores = new Set(); for (const [, m] of samples) for (const s of m.keys()) stores.add(s);
  for (const s of stores) {
    const at = attempts.get(s) || []; let run = null, prevIdx = -2;
    for (let i = 0; i + MIN - 1 < samples.length; i++) {
      const t = samples[i][0], end = t + WINDOW;
      if (end > until) break;
      let ok = true; for (let k = 0; k < MIN; k++) if (!(samples[i + k][1].get(s) > 0)) { ok = false; break; }
      if (!ok) continue;
      let lo = 0, hi = at.length; while (lo < hi) { const m = (lo + hi) >> 1; if (at[m] < t) lo = m + 1; else hi = m; }
      if (lo < at.length && at[lo] < end) continue;
      if (pauses.some(([a, b]) => t < b && end > a)) { res.excluded_by_pause++; continue; }
      res.positions++; res.stores.add(s);
      if (i !== prevIdx + 1) { res.windows++; run = t; }
      res.longest_s = Math.max(res.longest_s, end - run); prevIdx = i;
    }
  }
  return { ...res, stores: res.stores.size };
}

const out = [];
for (const [name, rel] of RUNS) {
  const dir = path.join(BASE, rel), raw = path.join(dir, "logs", "raw");
  const flows = SCEN.filter((t) => fs.existsSync(path.join(dir, `${t}.json`))).map((t) => {
    const j = JSON.parse(fs.readFileSync(path.join(dir, `${t}.json`), "utf8"));
    return { tag: t, since: Date.parse(j.since) / 1000, until: Date.parse(j.until) / 1000, iv: new Map(), at: new Map() };
  });
  for (const f of fs.readdirSync(raw).filter((f) => f.startsWith("celery_worker_dispatch.")))
    for await (const l of readline.createInterface({ input: fs.createReadStream(path.join(raw, f)) })) {
      if (!l.includes("hardware_dispatch_decision")) continue; const m = DEC.exec(l); if (!m) continue;
      const t = Date.parse(m[1]) / 1000, due = Date.parse(m[3]) / 1000;
      for (const fl of flows) if (t >= fl.since && t <= fl.until) {
        (fl.iv.get(m[2]) || fl.iv.set(m[2], []).get(m[2])).push([due, t]);
        (fl.at.get(m[2]) || fl.at.set(m[2], []).get(m[2])).push(t);
      }
    }
  for (const fl of flows) {
    for (const v of fl.at.values()) v.sort((a, b) => a - b);
    const samples = [];
    for (let t = fl.since; t < fl.until; t += STEP) {
      const m = new Map(); for (const [s, iv] of fl.iv) { const n = iv.filter(([a, b]) => a <= t && t < b).length; if (n) m.set(s, n); }
      samples.push([t, m]);
    }
    const pauses = pauseOf(dir, fl.tag);
    const r = pauses === null ? { error: "pauza S4 chybí" } : starved(samples, fl.at, fl.until, pauses);
    out.push({ run: name, scenario: fl.tag, definition: DEFINITION, ...r, pauses });
    console.log(name, fl.tag, JSON.stringify(r));
    if (FIXTURE && name === "binding2-run1" && fl.tag === "s1") {
      // fixture přechodného regresního testu: formát nových souborů harnessu (ADR 2F/17), prodejny jako s001…
      const key = new Map([...fl.iv.keys()].sort().map((s, i) => [s, "s" + String(i + 1).padStart(3, "0")]));
      const e = ["sample,utc,store_id,eligible_ops,queued_ops,oldest_due_utc"];
      samples.forEach(([t, m], i) => { let sum = 0; for (const n of m.values()) sum += n;
        e.push(`${i},${t.toFixed(3)},*,${sum},${sum},`); for (const [s, n] of m) e.push(`${i},${t.toFixed(3)},${key.get(s)},${n},${n},`); });
      const a = ["started_utc,store_id"]; const all = [];
      for (const [s, v] of fl.at) for (const t of v) all.push([t, key.get(s)]);
      all.sort((x, y) => x[0] - y[0]); for (const [t, s] of all) a.push(`${t.toFixed(3)},${s}`);
      fs.mkdirSync(FIXTURE, { recursive: true });
      fs.writeFileSync(path.join(FIXTURE, "s1-eligibility.csv.gz"), zlib.gzipSync(e.join("\n") + "\n", { level: 9 }));
      fs.writeFileSync(path.join(FIXTURE, "s1-attempts.csv.gz"), zlib.gzipSync(a.join("\n") + "\n", { level: 9 }));
      fs.writeFileSync(path.join(FIXTURE, "s1.json"), JSON.stringify({ since: new Date(fl.since * 1000).toISOString(), until: new Date(fl.until * 1000).toISOString(),
        note: "PŘECHODNÁ fixture: rekonstrukce z logu dispatcheru binding2 běh 1 (scale_2f17_simulate.mjs), ne vzorky harnessu" }, null, 1) + "\n");
    }
  }
}
if (OUT) fs.writeFileSync(OUT, JSON.stringify(out, null, 1) + "\n");
