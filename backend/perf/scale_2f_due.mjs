// 8A-SCALE-2F diagnostika 2: splatnost (retry_at) uvolněných operací v prvních 200 s S1 po 30s košících, 29 hladovějících
// prodejen binding2 běhu 1 zvlášť. Jen čte uložená data. Použití: node backend/perf/scale_2f_due.mjs <results/scale-2f> <diag-binding2/s1-diag.json>
import fs from "node:fs"; import path from "node:path"; import readline from "node:readline";
const [BASE, diag] = process.argv.slice(2);
const st29 = new Set(JSON.parse(fs.readFileSync(diag, "utf8")).classification_binding2_run1.map((c) => c.store));
const DEC = /"timestamp": "([^"]+)".*?"store_id": "([^"]+)".*?"decision": "RELEASED".*?"retry_at": "([^"]+)"/;
for (const rel of ["250000-binding2", "250000-binding2/run2", "250000-attempt1", "250000-attempt1/run2"]) {
  const dir = path.join(BASE, rel), raw = path.join(dir, "logs", "raw");
  const since = Date.parse(JSON.parse(fs.readFileSync(path.join(dir, "s1.json"), "utf8")).since);
  const g = { s29: {}, other: {} }; const lagEarly = [];
  for (const f of fs.readdirSync(raw).filter((f) => f.startsWith("celery_worker_dispatch.")))
    for await (const l of readline.createInterface({ input: fs.createReadStream(path.join(raw, f)) })) {
      if (!l.includes("hardware_dispatch_decision")) continue; const m = DEC.exec(l); if (!m) continue;
      const t = (Date.parse(m[1]) - since) / 1000; if (t < 0 || t > 200) continue;
      const due = (Date.parse(m[3]) - since) / 1000; if (t < 60) lagEarly.push(t - due);
      const k = rel === "250000-binding2" && st29.has(m[2]) ? "s29" : "other";
      const b = `rel${Math.floor(t / 30) * 30}|due${due < 0 ? "<0" : Math.floor(due / 30) * 30}`; g[k][b] = (g[k][b] || 0) + 1;
    }
  lagEarly.sort((a, b) => a - b);
  console.log(rel, "release<60s: n", lagEarly.length, "release-due median", lagEarly[lagEarly.length >> 1]?.toFixed(2), "max", lagEarly.at(-1)?.toFixed(1));
  for (const k of ["s29", "other"]) if (Object.keys(g[k]).length) console.log("  ", k, JSON.stringify(Object.fromEntries(Object.entries(g[k]).sort())));
}
