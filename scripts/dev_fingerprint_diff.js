// 8A-2B-11B §5: porovnání dvou snímků z scripts/dev_fingerprint_snapshot.py (před / po změně kódu).
//   node scripts/dev_fingerprint_diff.js before.json after.json [příkladů=5]
// Vypíše pro každý tenant počet cenovek, kolika se změní otisk obsahu, a několik příkladů (texty před -> po).
// Návratový kód 0; rozhodnutí (např. „demo musí mít 0 změn“) dělá volající z vypsaného JSON.
const fs = require("fs");
const load = (path) => JSON.parse(fs.readFileSync(path, "utf8").split(/\r?\n/).filter((line) => line.startsWith("{")).pop());
const [before, after] = [load(process.argv[2]), load(process.argv[3])];
const examples = Number(process.argv[4] || 5);
const report = {};
for (const slug of Object.keys(after.tenants)) {
  const a = before.tenants[slug] || {}, b = after.tenants[slug];
  const changed = Object.keys(b).filter((id) => !a[id] || a[id][0] !== b[id][0]);
  report[slug] = {
    devices: Object.keys(b).length, changed: changed.length,
    only_in_after: Object.keys(b).filter((id) => !a[id]).length,
    examples: changed.slice(0, examples).map((id) => ({ device: id, before: a[id] ? a[id][1] : null, after: b[id][1] })),
  };
}
console.log(JSON.stringify(report, null, 1));
