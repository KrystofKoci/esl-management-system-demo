// Vyhodnocení jedné sekce security_scan.sh (fail-closed, backlog 2026-10-21 „security_scan fail-closed“).
//   node scripts/security_scan_eval.mjs <pip-audit|npm-audit|gitleaks|bandit> <výstup> <exit nástroje> [allowlist]
// Každá sekce má explicitní ran_ok. Nástroj, který neběžel, skončil neočekávaným kódem, vrátil prázdný / nečitelný
// výstup, výstup bez očekávané struktury nebo chybu sítě / registry = FAIL „no data“ — nikdy „0 nálezů“.
// Poslední řádek výstupu: `[scan-status] {json}`; exit 0 = PASS, 1 = nálezy, 2 = no data.
import fs from "node:fs";
import { fileURLToPath } from "node:url";

// Kódy, se kterými nástroj ODBĚHL (nálezy samy o sobě nejsou chyba spuštění).
export const OK_EXIT = { "pip-audit": [0, 1], "npm-audit": [0, 1], gitleaks: [0], bandit: [0, 1] };

export function parseAllowlist(text) {
  return new Set(String(text || "").split(/\r?\n/).map((l) => l.split("#")[0].trim().split(/\s+/)[0]).filter(Boolean));
}

const noData = (section, reason, lines = []) => ({ section, ran_ok: false, status: "FAIL", reason: `no data: ${reason}`, findings: null, open: null, lines });

function json(section, output) {
  if (output === null || output === undefined) return { error: noData(section, "výstup chybí") };
  if (!String(output).trim()) return { error: noData(section, "prázdný výstup") };
  try { return { data: JSON.parse(output) }; } catch { return { error: noData(section, "neplatný JSON") }; }
}

function pipAudit(data, allow) {
  if (!data || !Array.isArray(data.dependencies)) return noData("pip-audit", "chybí pole dependencies");
  if (data.dependencies.length === 0) return noData("pip-audit", "0 auditovaných závislostí");
  const lines = []; let open = 0, total = 0; const seen = new Set();
  for (const d of data.dependencies) {
    if (d.skip_reason) lines.push(`[scan]   PŘESKOČENO ${d.name}: ${d.skip_reason}`);
    for (const v of d.vulns || []) {
      const key = `${d.name}|${v.id}`; if (seen.has(key)) continue; seen.add(key); total++;
      const ok = [v.id, ...(v.aliases || [])].some((i) => allow.has(i)); if (!ok) open++;
      lines.push(`[scan]   ${ok ? "allowlist" : "OTEVŘENO "} ${d.name} ${d.version} ${v.id} (${(v.aliases || []).join(",")}) oprava: ${(v.fix_versions || []).join(",") || "není"}`);
    }
  }
  lines.push(`[scan]   pip-audit: ${data.dependencies.length} závislostí, ${total} nálezů, ${open} mimo allowlist`);
  return { section: "pip-audit", ran_ok: true, status: open ? "FAIL" : "PASS", reason: open ? `${open} nálezů mimo allowlist` : null, findings: total, open, lines };
}

function npmAudit(data) {
  if (data && (data.error || data.message)) {
    const detail = [data.message, data.error && (data.error.summary || data.error.code)].filter(Boolean).join(" ");
    return noData("npm-audit", `chyba npm / registry (${detail.slice(0, 160)})`);
  }
  const v = data && data.metadata && data.metadata.vulnerabilities;
  const keys = ["info", "low", "moderate", "high", "critical"];
  if (!v || typeof v !== "object" || !keys.every((k) => Number.isInteger(v[k]))) return noData("npm-audit", "chybí metadata.vulnerabilities");
  if (!data.metadata.dependencies && data.metadata.dependencies !== 0) return noData("npm-audit", "chybí metadata.dependencies");
  const lines = [`[scan]   npm audit: ${JSON.stringify(v)}`];
  for (const [name, x] of Object.entries(data.vulnerabilities || {})) {
    const fix = x.fixAvailable && x.fixAvailable.name ? `${x.fixAvailable.name}@${x.fixAvailable.version}` : x.fixAvailable;
    lines.push(`[scan]   ${x.severity} ${name} ${x.range} oprava: ${fix}`);
  }
  const critical = v.critical;
  return { section: "npm-audit", ran_ok: true, status: critical ? "FAIL" : "PASS", reason: critical ? `${critical} critical` : null, findings: v.total ?? null, open: critical, lines };
}

function gitleaks(data) {
  if (!Array.isArray(data)) return noData("gitleaks", "report není pole nálezů");
  const lines = data.slice(0, 40).map((f) => `[scan]   ${f.RuleID} ${f.File}:${f.StartLine} commit ${String(f.Commit).slice(0, 8)} ${f.Date}`);
  lines.push(`[scan]   gitleaks: ${data.length} nálezů`);
  return { section: "gitleaks", ran_ok: true, status: data.length ? "FAIL" : "PASS", reason: data.length ? `${data.length} tajemství` : null, findings: data.length, open: data.length, lines };
}

function bandit(data) {
  if (!data || !Array.isArray(data.results) || !data.metrics || !data.metrics._totals) return noData("bandit", "chybí results / metrics");
  if (!(data.metrics._totals.loc > 0)) return noData("bandit", "0 analyzovaných řádků");
  if (Array.isArray(data.errors) && data.errors.length) return noData("bandit", `${data.errors.length} souborů nešlo analyzovat`);
  const by = {}; let hard = 0; const lines = [];
  for (const r of data.results) {
    const k = `${r.issue_severity}/${r.issue_confidence}`; by[k] = (by[k] || 0) + 1;
    if (r.issue_severity === "HIGH" && r.issue_confidence === "HIGH") hard++;
    if (r.issue_severity !== "LOW") lines.push(`[scan]   ${k} ${r.test_id} ${String(r.filename).replace("/src/", "backend/")}:${r.line_number} ${String(r.issue_text).slice(0, 90)}`);
  }
  lines.push(`[scan]   bandit (závažnost/jistota): ${JSON.stringify(by)}`);
  return { section: "bandit", ran_ok: true, status: hard ? "FAIL" : "PASS", reason: hard ? `${hard} HIGH/HIGH` : null, findings: data.results.length, open: hard, lines };
}

export function evaluate(section, { output, exitCode, allowlist = "" }) {
  if (!(section in OK_EXIT)) throw new Error(`neznámá sekce ${section}`);
  const code = Number(exitCode);
  if (!Number.isInteger(code) || !OK_EXIT[section].includes(code)) return noData(section, `nástroj skončil kódem ${exitCode}`);
  const { data, error } = json(section, output); if (error) return error;
  if (section === "pip-audit") return pipAudit(data, parseAllowlist(allowlist));
  if (section === "npm-audit") return npmAudit(data);
  if (section === "gitleaks") return gitleaks(data);
  return bandit(data);
}

export function combine(results, expected = Object.keys(OK_EXIT)) {
  const missing = expected.filter((s) => !results.some((r) => r.section === s));
  const all = [...results, ...missing.map((s) => noData(s, "sekce neproběhla"))];
  const noDataCount = all.filter((r) => !r.ran_ok).length, failed = all.filter((r) => r.status !== "PASS").length;
  return { verdict: failed ? "FAIL" : "PASS", exit: noDataCount ? 2 : failed ? 1 : 0, sections: all.map(({ lines, ...r }) => r) };
}

const isCli = (() => { try { return fileURLToPath(import.meta.url) === fs.realpathSync(process.argv[1]); } catch { return false; } })();
if (isCli) {
  const [section, file, exitCode, allowFile] = process.argv.slice(2);
  const read = (f) => { try { return fs.readFileSync(f, "utf8"); } catch { return null; } };
  const result = evaluate(section, { output: read(file), exitCode, allowlist: allowFile ? read(allowFile) || "" : "" });
  for (const line of result.lines) console.log(line);
  const { lines, ...status } = result;
  console.log(`[scan-status] ${JSON.stringify(status)}`);
  process.exit(result.status === "PASS" ? 0 : result.ran_ok ? 1 : 2);
}
