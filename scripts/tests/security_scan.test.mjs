// security_scan fail-closed (backlog 2026-10-21): node --test scripts/tests/security_scan.test.mjs
// Jednotkově scripts/security_scan_eval.mjs, integračně celý scripts/security_scan.sh s podvrženými výstupy nástrojů
// (SECURITY_SCAN_FAKE_DIR — žádný docker, žádná síť).
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { combine, evaluate } from "../security_scan_eval.mjs";

const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const OK = {
  "pip-audit": JSON.stringify({ dependencies: [{ name: "pillow", version: "13.0.0", vulns: [] }, { name: "fastapi", version: "0.143.0", vulns: [] }], fixes: [] }),
  "npm-audit": JSON.stringify({ auditReportVersion: 2, vulnerabilities: {}, metadata: {
    vulnerabilities: { info: 0, low: 0, moderate: 0, high: 0, critical: 0, total: 0 }, dependencies: { prod: 20, total: 20 } } }),
  gitleaks: "[]\n",
  bandit: JSON.stringify({ errors: [], results: [], metrics: { _totals: { loc: 31904 } } }),
};
// Skutečný výstup npm audit 2026-10-23 (běh 2 skenu Pillow 13) a 2026-10-21 (registry 400).
const NPM_ENOTFOUND = JSON.stringify({ message: "request to https://registry.npmjs.org/-/npm/v1/security/audits/quick failed, reason: getaddrinfo ENOTFOUND registry.npmjs.org", error: { summary: "", detail: "" } });
const NPM_RETIRED = JSON.stringify({ message: "400 Bad Request - POST https://registry.npmjs.org/-/npm/v1/security/audits/quick - endpoint is being retired", error: { code: "E400" } });

const noData = (r) => { assert.equal(r.ran_ok, false); assert.equal(r.status, "FAIL"); assert.match(r.reason, /^no data/); };

test("npm: ENOTFOUND -> FAIL no data", () => noData(evaluate("npm-audit", { output: NPM_ENOTFOUND, exitCode: 1 })));
test("npm: registry 400 (endpoint retired) -> FAIL no data", () => noData(evaluate("npm-audit", { output: NPM_RETIRED, exitCode: 1 })));
test("npm: {} -> FAIL no data, nikdy PASS", () => noData(evaluate("npm-audit", { output: "{}", exitCode: 0 })));
test("pip-audit: prázdný výstup -> FAIL no data", () => noData(evaluate("pip-audit", { output: "", exitCode: 0 })));
test("pip-audit: nástroj se nenainstaloval (127) -> FAIL no data", () => noData(evaluate("pip-audit", { output: "", exitCode: 127 })));
test("pip-audit: 0 závislostí -> FAIL no data", () => noData(evaluate("pip-audit", { output: '{"dependencies": []}', exitCode: 0 })));
test("gitleaks: report chybí -> FAIL no data", () => noData(evaluate("gitleaks", { output: null, exitCode: 0 })));
test("gitleaks: nástroj selhal (exit 125, image nejde stáhnout) -> FAIL no data", () => noData(evaluate("gitleaks", { output: "[]", exitCode: 125 })));
test("bandit: neplatný JSON -> FAIL no data", () => noData(evaluate("bandit", { output: "Traceback (most recent call last)", exitCode: 1 })));
test("bandit: chyby analýzy souborů -> FAIL no data", () => noData(evaluate("bandit", {
  output: JSON.stringify({ errors: [{ filename: "/src/app/x.py", reason: "syntax error" }], results: [], metrics: { _totals: { loc: 10 } } }), exitCode: 1 })));

test("všechny nástroje OK, 0 nálezů -> PASS (exit 0)", () => {
  const results = Object.entries(OK).map(([section, output]) => evaluate(section, { output, exitCode: 0 }));
  for (const r of results) assert.deepEqual([r.ran_ok, r.status], [true, "PASS"], r.section);
  assert.deepEqual([combine(results).verdict, combine(results).exit], ["PASS", 0]);
});

test("nález mimo allowlist = FAIL s daty (exit 1); v allowlistu = PASS", () => {
  const vuln = JSON.stringify({ dependencies: [{ name: "pillow", version: "10.4.0", vulns: [{ id: "PYSEC-1", aliases: ["CVE-1"], fix_versions: ["13.0.0"] }] }] });
  const open = evaluate("pip-audit", { output: vuln, exitCode: 1, allowlist: "" });
  assert.deepEqual([open.ran_ok, open.status, open.open], [true, "FAIL", 1]);
  assert.equal(evaluate("pip-audit", { output: vuln, exitCode: 1, allowlist: "CVE-1  # zdůvodnění\n" }).status, "PASS");
  const others = ["npm-audit", "gitleaks", "bandit"].map((s) => evaluate(s, { output: OK[s], exitCode: 0 }));
  assert.equal(combine([open, ...others]).exit, 1);
});

test("chybějící sekce = FAIL no data; bez dat má přednost před nálezy (exit 2)", () => {
  const r = combine([evaluate("gitleaks", { output: OK.gitleaks, exitCode: 0 })]);
  assert.deepEqual([r.verdict, r.exit], ["FAIL", 2]);
  assert.equal(r.sections.filter((s) => !s.ran_ok).length, 3);
});

function scan(overrides) {
  const fake = fs.mkdtempSync(path.join(os.tmpdir(), "scan-fake-")), out = fs.mkdtempSync(path.join(os.tmpdir(), "scan-out-"));
  for (const [section, output] of Object.entries({ ...OK, ...overrides })) {
    if (output && typeof output === "object") { if (output.out !== undefined) fs.writeFileSync(path.join(fake, `${section}.out`), output.out); fs.writeFileSync(path.join(fake, `${section}.rc`), String(output.rc)); }
    else fs.writeFileSync(path.join(fake, `${section}.out`), output);
  }
  fs.writeFileSync(path.join(out, "gitleaks.json"), "[]");          // starý výsledek z minulého skenu se nesmí přečíst
  const run = spawnSync("bash", ["scripts/security_scan.sh"], { cwd: REPO, encoding: "utf8",
    env: { ...process.env, SECURITY_SCAN_FAKE_DIR: fake, SECURITY_SCAN_OUT: path.relative(REPO, out).split(path.sep).join("/") } });
  return { code: run.status, text: run.stdout + run.stderr, summary: JSON.parse(fs.readFileSync(path.join(out, "summary.json"), "utf8")) };
}

test("security_scan.sh: vše OK -> exit 0, PASS", () => {
  const r = scan({}); assert.equal(r.code, 0, r.text); assert.match(r.text, /VÝSLEDEK: PASS/);
});
test("security_scan.sh: npm ENOTFOUND -> exit 2, FAIL bez dat npm-audit", () => {
  const r = scan({ "npm-audit": { out: NPM_ENOTFOUND, rc: 1 } }); assert.equal(r.code, 2, r.text);
  assert.match(r.text, /VÝSLEDEK: FAIL — bez dat: npm-audit/); assert.equal(r.summary.sections.find((s) => s.section === "npm-audit").ran_ok, false);
});
test("security_scan.sh: prázdný pip-audit -> exit 2, FAIL bez dat pip-audit", () => {
  const r = scan({ "pip-audit": { out: "", rc: 0 } }); assert.equal(r.code, 2, r.text); assert.match(r.text, /bez dat: pip-audit/);
});
test("security_scan.sh: gitleaks nezapsal report -> starý report se nečte, FAIL bez dat", () => {
  const r = scan({ gitleaks: { rc: 0 } }); assert.equal(r.code, 2, r.text); assert.match(r.text, /bez dat: gitleaks/);
});
