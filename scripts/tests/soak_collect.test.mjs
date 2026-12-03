// Sběrač soaku (backend/perf/soak/collect.sh): node --test scripts/tests/soak_collect.test.mjs
// Podvržený `docker` (scripts/tests/fixtures/soak_docker_stub.sh, v PATH) vrací pevné výstupy — žádný docker, žádný stack.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const slash = (p) => p.split(path.win32.sep).join("/");
const unix = (p) => slash(p).replace(/^([A-Za-z]):/, (_m, d) => `/${d.toLowerCase()}`);
const COLLECT = unix(path.join(REPO, "backend", "perf", "soak", "collect.sh"));
const STUB = fs.readFileSync(path.join(REPO, "scripts", "tests", "fixtures", "soak_docker_stub.sh"), "utf8");

function run(env = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "soak-collect-"));
  const bin = path.join(dir, "bin"), out = path.join(dir, "out"), harness = path.join(dir, "harness");
  for (const d of [bin, out, harness]) fs.mkdirSync(d);
  fs.writeFileSync(path.join(bin, "docker"), STUB, { mode: 0o755 });
  fs.writeFileSync(path.join(harness, "started_epoch.txt"), "1\n");
  fs.writeFileSync(path.join(out, ".collect"), "");
  const until = Math.floor(Date.now() / 1000) + 3600;
  const r = spawnSync("bash", ["-c", `PATH="${unix(bin)}:$PATH" bash "${COLLECT}" "${unix(out)}" ${until} "${unix(harness)}"`], {
    env: { ...process.env, SOAK_INTERVAL_S: "0", SOAK_MAX_SAMPLES: "4", SOAK_STARTUP_GRACE_S: "600", ...env }, encoding: "utf8" });
  const lines = (f) => fs.existsSync(path.join(out, f)) ? fs.readFileSync(path.join(out, f), "utf8").trim().split("\n").length : 0;
  return { r, out, lines };
}

test("4 vzorky: každý soubor se připisuje (ne přepisuje), kontrola po 3. vzorku projde", () => {
  const { r, out, lines } = run();
  assert.equal(r.status, 0, r.stderr);
  for (const f of ["pg-activity.psv", "pg-locks.psv", "pg-wal.psv", "pg-bgwriter.psv", "pg-xid.psv", "pg-tables.psv"]) assert.equal(lines(f), 4, f);
  assert.equal(lines("worker-proc.csv"), 5);
  assert.equal(lines("redis.csv"), 5);
  assert.equal(lines("docker-stats.csv"), 9);
  assert.ok(lines("pgss.psv") >= 1);
  assert.match(fs.readFileSync(path.join(out, "collector.log"), "utf8"), /kontrola po 3\. úplném vzorku: všechny výstupní soubory/);
  assert.equal(fs.existsSync(path.join(out, "COLLECT_FAILED")), false);
});

test("DB odpovídá, ale psql nic nezapíše -> po 3. vzorku konec s chybou (kód 3)", () => {
  const { r, out } = run({ STUB_EMPTY_PG: "1", SOAK_STARTUP_GRACE_S: "0" });
  assert.equal(r.status, 3);
  assert.ok(fs.existsSync(path.join(out, "COLLECT_FAILED")));
});

test("Redis vůbec neodpovídá -> žádný úplný vzorek, po uplynutí startovní lhůty konec s chybou", () => {
  const { r, out } = run({ STUB_NO_REDIS: "1", SOAK_STARTUP_GRACE_S: "0" });
  assert.equal(r.status, 3);
  assert.match(fs.readFileSync(path.join(out, "COLLECT_FAILED"), "utf8"), /úplných vzorků/);
});
