#!/usr/bin/env bash
# 8A-2B-12A: bezpečnostní sken repozitáře — závislosti, tajemství (včetně historie gitu), statická analýza.
#   bash scripts/security_scan.sh            # výstupy: security-artifacts/ (necommituje se)
#
# Nástroje běží v jednorázových kontejnerech (na hostu stačí docker a git); nic se neinstaluje do image aplikace:
#   pip-audit (backend/requirements.txt), npm audit --omit=dev (frontend), gitleaks (celá historie), bandit (backend/app).
# KRITICKÝ nález = nenulový návratový kód:
#   * zranitelná Python závislost, která není v scripts/security_allowlist.txt (ID + zdůvodnění),
#   * npm zranitelnost závažnosti critical,
#   * jakékoli tajemství nalezené gitleaks (mimo .gitleaks.toml allowlist),
#   * bandit nález HIGH severity + HIGH confidence.
# FAIL-CLOSED (backlog 2026-10-21): každá sekce má explicitní ran_ok (scripts/security_scan_eval.mjs). Nástroj, který
# neběžel, skončil neočekávaným kódem, vrátil prázdný / nečitelný výstup, výstup bez očekávané struktury nebo chybu
# sítě / registry, je FAIL „no data“ — nikdy „0 nálezů“. Návratový kód: 0 PASS, 1 nálezy, 2 některá sekce bez dat.
# Ostatní nálezy se vypíšou a řeší podle DEVELOPMENT/SECURITY.md.
# Test: SECURITY_SCAN_FAKE_DIR=<dir> místo nástrojů použije <dir>/<sekce>.out a <dir>/<sekce>.rc (scripts/tests).
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
REPO="$(pwd -W 2>/dev/null || pwd)"
GITDIR="$(cd "$(git rev-parse --git-common-dir)" && { pwd -W 2>/dev/null || pwd; })"
OUT="${SECURITY_SCAN_OUT:-security-artifacts}"; mkdir -p "$OUT"
ALLOW="scripts/security_allowlist.txt"
FAKE="${SECURITY_SCAN_FAKE_DIR:-}"
say() { echo "[scan] $*"; }
statuses=()

# run_section <sekce> <soubor výstupu> <příkaz...>: starý výstup se smaže PŘED během (nikdy se nečte výsledek minulého
# skenu), příkaz zapíše výstup, jeho kód se předá vyhodnocení spolu s výstupem.
run_section() {
  local section=$1 file=$2; shift 2
  rm -f "$file"
  local rc
  if [ -n "$FAKE" ]; then
    if [ -f "$FAKE/$section.out" ]; then cp "$FAKE/$section.out" "$file"; fi
    rc=$(cat "$FAKE/$section.rc" 2>/dev/null || echo 0)
  else
    "$@"; rc=$?
  fi
  local result
  result="$(node scripts/security_scan_eval.mjs "$section" "$file" "$rc" "$ALLOW")"
  printf '%s\n' "$result" | grep -v '^\[scan-status\] '
  local status; status="$(printf '%s\n' "$result" | grep '^\[scan-status\] ' | tail -1 | cut -d' ' -f2-)"
  [ -n "$status" ] || status="{\"section\":\"$section\",\"ran_ok\":false,\"status\":\"FAIL\",\"reason\":\"no data: vyhodnocení selhalo\"}"
  statuses+=("$status")
  say "  $section: $(node -e 'const s=JSON.parse(process.argv[1]);console.log(`ran_ok=${s.ran_ok} ${s.status}${s.reason?" ("+s.reason+")":""}`)' "$status")"
}

pip_audit() {
  docker run --rm -v "$REPO/backend:/src:ro" python:3.12-slim sh -c \
    "pip install -q --disable-pip-version-check pip-audit >/dev/null 2>&1; pip-audit -r /src/requirements.txt -f json --progress-spinner off 2>/dev/null" > "$OUT/pip-audit.json"
}
npm_audit() {
  docker run --rm -v "$REPO/frontend:/app:ro" -w /app node:20-alpine npm audit --omit=dev --json > "$OUT/npm-audit.json" 2>/dev/null
}
gitleaks() {
  docker run --rm -v "$GITDIR/..:/repo:ro" -v "$REPO/$OUT:/out" -v "$REPO/.gitleaks.toml:/cfg/gitleaks.toml:ro" zricethezav/gitleaks:latest detect --source /repo --config /cfg/gitleaks.toml \
    --report-format json --report-path /out/gitleaks.json --redact --no-banner --exit-code 0 >/dev/null 2>&1
}
bandit() {
  docker run --rm -v "$REPO/backend:/src:ro" python:3.12-slim sh -c \
    "pip install -q --disable-pip-version-check bandit >/dev/null 2>&1; bandit -q -r /src/app -f json 2>/dev/null" > "$OUT/bandit.json"
}

say "1/4 pip-audit (backend/requirements.txt)"
run_section pip-audit "$OUT/pip-audit.json" pip_audit
say "2/4 npm audit --omit=dev (frontend)"
run_section npm-audit "$OUT/npm-audit.json" npm_audit
say "3/4 gitleaks (pracovní strom + celá historie)"
run_section gitleaks "$OUT/gitleaks.json" gitleaks
say "4/4 bandit (backend/app)"
run_section bandit "$OUT/bandit.json" bandit

summary="$(node --input-type=module -e '
import { combine } from "./scripts/security_scan_eval.mjs";
const r = combine(process.argv.slice(1).map((s) => JSON.parse(s)));
console.log(JSON.stringify(r));' "${statuses[@]}")"
[ -n "$summary" ] || summary='{"verdict":"FAIL","exit":2,"sections":[]}'
printf '%s\n' "$summary" > "$OUT/summary.json"
node -e '
const r=JSON.parse(process.argv[1]);for(const s of r.sections)console.log(`[scan]   ${s.section.padEnd(9)} ran_ok=${s.ran_ok} ${s.status}${s.reason?" — "+s.reason:""}`);
const nd=r.sections.filter(s=>!s.ran_ok).map(s=>s.section);
console.log(r.verdict==="PASS"?"[scan] VÝSLEDEK: PASS — 0 kritických nálezů, všechny sekce s daty":`[scan] VÝSLEDEK: FAIL${nd.length?" — bez dat: "+nd.join(", "):""}${r.sections.some(s=>s.ran_ok&&s.status!=="PASS")?" — kritické nálezy (viz výše)":""}`)' "$summary"
exit "$(node -e 'console.log(JSON.parse(process.argv[1]).exit)' "$summary" 2>/dev/null || echo 2)"
