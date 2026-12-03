#!/usr/bin/env bash
# 8A-2B-12A: SBOM (CycloneDX JSON) pro backend i frontend. Výstup: security-artifacts/sbom/ (necommituje se).
#   bash scripts/sbom.sh
# Backend: skutečně nainstalované balíčky produkčních závislostí (včetně tranzitivních) v čistém kontejneru.
# Frontend: produkční závislosti podle package-lock.json (bez devDependencies).
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
REPO="$(pwd -W 2>/dev/null || pwd)"
OUT="security-artifacts/sbom"; mkdir -p "$OUT"
echo "[sbom] backend (requirements.txt -> prostředí -> CycloneDX)"
docker run --rm -v "$REPO/backend/requirements.txt:/src/requirements.txt:ro" -v "$REPO/$OUT:/out" python:3.12-slim sh -c \
  "python -m venv /venv && /venv/bin/pip install -q --disable-pip-version-check -r /src/requirements.txt >/dev/null 2>&1 \
   && pip install -q --disable-pip-version-check cyclonedx-bom >/dev/null 2>&1 \
   && cyclonedx-py environment /venv --of JSON -o /out/sbom-backend.cdx.json"
echo "[sbom] frontend (package-lock.json, bez devDependencies)"
docker run --rm -v "$REPO/frontend:/app:ro" -v "$REPO/$OUT:/out" -w /app node:20-alpine sh -c \
  "npx -y @cyclonedx/cyclonedx-npm --package-lock-only --omit dev --output-format JSON --output-file /out/sbom-frontend.cdx.json >/dev/null 2>&1"
for file in sbom-backend.cdx.json sbom-frontend.cdx.json; do
  node -e 'const d=JSON.parse(require("fs").readFileSync(process.argv[1],"utf8"));console.log("[sbom] "+process.argv[1]+": "+d.bomFormat+" "+d.specVersion+", komponent: "+(d.components||[]).length)' "$OUT/$file"
done
