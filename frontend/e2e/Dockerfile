# syntax=docker/dockerfile:1
# E2E-2: Playwright runner. Verze image == přesná verze @playwright/test v package.json (1.63.0).
FROM mcr.microsoft.com/playwright:v1.63.0-noble
WORKDIR /work
ENV NEXT_TELEMETRY_DISABLED=1 CI_E2E=1
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY tsconfig.json playwright.config.ts ./
COPY e2e ./e2e
# Typová kontrola E2E kódu už při buildu runneru.
RUN npx tsc -p e2e/tsconfig.json --noEmit
CMD ["npx", "playwright", "test"]
