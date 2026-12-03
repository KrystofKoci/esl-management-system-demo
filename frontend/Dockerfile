# syntax=docker/dockerfile:1
# DEPLOY-2: dva targety ze STEJNÉHO Dockerfile.
#   dev  — docker-compose.yml (bind mount ./frontend, next dev) — chování beze změny
#   prod — docker-compose.prod.yml (npm ci z package-lock.json, next build standalone,
#          non-root; .next vzniká JEN uvnitř image, host/dev .next se nikdy nepoužije)

# Pin base image (ticket Next.js 15.5.28): node 22.23.3, digest = base dosavadních DEV / bench frontend image.
# ---------------------------------------------------------------- dev
FROM node:22.23.3-slim@sha256:43ac6c60b8f89723f746e8a92ce91abd5017e627ce1ddfe4238355d3a30b772c AS dev
WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm install
COPY . .
EXPOSE 3000
CMD ["npm", "run", "dev"]

# ---------------------------------------------------------------- prod: deps (deterministicky)
FROM node:22.23.3-slim@sha256:43ac6c60b8f89723f746e8a92ce91abd5017e627ce1ddfe4238355d3a30b772c AS prod-deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund

# ---------------------------------------------------------------- prod: build
FROM node:22.23.3-slim@sha256:43ac6c60b8f89723f746e8a92ce91abd5017e627ce1ddfe4238355d3a30b772c AS prod-build
WORKDIR /app
ENV NEXT_TELEMETRY_DISABLED=1
# Build-time. Nenastaveno/prázdné = same-origin relativní /api přes reverse proxy (viz src/lib/api.ts).
ARG NEXT_PUBLIC_API_BASE_URL=""
ENV NEXT_PUBLIC_API_BASE_URL=${NEXT_PUBLIC_API_BASE_URL}
COPY --from=prod-deps /app/node_modules ./node_modules
COPY . .
RUN npm run build

# ---------------------------------------------------------------- prod: runtime
FROM node:22.23.3-slim@sha256:43ac6c60b8f89723f746e8a92ce91abd5017e627ce1ddfe4238355d3a30b772c AS prod
WORKDIR /app
ENV NODE_ENV=production \
    NEXT_TELEMETRY_DISABLED=1 \
    PORT=3000 \
    HOSTNAME=0.0.0.0
COPY --from=prod-build --chown=node:node /app/.next/standalone ./
COPY --from=prod-build --chown=node:node /app/.next/static ./.next/static
USER node
EXPOSE 3000
CMD ["node", "server.js"]
