# Vercel Container Runtime image for Phase 0 PR 2 Node Actor (N).
# Build context must be the monorepo root (`vercel-labs/durable-harness`).
FROM node:22-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && corepack enable

WORKDIR /app

COPY package.json pnpm-lock.yaml pnpm-workspace.yaml tsconfig.base.json ./
COPY packages/bench/package.json ./packages/bench/package.json
COPY packages/durable-harness/package.json ./packages/durable-harness/package.json
COPY packages/harness-world/package.json ./packages/harness-world/package.json
COPY apps/node-actor/package.json ./apps/node-actor/package.json

RUN pnpm install --frozen-lockfile --filter durable-harness-node-actor...

COPY packages/bench/src ./packages/bench/src
COPY packages/durable-harness ./packages/durable-harness
COPY packages/harness-world ./packages/harness-world
COPY apps/node-actor ./apps/node-actor

ENV HOST=0.0.0.0
ENV PORT=8080
EXPOSE 8080

ENTRYPOINT ["node", "apps/node-actor/server.mjs"]
