# `apps/node-actor` — Phase 0 PR 2 Strict Node Actor Container (`N`)

Node Actor container for Vercel Container Runtime (`iad1`) running `@eve/core` (`createToolLoopHarness`) and the matched fixed route (`T0` parity) with single-object private Vercel Blob durability.

## Endpoints

- `GET /healthz` (`x-bench-lane: N`, `x-bench-process-nonce`)
- `POST /actors/eve/sessions/:id/turns`, `POST /sessions/:id/turns` (`mode: "eve" | "fixed"`, `durable: true | false`)
- `POST /api/bench/n/eve/turn` (`@eve/core` lane)
- `POST /api/bench/n/fixed/turn`, `POST /api/bench/t0/turn` (matched fixed route for `T0` head-to-head)
- `POST /sessions/:id/steer` (concurrent steer admission while turn streams)
- `POST /sessions/:id/cancel` (delivery-checked + Blob-committed before signaling abort)
- `GET /sessions/:id/events?after=<cursor>` (reconnect replay by committed cursor)

## Environment Variables

- `HOST` (default `0.0.0.0`), `PORT` (default `8080`, injected by Vercel Container Runtime)
- `NODE_ACTOR_ROLE` (`worker` default, or `gateway` for affinity header overwrite + auth)
- `NODE_ACTOR_AUTH_TOKEN` (shared bearer / `x-node-actor-token` secret)
- `BENCH_FIXTURE_URL`, `BENCH_FIXTURE_ALLOWED_ORIGINS`, `BENCH_FIXTURE_TOKEN`, `BENCH_FIXTURE_ALLOW_LOCAL_HTTP`
- `VERCEL_AUTOMATION_BYPASS_SECRET` (forwarded as `x-vercel-protection-bypass` to protected fixture previews)
- `BLOB_READ_WRITE_TOKEN`, `BLOB_STORE_ID`, `VERCEL_BLOB_API_URL`, `NODE_ACTOR_BLOB_PREFIX`, `NODE_ACTOR_DURABLE`

## Local Proof

```bash
node scripts/bench.mjs --fixture-only --matrix node-safety --n 20
```

## Deploying to Vercel Container Runtime (`iad1`)

```bash
vercel link --yes --project durable-harness-node-actor && \
vercel blob create-store durable-harness-node-actor --access private && \
vercel deploy --local-config apps/node-actor/vercel.json
```
