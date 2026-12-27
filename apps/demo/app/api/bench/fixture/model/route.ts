import { handleFixtureModelRequest } from 'harness-world-bench/fixture-contract';

export const runtime = 'nodejs';
export const dynamic = 'force-dynamic';
export const maxDuration = 60;

/**
 * Allowlisted HTTPS model fixture endpoint (`durable-harness-fixture-v1`).
 *
 * Serves deterministic instant and paced (100 ms first frame / 250 ms last
 * frame) SSE streams for Phase 0 benchmarks (`L`, `W1`, `W4`, `N`, `T0`).
 * Never calls any paid live model. Fails closed on missing protocol header
 * or mismatched `BENCH_FIXTURE_TOKEN` when configured.
 */
export async function POST(req: Request): Promise<Response> {
  return handleFixtureModelRequest(req, {
    expectedToken: process.env.BENCH_FIXTURE_TOKEN || undefined,
    deploymentId: process.env.VERCEL_DEPLOYMENT_ID ?? null,
    region: process.env.VERCEL_REGION ?? null,
  });
}
