import { createFixtureLanguageModel } from 'harness-world-bench/fixture-model';

export const BENCH_AGENT_INSTRUCTIONS =
  'You are a deterministic benchmark agent. Follow the benchmark fixture instructions and tool calls.';

/**
 * Resolves the allowlisted HTTPS model fixture configuration at runtime for
 * hosted Workflow controls (`W1`, `W4`). Fails closed if no allowlisted HTTPS
 * fixture origin is available — never falls back to AI Gateway or paid models.
 */
export function createHostedBenchFixtureModel(
  lane: 'W1' | 'W4',
  getStepMetadata?: () => { readonly stepId: string; readonly attempt: number } | undefined
) {
  return createFixtureLanguageModel({
    lane,
    allowLocalHttp: process.env.BENCH_ALLOW_LOCAL_HTTP === '1',
    getStepMetadata,
    fixtureUrl: () => {
      if (process.env.BENCH_FIXTURE_URL) return process.env.BENCH_FIXTURE_URL;
      if (process.env.VERCEL_URL) return `https://${process.env.VERCEL_URL}/api/bench/fixture/model`;
      if (process.env.BENCH_ALLOW_LOCAL_HTTP === '1' && process.env.BENCH_LOCAL_FIXTURE_URL) {
        return process.env.BENCH_LOCAL_FIXTURE_URL;
      }
      return undefined;
    },
    allowedOrigins: () => {
      const origins: string[] = [];
      if (process.env.BENCH_FIXTURE_ALLOWED_ORIGINS) {
        origins.push(...process.env.BENCH_FIXTURE_ALLOWED_ORIGINS.split(',').map((s) => s.trim()).filter(Boolean));
      }
      if (process.env.VERCEL_URL) origins.push(`https://${process.env.VERCEL_URL}`);
      if (process.env.VERCEL_BRANCH_URL) origins.push(`https://${process.env.VERCEL_BRANCH_URL}`);
      if (process.env.BENCH_ALLOW_LOCAL_HTTP === '1' && process.env.BENCH_LOCAL_FIXTURE_URL) {
        try {
          origins.push(new URL(process.env.BENCH_LOCAL_FIXTURE_URL).origin);
        } catch {}
      }
      return origins;
    },
    fixtureToken: () => process.env.BENCH_FIXTURE_TOKEN || undefined,
    headers: (): Record<string, string> => {
      const bypass = process.env.VERCEL_AUTOMATION_BYPASS_SECRET;
      return bypass ? { 'x-vercel-protection-bypass': bypass } : {};
    },
  });
}
