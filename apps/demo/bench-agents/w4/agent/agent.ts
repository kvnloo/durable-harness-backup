/// <reference types="eve/workflow-modules" />
import { defineAgent } from 'eve';
import { getStepMetadata } from 'workflow';
import { createHostedBenchFixtureModel } from '../../../lib/bench-fixture-agent';

/**
 * Phase 0 control `W4`: hosted Workflow Eve with `modelCallsPerStep: 4`
 * (batches up to 4 model calls per durable Workflow step) and the fail-closed
 * HTTPS model fixture.
 */
export default defineAgent({
  model: createHostedBenchFixtureModel('W4', () => getStepMetadata()),
  modelContextWindowTokens: 200_000,
  reasoning: 'none',
  defaultTools: false,
  tool: false,
  experimental: {
    workflow: {
      modelCallsPerStep: 4,
    },
  },
});
