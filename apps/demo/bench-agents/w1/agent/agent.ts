/// <reference types="eve/workflow-modules" />
import { defineAgent } from 'eve';
import { getStepMetadata } from 'workflow';
import { createHostedBenchFixtureModel } from '../../../lib/bench-fixture-agent';

/**
 * Phase 0 control `W1`: hosted Workflow Eve with `modelCallsPerStep` omitted
 * (default 1 model call per durable Workflow step) and the fail-closed HTTPS
 * model fixture.
 */
export default defineAgent({
  model: createHostedBenchFixtureModel('W1', () => getStepMetadata()),
  modelContextWindowTokens: 200_000,
  reasoning: 'none',
  defaultTools: false,
  tool: false,
});
