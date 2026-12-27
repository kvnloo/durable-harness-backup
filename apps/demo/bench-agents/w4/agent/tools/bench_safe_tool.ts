import { defineTool } from 'eve/tools';
import { executeBenchSafeTool } from 'harness-world-bench/fixture-contract';

export default defineTool({
  description: 'Deterministic safe benchmark tool with zero side effects.',
  inputSchema: {
    type: 'object',
    properties: {
      seq: { type: 'number' },
      runId: { type: 'string' },
    },
    required: ['seq', 'runId'],
    additionalProperties: false,
  },
  execute: async (input: { seq: number; runId: string }) => executeBenchSafeTool(input),
});
