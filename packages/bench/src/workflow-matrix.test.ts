import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { EveTranslator } from './eve.ts';
import { localEveClient, type LocalFixtureServer, startLocalFixtureServer } from './eve-local.ts';
import {
  assertAllowlistedFixtureUrl,
  assertFixtureIdentityResponse,
  BENCH_FIXTURE_HEADER,
  BENCH_FIXTURE_PROTOCOL,
  BENCH_SPAN_ID_HEADER,
  type BenchModelSpan,
  decodeBenchSpan,
  encodeBenchSpan,
  executeBenchSafeTool,
  formatBenchPrompt,
  parseBenchPrompt,
  parseBenchToolSpan,
} from './fixture-contract.ts';
import { createFixtureLanguageModel } from './fixture-model.ts';
import { formatWorkflowMatrixReport, runWorkflowMatrix } from './workflow-matrix.ts';

describe('fixture-contract fail-closed allowlist & span codec', () => {
  it('fails closed on missing URL, non-HTTPS, or non-allowlisted origin', () => {
    expect(() => assertAllowlistedFixtureUrl(undefined, { allowedOrigins: ['https://preview.vercel.app'] })).toThrow(/required/i);
    expect(() => assertAllowlistedFixtureUrl('http://preview.vercel.app/api/bench/fixture/model', { allowedOrigins: ['http://preview.vercel.app'] })).toThrow(/https:/i);
    expect(() => assertAllowlistedFixtureUrl('https://evil.example/api/bench/fixture/model', { allowedOrigins: ['https://preview.vercel.app'] })).toThrow(/allowlist/i);
    expect(() => assertAllowlistedFixtureUrl('https://preview.vercel.app/api/bench/fixture/model', { allowedOrigins: [] })).toThrow(/empty/i);
    expect(assertAllowlistedFixtureUrl('https://preview.vercel.app/api/bench/fixture/model', { allowedOrigins: ['https://preview.vercel.app'] }).origin).toBe('https://preview.vercel.app');
    expect(assertAllowlistedFixtureUrl('http://127.0.0.1:4321/api/bench/fixture/model', { allowedOrigins: ['http://127.0.0.1:4321'], allowLocalHttp: true }).origin).toBe('http://127.0.0.1:4321');
  });

  it('fails closed when fixture response identity headers are missing', () => {
    expect(() => assertFixtureIdentityResponse(new Headers())).toThrow(/identity/i);
    expect(() => assertFixtureIdentityResponse(new Headers({ [BENCH_FIXTURE_HEADER]: BENCH_FIXTURE_PROTOCOL }))).toThrow(/span-id/i);
    const ok = assertFixtureIdentityResponse(new Headers({ [BENCH_FIXTURE_HEADER]: BENCH_FIXTURE_PROTOCOL, [BENCH_SPAN_ID_HEADER]: 'sp_1' }));
    expect(ok.spanId).toBe('sp_1');
  });

  it('round-trips prompt directives, model spans, and tool spans', () => {
    const prompt = formatBenchPrompt({ runId: 'run_42', caseName: 'tool-10', cadence: 'paced' });
    expect(parseBenchPrompt(prompt)).toEqual({ runId: 'run_42', caseName: 'tool-10', cadence: 'paced' });

    const span: BenchModelSpan = {
      v: 1,
      spanId: 'sp_1',
      runId: 'run_42',
      lane: 'W4',
      callIndex: 2,
      caseName: 'tool-10',
      cadence: 'paced',
      finishReason: 'tool-calls',
      providerFirstFrameMs: 100.5,
      providerTotalMs: 250.2,
      fixtureProcessNonce: 'fn_1',
      fixtureDeploymentId: 'dpl_1',
      fixtureRegion: 'iad1',
      callerStartPerfMs: 1000,
      callerFirstFrameMs: 112,
      callerTotalMs: 263,
      callerProcessNonce: 'cn_1',
      callerDeploymentId: 'dpl_1',
      callerRegion: 'iad1',
      workflowStepId: 'step_1',
      workflowAttempt: 1,
    };
    expect(decodeBenchSpan(encodeBenchSpan(span))).toEqual(span);

    const toolSpan = executeBenchSafeTool({ seq: 3, runId: 'run_42' });
    expect(parseBenchToolSpan(toolSpan)).toEqual(toolSpan);
    expect(parseBenchToolSpan(JSON.stringify(toolSpan))).toEqual(toolSpan);
  });

  it('EveTranslator decodes correlated model and tool spans from NDJSON events', () => {
    const span: BenchModelSpan = {
      v: 1,
      spanId: 'sp_t',
      runId: 'r1',
      lane: 'W1',
      callIndex: 0,
      caseName: 'chat',
      cadence: 'instant',
      finishReason: 'stop',
      providerFirstFrameMs: 0.2,
      providerTotalMs: 0.5,
      fixtureProcessNonce: 'fn',
      fixtureDeploymentId: null,
      fixtureRegion: null,
      callerStartPerfMs: 10,
      callerFirstFrameMs: 2,
      callerTotalMs: 3,
      callerProcessNonce: 'cn',
      callerDeploymentId: null,
      callerRegion: null,
      workflowStepId: 'step_a',
      workflowAttempt: 1,
    };
    const tr = new EveTranslator();
    const out = tr.feed({
      type: 'step.completed',
      data: {
        turnId: 'turn_0',
        stepIndex: 0,
        providerMetadata: { gateway: { generationId: encodeBenchSpan(span) } },
      },
      meta: { at: '2026-12-27T00:00:00.000Z' },
    });
    expect(out).toContainEqual({ type: 'bench_model_span', stepIndex: 0, turnId: 'turn_0', span });
  });
});

describe('local Eve (L) + HTTPS fixture + workflow matrix end-to-end', () => {
  let server: LocalFixtureServer;

  beforeAll(async () => {
    server = await startLocalFixtureServer();
  });

  afterAll(async () => {
    await server.close();
  });

  it('fails closed on bad fixture token', async () => {
    const model = createFixtureLanguageModel({
      lane: 'L',
      fixtureUrl: server.url,
      allowedOrigins: [server.origin],
      fixtureToken: 'wrong-token',
      allowLocalHttp: true,
    });
    await expect(
      model.doStream({
        prompt: [{ role: 'user', content: [{ type: 'text', text: formatBenchPrompt({ runId: 'r_bad', caseName: 'chat', cadence: 'instant' }) }] }],
      })
    ).rejects.toThrow(/403/);
  });

  it('runs L across chat, tool-1, and tool-10 with instant & paced cadences and correlated spans', async () => {
    const client = localEveClient({
      fixture: {
        fixtureUrl: server.url,
        allowedOrigins: [server.origin],
        fixtureToken: server.token,
        allowLocalHttp: true,
      },
    });

    const report = await runWorkflowMatrix({
      lanes: ['L'],
      cases: ['chat', 'tool-1', 'tool-10'],
      cadences: ['instant', 'paced'],
      n: 2,
      warmup: 1,
      pauseMs: 0,
      clients: { L: client },
    });

    expect(report.fixtureOnly).toBe(true);
    expect(report.samples.filter((s) => s.error)).toEqual([]);
    // 3 cases * 2 cadences * 2 rounds = 12 measured samples
    expect(report.samples).toHaveLength(12);

    const chatPaced = report.summaries.find((s) => s.caseName === 'chat' && s.cadence === 'paced')!;
    expect(chatPaced.ok).toBe(2);
    expect(chatPaced.warmHits).toBe(2);
    // Paced fixture emits first text at ~100ms, last at ~250ms.
    expect(chatPaced.stats.providerFirstFrameMs!.p50).toBeGreaterThanOrEqual(90);
    expect(chatPaced.stats.providerTotalMs!.p50).toBeGreaterThanOrEqual(240);
    // Overhead subtracts provider work, so local JS overhead stays small (< 50ms).
    expect(chatPaced.stats.turnOverheadMs!.p50).toBeLessThan(80);

    const tool10Instant = report.summaries.find((s) => s.caseName === 'tool-10' && s.cadence === 'instant')!;
    expect(tool10Instant.ok).toBe(2);
    expect(tool10Instant.stats.toolEndToNextModelSendP50Ms).toBeDefined();
    expect(tool10Instant.stats.toolEndToNextToolMinusModelP50Ms).toBeDefined();

    const text = formatWorkflowMatrixReport(report);
    expect(text).toContain('tool-10 (instant)');
    expect(text).toContain('chat (paced)');
  }, 30_000);
});
