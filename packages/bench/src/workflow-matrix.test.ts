import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { type EveClient, EveTranslator, eveClient } from './eve.ts';
import { localEveClient, type LocalFixtureServer, startLocalFixtureServer } from './eve-local.ts';
import {
  assertAllowlistedFixtureUrl,
  assertFixtureIdentityResponse,
  BENCH_FIXTURE_HEADER,
  BENCH_FIXTURE_PROTOCOL,
  BENCH_SPAN_ID_HEADER,
  type BenchLane,
  type BenchModelSpan,
  decodeBenchSpan,
  encodeBenchSpan,
  executeBenchSafeTool,
  expectedToolCount,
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

/** Synthetic EveClient for deterministic gate & step-retry unit tests. */
function makeSyntheticMatrixClient(opts: {
  lane: BenchLane;
  coldEverySample?: boolean;
  failCase?: 'tool-10';
  reconnectOk?: boolean;
  differentToolNonce?: boolean;
  hangStreamReady?: boolean;
  onLiveClose?: () => void;
  notReadyRetries?: number;
  stepMetaForCall?: (callIndex: number) => { stepId: string; attempt: number };
}): EveClient {
  let sessionSeq = 0;
  let nonceSeq = 0;
  const listenersBySession = new Map<string, Set<(e: any) => void>>();

  return {
    signalsReady: true,
    async start() {
      const id = `syn_${opts.lane}_${++sessionSeq}`;
      listenersBySession.set(id, new Set());
      return id;
    },
    async message() {
      return 'd_1';
    },
    async send(id, text) {
      const directive = parseBenchPrompt(text)!;
      const listeners = listenersBySession.get(id)!;
      const emit = (e: any) => {
        for (const fn of listeners) fn(e);
      };

      if (opts.failCase && directive.caseName === opts.failCase) {
        // Never emits output -> triggers timeout in runSingleSample.
        return {};
      }

      const tools = expectedToolCount(directive.caseName);
      const callerNonce = opts.coldEverySample ? `cold_${opts.lane}_${++nonceSeq}` : `warm_${opts.lane}_fixed`;

      queueMicrotask(() => {
        for (let i = 0; i < tools; i++) {
          const stepMeta = opts.stepMetaForCall?.(i) ?? { stepId: `step_${opts.lane}_${i}`, attempt: 1 };
          const span: BenchModelSpan = {
            v: 1,
            spanId: `sp_${directive.runId}_${i}`,
            runId: directive.runId,
            lane: opts.lane,
            callIndex: i,
            caseName: directive.caseName,
            cadence: directive.cadence,
            finishReason: 'tool-calls',
            providerFirstFrameMs: 0.2,
            providerTotalMs: 0.5,
            fixtureProcessNonce: 'fix_1',
            fixtureDeploymentId: 'dpl_test',
            fixtureRegion: 'iad1',
            callerStartPerfMs: 100 + i * 10,
            callerFirstFrameMs: 1,
            callerTotalMs: 2,
            callerProcessNonce: callerNonce,
            callerDeploymentId: 'dpl_test',
            callerRegion: 'iad1',
            workflowStepId: stepMeta.stepId,
            workflowAttempt: stepMeta.attempt,
          };
          emit({ type: 'tool_start', name: 'bench_safe_tool' });
          emit({ type: 'bench_model_span', stepIndex: i, turnId: 't0', span });
          emit({
            type: 'bench_tool_span',
            callId: `c_${i}`,
            tool: 'bench_safe_tool',
            span: {
              ok: true,
              seq: i,
              runId: directive.runId,
              checksum: '00000000',
              toolMs: 0.1,
              toolStartPerfMs: 105 + i * 10,
              toolEndPerfMs: 106 + i * 10,
              toolProcessNonce: opts.differentToolNonce ? `other_tool_proc_${i}` : callerNonce,
            },
          });
          emit({ type: 'tool_end', name: 'bench_safe_tool' });
        }

        const finalIdx = tools;
        const finalStep = opts.stepMetaForCall?.(finalIdx) ?? { stepId: `step_${opts.lane}_${finalIdx}`, attempt: 1 };
        const finalSpan: BenchModelSpan = {
          v: 1,
          spanId: `sp_${directive.runId}_${finalIdx}`,
          runId: directive.runId,
          lane: opts.lane,
          callIndex: finalIdx,
          caseName: directive.caseName,
          cadence: directive.cadence,
          finishReason: 'stop',
          providerFirstFrameMs: 0.2,
          providerTotalMs: 0.5,
          fixtureProcessNonce: 'fix_1',
          fixtureDeploymentId: 'dpl_test',
          fixtureRegion: 'iad1',
          callerStartPerfMs: 100 + finalIdx * 10,
          callerFirstFrameMs: 1,
          callerTotalMs: 2,
          callerProcessNonce: callerNonce,
          callerDeploymentId: 'dpl_test',
          callerRegion: 'iad1',
          workflowStepId: finalStep.stepId,
          workflowAttempt: finalStep.attempt,
        };
        emit({ type: 'text', text: 'bench-ok' });
        emit({ type: 'bench_model_span', stepIndex: finalIdx, turnId: 't0', span: finalSpan });
        emit({ type: 'mark', name: 'idle', t: performance.now(), proc: callerNonce, seq: finalIdx + 1 });
      });

      return opts.notReadyRetries ? { notReadyMs: 150, notReadyRetries: opts.notReadyRetries } : {};
    },
    async verifyReconnect() {
      return opts.reconnectOk ?? true;
    },
    live(id, onEvent, onReady) {
      const set = listenersBySession.get(id)!;
      set.add(onEvent);
      if (!opts.hangStreamReady) onReady?.();
      return () => {
        set.delete(onEvent);
        opts.onLiveClose?.();
      };
    },
  };
}

describe('workflow-matrix stopRule1 warm-evidence gating and W4 step-retry accounting', () => {
  it('reports insufficient_data and never recommends stopping for an all-cold cell', async () => {
    const report = await runWorkflowMatrix({
      lanes: ['L', 'W1'],
      cases: ['chat', 'tool-1', 'tool-10'],
      cadences: ['instant', 'paced'],
      n: 2,
      warmup: 1,
      pauseMs: 0,
      clients: {
        L: makeSyntheticMatrixClient({ lane: 'L' }),
        W1: makeSyntheticMatrixClient({ lane: 'W1', coldEverySample: true }),
      },
    });

    const w1Summary = report.summaries.find((s) => s.lane === 'W1' && s.caseName === 'chat' && s.cadence === 'instant')!;
    expect(w1Summary.ok).toBe(2);
    expect(w1Summary.warmHits).toBe(0);
    expect(Object.keys(w1Summary.warmStats)).toHaveLength(0);

    const w1Gate = report.stopRule1.find((g) => g.lane === 'W1')!;
    expect(w1Gate.status).toBe('insufficient_data');
    expect(w1Gate.meetsAllWarmTargets).toBe(false);
    expect(w1Gate.checks).toHaveLength(11);
    const warmChecks = w1Gate.checks.filter((c) => c.name !== 'durable reconnect recovery');
    expect(warmChecks).toHaveLength(10);
    expect(warmChecks.every((c) => c.status === 'insufficient_data' && !c.pass)).toBe(true);
  });

  it('reports insufficient_data instead of dropping tool-10 checks when every tool-10 sample times out', async () => {
    const report = await runWorkflowMatrix({
      lanes: ['L', 'W1'],
      cases: ['chat', 'tool-1', 'tool-10'],
      cadences: ['instant', 'paced'],
      n: 1,
      warmup: 1,
      pauseMs: 0,
      sampleTimeoutMs: 60,
      clients: {
        L: makeSyntheticMatrixClient({ lane: 'L' }),
        W1: makeSyntheticMatrixClient({ lane: 'W1', failCase: 'tool-10' }),
      },
    });

    const tool10Summary = report.summaries.find((s) => s.lane === 'W1' && s.caseName === 'tool-10' && s.cadence === 'instant')!;
    expect(tool10Summary.timeouts).toBe(1);
    expect(tool10Summary.warmHits).toBe(0);

    const w1Gate = report.stopRule1.find((g) => g.lane === 'W1')!;
    expect(w1Gate.meetsAllWarmTargets).toBe(false);
    expect(w1Gate.status).toBe('insufficient_data');
    const tool10Checks = w1Gate.checks.filter((c) => c.name.startsWith('tool-10/'));
    expect(tool10Checks).toHaveLength(6);
    expect(tool10Checks.every((c) => c.status === 'insufficient_data' && !c.pass)).toBe(true);
  });

  it('separates distinct step retries from replayed model calls for one 4-call W4 step on attempt 2', async () => {
    const report = await runWorkflowMatrix({
      lanes: ['W4'],
      cases: ['tool-10'],
      cadences: ['instant'],
      n: 1,
      warmup: 0,
      pauseMs: 0,
      clients: {
        W4: makeSyntheticMatrixClient({
          lane: 'W4',
          // Calls 0..3 ran in one 4-call W4 step on attempt 2; calls 4..7 and 8..10 ran on attempt 1.
          stepMetaForCall: (callIndex) => ({
            stepId: `step_batch_${Math.floor(callIndex / 4)}`,
            attempt: callIndex < 4 ? 2 : 1,
          }),
        }),
      },
    });

    const sample = report.samples[0]!;
    expect(sample.workflowSteps).toBe(3);
    expect(sample.retriedSteps).toBe(1);
    expect(sample.replayedModelCalls).toBe(4);
    expect(sample.stepRetryDetails).toEqual([
      { stepId: 'step_batch_0', maxAttempt: 2, callsInRetriedStep: 4 },
    ]);

    const summary = report.summaries[0]!;
    expect(summary.totalRetriedSteps).toBe(1);
    expect(summary.totalReplayedModelCalls).toBe(4);
  });

  it('distinguishes skipped vs failed reconnect verification and rejects both in stopRule1', async () => {
    const skippedReport = await runWorkflowMatrix({
      lanes: ['L', 'W1'],
      cases: ['chat', 'tool-1', 'tool-10'],
      cadences: ['instant', 'paced'],
      n: 1,
      warmup: 1,
      pauseMs: 0,
      verifyReconnect: false,
      clients: {
        L: makeSyntheticMatrixClient({ lane: 'L' }),
        W1: makeSyntheticMatrixClient({ lane: 'W1' }),
      },
    });
    const skippedSummary = skippedReport.summaries.find((s) => s.lane === 'W1' && s.caseName === 'chat' && s.cadence === 'instant')!;
    expect(skippedSummary.reconnectVerifiedCount).toBe(0);
    expect(skippedSummary.reconnectSkippedCount).toBe(1);
    expect(skippedSummary.reconnectFailedCount).toBe(0);
    expect(skippedReport.samples.every((s) => s.reconnectStatus === 'skipped' && !s.reconnectVerified)).toBe(true);
    const skippedGate = skippedReport.stopRule1.find((g) => g.lane === 'W1')!;
    const skippedRecovery = skippedGate.checks.find((c) => c.name === 'durable reconnect recovery')!;
    expect(skippedRecovery.status).toBe('insufficient_data');
    expect(skippedGate.meetsAllWarmTargets).toBe(false);

    const failedReport = await runWorkflowMatrix({
      lanes: ['L', 'W1'],
      cases: ['chat', 'tool-1', 'tool-10'],
      cadences: ['instant', 'paced'],
      n: 1,
      warmup: 1,
      pauseMs: 0,
      verifyReconnect: true,
      clients: {
        L: makeSyntheticMatrixClient({ lane: 'L' }),
        W1: makeSyntheticMatrixClient({ lane: 'W1', reconnectOk: false }),
      },
    });
    const failedGate = failedReport.stopRule1.find((g) => g.lane === 'W1')!;
    const failedRecovery = failedGate.checks.find((c) => c.name === 'durable reconnect recovery')!;
    expect(failedRecovery.status).toBe('fail');
    expect(failedGate.status).toBe('fail');
    expect(failedGate.meetsAllWarmTargets).toBe(false);
  });

  it('rejects stopRule1 when tool-to-model process nonces differ across all tool-10 gaps', async () => {
    const report = await runWorkflowMatrix({
      lanes: ['L', 'W1'],
      cases: ['chat', 'tool-1', 'tool-10'],
      cadences: ['instant', 'paced'],
      n: 1,
      warmup: 1,
      pauseMs: 0,
      clients: {
        L: makeSyntheticMatrixClient({ lane: 'L' }),
        W1: makeSyntheticMatrixClient({ lane: 'W1', differentToolNonce: true }),
      },
    });
    const w1Gate = report.stopRule1.find((g) => g.lane === 'W1')!;
    const nextModelChecks = w1Gate.checks.filter((c) => c.name.includes('tool-end to next-model'));
    expect(nextModelChecks).toHaveLength(4);
    expect(nextModelChecks.every((c) => c.status === 'insufficient_data' && !c.pass)).toBe(true);
    expect(w1Gate.meetsAllWarmTargets).toBe(false);
  });

  it('bounds stalled stream readiness with sampleTimeoutMs, closes live subscription, and records exact notReadyRetries', async () => {
    let closedCount = 0;
    const t0 = performance.now();
    const stalled = await runWorkflowMatrix({
      lanes: ['W1'],
      cases: ['chat'],
      cadences: ['instant'],
      n: 1,
      warmup: 0,
      pauseMs: 0,
      sampleTimeoutMs: 60,
      clients: {
        W1: makeSyntheticMatrixClient({
          lane: 'W1',
          hangStreamReady: true,
          onLiveClose: () => {
            closedCount++;
          },
        }),
      },
    });
    const elapsedMs = performance.now() - t0;
    expect(elapsedMs).toBeLessThan(1000);
    expect(closedCount).toBe(1);
    expect(stalled.samples[0]!.timedOut).toBe(true);

    const retried = await runWorkflowMatrix({
      lanes: ['W1'],
      cases: ['chat'],
      cadences: ['instant'],
      n: 1,
      warmup: 0,
      pauseMs: 0,
      clients: {
        W1: makeSyntheticMatrixClient({ lane: 'W1', notReadyRetries: 2 }),
      },
    });
    expect(retried.samples[0]!.retries).toBe(2);
    expect(retried.summaries[0]!.retries).toBe(2);

    // Direct eveClient test: two 409 session_not_ready responses record notReadyRetries === 2.
    let attempts = 0;
    const retryClient = eveClient({
      origin: 'https://eve.example',
      prefix: '/eve/bench-w1/v1',
      fetch: async () => {
        attempts++;
        if (attempts <= 2) {
          return new Response(JSON.stringify({ code: 'session_not_ready' }), { status: 409 });
        }
        return new Response(JSON.stringify({ deliveryId: 'del_ok' }), { status: 200 });
      },
    });
    const receipt = await retryClient.send('sess_1', 'hi', 'prompt');
    expect(attempts).toBe(3);
    expect(receipt.notReadyRetries).toBe(2);
  });

  it('rejects redirects and mismatched serverSpan identity in fixture-model, and resets toolResultsCount on new user turns', async () => {
    let seenRedirectOption: RequestRedirect | undefined;
    const redirectModel = createFixtureLanguageModel({
      lane: 'W1',
      fixtureUrl: 'https://fixture.example/api/bench/fixture/model',
      allowedOrigins: ['https://fixture.example'],
      fixtureToken: 'tok_secret',
      fetch: async (_input, init) => {
        seenRedirectOption = init?.redirect;
        throw new TypeError('redirect mode is set to error');
      },
    });
    await expect(
      redirectModel.doStream({
        prompt: [{ role: 'user', content: [{ type: 'text', text: formatBenchPrompt({ runId: 'r_redir', caseName: 'chat', cadence: 'instant' }) }] }],
      } as any)
    ).rejects.toThrow(/redirect/i);
    expect(seenRedirectOption).toBe('error');

    const spoofedModel = createFixtureLanguageModel({
      lane: 'W1',
      fixtureUrl: 'https://fixture.example/api/bench/fixture/model',
      allowedOrigins: ['https://fixture.example'],
      fixtureToken: 'tok_secret',
      fetch: async (_input, init) => {
        const reqBody = JSON.parse(String(init?.body ?? '{}'));
        return new Response(
          [
            `event: delta\ndata: ${JSON.stringify({ type: 'text-delta', delta: 'ok' })}\n\n`,
            `event: span\ndata: ${JSON.stringify({
              protocol: BENCH_FIXTURE_PROTOCOL,
              spanId: 'sp_wrong',
              runId: 'wrong_run',
              callIndex: 0,
              caseName: 'chat',
              cadence: 'instant',
              finishReason: 'stop',
              providerFirstFrameMs: 0.1,
              providerTotalMs: 0.2,
              fixtureProcessNonce: 'fix_1',
              fixtureDeploymentId: null,
              fixtureRegion: null,
            })}\n\n`,
          ].join(''),
          {
            status: 200,
            headers: {
              'content-type': 'text/event-stream',
              [BENCH_FIXTURE_HEADER]: BENCH_FIXTURE_PROTOCOL,
              [BENCH_SPAN_ID_HEADER]: 'sp_real',
              'x-bench-fixture-nonce': 'fix_1',
            },
          }
        );
      },
    });
    const spoofedRes = await spoofedModel.doStream({
      prompt: [{ role: 'user', content: [{ type: 'text', text: formatBenchPrompt({ runId: 'r_real', caseName: 'chat', cadence: 'instant' }) }] }],
    } as any);
    const spoofReader = spoofedRes.stream.getReader();
    let streamErr: unknown;
    try {
      while (!(await spoofReader.read()).done) {}
    } catch (e) {
      streamErr = e;
    }
    expect(String(streamErr)).toMatch(/span correlation mismatch/i);

    let capturedBody: any;
    const multiTurnModel = createFixtureLanguageModel({
      lane: 'W1',
      fixtureUrl: 'https://fixture.example/api/bench/fixture/model',
      allowedOrigins: ['https://fixture.example'],
      fixtureToken: 'tok_secret',
      fetch: async (_input, init) => {
        capturedBody = JSON.parse(String(init?.body ?? '{}'));
        return new Response(
          [
            `event: delta\ndata: ${JSON.stringify({ type: 'text-delta', delta: 'ok' })}\n\n`,
            `event: span\ndata: ${JSON.stringify({
              protocol: BENCH_FIXTURE_PROTOCOL,
              spanId: 'sp_mt_1',
              runId: capturedBody.runId,
              callIndex: capturedBody.callIndex,
              caseName: capturedBody.caseName,
              cadence: capturedBody.cadence,
              finishReason: 'stop',
              providerFirstFrameMs: 0.1,
              providerTotalMs: 0.2,
              fixtureProcessNonce: 'fix_1',
              fixtureDeploymentId: null,
              fixtureRegion: null,
            })}\n\n`,
          ].join(''),
          {
            status: 200,
            headers: {
              'content-type': 'text/event-stream',
              [BENCH_FIXTURE_HEADER]: BENCH_FIXTURE_PROTOCOL,
              [BENCH_SPAN_ID_HEADER]: 'sp_mt_1',
              'x-bench-fixture-nonce': 'fix_1',
            },
          }
        );
      },
    });
    const mtRes = await multiTurnModel.doStream({
      prompt: [
        { role: 'user', content: [{ type: 'text', text: formatBenchPrompt({ runId: 'r_turn1', caseName: 'tool-1', cadence: 'instant' }) }] },
        { role: 'tool', content: [{ type: 'tool-result', toolCallId: 'c1', toolName: 'bench_noop', output: { type: 'text', value: '{}' } }] },
        { role: 'user', content: [{ type: 'text', text: formatBenchPrompt({ runId: 'r_turn2', caseName: 'tool-1', cadence: 'instant' }) }] },
      ],
    } as any);
    const mtReader = mtRes.stream.getReader();
    while (!(await mtReader.read()).done) {}
    expect(capturedBody.runId).toBe('r_turn2');
    expect(capturedBody.callIndex).toBe(0);
  });
});
