import type {
  LanguageModelV4,
  LanguageModelV4CallOptions,
  LanguageModelV4Content,
  LanguageModelV4FinishReason,
  LanguageModelV4Prompt,
  LanguageModelV4StreamPart,
  LanguageModelV4Usage,
} from '@ai-sdk/provider';
import {
  assertAllowlistedFixtureUrl,
  assertFixtureIdentityResponse,
  BENCH_FIXTURE_CLIENT_HEADER,
  BENCH_FIXTURE_PROTOCOL,
  BENCH_FIXTURE_TOKEN_HEADER,
  BENCH_PROCESS_NONCE,
  type BenchFixtureDeltaEvent,
  type BenchFixtureRequest,
  type BenchFixtureServerSpan,
  type BenchLane,
  type BenchModelSpan,
  encodeBenchSpan,
  parseBenchPrompt,
} from './fixture-contract.ts';

export interface FixtureModelConfig {
  readonly lane: BenchLane;
  /** Resolved lazily per call if a function is provided (so env vars are read at runtime, not build time). */
  readonly fixtureUrl: string | (() => string | undefined);
  readonly allowedOrigins: readonly string[] | (() => readonly string[]);
  readonly fixtureToken?: string | (() => string | undefined);
  /** Optional extra headers (e.g. `x-vercel-protection-bypass` for protected previews). */
  readonly headers?: Record<string, string> | (() => Record<string, string>);
  readonly allowLocalHttp?: boolean;
  readonly fetch?: typeof fetch;
  /** Optional Workflow step metadata hook (for W1/W4 actual step & replay recording). */
  readonly getStepMetadata?: () => { readonly stepId: string; readonly attempt: number } | undefined;
}

const ZERO_USAGE: LanguageModelV4Usage = {
  inputTokens: { total: 16, noCache: 16, cacheRead: 0, cacheWrite: 0 },
  outputTokens: { total: 16, text: 16, reasoning: 0 },
};

const round3 = (n: number) => Math.round(n * 1000) / 1000;

function extractPromptDirective(prompt: LanguageModelV4Prompt) {
  let toolResultsCount = 0;
  let lastUserText = '';
  for (const msg of prompt) {
    if (msg.role === 'user') {
      toolResultsCount = 0;
      const text = typeof msg.content === 'string'
        ? msg.content
        : msg.content
            .filter((p): p is { type: 'text'; text: string } => p.type === 'text')
            .map((p) => p.text)
            .join('\n');
      if (text) {
        lastUserText = text;
        // Reset per turn so reused multi-turn sessions start each new user turn at callIndex 0.
        toolResultsCount = 0;
      }
    } else if (msg.role === 'tool') {
      for (const part of msg.content) {
        if (part.type === 'tool-result') toolResultsCount++;
      }
    }
  }
  const directive = parseBenchPrompt(lastUserText);
  if (!directive) {
    throw new Error(`Fixture model fail-closed: prompt missing [bench:v1 ...] directive (got ${JSON.stringify(lastUserText.slice(0, 120))}).`);
  }
  return { directive, toolResultsCount };
}

function resolveMaybe<T>(v: T | (() => T)): T {
  return typeof v === 'function' ? (v as () => T)() : v;
}

function parseSseFrames(chunkText: string, state: { buffer: string }): { event: string; data: string }[] {
  state.buffer += chunkText;
  const frames: { event: string; data: string }[] = [];
  for (;;) {
    const idx = state.buffer.indexOf('\n\n');
    if (idx < 0) break;
    const raw = state.buffer.slice(0, idx);
    state.buffer = state.buffer.slice(idx + 2);
    let event = 'message';
    const dataLines: string[] = [];
    for (const line of raw.split('\n')) {
      if (line.startsWith('event:')) event = line.slice(6).trim();
      else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
    }
    if (dataLines.length > 0) frames.push({ event, data: dataLines.join('\n') });
  }
  return frames;
}

/**
 * AI SDK `LanguageModelV4` backed strictly by the allowlisted HTTPS model fixture.
 * Fails closed without valid fixture URL, origin allowlist match, and response
 * fixture identity header. Never calls any paid live model.
 *
 * Records correlated endpoint spans strictly inside `doStream()` on the caller's
 * monotonic `performance.now()` clock (after `step.started` stream writes), and
 * embeds the combined `BenchModelSpan` in `providerMetadata.gateway.generationId`
 * so Eve emits it on every `step.completed` NDJSON event.
 */
export function createFixtureLanguageModel(config: FixtureModelConfig): LanguageModelV4 {
  const doFetch: typeof fetch = config.fetch ?? ((input, init) => globalThis.fetch(input, init));

  async function invokeFixture(options: LanguageModelV4CallOptions) {
    const rawUrl = resolveMaybe(config.fixtureUrl);
    const allowedOrigins = resolveMaybe(config.allowedOrigins);
    const url = assertAllowlistedFixtureUrl(rawUrl, {
      allowedOrigins,
      allowLocalHttp: config.allowLocalHttp,
    });
    const token = config.fixtureToken ? resolveMaybe(config.fixtureToken) : undefined;
    const extraHeaders = config.headers ? resolveMaybe(config.headers) : {};
    const { directive, toolResultsCount } = extractPromptDirective(options.prompt);
    const callIndex = toolResultsCount;

    const body: BenchFixtureRequest = {
      protocol: BENCH_FIXTURE_PROTOCOL,
      runId: directive.runId,
      lane: config.lane,
      caseName: directive.caseName,
      cadence: directive.cadence,
      callIndex,
      toolResultsCount,
    };

    const reqHeaders: Record<string, string> = {
      ...extraHeaders,
      'content-type': 'application/json',
      accept: 'text/event-stream',
      [BENCH_FIXTURE_CLIENT_HEADER]: BENCH_FIXTURE_PROTOCOL,
      'x-bench-run-id': directive.runId,
      'x-bench-lane': config.lane,
      'x-bench-case': directive.caseName,
      'x-bench-cadence': directive.cadence,
      'x-bench-call-index': String(callIndex),
      ...(token ? { [BENCH_FIXTURE_TOKEN_HEADER]: token } : {}),
    };

    const stepMeta = (() => {
      try {
        return config.getStepMetadata?.();
      } catch {
        return undefined;
      }
    })();

    const callerStartPerfMs = performance.now();
    const response = await doFetch(url.toString(), {
      method: 'POST',
      headers: reqHeaders,
      body: JSON.stringify(body),
      redirect: 'error',
      signal: options.abortSignal,
    });

    if (!response.ok || !response.body) {
      const errText = await response.text().catch(() => '');
      throw new Error(`Fixture model HTTP ${response.status}: ${errText.slice(0, 300)}`);
    }

    const identity = assertFixtureIdentityResponse(response.headers);
    return { response, identity, directive, callIndex, callerStartPerfMs, stepMeta };
  }

  return {
    specificationVersion: 'v4',
    provider: 'bench-fixture',
    modelId: `fixture-${config.lane.toLowerCase()}`,
    supportedUrls: {},

    async doStream(options) {
      const { response, identity, directive, callIndex, callerStartPerfMs, stepMeta } = await invokeFixture(options);
      const reader = response.body!.getReader();
      const decoder = new TextDecoder();
      const sseState = { buffer: '' };

      let textStarted = false;
      const textId = `text_${directive.runId}_${callIndex}`;
      let firstContentPerfMs: number | undefined;
      let lastContentPerfMs: number | undefined;
      let serverSpan: BenchFixtureServerSpan | undefined;
      let finishReason: 'stop' | 'tool-calls' = 'stop';

      const stream = new ReadableStream<LanguageModelV4StreamPart>({
        async start(controller) {
          controller.enqueue({ type: 'stream-start', warnings: [] });
          controller.enqueue({
            type: 'response-metadata',
            id: identity.spanId,
            modelId: `fixture-${config.lane.toLowerCase()}`,
            timestamp: new Date(),
          });
          try {
            for (;;) {
              const { value, done } = await reader.read();
              if (done) break;
              const frames = parseSseFrames(decoder.decode(value, { stream: true }), sseState);
              for (const frame of frames) {
                if (frame.event === 'delta') {
                  const now = performance.now();
                  if (firstContentPerfMs === undefined) firstContentPerfMs = now;
                  lastContentPerfMs = now;
                  const ev = JSON.parse(frame.data) as BenchFixtureDeltaEvent;
                  if (ev.type === 'text-delta') {
                    if (!textStarted) {
                      textStarted = true;
                      controller.enqueue({ type: 'text-start', id: textId });
                    }
                    controller.enqueue({ type: 'text-delta', id: textId, delta: ev.delta });
                  } else if (ev.type === 'tool-call-start') {
                    finishReason = 'tool-calls';
                    controller.enqueue({ type: 'tool-input-start', id: ev.toolCallId, toolName: ev.toolName });
                  } else if (ev.type === 'tool-call-delta') {
                    controller.enqueue({ type: 'tool-input-delta', id: ev.toolCallId, delta: ev.delta });
                  } else if (ev.type === 'tool-call-end') {
                    controller.enqueue({ type: 'tool-input-end', id: ev.toolCallId });
                    controller.enqueue({
                      type: 'tool-call',
                      toolCallId: ev.toolCallId,
                      toolName: ev.toolName,
                      input: JSON.stringify(ev.input),
                    });
                  }
                } else if (frame.event === 'span') {
                  serverSpan = JSON.parse(frame.data) as BenchFixtureServerSpan;
                  finishReason = serverSpan.finishReason;
                }
              }
            }
            if (textStarted) controller.enqueue({ type: 'text-end', id: textId });
            if (!serverSpan) {
              throw new Error('Fixture stream ended without terminal span frame (fail closed).');
            }
            if (
              serverSpan.protocol !== BENCH_FIXTURE_PROTOCOL ||
              serverSpan.spanId !== identity.spanId ||
              serverSpan.fixtureProcessNonce !== identity.fixtureNonce ||
              serverSpan.runId !== directive.runId ||
              serverSpan.callIndex !== callIndex ||
              serverSpan.caseName !== directive.caseName ||
              serverSpan.cadence !== directive.cadence
            ) {
              throw new Error(
                `Fixture span correlation mismatch (fail closed): expected run=${directive.runId} call=${callIndex} case=${directive.caseName} cadence=${directive.cadence} spanId=${identity.spanId} nonce=${identity.fixtureNonce}, got run=${serverSpan.runId} call=${serverSpan.callIndex} case=${serverSpan.caseName} cadence=${serverSpan.cadence} spanId=${serverSpan.spanId} nonce=${serverSpan.fixtureProcessNonce}.`
              );
            }
            const endPerf = lastContentPerfMs ?? performance.now();
            const firstPerf = firstContentPerfMs ?? endPerf;
            const modelSpan: BenchModelSpan = {
              v: 1,
              spanId: serverSpan.spanId,
              runId: directive.runId,
              lane: config.lane,
              callIndex,
              caseName: directive.caseName,
              cadence: directive.cadence,
              finishReason,
              providerFirstFrameMs: serverSpan.providerFirstFrameMs,
              providerTotalMs: serverSpan.providerTotalMs,
              fixtureProcessNonce: serverSpan.fixtureProcessNonce,
              fixtureDeploymentId: serverSpan.fixtureDeploymentId,
              fixtureRegion: serverSpan.fixtureRegion,
              callerStartPerfMs: round3(callerStartPerfMs),
              callerFirstFrameMs: round3(firstPerf - callerStartPerfMs),
              callerTotalMs: round3(endPerf - callerStartPerfMs),
              callerProcessNonce: BENCH_PROCESS_NONCE,
              callerDeploymentId: process.env.VERCEL_DEPLOYMENT_ID ?? null,
              callerRegion: process.env.VERCEL_REGION ?? null,
              workflowStepId: stepMeta?.stepId ?? null,
              workflowAttempt: stepMeta?.attempt ?? null,
            };
            const finish: LanguageModelV4FinishReason = { unified: finishReason, raw: finishReason };
            controller.enqueue({
              type: 'finish',
              finishReason: finish,
              usage: ZERO_USAGE,
              providerMetadata: {
                gateway: {
                  generationId: encodeBenchSpan(modelSpan),
                },
              },
            });
            controller.close();
          } catch (err) {
            controller.error(err);
          } finally {
            reader.releaseLock();
          }
        },
      });

      return { stream };
    },

    async doGenerate(options) {
      const { stream } = await this.doStream(options);
      const reader = stream.getReader();
      let text = '';
      const content: LanguageModelV4Content[] = [];
      let finishReason: LanguageModelV4FinishReason = { unified: 'stop', raw: 'stop' };
      let providerMetadata: Record<string, Record<string, string>> | undefined;
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        if (value.type === 'text-delta') text += value.delta;
        else if (value.type === 'tool-call') content.push(value);
        else if (value.type === 'finish') {
          finishReason = value.finishReason;
          providerMetadata = value.providerMetadata as Record<string, Record<string, string>> | undefined;
        }
      }
      if (text) content.unshift({ type: 'text', text });
      return {
        content,
        finishReason,
        usage: ZERO_USAGE,
        warnings: [],
        ...(providerMetadata ? { providerMetadata } : {}),
      };
    },
  };
}
