/**
 * Fixture HTTP + Correlated Endpoint Span Wire Contract (`durable-harness-fixture-v1`).
 *
 * Shared by Phase 0 PR 1 (`L`, `W1`, `W4`), PR 2 (Node Actor `N`), and PR 3
 * (native TSE `T0` in `vercel-labs/tse/apps/eve-tse`).
 *
 * ## HTTP Wire Contract
 *
 * - Endpoint: `POST <allowlistedOrigin>/api/bench/fixture/model`
 * - Required request headers:
 *   - `content-type: application/json`
 *   - `x-bench-fixture-client: durable-harness-fixture-v1`
 *   - `x-bench-fixture-token: <token>` (required when server sets `BENCH_FIXTURE_TOKEN`, or deployment protection bypass)
 *   - `x-bench-run-id: <runId>`
 *   - `x-bench-lane: L | W1 | W4 | N | T0`
 *   - `x-bench-case: chat | tool-1 | tool-10`
 *   - `x-bench-cadence: instant | paced`
 *   - `x-bench-call-index: <0-based integer>`
 * - Request body: `BenchFixtureRequest` JSON
 * - Response headers:
 *   - `content-type: text/event-stream; charset=utf-8`
 *   - `cache-control: no-store`
 *   - `x-bench-fixture: durable-harness-fixture-v1` (client fails closed if absent)
 *   - `x-bench-span-id: <uuid>`
 *   - `x-bench-fixture-nonce: <processNonce>`
 * - Response SSE stream:
 *   - `event: delta` + `data: <BenchFixtureDeltaEvent JSON>`
 *     - `instant`: first content frame at 0 ms, final content frame at 0 ms.
 *     - `paced`: first content frame at 100 ms, final content frame at 250 ms per model call.
 *   - `event: span` + `data: <BenchFixtureServerSpan JSON>`
 *     - Emitted immediately after the final content delta, measured strictly on
 *       the fixture server's monotonic `performance.now()` clock.
 *
 * ## Correlated Endpoint Spans
 *
 * - Never subtract unsynchronized clocks across processes or machines.
 * - `providerFirstFrameMs` and `providerTotalMs` come from the fixture server's
 *   monotonic clock (actual provider work only, excluding network/gateway/storage).
 * - `callerFirstFrameMs` and `callerTotalMs` come from the model adapter's
 *   monotonic clock inside `doStream()` (excluding `step.started` stream writes).
 * - Tool work (`toolMs`) comes from the tool's monotonic clock.
 * - Model spans travel in-band on Eve's `step.completed` event via
 *   `providerMetadata.gateway.generationId = "bench-span:v1:<base64url>"`.
 */

export const BENCH_FIXTURE_PROTOCOL = 'durable-harness-fixture-v1' as const;
export const BENCH_FIXTURE_PROVIDER = 'bench-fixture' as const;
export const BENCH_FIXTURE_HEADER = 'x-bench-fixture' as const;
export const BENCH_FIXTURE_CLIENT_HEADER = 'x-bench-fixture-client' as const;
export const BENCH_FIXTURE_TOKEN_HEADER = 'x-bench-fixture-token' as const;
export const BENCH_SPAN_ID_HEADER = 'x-bench-span-id' as const;
export const BENCH_FIXTURE_NONCE_HEADER = 'x-bench-fixture-nonce' as const;
export const BENCH_SPAN_PREFIX = 'bench-span:v1:' as const;
export const BENCH_SAFE_TOOL_NAME = 'bench_safe_tool' as const;

export const PACED_FIRST_FRAME_MS = 100;
export const PACED_LAST_FRAME_MS = 250;

export type BenchLane = 'L' | 'W1' | 'W4' | 'N' | 'T0';
export type BenchCase = 'chat' | 'tool-1' | 'tool-10';
export type BenchCadence = 'instant' | 'paced';

export const BENCH_CASES: readonly BenchCase[] = ['chat', 'tool-1', 'tool-10'] as const;
export const BENCH_CADENCES: readonly BenchCadence[] = ['instant', 'paced'] as const;

const newUuid = (): string => globalThis.crypto.randomUUID();

function toBase64Url(text: string): string {
  const bytes = new TextEncoder().encode(text);
  let bin = '';
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function fromBase64Url(encoded: string): string {
  const padded = encoded.replace(/-/g, '+').replace(/_/g, '/').padEnd(Math.ceil(encoded.length / 4) * 4, '=');
  const bin = atob(padded);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return new TextDecoder().decode(bytes);
}

export const BENCH_PROCESS_NONCE = newUuid();

export interface BenchPromptDirective {
  readonly runId: string;
  readonly caseName: BenchCase;
  readonly cadence: BenchCadence;
}

export interface BenchFixtureRequest {
  readonly protocol: typeof BENCH_FIXTURE_PROTOCOL;
  readonly runId: string;
  readonly lane: BenchLane;
  readonly caseName: BenchCase;
  readonly cadence: BenchCadence;
  readonly callIndex: number;
  readonly toolResultsCount: number;
}

export type BenchFixtureDeltaEvent =
  | { readonly type: 'text-delta'; readonly delta: string }
  | { readonly type: 'tool-call-start'; readonly toolCallId: string; readonly toolName: string }
  | { readonly type: 'tool-call-delta'; readonly toolCallId: string; readonly delta: string }
  | { readonly type: 'tool-call-end'; readonly toolCallId: string; readonly toolName: string; readonly input: { readonly seq: number; readonly runId: string } };

export interface BenchFixtureServerSpan {
  readonly protocol: typeof BENCH_FIXTURE_PROTOCOL;
  readonly spanId: string;
  readonly runId: string;
  readonly callIndex: number;
  readonly caseName: BenchCase;
  readonly cadence: BenchCadence;
  readonly finishReason: 'stop' | 'tool-calls';
  /** Monotonic fixture-server ms from request receipt to first content frame emission. */
  readonly providerFirstFrameMs: number;
  /** Monotonic fixture-server ms from request receipt to final content frame emission. */
  readonly providerTotalMs: number;
  readonly fixtureProcessNonce: string;
  readonly fixtureDeploymentId: string | null;
  readonly fixtureRegion: string | null;
}

export interface BenchModelSpan {
  readonly v: 1;
  readonly spanId: string;
  readonly runId: string;
  readonly lane: BenchLane;
  readonly callIndex: number;
  readonly caseName: BenchCase;
  readonly cadence: BenchCadence;
  readonly finishReason: 'stop' | 'tool-calls';
  /** Fixture server monotonic clock (actual provider work only). */
  readonly providerFirstFrameMs: number;
  readonly providerTotalMs: number;
  readonly fixtureProcessNonce: string;
  readonly fixtureDeploymentId: string | null;
  readonly fixtureRegion: string | null;
  /** Caller monotonic clock inside `doStream()` (excludes `step.started` stream writes). */
  readonly callerStartPerfMs: number;
  readonly callerFirstFrameMs: number;
  readonly callerTotalMs: number;
  readonly callerProcessNonce: string;
  readonly callerDeploymentId: string | null;
  readonly callerRegion: string | null;
  /** Actual Workflow step identity when executing inside a Workflow step, else null. */
  readonly workflowStepId: string | null;
  readonly workflowAttempt: number | null;
}

export interface BenchToolSpan {
  readonly ok: true;
  readonly seq: number;
  readonly runId: string;
  readonly checksum: string;
  /** Monotonic tool execution duration in ms. */
  readonly toolMs: number;
  readonly toolStartPerfMs: number;
  readonly toolEndPerfMs: number;
  readonly toolProcessNonce: string;
}

export function expectedToolCount(caseName: BenchCase): number {
  switch (caseName) {
    case 'chat':
      return 0;
    case 'tool-1':
      return 1;
    case 'tool-10':
      return 10;
  }
}

export function formatBenchPrompt(d: BenchPromptDirective): string {
  return `[bench:v1 run=${d.runId} case=${d.caseName} cadence=${d.cadence}] Execute benchmark case ${d.caseName}.`;
}

const PROMPT_RE = /\[bench:v1\s+run=([A-Za-z0-9._-]+)\s+case=(chat|tool-1|tool-10)\s+cadence=(instant|paced)\]/;

export function parseBenchPrompt(text: string): BenchPromptDirective | null {
  const m = PROMPT_RE.exec(text);
  if (!m) return null;
  return {
    runId: m[1]!,
    caseName: m[2] as BenchCase,
    cadence: m[3] as BenchCadence,
  };
}

export function encodeBenchSpan(span: BenchModelSpan): string {
  return `${BENCH_SPAN_PREFIX}${toBase64Url(JSON.stringify(span))}`;
}

export function decodeBenchSpan(value: string | undefined): BenchModelSpan | undefined {
  if (typeof value !== 'string' || !value.startsWith(BENCH_SPAN_PREFIX)) return undefined;
  try {
    const parsed = JSON.parse(fromBase64Url(value.slice(BENCH_SPAN_PREFIX.length))) as Partial<BenchModelSpan>;
    if (parsed?.v !== 1 || typeof parsed.spanId !== 'string' || typeof parsed.providerTotalMs !== 'number') return undefined;
    return parsed as BenchModelSpan;
  } catch {
    return undefined;
  }
}

export function parseBenchToolSpan(output: unknown): BenchToolSpan | undefined {
  let obj: unknown = output;
  if (typeof obj === 'string') {
    try {
      obj = JSON.parse(obj);
    } catch {
      return undefined;
    }
  }
  if (!obj || typeof obj !== 'object') return undefined;
  const r = obj as Partial<BenchToolSpan>;
  if (
    r.ok !== true ||
    typeof r.seq !== 'number' ||
    typeof r.runId !== 'string' ||
    typeof r.toolMs !== 'number' ||
    typeof r.toolStartPerfMs !== 'number' ||
    typeof r.toolEndPerfMs !== 'number' ||
    typeof r.toolProcessNonce !== 'string'
  ) {
    return undefined;
  }
  return r as BenchToolSpan;
}

export interface AllowlistOptions {
  readonly allowedOrigins: readonly string[];
  readonly allowLocalHttp?: boolean;
}

const LOCAL_HOSTS = new Set(['127.0.0.1', 'localhost', '[::1]']);

/**
 * Fail-closed allowlist check for the HTTPS model fixture URL.
 * Rejects missing URLs, non-HTTPS origins (except loopback when `allowLocalHttp`
 * is explicitly enabled), and any origin not present in `allowedOrigins`.
 */
export function assertAllowlistedFixtureUrl(rawUrl: string | undefined, options: AllowlistOptions): URL {
  if (!rawUrl || !rawUrl.trim()) {
    throw new Error('Fixture URL is required (fail closed: paid live models are disabled).');
  }
  let url: URL;
  try {
    url = new URL(rawUrl.trim());
  } catch {
    throw new Error(`Invalid fixture URL: ${rawUrl}`);
  }
  const isLocal = LOCAL_HOSTS.has(url.hostname);
  if (url.protocol !== 'https:' && !(options.allowLocalHttp === true && url.protocol === 'http:' && isLocal)) {
    throw new Error(`Fixture URL must use https: (got ${url.protocol} for ${url.origin}).`);
  }
  const normalizedAllowed = new Set(
    options.allowedOrigins
      .map((o) => o.trim())
      .filter(Boolean)
      .map((o) => {
        try {
          return new URL(o).origin;
        } catch {
          return o.replace(/\/+$/, '');
        }
      })
  );
  if (normalizedAllowed.size === 0) {
    throw new Error('Fixture origin allowlist is empty (fail closed).');
  }
  if (!normalizedAllowed.has(url.origin)) {
    throw new Error(`Fixture origin ${url.origin} is not in allowlist [${[...normalizedAllowed].join(', ')}].`);
  }
  return url;
}

export function assertFixtureIdentityResponse(headers: Headers): { spanId: string; fixtureNonce: string } {
  const proto = headers.get(BENCH_FIXTURE_HEADER);
  if (proto !== BENCH_FIXTURE_PROTOCOL) {
    throw new Error(`Fixture identity check failed: expected ${BENCH_FIXTURE_HEADER}=${BENCH_FIXTURE_PROTOCOL}, got ${String(proto)}.`);
  }
  const spanId = headers.get(BENCH_SPAN_ID_HEADER);
  if (!spanId) {
    throw new Error(`Fixture identity check failed: missing ${BENCH_SPAN_ID_HEADER} header.`);
  }
  const fixtureNonce = headers.get(BENCH_FIXTURE_NONCE_HEADER) ?? 'unknown';
  return { spanId, fixtureNonce };
}

/** Deterministic safe tool execution shared across L, W1, and W4. */
export function executeBenchSafeTool(input: { readonly seq: number; readonly runId: string }): BenchToolSpan {
  const t0 = performance.now();
  const seq = Number.isInteger(input.seq) ? input.seq : 0;
  const runId = String(input.runId ?? '');
  // Tiny deterministic CPU work (no I/O, no side effects).
  let acc = 2166136261 >>> 0;
  const payload = `${runId}:${seq}`;
  for (let i = 0; i < payload.length; i++) {
    acc ^= payload.charCodeAt(i);
    acc = Math.imul(acc, 16777619) >>> 0;
  }
  const t1 = performance.now();
  return {
    ok: true,
    seq,
    runId,
    checksum: acc.toString(16).padStart(8, '0'),
    toolMs: round3(t1 - t0),
    toolStartPerfMs: round3(t0),
    toolEndPerfMs: round3(t1),
    toolProcessNonce: BENCH_PROCESS_NONCE,
  };
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const round3 = (n: number) => Math.round(n * 1000) / 1000;

export interface FixtureServerOptions {
  /** When set, requests must send matching `x-bench-fixture-token`. */
  readonly expectedToken?: string;
  readonly deploymentId?: string | null;
  readonly region?: string | null;
}

/**
 * Handles one `POST /api/bench/fixture/model` request and returns a streaming
 * SSE `Response` with instant or paced (100 ms first / 250 ms last) frames and
 * a terminal `event: span` record on the fixture server's monotonic clock.
 */
export async function handleFixtureModelRequest(req: Request, options: FixtureServerOptions = {}): Promise<Response> {
  const clientProto = req.headers.get(BENCH_FIXTURE_CLIENT_HEADER);
  if (clientProto !== BENCH_FIXTURE_PROTOCOL) {
    return Response.json(
      { error: `Missing or invalid ${BENCH_FIXTURE_CLIENT_HEADER} header` },
      { status: 400, headers: { 'cache-control': 'no-store' } }
    );
  }
  if (options.expectedToken) {
    const provided = req.headers.get(BENCH_FIXTURE_TOKEN_HEADER);
    if (!provided || provided !== options.expectedToken) {
      return Response.json(
        { error: 'Invalid fixture identity token' },
        { status: 403, headers: { 'cache-control': 'no-store' } }
      );
    }
  }
  let body: Partial<BenchFixtureRequest>;
  try {
    body = (await req.json()) as Partial<BenchFixtureRequest>;
  } catch {
    return Response.json({ error: 'Invalid JSON body' }, { status: 400, headers: { 'cache-control': 'no-store' } });
  }
  if (
    body.protocol !== BENCH_FIXTURE_PROTOCOL ||
    typeof body.runId !== 'string' ||
    !body.runId ||
    (body.caseName !== 'chat' && body.caseName !== 'tool-1' && body.caseName !== 'tool-10') ||
    (body.cadence !== 'instant' && body.cadence !== 'paced') ||
    typeof body.callIndex !== 'number' ||
    !Number.isInteger(body.callIndex) ||
    body.callIndex < 0
  ) {
    return Response.json({ error: 'Invalid fixture request payload' }, { status: 400, headers: { 'cache-control': 'no-store' } });
  }

  const requestReceivedPerf = performance.now();
  const spanId = newUuid();
  const caseName = body.caseName;
  const cadence = body.cadence;
  const runId = body.runId;
  const callIndex = body.callIndex;
  const toolResultsCount = typeof body.toolResultsCount === 'number' && body.toolResultsCount >= 0 ? body.toolResultsCount : callIndex;
  const totalTools = expectedToolCount(caseName);
  const needsTool = toolResultsCount < totalTools;
  const finishReason: 'stop' | 'tool-calls' = needsTool ? 'tool-calls' : 'stop';

  const enc = new TextEncoder();
  const writeSse = (c: ReadableStreamDefaultController<Uint8Array>, event: string, data: unknown) => {
    c.enqueue(enc.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`));
  };

  const waitUntil = async (targetOffsetMs: number) => {
    if (targetOffsetMs <= 0) return;
    const remaining = targetOffsetMs - (performance.now() - requestReceivedPerf);
    if (remaining > 1) await sleep(remaining);
  };

  const firstTargetMs = cadence === 'paced' ? PACED_FIRST_FRAME_MS : 0;
  const lastTargetMs = cadence === 'paced' ? PACED_LAST_FRAME_MS : 0;

  const stream = new ReadableStream<Uint8Array>({
    async start(controller) {
      try {
        await waitUntil(firstTargetMs);
        const firstFramePerf = performance.now();

        if (needsTool) {
          const seq = toolResultsCount;
          const toolCallId = `call_${runId}_${seq}`;
          const part1 = `{"seq":${seq},`;
          const part2 = `"runId":${JSON.stringify(runId)}}`;
          writeSse(controller, 'delta', { type: 'tool-call-start', toolCallId, toolName: BENCH_SAFE_TOOL_NAME } satisfies BenchFixtureDeltaEvent);
          writeSse(controller, 'delta', { type: 'tool-call-delta', toolCallId, delta: part1 } satisfies BenchFixtureDeltaEvent);
          await waitUntil(lastTargetMs);
          writeSse(controller, 'delta', { type: 'tool-call-delta', toolCallId, delta: part2 } satisfies BenchFixtureDeltaEvent);
          writeSse(controller, 'delta', {
            type: 'tool-call-end',
            toolCallId,
            toolName: BENCH_SAFE_TOOL_NAME,
            input: { seq, runId },
          } satisfies BenchFixtureDeltaEvent);
        } else {
          writeSse(controller, 'delta', { type: 'text-delta', delta: 'bench-ok ' } satisfies BenchFixtureDeltaEvent);
          await waitUntil(lastTargetMs);
          writeSse(controller, 'delta', {
            type: 'text-delta',
            delta: `case=${caseName} tools=${totalTools} run=${runId}`,
          } satisfies BenchFixtureDeltaEvent);
        }

        const lastFramePerf = performance.now();
        const serverSpan: BenchFixtureServerSpan = {
          protocol: BENCH_FIXTURE_PROTOCOL,
          spanId,
          runId,
          callIndex,
          caseName,
          cadence,
          finishReason,
          providerFirstFrameMs: round3(firstFramePerf - requestReceivedPerf),
          providerTotalMs: round3(lastFramePerf - requestReceivedPerf),
          fixtureProcessNonce: BENCH_PROCESS_NONCE,
          fixtureDeploymentId: options.deploymentId ?? process.env.VERCEL_DEPLOYMENT_ID ?? null,
          fixtureRegion: options.region ?? process.env.VERCEL_REGION ?? null,
        };
        writeSse(controller, 'span', serverSpan);
        controller.close();
      } catch (err) {
        controller.error(err);
      }
    },
  });

  return new Response(stream, {
    status: 200,
    headers: {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-store',
      [BENCH_FIXTURE_HEADER]: BENCH_FIXTURE_PROTOCOL,
      [BENCH_SPAN_ID_HEADER]: spanId,
      [BENCH_FIXTURE_NONCE_HEADER]: BENCH_PROCESS_NONCE,
    },
  });
}

/**
 * Fail-closed validation of an Eve `/info` response (`buildAgentInfoResponse` shape in Eve 0.83+)
 * before sending any session or prompt POSTs in `--fixture-only` mode.
 */
export function assertFixtureAgentInfoPayload(
  lane: BenchLane,
  infoUrl: string,
  data: any
): { readonly agentName: string; readonly modelId: string } {
  if (data?.kind !== 'eve-agent-info') {
    throw new Error(`Fixture-only fail-closed: ${lane} at ${infoUrl} did not return eve-agent-info.`);
  }
  const routing = data?.agent?.model?.routing;
  if (routing?.kind !== 'external' || routing?.provider !== BENCH_FIXTURE_PROVIDER) {
    throw new Error(
      `Fixture-only fail-closed: ${lane} at ${infoUrl} reports model routing ${JSON.stringify(routing ?? null)}, expected external provider ${JSON.stringify(BENCH_FIXTURE_PROVIDER)}.`
    );
  }
  const expectedModelId = `${BENCH_FIXTURE_PROVIDER}/fixture-${lane.toLowerCase()}`;
  const modelId = data?.agent?.model?.id;
  if (modelId !== expectedModelId) {
    throw new Error(
      `Fixture-only fail-closed: ${lane} at ${infoUrl} reports model id ${JSON.stringify(modelId ?? null)}, expected ${JSON.stringify(expectedModelId)}.`
    );
  }
  const staticTools = Array.isArray(data?.tools?.static) ? data.tools.static : null;
  const dynamicTools = Array.isArray(data?.tools?.dynamic) ? data.tools.dynamic : null;
  if (!staticTools || !dynamicTools) {
    throw new Error(
      `Fixture-only fail-closed: ${lane} at ${infoUrl} is missing tools.static/tools.dynamic arrays in eve-agent-info.`
    );
  }
  const staticNames = staticTools.map((t: any) => t?.name).filter((n: unknown): n is string => typeof n === 'string');
  if (staticNames.length !== 1 || staticNames[0] !== BENCH_SAFE_TOOL_NAME || dynamicTools.length !== 0) {
    throw new Error(
      `Fixture-only fail-closed: ${lane} at ${infoUrl} exposes static tools ${JSON.stringify(staticNames)} and ${dynamicTools.length} dynamic tools, expected fixture-only [${JSON.stringify(BENCH_SAFE_TOOL_NAME)}].`
    );
  }
  return {
    agentName: typeof data?.agent?.name === 'string' ? data.agent.name : lane,
    modelId,
  };
}
