import { createHash, randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { jsonSchema } from 'ai';
import {
  BlobOversizeError,
  type BlobStoreLike,
  BlobUncertainError,
  CasConflictError,
  COMPLETION_RESERVE_BYTES,
  HttpBlobStore,
  MAX_SESSION_OBJECT_BYTES,
  parseStoreIdFromToken,
} from './blob-store.ts';
import type { EveEvent } from './eve.ts';
import {
  assertAllowlistedFixtureUrl,
  assertFixtureIdentityResponse,
  BENCH_FIXTURE_CLIENT_HEADER,
  BENCH_FIXTURE_PROTOCOL,
  BENCH_FIXTURE_TOKEN_HEADER,
  BENCH_PROCESS_NONCE,
  BENCH_SAFE_TOOL_NAME,
  type BenchCadence,
  type BenchCase,
  type BenchFixtureDeltaEvent,
  type BenchFixtureRequest,
  type BenchFixtureServerSpan,
  type BenchModelSpan,
  encodeBenchSpan,
  executeBenchSafeTool,
  formatBenchPrompt,
} from './fixture-contract.ts';
import { createFixtureLanguageModel } from './fixture-model.ts';

export const NODE_ACTOR_LANE = 'N' as const;
export const NODE_ACTOR_LANE_HEADER = 'x-bench-lane' as const;
export const NODE_ACTOR_NONCE_HEADER = 'x-bench-process-nonce' as const;
export const NODE_ACTOR_AFFINITY_HEADER = 'x-vercel-affinity-id' as const;
export const NODE_ACTOR_TENANT_HEADER = 'x-node-actor-tenant' as const;
export const NODE_ACTOR_TOKEN_HEADER = 'x-node-actor-token' as const;

export type NodeActorMode = 'eve' | 'fixed';

export class DurabilityModeMismatchError extends Error {
  constructor(sessionKey: string, existingDurable: boolean, requestedDurable: boolean) {
    super(
      `Session ${sessionKey} is cached in ${existingDurable ? 'durable' : 'in-memory'} mode and cannot switch to ${requestedDurable ? 'durable' : 'in-memory'} mode.`
    );
    this.name = 'DurabilityModeMismatchError';
  }
}

export class InvalidIdentifierError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidIdentifierError';
  }
}

export interface NodeDeliveryRecord {
  readonly id: string;
  readonly fingerprint: string;
  readonly status: 'accepted' | 'completed' | 'canceled';
  readonly runId?: string;
}

export interface NodeCommittedEvent {
  readonly seq: number;
  readonly type: string;
  readonly data: Record<string, unknown>;
}

export interface NodeIntentRecord {
  readonly opId: string;
  readonly status: 'pending' | 'dispatching' | 'completed' | 'unknown';
  readonly toolName: string;
  readonly argsHash: string;
}

/**
 * Single bounded private Blob object per session (`v: 1`), aligned with
 * `vercel-labs/tse/apps/eve-tse/src/session.tse` so Node Actor (`N`) and
 * native TSE (`T0`) exercise the exact same storage shape and ceiling.
 */
export interface NodeSessionSnapshot {
  readonly v: 1;
  readonly tenantId: string;
  readonly sessionId: string;
  readonly revision: number;
  readonly ownerGeneration: string;
  readonly state: 'idle' | 'running' | 'canceled';
  readonly cursor: number;
  readonly deliveries: readonly NodeDeliveryRecord[];
  readonly events: readonly NodeCommittedEvent[];
  readonly steers: readonly string[];
  readonly intents: readonly NodeIntentRecord[];
  /** Serialized `@eve/core` conversation history persisted across cold restarts. */
  readonly eveHistory?: readonly unknown[];
  /** Optional bounded padding/metadata used by size-ceiling tests. */
  readonly metadata?: Record<string, unknown>;
}

interface CachedSession {
  snapshot: NodeSessionSnapshot;
  etag: string | null;
  durable: boolean;
  loadedFromBlob: boolean;
  eveSession?: Record<string, unknown>;
}

interface ActiveRun {
  readonly runId: string;
  readonly deliveryId: string;
  readonly ownerGeneration: string;
  readonly durable: boolean;
  readonly abortController: AbortController;
  readonly pendingSteers: string[];
}

export interface NodeActorConfig {
  readonly fixtureUrl?: string;
  readonly allowedOrigins?: readonly string[];
  readonly fixtureToken?: string;
  readonly allowLocalHttp?: boolean;
  readonly bypassSecret?: string;
  readonly blobStore?: BlobStoreLike | null;
  readonly blobPrefix?: string;
  readonly durableDefault?: boolean;
  readonly authToken?: string;
  readonly defaultTenant?: string;
  readonly deploymentId?: string | null;
  readonly region?: string | null;
  readonly processNonce?: string;
  /** Test hook: return HTTP 503 with Retry-After for the next N turn requests before bytes. */
  readonly busyFailuresRemaining?: { count: number; retryAfterSec?: number };
}

type CreateToolLoopHarnessFn = (config: {
  readonly resolveModel: () => Promise<unknown>;
  readonly tools: ReadonlyMap<string, unknown>;
  readonly handleEvent?: (event: EveEvent) => Promise<void>;
  readonly abortSignal?: AbortSignal;
}) => (session: Record<string, unknown>, input?: { readonly message?: string }) => Promise<{
  readonly next: unknown;
  readonly session: Record<string, unknown>;
}>;

let cachedCreateToolLoopHarness: Promise<CreateToolLoopHarnessFn> | undefined;

async function loadCreateToolLoopHarness(): Promise<CreateToolLoopHarnessFn> {
  if (!cachedCreateToolLoopHarness) {
    cachedCreateToolLoopHarness = (async () => {
      const req = createRequire(import.meta.url);
      const evePkgPath = req.resolve('eve/package.json');
      const eveDir = dirname(evePkgPath);
      const toolLoopUrl = pathToFileURL(join(eveDir, 'dist/src/harness/tool-loop.js')).href;
      const mod = (await import(toolLoopUrl)) as { createToolLoopHarness: CreateToolLoopHarnessFn };
      return mod.createToolLoopHarness;
    })();
  }
  return cachedCreateToolLoopHarness;
}

const round3 = (n: number) => Math.round(n * 1000) / 1000;

const SAFE_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

/**
 * Strictly validates tenant/session identifiers without lossy character replacement
 * so distinct identifiers (e.g. `a+b` vs `a_b`) can never collide on cache or Blob paths.
 */
export function assertValidIdentifier(raw: string, label: 'tenantId' | 'sessionId'): string {
  const trimmed = raw.trim();
  if (!SAFE_ID_RE.test(trimmed)) {
    throw new InvalidIdentifierError(`Invalid ${label} ${JSON.stringify(raw)}: must match ${SAFE_ID_RE.source}`);
  }
  return trimmed;
}

function canonicalizeJson(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (Array.isArray(value)) return value.map(canonicalizeJson);
  const sorted: Record<string, unknown> = {};
  for (const key of Object.keys(value as Record<string, unknown>).sort()) {
    const v = (value as Record<string, unknown>)[key];
    if (v !== undefined) sorted[key] = canonicalizeJson(v);
  }
  return sorted;
}

export function fingerprintPayload(payload: unknown): string {
  return createHash('sha256').update(JSON.stringify(canonicalizeJson(payload))).digest('hex').slice(0, 32);
}

export function resolveCanonicalSessionId(sources: {
  readonly path?: string;
  readonly query?: string;
  readonly body?: string;
}): string {
  const entries = [
    sources.path?.trim() || '',
    sources.query?.trim() || '',
    sources.body?.trim() || '',
  ].filter(Boolean);
  if (entries.length === 0) {
    throw new InvalidIdentifierError('sessionId is required in path, query, or JSON body.');
  }
  const first = entries[0]!;
  for (const other of entries.slice(1)) {
    if (other !== first) {
      throw new InvalidIdentifierError(`Conflicting sessionId values across path/query/body (${JSON.stringify(first)} vs ${JSON.stringify(other)}).`);
    }
  }
  return assertValidIdentifier(first, 'sessionId');
}

export function deriveTenantAffinityId(tenantId: string, sessionId: string): string {
  const cleanTenant = assertValidIdentifier(tenantId, 'tenantId');
  const cleanSession = assertValidIdentifier(sessionId, 'sessionId');
  return `${cleanTenant}:${cleanSession}`;
}

export function buildBlobPathname(prefix: string, tenantId: string, sessionId: string): string {
  const cleanPrefix = prefix.replace(/^\/+|\/+$/g, '');
  const safeTenant = assertValidIdentifier(tenantId || 'default', 'tenantId');
  const safeSession = assertValidIdentifier(sessionId, 'sessionId');
  const base = cleanPrefix || 'node-actor';
  return `${base}/tenants/${safeTenant}/sessions/${safeSession}.json`;
}

export function emptySessionSnapshot(
  sessionId: string,
  ownerGeneration = randomUUID(),
  tenantId = 'default'
): NodeSessionSnapshot {
  return {
    v: 1,
    tenantId,
    sessionId,
    revision: 0,
    ownerGeneration,
    state: 'idle',
    cursor: 0,
    deliveries: [],
    events: [],
    steers: [],
    intents: [],
  };
}

export function parseSessionSnapshot(raw: string): NodeSessionSnapshot | null {
  try {
    const parsed = JSON.parse(raw) as Partial<NodeSessionSnapshot>;
    if (!parsed || typeof parsed !== 'object') return null;
    if (parsed.v !== 1 || typeof parsed.sessionId !== 'string' || !parsed.sessionId) return null;
    if (typeof parsed.revision !== 'number' || typeof parsed.cursor !== 'number') return null;
    return {
      v: 1,
      tenantId: typeof parsed.tenantId === 'string' && parsed.tenantId ? parsed.tenantId : 'default',
      sessionId: parsed.sessionId,
      revision: parsed.revision,
      ownerGeneration: typeof parsed.ownerGeneration === 'string' ? parsed.ownerGeneration : '',
      state: parsed.state === 'running' || parsed.state === 'canceled' ? parsed.state : 'idle',
      cursor: parsed.cursor,
      deliveries: Array.isArray(parsed.deliveries) ? parsed.deliveries : [],
      events: Array.isArray(parsed.events) ? parsed.events : [],
      steers: Array.isArray(parsed.steers) ? parsed.steers : [],
      intents: Array.isArray(parsed.intents) ? parsed.intents : [],
      ...(Array.isArray(parsed.eveHistory) ? { eveHistory: parsed.eveHistory } : {}),
      ...(parsed.metadata && typeof parsed.metadata === 'object' ? { metadata: parsed.metadata } : {}),
    };
  } catch {
    return null;
  }
}

export function checkDelivery(
  deliveries: readonly NodeDeliveryRecord[],
  id: string,
  fingerprint: string
): { readonly found: boolean; readonly conflict: boolean; readonly priorStatus: string; readonly runId?: string } {
  if (!id) return { found: false, conflict: false, priorStatus: '' };
  for (const d of deliveries) {
    if (d.id === id) {
      if (d.fingerprint === fingerprint) {
        return { found: true, conflict: false, priorStatus: d.status, runId: d.runId };
      }
      return { found: true, conflict: true, priorStatus: d.status, runId: d.runId };
    }
  }
  return { found: false, conflict: false, priorStatus: '' };
}

function upsertDelivery(
  deliveries: readonly NodeDeliveryRecord[],
  record: NodeDeliveryRecord
): readonly NodeDeliveryRecord[] {
  if (!record.id) return deliveries;
  const bounded = deliveries.length > 63 ? deliveries.slice(deliveries.length - 63) : [...deliveries];
  const idx = bounded.findIndex((d) => d.id === record.id);
  if (idx >= 0) {
    bounded[idx] = record;
  } else {
    bounded.push(record);
  }
  return bounded;
}

function appendCommittedEvent(
  events: readonly NodeCommittedEvent[],
  event: NodeCommittedEvent
): readonly NodeCommittedEvent[] {
  const bounded = events.length > 63 ? events.slice(events.length - 63) : [...events];
  bounded.push(event);
  return bounded;
}

function assertAcceptSizeBudget(candidate: NodeSessionSnapshot): Uint8Array {
  const bytes = Buffer.from(JSON.stringify(candidate), 'utf8');
  const acceptLimit = MAX_SESSION_OBJECT_BYTES - COMPLETION_RESERVE_BYTES;
  if (bytes.byteLength > acceptLimit) {
    throw new BlobOversizeError(
      bytes.byteLength,
      acceptLimit,
      `Session object (${bytes.byteLength} bytes) exceeds acceptance budget (${acceptLimit} bytes; ${COMPLETION_RESERVE_BYTES} bytes reserved for completion).`
    );
  }
  return bytes;
}

function assertTerminalSizeBudget(candidate: NodeSessionSnapshot): Uint8Array {
  const bytes = Buffer.from(JSON.stringify(candidate), 'utf8');
  if (bytes.byteLength > MAX_SESSION_OBJECT_BYTES) {
    throw new BlobOversizeError(bytes.byteLength, MAX_SESSION_OBJECT_BYTES);
  }
  return bytes;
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
 * Busy `503` retry helper for strict Actors:
 * retries at most `maxRetries` (default 2) before response bytes with jitter
 * and `Retry-After` inside a 10 s total budget, preserving `deliveryId`,
 * payload, and affinity key. Wired directly into `createNodeActorGatewayHandler`.
 */
export async function fetchWithBusyRetry(
  url: string,
  init: RequestInit,
  options: {
    readonly maxRetries?: number;
    readonly maxTotalMs?: number;
    readonly fetch?: typeof fetch;
    readonly random?: () => number;
  } = {}
): Promise<{ readonly response: Response; readonly retries: number }> {
  const maxRetries = Math.min(options.maxRetries ?? 2, 2);
  const maxTotalMs = Math.min(options.maxTotalMs ?? 10_000, 10_000);
  const doFetch = options.fetch ?? ((input, i) => globalThis.fetch(input, i));
  const rand = options.random ?? Math.random;
  const deadline = performance.now() + maxTotalMs;

  let retries = 0;
  for (;;) {
    const res = await doFetch(url, init);
    if (res.status !== 503 || retries >= maxRetries) {
      return { response: res, retries };
    }
    const remaining = deadline - performance.now();
    const retryAfterHdr = res.headers.get('retry-after');
    let minDelayMs = 150 * (retries + 1);
    if (retryAfterHdr !== null && retryAfterHdr.trim() !== '') {
      const parsedSec = Number(retryAfterHdr.trim());
      if (Number.isFinite(parsedSec) && parsedSec >= 0) {
        minDelayMs = parsedSec * 1000;
      } else {
        const parsedDate = Date.parse(retryAfterHdr);
        if (Number.isFinite(parsedDate)) {
          minDelayMs = Math.max(0, parsedDate - Date.now());
        }
      }
    }
    // Never retry if the required wait already exceeds the remaining budget: return the intact 503 unread.
    if (minDelayMs >= remaining) {
      return { response: res, retries };
    }
    // Buffer the 503 body so the connection is drained before a retry AND we can still return
    // a readable 503 Response if draining or sleeping exhausts the retry budget.
    const rawBody = await res.arrayBuffer().catch(() => new ArrayBuffer(0));
    const rebuildResponse = () =>
      new Response(rawBody, {
        status: res.status,
        statusText: res.statusText,
        headers: res.headers,
      });

    const remainingAfterDrain = deadline - performance.now();
    if (remainingAfterDrain <= 0 || minDelayMs >= remainingAfterDrain) {
      return { response: rebuildResponse(), retries };
    }
    // Additive positive jitter only (never below the required Retry-After minimum), clamped strictly inside remaining budget.
    const maxJitter = Math.min(
      Math.max(0, remainingAfterDrain - minDelayMs - 1),
      Math.max(10, Math.round(minDelayMs * 0.25))
    );
    const waitMs = Math.round(minDelayMs + rand() * maxJitter);
    if (waitMs > 0) await new Promise<void>((r) => setTimeout(r, waitMs));
    if (performance.now() >= deadline) {
      return { response: rebuildResponse(), retries };
    }
    retries++;
  }
}

export interface NodeActorServer {
  readonly origin: string;
  readonly port: number;
  readonly processNonce: string;
  readonly server: Server;
  invalidateLocalCache(sessionKey: string): void;
  close(): Promise<void>;
}

/**
 * Creates a Node Actor (`N`) HTTP handler supporting:
 * - Tenant-scoped isolation (`<tenant>:<sessionId>`) across routing, in-memory cache,
 *   mutation locks, active run fences, and private Blob storage paths
 * - In-memory (`durable: false`) and single-object private Blob (`durable: true`) modes
 *   with strict mode-switch rejection (`409 durability_mode_mismatch`)
 * - Full `@eve/core` (`createToolLoopHarness`) turns with persisted `eveHistory` AND
 *   matched fixed-route turns (`T0` parity)
 * - Concurrent steer & cancel admission without blocking open NDJSON streams
 * - Strict fencing invariants (cancel delivery+commit before abort, reject overlapping turns,
 *   generation-fenced completion preventing stale finishers from overwriting newer owners,
 *   fail closed when `durable: true` lacks private Blob).
 */
export function createNodeActorHandler(config: NodeActorConfig = {}) {
  const processNonce = config.processNonce ?? BENCH_PROCESS_NONCE;
  const deploymentId = config.deploymentId ?? process.env.VERCEL_DEPLOYMENT_ID ?? null;
  const region = config.region ?? process.env.VERCEL_REGION ?? null;
  const blobPrefix = config.blobPrefix ?? process.env.NODE_ACTOR_BLOB_PREFIX ?? 'node-actor';
  const durableDefault = config.durableDefault ?? process.env.NODE_ACTOR_DURABLE === '1';
  const authToken = config.authToken ?? process.env.NODE_ACTOR_AUTH_TOKEN ?? '';
  const defaultTenant = assertValidIdentifier(config.defaultTenant ?? process.env.NODE_ACTOR_DEFAULT_TENANT ?? 'default', 'tenantId');

  const blobStore: BlobStoreLike | null =
    config.blobStore !== undefined
      ? config.blobStore
      : process.env.BLOB_READ_WRITE_TOKEN
      ? new HttpBlobStore({
          token: process.env.BLOB_READ_WRITE_TOKEN,
          storeId: process.env.BLOB_STORE_ID || parseStoreIdFromToken(process.env.BLOB_READ_WRITE_TOKEN),
          apiUrl: process.env.VERCEL_BLOB_API_URL || undefined,
        })
      : null;

  const sessions = new Map<string, CachedSession>();
  const activeRuns = new Map<string, ActiveRun>();
  const mutationQueues = new Map<string, Promise<unknown>>();

  function withSessionMutationLock<T>(sessionKey: string, fn: () => Promise<T>): Promise<T> {
    const prev = mutationQueues.get(sessionKey) ?? Promise.resolve();
    const next = prev.then(fn);
    const settled = next.then(
      () => undefined,
      () => undefined
    );
    const tail = settled.then(() => {
      if (mutationQueues.get(sessionKey) === tail) mutationQueues.delete(sessionKey);
    });
    mutationQueues.set(sessionKey, tail);
    return next;
  }

  function invalidateSession(sessionKey: string) {
    sessions.delete(sessionKey);
  }

  function resolveTenantId(req: IncomingMessage): string {
    const fromGateway = req.headers[NODE_ACTOR_TENANT_HEADER];
    if (typeof fromGateway === 'string' && fromGateway.trim()) return assertValidIdentifier(fromGateway, 'tenantId');
    const fromHeader = req.headers['x-tenant-id'];
    if (typeof fromHeader === 'string' && fromHeader.trim()) return assertValidIdentifier(fromHeader, 'tenantId');
    return defaultTenant;
  }

  async function hydrateSession(
    sessionKey: string,
    tenantId: string,
    sessionId: string,
    durable: boolean
  ): Promise<CachedSession> {
    const cached = sessions.get(sessionKey);
    if (cached) {
      if (cached.durable !== durable) {
        throw new DurabilityModeMismatchError(sessionKey, cached.durable, durable);
      }
      if (!durable || cached.loadedFromBlob) return cached;
    }

    if (durable) {
      if (!blobStore) {
        throw new Error('BLOB_NOT_CONFIGURED');
      }
      const pathname = buildBlobPathname(blobPrefix, tenantId, sessionId);
      const stored = await blobStore.read(pathname);
      if (stored) {
        const parsed = parseSessionSnapshot(Buffer.from(stored.bytes).toString('utf8'));
        if (!parsed) {
          throw new Error(`Corrupt or unsupported session snapshot version in Blob (${pathname}).`);
        }
        const entry: CachedSession = {
          snapshot: { ...parsed, tenantId },
          etag: stored.etag,
          durable: true,
          loadedFromBlob: true,
        };
        sessions.set(sessionKey, entry);
        return entry;
      }
      const fresh: CachedSession = {
        snapshot: emptySessionSnapshot(sessionId, randomUUID(), tenantId),
        etag: null,
        durable: true,
        loadedFromBlob: true,
      };
      sessions.set(sessionKey, fresh);
      return fresh;
    }

    const fresh: CachedSession = {
      snapshot: emptySessionSnapshot(sessionId, randomUUID(), tenantId),
      etag: null,
      durable: false,
      loadedFromBlob: false,
    };
    sessions.set(sessionKey, fresh);
    return fresh;
  }

  async function commitSnapshot(
    sessionKey: string,
    tenantId: string,
    sessionId: string,
    entry: CachedSession,
    candidate: NodeSessionSnapshot,
    durable: boolean,
    isAccept: boolean
  ): Promise<{ readonly latencyMs: number }> {
    const bytes = isAccept ? assertAcceptSizeBudget(candidate) : assertTerminalSizeBudget(candidate);
    if (!durable) {
      entry.snapshot = candidate;
      return { latencyMs: 0 };
    }
    if (!blobStore) throw new Error('BLOB_NOT_CONFIGURED');
    const pathname = buildBlobPathname(blobPrefix, tenantId, sessionId);
    try {
      const res = await blobStore.cas(pathname, bytes, entry.etag);
      entry.snapshot = candidate;
      entry.etag = res.etag;
      entry.loadedFromBlob = true;
      return { latencyMs: res.latencyMs };
    } catch (err) {
      if (err instanceof CasConflictError) {
        // Another owner won in Blob: invalidate cache and stop any local active run that held stale ownership.
        invalidateSession(sessionKey);
        const active = activeRuns.get(sessionKey);
        if (active && active.ownerGeneration === entry.snapshot.ownerGeneration) {
          active.abortController.abort(new Error('ownership_lost'));
        }
      }
      throw err;
    }
  }

  function resolveFixtureSettings(body: Record<string, unknown>) {
    const fixtureUrl =
      (typeof body.fixtureUrl === 'string' && body.fixtureUrl.trim()) ||
      config.fixtureUrl ||
      process.env.BENCH_FIXTURE_URL ||
      '';
    const allowedOriginsRaw =
      config.allowedOrigins ??
      (process.env.BENCH_FIXTURE_ALLOWED_ORIGINS
        ? process.env.BENCH_FIXTURE_ALLOWED_ORIGINS.split(',').map((s) => s.trim()).filter(Boolean)
        : []);
    const allowLocalHttp =
      config.allowLocalHttp ??
      (process.env.BENCH_FIXTURE_ALLOW_LOCAL_HTTP === '1' || process.env.BENCH_FIXTURE_ALLOW_LOCAL_HTTP === 'true');
    const fixtureToken = config.fixtureToken ?? process.env.BENCH_FIXTURE_TOKEN ?? '';
    const bypassSecret = config.bypassSecret ?? process.env.VERCEL_AUTOMATION_BYPASS_SECRET ?? '';
    const url = assertAllowlistedFixtureUrl(fixtureUrl, {
      allowedOrigins: allowedOriginsRaw,
      allowLocalHttp,
    });
    return { url, allowedOrigins: allowedOriginsRaw, allowLocalHttp, fixtureToken, bypassSecret };
  }

  function baseHeaders(extra: Record<string, string> = {}): Record<string, string> {
    return {
      'cache-control': 'no-store',
      [NODE_ACTOR_LANE_HEADER]: NODE_ACTOR_LANE,
      [NODE_ACTOR_NONCE_HEADER]: processNonce,
      ...extra,
    };
  }

  function sendJson(res: ServerResponse, status: number, body: unknown, extraHeaders: Record<string, string> = {}) {
    res.writeHead(status, baseHeaders({ 'content-type': 'application/json', ...extraHeaders }));
    res.end(JSON.stringify(body));
  }

  function checkAuth(req: IncomingMessage): boolean {
    if (!authToken) return true;
    const auth = req.headers.authorization;
    if (auth === `Bearer ${authToken}`) return true;
    if (req.headers[NODE_ACTOR_TOKEN_HEADER] === authToken) return true;
    return false;
  }

  async function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
    const raw = Buffer.concat(chunks).toString('utf8').trim();
    if (!raw) return {};
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new Error('Request body must be a JSON object');
    }
    return parsed as Record<string, unknown>;
  }

  async function runFixedTurnStream(params: {
    readonly res: ServerResponse;
    readonly runId: string;
    readonly caseName: BenchCase;
    readonly cadence: BenchCadence;
    readonly runToken: ActiveRun;
    readonly fixture: ReturnType<typeof resolveFixtureSettings>;
  }): Promise<{ readonly text: string; readonly toolCount: number; readonly steerCount: number; readonly canceled: boolean }> {
    const { res, runId, caseName, cadence, runToken, fixture } = params;
    const writeNdjson = (obj: Record<string, unknown>) => {
      if (!res.writableEnded && !res.destroyed) {
        res.write(`${JSON.stringify(obj)}\n`);
      }
    };

    const drainSteers = (): number => {
      let applied = 0;
      while (runToken.pendingSteers.length > 0) {
        const text = runToken.pendingSteers.shift()!;
        applied++;
        writeNdjson({ type: 'steer.applied', text, runId });
      }
      return applied;
    };

    let toolResultsCount = 0;
    let callIndex = 0;
    let fullText = '';
    let steerCount = 0;

    for (;;) {
      if (runToken.abortController.signal.aborted) {
        return { text: fullText, toolCount: toolResultsCount, steerCount, canceled: true };
      }
      steerCount += drainSteers();

      const reqBody: BenchFixtureRequest = {
        protocol: BENCH_FIXTURE_PROTOCOL,
        runId,
        lane: NODE_ACTOR_LANE,
        caseName,
        cadence,
        callIndex,
        toolResultsCount,
      };
      const reqHeaders: Record<string, string> = {
        'content-type': 'application/json',
        [BENCH_FIXTURE_CLIENT_HEADER]: BENCH_FIXTURE_PROTOCOL,
        'x-bench-run-id': runId,
        'x-bench-lane': NODE_ACTOR_LANE,
        'x-bench-case': caseName,
        'x-bench-cadence': cadence,
        'x-bench-call-index': String(callIndex),
      };
      if (fixture.fixtureToken) reqHeaders[BENCH_FIXTURE_TOKEN_HEADER] = fixture.fixtureToken;
      if (fixture.bypassSecret) reqHeaders['x-vercel-protection-bypass'] = fixture.bypassSecret;

      const callerStartPerf = performance.now();
      let upstream: Response;
      try {
        upstream = await fetch(fixture.url.toString(), {
          method: 'POST',
          headers: reqHeaders,
          body: JSON.stringify(reqBody),
          redirect: 'error',
          signal: runToken.abortController.signal,
        });
      } catch (err) {
        if (runToken.abortController.signal.aborted) {
          return { text: fullText, toolCount: toolResultsCount, steerCount, canceled: true };
        }
        throw err;
      }

      if (!upstream.ok || !upstream.body) {
        throw new Error(`Fixture HTTP ${upstream.status}`);
      }
      assertFixtureIdentityResponse(upstream.headers);

      const reader = upstream.body.getReader();
      const dec = new TextDecoder();
      const sseState = { buffer: '' };
      let callerFirstFrameMs = -1;
      let serverSpan: BenchFixtureServerSpan | undefined;
      let pendingToolCall: { readonly toolCallId: string; readonly toolName: string; readonly input: { seq: number; runId: string } } | undefined;

      try {
        for (;;) {
          if (runToken.abortController.signal.aborted) {
            await reader.cancel().catch(() => undefined);
            return { text: fullText, toolCount: toolResultsCount, steerCount, canceled: true };
          }
          const { done, value } = await reader.read();
          if (done) break;
          const frames = parseSseFrames(dec.decode(value, { stream: true }), sseState);
          for (const frame of frames) {
            if (runToken.abortController.signal.aborted) {
              await reader.cancel().catch(() => undefined);
              return { text: fullText, toolCount: toolResultsCount, steerCount, canceled: true };
            }
            steerCount += drainSteers();
            if (frame.event === 'delta') {
              if (callerFirstFrameMs < 0) callerFirstFrameMs = round3(performance.now() - callerStartPerf);
              const ev = JSON.parse(frame.data) as BenchFixtureDeltaEvent;
              if (ev.type === 'text-delta') {
                fullText += ev.delta;
                writeNdjson({ type: 'text.delta', delta: ev.delta, runId });
              } else if (ev.type === 'tool-call-end') {
                pendingToolCall = { toolCallId: ev.toolCallId, toolName: ev.toolName, input: ev.input };
              }
            } else if (frame.event === 'span') {
              serverSpan = JSON.parse(frame.data) as BenchFixtureServerSpan;
            }
          }
        }
      } catch (err) {
        if (runToken.abortController.signal.aborted) {
          return { text: fullText, toolCount: toolResultsCount, steerCount, canceled: true };
        }
        throw err;
      }

      const callerTotalMs = round3(performance.now() - callerStartPerf);
      if (!serverSpan) throw new Error('Fixture stream ended without event: span');

      const modelSpan: BenchModelSpan = {
        v: 1,
        spanId: serverSpan.spanId,
        runId,
        lane: NODE_ACTOR_LANE,
        callIndex,
        caseName,
        cadence,
        finishReason: serverSpan.finishReason,
        providerFirstFrameMs: serverSpan.providerFirstFrameMs,
        providerTotalMs: serverSpan.providerTotalMs,
        fixtureProcessNonce: serverSpan.fixtureProcessNonce,
        fixtureDeploymentId: serverSpan.fixtureDeploymentId,
        fixtureRegion: serverSpan.fixtureRegion,
        callerStartPerfMs: round3(callerStartPerf),
        callerFirstFrameMs: callerFirstFrameMs < 0 ? callerTotalMs : callerFirstFrameMs,
        callerTotalMs,
        callerProcessNonce: processNonce,
        callerDeploymentId: deploymentId,
        callerRegion: region,
        workflowStepId: null,
        workflowAttempt: null,
      };

      writeNdjson({
        type: 'step.completed',
        runId,
        callIndex,
        finishReason: serverSpan.finishReason,
        providerMetadata: { gateway: { generationId: encodeBenchSpan(modelSpan) } },
      });

      callIndex++;
      if (!pendingToolCall) {
        steerCount += drainSteers();
        return { text: fullText, toolCount: toolResultsCount, steerCount, canceled: false };
      }

      const toolSpan = executeBenchSafeTool(pendingToolCall.input);
      const stampedToolSpan = { ...toolSpan, toolProcessNonce: processNonce };
      toolResultsCount++;
      writeNdjson({
        type: 'tool.result',
        runId,
        toolCallId: pendingToolCall.toolCallId,
        toolName: pendingToolCall.toolName,
        output: stampedToolSpan,
      });
      steerCount += drainSteers();
    }
  }

  async function runEveTurnStream(params: {
    readonly res: ServerResponse;
    readonly entry: CachedSession;
    readonly sessionId: string;
    readonly runId: string;
    readonly caseName: BenchCase;
    readonly cadence: BenchCadence;
    readonly runToken: ActiveRun;
    readonly fixture: ReturnType<typeof resolveFixtureSettings>;
  }): Promise<{ readonly text: string; readonly toolCount: number; readonly steerCount: number; readonly canceled: boolean; readonly eveHistory: readonly unknown[] }> {
    const { res, entry, sessionId, runId, caseName, cadence, runToken, fixture } = params;
    const writeNdjson = (obj: Record<string, unknown>) => {
      if (!res.writableEnded && !res.destroyed) {
        res.write(`${JSON.stringify(obj)}\n`);
      }
    };

    const toolInputSchema = jsonSchema<{ seq: number; runId: string }>({
      type: 'object',
      properties: {
        seq: { type: 'number' },
        runId: { type: 'string' },
      },
      required: ['seq', 'runId'],
      additionalProperties: false,
    });

    const model = createFixtureLanguageModel({
      lane: NODE_ACTOR_LANE,
      fixtureUrl: fixture.url.toString(),
      allowedOrigins: fixture.allowedOrigins,
      allowLocalHttp: fixture.allowLocalHttp,
      fixtureToken: fixture.fixtureToken || undefined,
      headers: fixture.bypassSecret ? { 'x-vercel-protection-bypass': fixture.bypassSecret } : undefined,
    });

    let toolCount = 0;
    let steerCount = 0;
    let fullText = '';

    const drainSteers = () => {
      while (runToken.pendingSteers.length > 0) {
        const text = runToken.pendingSteers.shift()!;
        steerCount++;
        writeNdjson({ type: 'steer.applied', text, runId });
      }
    };

    const tools = new Map<string, unknown>([
      [
        BENCH_SAFE_TOOL_NAME,
        {
          name: BENCH_SAFE_TOOL_NAME,
          description: 'Deterministic safe benchmark tool with zero side effects.',
          inputSchema: toolInputSchema,
          execute: async (input: { seq: number; runId: string }) => {
            toolCount++;
            const span = executeBenchSafeTool(input);
            return { ...span, toolProcessNonce: processNonce };
          },
        },
      ],
    ]);

    if (!entry.eveSession) {
      // Cold restore: hydrate persisted Eve history from the single Blob snapshot.
      const restoredHistory = Array.isArray(entry.snapshot.eveHistory) ? [...entry.snapshot.eveHistory] : [];
      entry.eveSession = {
        sessionId,
        continuationToken: randomUUID(),
        history: restoredHistory,
        compaction: { recentWindowSize: 6, threshold: 200_000 },
        agent: {
          system: 'You are a deterministic benchmark agent. Follow the benchmark fixture.',
          reasoning: 'none',
          modelReference: { id: 'bench-fixture/fixture-n' },
          tools: [
            {
              name: BENCH_SAFE_TOOL_NAME,
              description: 'Deterministic safe benchmark tool with zero side effects.',
              inputSchema: toolInputSchema,
            },
          ],
        },
      };
    }

    const createToolLoopHarness = await loadCreateToolLoopHarness();
    const stepFn = createToolLoopHarness({
      resolveModel: async () => model,
      tools,
      abortSignal: runToken.abortController.signal,
      handleEvent: async (ev: EveEvent) => {
        drainSteers();
        if (ev.type === 'text.delta' || ev.type === 'assistant.delta') {
          const delta = typeof ev.data?.delta === 'string' ? ev.data.delta : '';
          fullText += delta;
          writeNdjson({ type: 'text.delta', delta, runId });
        } else if (ev.type === 'step.completed') {
          writeNdjson({
            type: 'step.completed',
            runId,
            providerMetadata: ev.data?.providerMetadata,
          });
        } else if (ev.type === 'tool.completed' || ev.type === 'tool.result') {
          writeNdjson({
            type: 'tool.result',
            runId,
            toolName: ev.data?.toolName ?? BENCH_SAFE_TOOL_NAME,
            output: ev.data?.output ?? ev.data?.result,
          });
        } else if (ev.type !== 'turn.completed' && ev.type !== 'turn.canceled') {
          writeNdjson({ type: ev.type, runId, data: ev.data ?? {} });
        }
      },
    });

    const promptText = formatBenchPrompt({ runId, caseName, cadence });
    const getHistory = () => (Array.isArray(entry.eveSession?.history) ? (entry.eveSession.history as unknown[]) : []);
    try {
      let result = await stepFn(entry.eveSession, { message: promptText });
      entry.eveSession = result.session;
      drainSteers();
      while (typeof result.next === 'function') {
        if (runToken.abortController.signal.aborted) {
          return { text: fullText, toolCount, steerCount, canceled: true, eveHistory: getHistory() };
        }
        const nextStep = result.next as (session: Record<string, unknown>) => Promise<{ next: unknown; session: Record<string, unknown> }>;
        result = await nextStep(entry.eveSession);
        entry.eveSession = result.session;
        drainSteers();
      }
      if (runToken.abortController.signal.aborted) {
        return { text: fullText, toolCount, steerCount, canceled: true, eveHistory: getHistory() };
      }
      return { text: fullText, toolCount, steerCount, canceled: false, eveHistory: getHistory() };
    } catch (err) {
      if (runToken.abortController.signal.aborted) {
        return { text: fullText, toolCount, steerCount, canceled: true, eveHistory: getHistory() };
      }
      throw err;
    }
  }

  async function handleRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const rawPath = url.pathname;
    const normalizedPath = rawPath.replace(/^\/actors\/eve(?=\/|$)/, '').replace(/^\/api(?=\/|$)/, '') || '/';

    if (req.method === 'GET' && (normalizedPath === '/healthz' || normalizedPath === '/health')) {
      sendJson(res, 200, {
        ok: true,
        lane: NODE_ACTOR_LANE,
        protocol: BENCH_FIXTURE_PROTOCOL,
        processNonce,
        deploymentId,
        region,
        blobConfigured: Boolean(blobStore),
        durableDefault,
      });
      return;
    }

    if (!checkAuth(req)) {
      sendJson(res, 401, { error: 'unauthorized' });
      return;
    }

    let tenantId: string;
    try {
      tenantId = resolveTenantId(req);
    } catch (err) {
      sendJson(res, 400, { error: 'invalid_identifier', message: err instanceof Error ? err.message : String(err) });
      return;
    }

    // Route: GET /sessions/:id/events?after=<cursor>&durable=1
    const eventsMatch = /^\/sessions\/([^/]+)\/events$/.exec(normalizedPath);
    if (req.method === 'GET' && eventsMatch) {
      let sessionId: string;
      let sessionKey: string;
      try {
        sessionId = resolveCanonicalSessionId({
          path: decodeURIComponent(eventsMatch[1]!),
          query: url.searchParams.get('sessionId') ?? undefined,
        });
        sessionKey = deriveTenantAffinityId(tenantId, sessionId);
      } catch (err) {
        sendJson(res, 400, { error: 'invalid_identifier', message: err instanceof Error ? err.message : String(err) });
        return;
      }
      const after = Math.max(0, Number(url.searchParams.get('after') ?? '0') || 0);
      const durableParam = url.searchParams.get('durable');
      const durable =
        durableParam === '1' || durableParam === 'true'
          ? true
          : durableParam === '0' || durableParam === 'false'
          ? false
          : durableDefault || Boolean(blobStore);

      if (durable && !blobStore) {
        sendJson(res, 503, { error: 'blob_not_configured', message: 'durable replay requested without private Blob store.' });
        return;
      }

      try {
        const entry = await withSessionMutationLock(sessionKey, () => hydrateSession(sessionKey, tenantId, sessionId, durable));
        const snap = entry.snapshot;
        sendJson(res, 200, {
          tenantId,
          sessionId: snap.sessionId,
          revision: snap.revision,
          ownerGeneration: snap.ownerGeneration,
          state: snap.state,
          cursor: snap.cursor,
          historyLength: Array.isArray(snap.eveHistory) ? snap.eveHistory.length : 0,
          processNonce,
          events: snap.events.filter((e) => e.seq > after),
        });
      } catch (err) {
        if (err instanceof DurabilityModeMismatchError) {
          sendJson(res, 409, { error: 'durability_mode_mismatch', message: err.message });
        } else {
          sendJson(res, 500, { error: err instanceof Error ? err.message : String(err) });
        }
      }
      return;
    }

    // Route: POST /sessions/:id/steer
    const steerMatch = /^\/sessions\/([^/]+)\/steer$/.exec(normalizedPath);
    if (req.method === 'POST' && steerMatch) {
      let body: Record<string, unknown>;
      try {
        body = await readJsonBody(req);
      } catch (err) {
        sendJson(res, 400, { error: err instanceof Error ? err.message : 'Invalid JSON' });
        return;
      }
      let sessionId: string;
      let sessionKey: string;
      try {
        sessionId = resolveCanonicalSessionId({
          path: decodeURIComponent(steerMatch[1]!),
          query: url.searchParams.get('sessionId') ?? undefined,
          body: typeof body.sessionId === 'string' ? body.sessionId : undefined,
        });
        sessionKey = deriveTenantAffinityId(tenantId, sessionId);
      } catch (err) {
        sendJson(res, 400, { error: 'invalid_identifier', message: err instanceof Error ? err.message : String(err) });
        return;
      }
      const text = typeof body.text === 'string' ? body.text : '';
      const deliveryId = typeof body.deliveryId === 'string' ? body.deliveryId : '';
      const durable = typeof body.durable === 'boolean' ? body.durable : durableDefault;
      if (!text) {
        sendJson(res, 400, { error: 'steer text is required' });
        return;
      }
      if (durable && !blobStore) {
        sendJson(res, 503, { error: 'blob_not_configured' });
        return;
      }

      const fp = fingerprintPayload({ op: 'steer', tenantId, sessionId, text });
      try {
        const result = await withSessionMutationLock(sessionKey, async () => {
          const entry = await hydrateSession(sessionKey, tenantId, sessionId, durable);
          const snap = entry.snapshot;
          const dup = checkDelivery(snap.deliveries, deliveryId, fp);
          if (dup.found) {
            if (dup.conflict) return { status: 409, body: { error: 'delivery_conflict', deliveryId } };
            return {
              status: 200,
              body: { ok: true, duplicate: true, admitted: false, priorStatus: dup.priorStatus, revision: snap.revision, cursor: snap.cursor },
            };
          }
          const nextCursor = snap.cursor + 1;
          const candidate: NodeSessionSnapshot = {
            ...snap,
            tenantId,
            revision: snap.revision + 1,
            ownerGeneration: snap.ownerGeneration || randomUUID(),
            cursor: nextCursor,
            deliveries: upsertDelivery(snap.deliveries, { id: deliveryId, fingerprint: fp, status: 'completed' }),
            steers: [...snap.steers, text].slice(-32),
            events: appendCommittedEvent(snap.events, { seq: nextCursor, type: 'steer.admitted', data: { text } }),
          };
          const { latencyMs } = await commitSnapshot(sessionKey, tenantId, sessionId, entry, candidate, durable, true);
          const active = activeRuns.get(sessionKey);
          if (active && active.ownerGeneration === candidate.ownerGeneration) {
            active.pendingSteers.push(text);
          }
          return {
            status: 200,
            body: { ok: true, admitted: true, revision: candidate.revision, cursor: candidate.cursor, blobWriteMs: latencyMs },
          };
        });
        sendJson(res, result.status, result.body);
      } catch (err) {
        if (err instanceof DurabilityModeMismatchError) {
          sendJson(res, 409, { error: 'durability_mode_mismatch', message: err.message });
        } else if (err instanceof CasConflictError) {
          sendJson(res, 409, { error: 'cas_conflict', message: err.message });
        } else if (err instanceof BlobOversizeError) {
          sendJson(res, 413, { error: 'session_oversize', message: err.message });
        } else if (err instanceof BlobUncertainError) {
          invalidateSession(sessionKey);
          sendJson(res, 503, { error: 'blob_uncertain', message: err.message });
        } else {
          sendJson(res, 500, { error: err instanceof Error ? err.message : String(err) });
        }
      }
      return;
    }

    // Route: POST /sessions/:id/cancel
    // Fencing invariant #1: check delivery identity AND commit cancel to Blob BEFORE signaling abort to the matching run.
    const cancelMatch = /^\/sessions\/([^/]+)\/cancel$/.exec(normalizedPath);
    if (req.method === 'POST' && cancelMatch) {
      let body: Record<string, unknown>;
      try {
        body = await readJsonBody(req);
      } catch (err) {
        sendJson(res, 400, { error: err instanceof Error ? err.message : 'Invalid JSON' });
        return;
      }
      let sessionId: string;
      let sessionKey: string;
      try {
        sessionId = resolveCanonicalSessionId({
          path: decodeURIComponent(cancelMatch[1]!),
          query: url.searchParams.get('sessionId') ?? undefined,
          body: typeof body.sessionId === 'string' ? body.sessionId : undefined,
        });
        sessionKey = deriveTenantAffinityId(tenantId, sessionId);
      } catch (err) {
        sendJson(res, 400, { error: 'invalid_identifier', message: err instanceof Error ? err.message : String(err) });
        return;
      }
      const deliveryId = typeof body.deliveryId === 'string' ? body.deliveryId : '';
      const targetRunId = typeof body.runId === 'string' ? body.runId : '';
      const reason = typeof body.reason === 'string' ? body.reason : 'client_cancel';
      const durable = typeof body.durable === 'boolean' ? body.durable : durableDefault;

      if (durable && !blobStore) {
        sendJson(res, 503, { error: 'blob_not_configured' });
        return;
      }

      const fp = fingerprintPayload({ op: 'cancel', tenantId, sessionId, runId: targetRunId, reason });
      try {
        const result = await withSessionMutationLock(sessionKey, async () => {
          const entry = await hydrateSession(sessionKey, tenantId, sessionId, durable);
          const snap = entry.snapshot;
          const dup = checkDelivery(snap.deliveries, deliveryId, fp);
          if (dup.found) {
            if (dup.conflict) return { status: 409, body: { error: 'delivery_conflict', deliveryId } };
            return {
              status: 200,
              body: { ok: true, duplicate: true, canceled: false, priorStatus: dup.priorStatus, revision: snap.revision, cursor: snap.cursor },
            };
          }

          const nextCursor = snap.cursor + 1;
          const candidate: NodeSessionSnapshot = {
            ...snap,
            tenantId,
            revision: snap.revision + 1,
            ownerGeneration: snap.ownerGeneration || randomUUID(),
            state: 'canceled',
            cursor: nextCursor,
            deliveries: upsertDelivery(snap.deliveries, { id: deliveryId, fingerprint: fp, status: 'canceled', runId: targetRunId || undefined }),
            events: appendCommittedEvent(snap.events, { seq: nextCursor, type: 'cancel.admitted', data: { runId: targetRunId, reason } }),
          };

          // Commit cancel to Blob FIRST before signaling abort.
          const { latencyMs } = await commitSnapshot(sessionKey, tenantId, sessionId, entry, candidate, durable, true);

          let signaled = false;
          const active = activeRuns.get(sessionKey);
          if (active && active.ownerGeneration === candidate.ownerGeneration && (!targetRunId || active.runId === targetRunId)) {
            active.abortController.abort(new Error(reason));
            signaled = true;
          }
          return {
            status: 200,
            body: { ok: true, canceled: true, signaled, revision: candidate.revision, cursor: candidate.cursor, blobWriteMs: latencyMs },
          };
        });
        sendJson(res, result.status, result.body);
      } catch (err) {
        if (err instanceof DurabilityModeMismatchError) {
          sendJson(res, 409, { error: 'durability_mode_mismatch', message: err.message });
        } else if (err instanceof CasConflictError) {
          sendJson(res, 409, { error: 'cas_conflict', message: err.message });
        } else if (err instanceof BlobOversizeError) {
          sendJson(res, 413, { error: 'session_oversize', message: err.message });
        } else if (err instanceof BlobUncertainError) {
          invalidateSession(sessionKey);
          sendJson(res, 503, { error: 'blob_uncertain', message: err.message });
        } else {
          sendJson(res, 500, { error: err instanceof Error ? err.message : String(err) });
        }
      }
      return;
    }

    // Route: Turn endpoints
    const sessionTurnMatch = /^\/sessions\/([^/]+)\/turns$/.exec(normalizedPath);
    const isFixedAlias = normalizedPath === '/bench/n/fixed/turn' || normalizedPath === '/bench/t0/turn' || normalizedPath === '/t0/turn';
    const isEveAlias = normalizedPath === '/bench/n/eve/turn';

    if (req.method === 'POST' && (sessionTurnMatch || isFixedAlias || isEveAlias)) {
      if (config.busyFailuresRemaining && config.busyFailuresRemaining.count > 0) {
        config.busyFailuresRemaining.count--;
        const retryAfter = String(config.busyFailuresRemaining.retryAfterSec ?? 0.05);
        sendJson(res, 503, { error: 'actor_busy', retryAfter }, { 'retry-after': retryAfter });
        return;
      }

      let body: Record<string, unknown>;
      try {
        body = await readJsonBody(req);
      } catch (err) {
        sendJson(res, 400, { error: err instanceof Error ? err.message : 'Invalid JSON' });
        return;
      }

      let sessionId: string;
      let sessionKey: string;
      try {
        sessionId = resolveCanonicalSessionId({
          path: sessionTurnMatch ? decodeURIComponent(sessionTurnMatch[1]!) : undefined,
          query: url.searchParams.get('sessionId') ?? undefined,
          body: typeof body.sessionId === 'string' ? body.sessionId : undefined,
        });
        sessionKey = deriveTenantAffinityId(tenantId, sessionId);
      } catch (err) {
        sendJson(res, 400, { error: 'invalid_identifier', message: err instanceof Error ? err.message : String(err) });
        return;
      }
      const deliveryId = typeof body.deliveryId === 'string' ? body.deliveryId : '';
      const explicitRunId = typeof body.runId === 'string' && body.runId.trim() ? body.runId.trim() : '';
      const runId = explicitRunId || (deliveryId ? `run_${deliveryId}` : `run_${randomUUID()}`);
      const caseName: BenchCase =
        body.caseName === 'tool-1' || body.caseName === 'tool-10' ? body.caseName : 'chat';
      const cadence: BenchCadence = body.cadence === 'paced' ? 'paced' : 'instant';
      const durable = typeof body.durable === 'boolean' ? body.durable : durableDefault;
      const mode: NodeActorMode = isFixedAlias
        ? 'fixed'
        : isEveAlias
        ? 'eve'
        : body.mode === 'fixed'
        ? 'fixed'
        : 'eve';
      const metadata = body.metadata && typeof body.metadata === 'object' && !Array.isArray(body.metadata)
        ? (body.metadata as Record<string, unknown>)
        : undefined;

      // Fencing invariant #3: fail closed when durable:true is requested without private Blob configured.
      if (durable && !blobStore) {
        sendJson(res, 503, {
          error: 'blob_not_configured',
          message: 'durable:true requested but private Blob store is not configured (fail closed).',
        });
        return;
      }

      // Origin allowlist check precedes acceptance.
      let fixture: ReturnType<typeof resolveFixtureSettings>;
      try {
        fixture = resolveFixtureSettings(body);
      } catch (err) {
        sendJson(res, 400, { error: 'fixture_not_allowed', message: err instanceof Error ? err.message : String(err) });
        return;
      }

      const fp = fingerprintPayload({
        op: 'turn',
        tenantId,
        sessionId,
        runId: explicitRunId,
        caseName,
        cadence,
        mode,
        metadata: metadata ?? null,
      });
      const blobWriteLatenciesMs: number[] = [];

      // Phase A: Admit + persist input BEFORE ACK (serialized per-session mutation).
      let admitted:
        | { readonly kind: 'respond'; readonly status: number; readonly body: unknown }
        | { readonly kind: 'run'; readonly entry: CachedSession; readonly runToken: ActiveRun; readonly acceptRevision: number; readonly acceptCursor: number };

      try {
        admitted = await withSessionMutationLock(sessionKey, async () => {
          const entry = await hydrateSession(sessionKey, tenantId, sessionId, durable);
          const snap = entry.snapshot;

          const dup = checkDelivery(snap.deliveries, deliveryId, fp);
          if (dup.found) {
            if (dup.conflict) {
              return { kind: 'respond' as const, status: 409, body: { error: 'delivery_conflict', deliveryId } };
            }
            return {
              kind: 'respond' as const,
              status: 200,
              body: {
                ok: true,
                duplicate: true,
                priorStatus: dup.priorStatus,
                ownerGeneration: snap.ownerGeneration,
                revision: snap.revision,
                cursor: snap.cursor,
                events: snap.events,
                processNonce,
              },
            };
          }

          // Fencing invariant #2: reject overlapping distinct turns while a session turn is already streaming.
          const existingActive = activeRuns.get(sessionKey);
          if (existingActive) {
            return {
              kind: 'respond' as const,
              status: 409,
              body: { error: 'turn_in_progress', activeRunId: existingActive.runId },
            };
          }

          // Claim a fresh process-bound owner generation on cold restore / new ownership.
          const nextOwnerGen = snap.ownerGeneration.startsWith(`${processNonce}:`)
            ? snap.ownerGeneration
            : `${processNonce}:${randomUUID().slice(0, 8)}`;
          const nextCursor = snap.cursor + 1;
          const acceptCandidate: NodeSessionSnapshot = {
            ...snap,
            tenantId,
            revision: snap.revision + 1,
            ownerGeneration: nextOwnerGen,
            state: 'running',
            cursor: nextCursor,
            deliveries: upsertDelivery(snap.deliveries, { id: deliveryId, fingerprint: fp, status: 'accepted', runId }),
            events: appendCommittedEvent(snap.events, {
              seq: nextCursor,
              type: 'turn.accepted',
              data: { runId, caseName, cadence, mode },
            }),
            ...(metadata ? { metadata: { ...(snap.metadata ?? {}), ...metadata } } : {}),
          };

          const runToken: ActiveRun = {
            runId,
            deliveryId,
            ownerGeneration: nextOwnerGen,
            durable,
            abortController: new AbortController(),
            pendingSteers: [],
          };

          try {
            const { latencyMs } = await commitSnapshot(sessionKey, tenantId, sessionId, entry, acceptCandidate, durable, true);
            if (durable) blobWriteLatenciesMs.push(latencyMs);
          } catch (err) {
            if (err instanceof BlobUncertainError && durable && deliveryId) {
              invalidateSession(sessionKey);
              const reloaded = await hydrateSession(sessionKey, tenantId, sessionId, true);
              const rec = checkDelivery(reloaded.snapshot.deliveries, deliveryId, fp);
              if (rec.found && !rec.conflict) {
                return {
                  kind: 'respond' as const,
                  status: 200,
                  body: {
                    ok: true,
                    duplicate: true,
                    reconciled: true,
                    priorStatus: rec.priorStatus,
                    ownerGeneration: reloaded.snapshot.ownerGeneration,
                    revision: reloaded.snapshot.revision,
                    cursor: reloaded.snapshot.cursor,
                    events: reloaded.snapshot.events,
                    processNonce,
                  },
                };
              }
            }
            throw err;
          }

          activeRuns.set(sessionKey, runToken);
          return {
            kind: 'run' as const,
            entry,
            runToken,
            acceptRevision: acceptCandidate.revision,
            acceptCursor: acceptCandidate.cursor,
          };
        });
      } catch (err) {
        if (err instanceof DurabilityModeMismatchError) {
          sendJson(res, 409, { error: 'durability_mode_mismatch', message: err.message });
        } else if (err instanceof CasConflictError) {
          sendJson(res, 409, { error: 'cas_conflict', message: err.message });
        } else if (err instanceof BlobOversizeError) {
          sendJson(res, 413, { error: 'session_oversize', message: err.message });
        } else if (err instanceof BlobUncertainError) {
          invalidateSession(sessionKey);
          sendJson(res, 503, { error: 'blob_uncertain', message: err.message });
        } else {
          sendJson(res, 500, { error: err instanceof Error ? err.message : String(err) });
        }
        return;
      }

      if (admitted.kind === 'respond') {
        sendJson(res, admitted.status, admitted.body);
        return;
      }

      // Phase B: Open streaming NDJSON response (does NOT hold the mutation lock!).
      const { entry, runToken, acceptRevision, acceptCursor } = admitted;
      res.writeHead(200, baseHeaders({ 'content-type': 'application/x-ndjson; charset=utf-8' }));
      res.write(
        `${JSON.stringify({
          type: 'turn.started',
          tenantId,
          sessionId,
          runId,
          ownerGeneration: runToken.ownerGeneration,
          lane: NODE_ACTOR_LANE,
          mode,
          durable,
          revision: acceptRevision,
          cursor: acceptCursor,
          processNonce,
        })}\n`
      );

      let outcome: {
        readonly text: string;
        readonly toolCount: number;
        readonly steerCount: number;
        readonly canceled: boolean;
        readonly eveHistory?: readonly unknown[];
      };
      try {
        outcome =
          mode === 'fixed'
            ? await runFixedTurnStream({ res, runId, caseName, cadence, runToken, fixture })
            : await runEveTurnStream({ res, entry, sessionId, runId, caseName, cadence, runToken, fixture });
      } catch (err) {
        await withSessionMutationLock(sessionKey, async () => {
          if (activeRuns.get(sessionKey) === runToken) activeRuns.delete(sessionKey);
        });
        if (!res.writableEnded && !res.destroyed) {
          res.write(`${JSON.stringify({ type: 'turn.failed', runId, error: err instanceof Error ? err.message : String(err) })}\n`);
          res.end();
        }
        return;
      }

      // Phase C: Terminal commit fenced strictly to admitted runToken AND matching ownerGeneration.
      let finalRevision = entry.snapshot.revision;
      let finalCursor = entry.snapshot.cursor;
      let commitError: string | undefined;

      try {
        await withSessionMutationLock(sessionKey, async () => {
          try {
            if (activeRuns.get(sessionKey) !== runToken) {
              throw new CasConflictError('Run lost active slot fence before terminal commit');
            }
            const latestEntry = sessions.get(sessionKey);
            if (!latestEntry) {
              throw new CasConflictError('Session cache was invalidated after CAS conflict; stale finisher rejected');
            }
            if (latestEntry.durable !== runToken.durable) {
              throw new DurabilityModeMismatchError(sessionKey, latestEntry.durable, runToken.durable);
            }
            if (latestEntry.snapshot.ownerGeneration !== runToken.ownerGeneration) {
              throw new CasConflictError(
                `Owner generation mismatch on terminal commit (run=${runToken.ownerGeneration}, cached=${latestEntry.snapshot.ownerGeneration})`
              );
            }
            const snap = latestEntry.snapshot;
            const nextCursor = snap.cursor + 1;
            const termType = outcome.canceled ? 'turn.canceled' : 'turn.completed';
            const terminalCandidate: NodeSessionSnapshot = {
              ...snap,
              tenantId,
              revision: snap.revision + 1,
              state: outcome.canceled ? 'canceled' : 'idle',
              cursor: nextCursor,
              deliveries: upsertDelivery(snap.deliveries, {
                id: deliveryId,
                fingerprint: fp,
                status: outcome.canceled ? 'canceled' : 'completed',
                runId,
              }),
              events: appendCommittedEvent(snap.events, {
                seq: nextCursor,
                type: termType,
                data: { runId, text: outcome.text, toolCount: outcome.toolCount, steerCount: outcome.steerCount },
              }),
              ...(outcome.eveHistory !== undefined ? { eveHistory: outcome.eveHistory } : {}),
            };
            const { latencyMs } = await commitSnapshot(sessionKey, tenantId, sessionId, latestEntry, terminalCandidate, durable, false);
            if (durable) blobWriteLatenciesMs.push(latencyMs);
            finalRevision = terminalCandidate.revision;
            finalCursor = terminalCandidate.cursor;
          } finally {
            if (activeRuns.get(sessionKey) === runToken) {
              activeRuns.delete(sessionKey);
            }
          }
        });
      } catch (err) {
        commitError = err instanceof Error ? err.message : String(err);
      }

      if (!res.writableEnded && !res.destroyed) {
        if (commitError) {
          res.write(`${JSON.stringify({ type: 'turn.failed', runId, error: commitError, processNonce })}\n`);
        } else {
          res.write(
            `${JSON.stringify({
              type: outcome.canceled ? 'turn.canceled' : 'turn.completed',
              tenantId,
              sessionId,
              runId,
              ownerGeneration: runToken.ownerGeneration,
              lane: NODE_ACTOR_LANE,
              mode,
              durable,
              text: outcome.text,
              toolCount: outcome.toolCount,
              steerCount: outcome.steerCount,
              historyLength: outcome.eveHistory?.length ?? 0,
              revision: finalRevision,
              cursor: finalCursor,
              blobWriteCount: blobWriteLatenciesMs.length,
              blobWriteLatenciesMs,
              processNonce,
              deploymentId,
              region,
            })}\n`
          );
        }
        res.end();
      }
      return;
    }

    sendJson(res, 404, { error: 'not_found', path: rawPath });
  }

  return { handleRequest, invalidateSession, processNonce };
}

/**
 * Gateway handler that:
 * - Fails closed when `authToken` is missing (`503 gateway_auth_not_configured`)
 * - Authenticates every non-health request (`401` on invalid/missing bearer or token)
 * - Resolves ONE canonical `(tenantId, sessionId)` from path `/sessions/:id/...` OR
 *   request body `sessionId` for body-only fixed/eve turn routes (`400` if missing)
 * - Strips client-supplied affinity/tenant headers and overwrites `x-vercel-affinity-id`
 *   and `x-node-actor-tenant`
 * - Proxies to the strict actor worker's bound non-root route (`/actors/eve/...`) using
 *   `fetchWithBusyRetry` (max 2 retries on `503` before bytes with jitter + `Retry-After` inside 10 s).
 */
export function createNodeActorGatewayHandler(options: {
  readonly workerOrigin: string;
  readonly authToken?: string;
  readonly defaultTenant?: string;
}) {
  const workerOrigin = options.workerOrigin.replace(/\/+$/, '');
  const authToken = (options.authToken ?? process.env.NODE_ACTOR_AUTH_TOKEN ?? '').trim();
  const defaultTenant = assertValidIdentifier(options.defaultTenant ?? 'bench', 'tenantId');

  return async function handleGateway(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    if (req.method === 'GET' && (url.pathname === '/healthz' || url.pathname === '/health')) {
      const upstream = await fetch(`${workerOrigin}/healthz`, {
        headers: { [NODE_ACTOR_AFFINITY_HEADER]: 'healthz' },
      });
      const text = await upstream.text();
      res.writeHead(upstream.status, {
        'content-type': upstream.headers.get('content-type') ?? 'application/json',
        [NODE_ACTOR_LANE_HEADER]: upstream.headers.get(NODE_ACTOR_LANE_HEADER) ?? NODE_ACTOR_LANE,
        [NODE_ACTOR_NONCE_HEADER]: upstream.headers.get(NODE_ACTOR_NONCE_HEADER) ?? '',
      });
      res.end(text);
      return;
    }

    // Fail closed if gateway credentials are not configured.
    if (!authToken) {
      res.writeHead(503, { 'content-type': 'application/json' }).end(
        JSON.stringify({ error: 'gateway_auth_not_configured', message: 'NODE_ACTOR_AUTH_TOKEN must be configured on gateway.' })
      );
      return;
    }

    const auth = req.headers.authorization;
    const tok = req.headers[NODE_ACTOR_TOKEN_HEADER];
    if (auth !== `Bearer ${authToken}` && tok !== authToken) {
      res.writeHead(401, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'unauthorized' }));
      return;
    }

    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
    const body = req.method === 'GET' || req.method === 'HEAD' ? undefined : Buffer.concat(chunks);

    let tenant: string;
    try {
      const rawTenant = typeof req.headers['x-tenant-id'] === 'string' && req.headers['x-tenant-id'].trim()
        ? req.headers['x-tenant-id']
        : defaultTenant;
      tenant = assertValidIdentifier(rawTenant, 'tenantId');
    } catch (err) {
      res.writeHead(400, { 'content-type': 'application/json' }).end(
        JSON.stringify({ error: 'invalid_identifier', message: err instanceof Error ? err.message : String(err) })
      );
      return;
    }

    const pathMatch = /\/sessions\/([^/]+)/.exec(url.pathname);
    let bodySessionId: string | undefined;
    if (body && body.byteLength > 0) {
      try {
        const parsed = JSON.parse(body.toString('utf8')) as { sessionId?: unknown };
        if (typeof parsed?.sessionId === 'string' && parsed.sessionId.trim()) {
          bodySessionId = parsed.sessionId.trim();
        }
      } catch {
        // let worker reject malformed JSON
      }
    }

    let sessionId: string;
    let affinityId: string;
    try {
      sessionId = resolveCanonicalSessionId({
        path: pathMatch ? decodeURIComponent(pathMatch[1]!) : undefined,
        query: url.searchParams.get('sessionId') ?? undefined,
        body: bodySessionId,
      });
      affinityId = deriveTenantAffinityId(tenant, sessionId);
    } catch (err) {
      res.writeHead(400, { 'content-type': 'application/json' }).end(
        JSON.stringify({ error: 'invalid_identifier', message: err instanceof Error ? err.message : String(err) })
      );
      return;
    }

    // Strip any client-supplied affinity or internal tenant headers and overwrite with canonical tenant-scoped ID.
    const fwdHeaders = new Headers();
    for (const [k, v] of Object.entries(req.headers)) {
      const lower = k.toLowerCase();
      if (
        lower === 'host' ||
        lower === 'connection' ||
        lower === 'content-length' ||
        lower.includes('affinity') ||
        lower === NODE_ACTOR_TENANT_HEADER
      ) {
        continue;
      }
      if (typeof v === 'string') fwdHeaders.set(k, v);
      else if (Array.isArray(v)) fwdHeaders.set(k, v.join(', '));
    }
    fwdHeaders.set(NODE_ACTOR_AFFINITY_HEADER, affinityId);
    fwdHeaders.set(NODE_ACTOR_TENANT_HEADER, tenant);
    fwdHeaders.set(NODE_ACTOR_TOKEN_HEADER, authToken);

    const boundPath = url.pathname.startsWith('/actors/eve/') ? url.pathname : `/actors/eve${url.pathname}`;

    const { response: upstream } = await fetchWithBusyRetry(`${workerOrigin}${boundPath}${url.search}`, {
      method: req.method,
      headers: fwdHeaders,
      body,
      redirect: 'error',
    });

    const ALLOWED_RESPONSE_HEADERS = [
      'content-type',
      'cache-control',
      'x-accel-buffering',
      NODE_ACTOR_LANE_HEADER,
      NODE_ACTOR_NONCE_HEADER,
      'retry-after',
    ] as const;
    const outHeaders: Record<string, string> = {};
    for (const h of ALLOWED_RESPONSE_HEADERS) {
      const v = upstream.headers.get(h);
      if (v !== null) outHeaders[h] = v;
    }
    res.writeHead(upstream.status, outHeaders);
    res.flushHeaders?.();
    if (!upstream.body) {
      res.end();
      return;
    }
    const reader = upstream.body.getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      res.write(Buffer.from(value));
    }
    res.end();
  };
}

export async function startNodeActorServer(
  config: NodeActorConfig & { readonly host?: string; readonly port?: number } = {}
): Promise<NodeActorServer> {
  const { handleRequest, invalidateSession, processNonce } = createNodeActorHandler(config);
  const server = createServer((req, res) => {
    void handleRequest(req, res).catch((err) => {
      if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
    });
  });

  const host = config.host ?? '127.0.0.1';
  const port = config.port ?? 0;
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => resolve());
  });
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error('Failed to bind Node Actor server');
  const origin = `http://${host === '0.0.0.0' ? '127.0.0.1' : host}:${addr.port}`;
  return {
    origin,
    port: addr.port,
    processNonce,
    server,
    invalidateLocalCache: invalidateSession,
    close: () => new Promise<void>((resolve, reject) => server.close((err) => (err ? reject(err) : resolve()))),
  };
}
