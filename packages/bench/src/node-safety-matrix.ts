import { spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createServer as createHttpServer } from 'node:http';
import { createServer } from 'node:net';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  COMPLETION_RESERVE_BYTES,
  HttpBlobStore,
  MAX_SESSION_OBJECT_BYTES,
  startLocalBlobServer,
} from './blob-store.ts';
import { startLocalFixtureServer } from './eve-local.ts';
import { BENCH_FIXTURE_PROTOCOL, decodeBenchSpan } from './fixture-contract.ts';
import {
  buildBlobPathname,
  createNodeActorGatewayHandler,
  NODE_ACTOR_AFFINITY_HEADER,
  NODE_ACTOR_LANE,
  NODE_ACTOR_LANE_HEADER,
  NODE_ACTOR_NONCE_HEADER,
  parseSessionSnapshot,
  startNodeActorServer,
} from './node-actor.ts';
import { summarizeWithP95, type Summary } from './stats.ts';

export interface NodeSafetyCheckResult {
  readonly name: string;
  readonly pass: boolean;
  readonly detail: string;
}

export interface BlobWriteSizeStats {
  readonly sizeKiB: 4 | 64 | 256;
  readonly n: number;
  readonly stats: Summary & { p95: number };
  readonly pass: boolean;
}

export interface KillRecoveryRound {
  readonly round: number;
  readonly mode: 'eve' | 'fixed';
  readonly killPhase: 'mid-turn' | 'post-turn';
  readonly oldNonce: string;
  readonly newNonce: string;
  readonly persistedOwnerGen: string;
  readonly recoveryMs: number;
  readonly eventsRecovered: number;
  readonly fixtureCallsBeforeRedelivery: number;
  readonly fixtureCallsAfterRedelivery: number;
  readonly lostAcceptedInput: boolean;
  readonly duplicateEffect: boolean;
  readonly repeatedCommittedEvent: boolean;
  readonly staleCommit: boolean;
}

export interface NodeSafetyReport {
  readonly schema: 'durable-harness-node-safety-v1';
  readonly fixtureOnly: true;
  readonly matrix: 'node-safety';
  readonly meta: {
    readonly startedAt: string;
    readonly finishedAt: string;
    readonly runner: string;
    readonly n: number;
    readonly deploymentId: string | null;
    readonly sha: string | null;
    readonly region: string | null;
    readonly note?: string;
  };
  readonly checks: readonly NodeSafetyCheckResult[];
  readonly blobWriteSizes: readonly BlobWriteSizeStats[];
  readonly killRecovery: {
    readonly rounds: readonly KillRecoveryRound[];
    readonly stats: Summary & { p95: number };
    readonly lostAcceptedInputs: number;
    readonly duplicateEffects: number;
    readonly repeatedCommittedEvents: number;
    readonly staleCommits: number;
    readonly pass: boolean;
  };
  readonly blobStats: {
    readonly gets: number;
    readonly puts: number;
    readonly conflicts: number;
    readonly uncertainFailures: number;
  };
  readonly pass: boolean;
}

export interface RunNodeSafetyOptions {
  readonly n?: number;
  readonly runner?: string;
  readonly deploymentId?: string | null;
  readonly sha?: string | null;
  readonly region?: string | null;
  readonly note?: string;
  readonly onProgress?: (msg: string) => void;
}

const round3 = (n: number) => Math.round(n * 1000) / 1000;

async function getFreePort(): Promise<number> {
  return new Promise<number>((resolvePort, reject) => {
    const srv = createServer();
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (!addr || typeof addr === 'string') {
        srv.close();
        reject(new Error('Failed to allocate port'));
        return;
      }
      const { port } = addr;
      srv.close(() => resolvePort(port));
    });
  });
}

async function readNdjsonStream(
  res: Response,
  onEvent?: (ev: Record<string, unknown>) => void | Promise<void>
): Promise<Record<string, unknown>[]> {
  if (!res.body) return [];
  const reader = res.body.getReader();
  const dec = new TextDecoder();
  let buf = '';
  const events: Record<string, unknown>[] = [];
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    buf += dec.decode(value, { stream: true });
    let nl: number;
    while ((nl = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, nl).trim();
      buf = buf.slice(nl + 1);
      if (!line) continue;
      const ev = JSON.parse(line) as Record<string, unknown>;
      events.push(ev);
      if (onEvent) await onEvent(ev);
    }
  }
  return events;
}

async function spawnNodeActorProcess(env: Record<string, string>): Promise<{
  readonly child: ChildProcess;
  readonly origin: string;
  readonly processNonce: string;
  killHard(): Promise<void>;
}> {
  const port = await getFreePort();
  const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../../..');
  const serverPath = join(repoRoot, 'apps/node-actor/server.mjs');
  const child = spawn(process.execPath, [serverPath], {
    env: {
      ...process.env,
      ...env,
      HOST: '127.0.0.1',
      PORT: String(port),
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  let stderr = '';
  child.stderr?.on('data', (d) => {
    stderr += String(d);
  });

  const origin = `http://127.0.0.1:${port}`;
  let processNonce = '';
  const deadline = performance.now() + 15_000;
  while (performance.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`Node Actor child exited early (${child.exitCode}): ${stderr.slice(0, 400)}`);
    }
    try {
      const r = await fetch(`${origin}/healthz`);
      if (r.ok) {
        const j = (await r.json()) as { processNonce?: string };
        processNonce = j.processNonce ?? '';
        break;
      }
    } catch {
      // not listening yet
    }
    await new Promise<void>((r) => setTimeout(r, 25));
  }
  if (!processNonce) {
    child.kill('SIGKILL');
    throw new Error(`Timed out waiting for Node Actor child on ${origin}: ${stderr.slice(0, 400)}`);
  }

  return {
    child,
    origin,
    processNonce,
    killHard: () =>
      new Promise<void>((resolveKill) => {
        if (child.exitCode !== null) {
          resolveKill();
          return;
        }
        child.once('exit', () => resolveKill());
        child.kill('SIGKILL');
      }),
  };
}

/**
 * Runs Phase 0 PR 2's `--fixture-only --matrix node-safety` verification suite.
 */
export async function runNodeSafetyMatrix(options: RunNodeSafetyOptions = {}): Promise<NodeSafetyReport> {
  const startedAt = new Date().toISOString();
  const n = Math.max(1, options.n ?? 20);
  const log = options.onProgress ?? (() => undefined);

  const fixture = await startLocalFixtureServer();
  const blobServer = await startLocalBlobServer();
  const blobStore = new HttpBlobStore({
    token: blobServer.token,
    storeId: blobServer.storeId,
    apiUrl: blobServer.url,
  });

  const busyCounter = { count: 0, retryAfterSec: 0.03 };
  const actor = await startNodeActorServer({
    fixtureUrl: fixture.url,
    allowedOrigins: [fixture.origin],
    fixtureToken: fixture.token,
    allowLocalHttp: true,
    blobStore,
    blobPrefix: 'node-safety',
    durableDefault: false,
    authToken: 'safety-secret',
    deploymentId: options.deploymentId ?? 'local',
    region: options.region ?? 'local',
    busyFailuresRemaining: busyCounter,
  });

  const noBlobActor = await startNodeActorServer({
    fixtureUrl: fixture.url,
    allowedOrigins: [fixture.origin],
    fixtureToken: fixture.token,
    allowLocalHttp: true,
    blobStore: null,
  });

  // Real gateway in front of the real actor worker (exercises auth, tenant routing, and busy 503 retries end-to-end).
  const realGwHandler = createNodeActorGatewayHandler({
    workerOrigin: actor.origin,
    authToken: 'safety-secret',
    defaultTenant: 'default',
  });
  const realGwServer = createHttpServer((req, res) => {
    void realGwHandler(req, res);
  });
  await new Promise<void>((r) => realGwServer.listen(0, '127.0.0.1', () => r()));
  const realGwOrigin = `http://127.0.0.1:${(realGwServer.address() as { port: number }).port}`;

  // Unconfigured gateway (missing authToken) to prove fail-closed 503.
  const noAuthGwHandler = createNodeActorGatewayHandler({
    workerOrigin: actor.origin,
    authToken: '',
  });
  const noAuthGwServer = createHttpServer((req, res) => {
    void noAuthGwHandler(req, res);
  });
  await new Promise<void>((r) => noAuthGwServer.listen(0, '127.0.0.1', () => r()));
  const noAuthGwOrigin = `http://127.0.0.1:${(noAuthGwServer.address() as { port: number }).port}`;

  // Probe worker to capture exact overwritten affinity headers for both path and body-only routes.
  const capturedAffinities: { path: string; affinity: string }[] = [];
  const probeWorker = createHttpServer((req, res) => {
    capturedAffinities.push({
      path: req.url ?? '',
      affinity: String(req.headers[NODE_ACTOR_AFFINITY_HEADER] ?? ''),
    });
    res.writeHead(200, { 'content-type': 'application/json' }).end(
      JSON.stringify({ ok: true, affinity: String(req.headers[NODE_ACTOR_AFFINITY_HEADER] ?? ''), path: req.url })
    );
  });
  await new Promise<void>((r) => probeWorker.listen(0, '127.0.0.1', () => r()));
  const probeGwHandler = createNodeActorGatewayHandler({
    workerOrigin: `http://127.0.0.1:${(probeWorker.address() as { port: number }).port}`,
    authToken: 'gw-secret',
    defaultTenant: 'tenant-a',
  });
  const probeGwServer = createHttpServer((req, res) => {
    void probeGwHandler(req, res);
  });
  await new Promise<void>((r) => probeGwServer.listen(0, '127.0.0.1', () => r()));
  const probeGwOrigin = `http://127.0.0.1:${(probeGwServer.address() as { port: number }).port}`;

  const authHeaders = {
    'content-type': 'application/json',
    authorization: 'Bearer safety-secret',
  };

  const checks: NodeSafetyCheckResult[] = [];
  const record = (name: string, pass: boolean, detail: string) => {
    checks.push({ name, pass, detail });
    log(`  [node-safety] ${pass ? 'PASS' : 'FAIL'} ${name}: ${detail}`);
  };

  try {
    // 1. Health & process nonce
    const healthRes = await fetch(`${actor.origin}/healthz`);
    const healthJson = (await healthRes.json()) as Record<string, unknown>;
    const healthOk =
      healthRes.status === 200 &&
      healthRes.headers.get(NODE_ACTOR_LANE_HEADER) === NODE_ACTOR_LANE &&
      healthRes.headers.get(NODE_ACTOR_NONCE_HEADER) === actor.processNonce &&
      healthJson.protocol === BENCH_FIXTURE_PROTOCOL &&
      healthJson.blobConfigured === true;
    record('health-and-nonce', healthOk, `lane=${healthJson.lane} nonce=${String(healthJson.processNonce).slice(0, 8)}`);

    // 2. Gateway fail-closed auth + affinity header overwrite on BOTH path routes and body-only fixed routes
    const noAuthGwRes = await fetch(`${noAuthGwOrigin}/sessions/s1/events`);
    const unauthRes = await fetch(`${probeGwOrigin}/sessions/s1/events`);
    const gwPathRes = await fetch(`${probeGwOrigin}/sessions/s1/cancel`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer gw-secret',
        'x-tenant-id': 'acme',
        [NODE_ACTOR_AFFINITY_HEADER]: 'spoofed:attacker',
      },
      body: JSON.stringify({ deliveryId: 'd-c1' }),
    });
    const gwPathBody = (await gwPathRes.json()) as { affinity?: string; path?: string };
    const gwBodyTurnRes = await fetch(`${probeGwOrigin}/api/bench/n/fixed/turn`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer gw-secret',
        'x-tenant-id': 'acme',
        [NODE_ACTOR_AFFINITY_HEADER]: 'spoofed:other',
      },
      body: JSON.stringify({ sessionId: 's1', runId: 'r-gw-1', caseName: 'chat', cadence: 'instant' }),
    });
    const gwBodyTurn = (await gwBodyTurnRes.json()) as { affinity?: string; path?: string };
    const gwMissingSessionRes = await fetch(`${probeGwOrigin}/api/bench/n/fixed/turn`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer gw-secret', 'x-tenant-id': 'acme' },
      body: JSON.stringify({ runId: 'r-missing-sid' }),
    });
    record(
      'gateway-auth-and-canonical-affinity',
      noAuthGwRes.status === 503 &&
        unauthRes.status === 401 &&
        gwPathRes.status === 200 &&
        gwPathBody.affinity === 'acme:s1' &&
        gwBodyTurnRes.status === 200 &&
        gwBodyTurn.affinity === 'acme:s1' &&
        gwMissingSessionRes.status === 400,
      `noAuth=${noAuthGwRes.status} unauth=${unauthRes.status} cancelAff=${gwPathBody.affinity} bodyTurnAff=${gwBodyTurn.affinity} missingSid=${gwMissingSessionRes.status}`
    );

    // 3. Cross-tenant Blob & cache isolation for identical sessionId
    const tARes = await fetch(`${realGwOrigin}/sessions/shared-s1/turns`, {
      method: 'POST',
      headers: { ...authHeaders, 'x-tenant-id': 'tenant-a' },
      body: JSON.stringify({ runId: 'r-ta', deliveryId: 'del-shared', caseName: 'chat', cadence: 'instant', durable: true, mode: 'fixed' }),
    });
    await readNdjsonStream(tARes);
    const tBRes = await fetch(`${realGwOrigin}/sessions/shared-s1/turns`, {
      method: 'POST',
      headers: { ...authHeaders, 'x-tenant-id': 'tenant-b' },
      body: JSON.stringify({ runId: 'r-tb', deliveryId: 'del-shared', caseName: 'tool-1', cadence: 'instant', durable: true, mode: 'fixed' }),
    });
    const tBEvents = await readNdjsonStream(tBRes);
    const tAObj = blobServer.getObject(buildBlobPathname('node-safety', 'tenant-a', 'shared-s1'));
    const tBObj = blobServer.getObject(buildBlobPathname('node-safety', 'tenant-b', 'shared-s1'));
    const tASnap = tAObj ? parseSessionSnapshot(tAObj.body.toString('utf8')) : null;
    const tBSnap = tBObj ? parseSessionSnapshot(tBObj.body.toString('utf8')) : null;
    record(
      'tenant-session-and-blob-isolation',
      tARes.status === 200 &&
        tBRes.status === 200 &&
        tBEvents.some((e) => e.type === 'turn.completed' && e.toolCount === 1) &&
        tASnap?.tenantId === 'tenant-a' &&
        tBSnap?.tenantId === 'tenant-b' &&
        tAObj?.etag !== tBObj?.etag,
      `tenantA.rev=${tASnap?.revision} tenantB.rev=${tBSnap?.revision} distinctPaths=${Boolean(tAObj && tBObj)}`
    );

    // 4. Fail closed when durable:true without private Blob configured (Invariant #3)
    const noBlobRes = await fetch(`${noBlobActor.origin}/sessions/s-noblob/turns`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ runId: 'r-noblob', caseName: 'chat', cadence: 'instant', durable: true, mode: 'fixed' }),
    });
    const noBlobBody = (await noBlobRes.json()) as { error?: string };
    record(
      'durable-without-blob-fail-closed',
      noBlobRes.status === 503 && noBlobBody.error === 'blob_not_configured',
      `status=${noBlobRes.status} error=${noBlobBody.error}`
    );

    // 5. Durability mode-switch rejection (in-memory request cannot mutate a durable cached session)
    const modeSwitchRes = await fetch(`${realGwOrigin}/sessions/shared-s1/steer`, {
      method: 'POST',
      headers: { ...authHeaders, 'x-tenant-id': 'tenant-a' },
      body: JSON.stringify({ text: 'bad-mem-write', deliveryId: 'del-ms-1', durable: false }),
    });
    const modeSwitchBody = (await modeSwitchRes.json()) as { error?: string };
    record(
      'durability-mode-switch-rejected',
      modeSwitchRes.status === 409 && modeSwitchBody.error === 'durability_mode_mismatch',
      `status=${modeSwitchRes.status} error=${modeSwitchBody.error}`
    );

    // 6. In-memory N (@eve/core) + Durable N (@eve/core) + Matched Fixed Route (streaming before EOF + 2 writes/turn)
    let firstDeltaAt = 0;
    let completedAt = 0;
    const memEveRes = await fetch(`${actor.origin}/api/bench/n/eve/turn`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ sessionId: 's-mem-eve', runId: 'r-mem-eve', caseName: 'tool-1', cadence: 'paced', durable: false }),
    });
    const memEveEvents = await readNdjsonStream(memEveRes, (ev) => {
      if (ev.type === 'text.delta' && firstDeltaAt === 0) firstDeltaAt = performance.now();
      if (ev.type === 'turn.completed') completedAt = performance.now();
    });
    const memEveTerm = memEveEvents.find((e) => e.type === 'turn.completed');
    const memEveSpanEvent = memEveEvents.find((e) => e.type === 'step.completed') as
      | { providerMetadata?: { gateway?: { generationId?: string } } }
      | undefined;
    const memSpan = decodeBenchSpan(memEveSpanEvent?.providerMetadata?.gateway?.generationId);
    const streamGapMs = round3(completedAt - firstDeltaAt);
    record(
      'in-memory-eve-and-streaming-before-eof',
      memEveRes.status === 200 &&
        memEveTerm?.toolCount === 1 &&
        memEveTerm?.blobWriteCount === 0 &&
        Boolean(memSpan && memSpan.lane === 'N') &&
        streamGapMs >= 80,
      `toolCount=${memEveTerm?.toolCount} blobWrites=${memEveTerm?.blobWriteCount} deltaToEof=${streamGapMs}ms`
    );

    const durEveRes = await fetch(`${actor.origin}/actors/eve/sessions/s-dur-eve/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-dur-eve', deliveryId: 'del-dur-eve-1', caseName: 'tool-10', cadence: 'instant', durable: true, mode: 'eve' }),
    });
    const durEveEvents = await readNdjsonStream(durEveRes);
    const durEveTerm = durEveEvents.find((e) => e.type === 'turn.completed');
    record(
      'durable-eve-two-blob-writes-ten-tools',
      durEveRes.status === 200 && durEveTerm?.toolCount === 10 && durEveTerm?.blobWriteCount === 2,
      `toolCount=${durEveTerm?.toolCount} blobWrites=${durEveTerm?.blobWriteCount} rev=${durEveTerm?.revision}`
    );

    const fixedRes = await fetch(`${actor.origin}/api/bench/n/fixed/turn`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ sessionId: 's-fixed', runId: 'r-fixed', deliveryId: 'del-fixed-1', caseName: 'tool-10', cadence: 'instant', durable: true }),
    });
    const fixedEvents = await readNdjsonStream(fixedRes);
    const fixedTerm = fixedEvents.find((e) => e.type === 'turn.completed');
    const fixedStep = fixedEvents.find((e) => e.type === 'step.completed') as
      | { providerMetadata?: { gateway?: { generationId?: string } } }
      | undefined;
    const fixedSpan = decodeBenchSpan(fixedStep?.providerMetadata?.gateway?.generationId);
    record(
      'matched-fixed-route-parity',
      fixedRes.status === 200 &&
        fixedTerm?.toolCount === 10 &&
        fixedTerm?.blobWriteCount === 2 &&
        Boolean(fixedSpan && fixedSpan.callerProcessNonce === actor.processNonce),
      `toolCount=${fixedTerm?.toolCount} blobWrites=${fixedTerm?.blobWriteCount} spanOk=${Boolean(fixedSpan)}`
    );

    // 7. Duplicate delivery idempotency (verifying actual fixture effect count = 0 extra calls) & changed-payload conflict
    const callsBeforeDup = fixture.requestCountsByRunId.get('r-fixed') ?? 0;
    const dupRes = await fetch(`${actor.origin}/sessions/s-fixed/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-fixed', deliveryId: 'del-fixed-1', caseName: 'tool-10', cadence: 'instant', durable: true, mode: 'fixed' }),
    });
    const dupBody = (await dupRes.json()) as { duplicate?: boolean; priorStatus?: string };
    const callsAfterDup = fixture.requestCountsByRunId.get('r-fixed') ?? 0;
    const conflictRes = await fetch(`${actor.origin}/sessions/s-fixed/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-fixed-CHANGED', deliveryId: 'del-fixed-1', caseName: 'chat', cadence: 'instant', durable: true, mode: 'fixed' }),
    });
    const conflictBody = (await conflictRes.json()) as { error?: string };
    record(
      'duplicate-delivery-and-changed-payload-conflict',
      dupRes.status === 200 &&
        dupBody.duplicate === true &&
        dupBody.priorStatus === 'completed' &&
        callsAfterDup === callsBeforeDup &&
        conflictRes.status === 409 &&
        conflictBody.error === 'delivery_conflict',
      `dup=${dupBody.duplicate}/${dupBody.priorStatus} extraCalls=${callsAfterDup - callsBeforeDup} conflict=${conflictRes.status}/${conflictBody.error}`
    );

    // 8. Blob CAS race (412 -> 409 cas_conflict -> cache invalidation -> uncached re-hydrate retry)
    const casPath = buildBlobPathname('node-safety', 'default', 's-fixed');
    const curObj = blobServer.getObject(casPath);
    if (!curObj) throw new Error(`Expected s-fixed session object in Blob at ${casPath}`);
    blobServer.setRaw(casPath, curObj.body, '"etag-external-race"');

    const staleSteerRes = await fetch(`${actor.origin}/sessions/s-fixed/steer`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ text: 'after-race', deliveryId: 'del-race-steer-1', durable: true }),
    });
    const staleSteerBody = (await staleSteerRes.json()) as { error?: string };
    const retrySteerRes = await fetch(`${actor.origin}/sessions/s-fixed/steer`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ text: 'after-race', deliveryId: 'del-race-steer-1', durable: true }),
    });
    const retrySteerBody = (await retrySteerRes.json()) as { admitted?: boolean; revision?: number };
    record(
      'blob-cas-race-invalidate-and-rehydrate',
      staleSteerRes.status === 409 &&
        staleSteerBody.error === 'cas_conflict' &&
        retrySteerRes.status === 200 &&
        retrySteerBody.admitted === true &&
        retrySteerBody.revision === 3,
      `first=${staleSteerRes.status}/${staleSteerBody.error} retry=${retrySteerRes.status}/rev=${retrySteerBody.revision}`
    );

    // 9. Stale owner generation interleaving: winner overwrites Blob -> conflicting steer invalidates cache ->
    //    replay reloads winner's ETag -> stale finisher MUST be rejected and NEVER overwrite winner!
    const genPath = buildBlobPathname('node-safety', 'default', 's-gen-interleave');
    let genInterleaveSteerStatus = 0;
    let genInterleaveReplayOwner = '';
    const genTurnRes = await fetch(`${actor.origin}/sessions/s-gen-interleave/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-gen-1', deliveryId: 'del-gen-1', caseName: 'tool-1', cadence: 'paced', durable: true, mode: 'fixed' }),
    });
    const genEvents = await readNdjsonStream(genTurnRes, async (ev) => {
      if (ev.type === 'turn.started' && genInterleaveSteerStatus === 0) {
        // External winner B takes over Blob with ownerGeneration='owner-winner-B'
        const winnerSnap = {
          v: 1,
          tenantId: 'default',
          sessionId: 's-gen-interleave',
          revision: 99,
          ownerGeneration: 'owner-winner-B',
          state: 'idle',
          cursor: 99,
          deliveries: [],
          events: [{ seq: 99, type: 'winner.committed', data: { winner: 'B' } }],
          steers: [],
          intents: [],
        };
        blobServer.setRaw(genPath, JSON.stringify(winnerSnap), '"etag-winner-B"');

        // Conflicting steer hits 412 -> invalidates cache
        const sr = await fetch(`${actor.origin}/sessions/s-gen-interleave/steer`, {
          method: 'POST',
          headers: authHeaders,
          body: JSON.stringify({ text: 'stale-steer', deliveryId: 'del-gen-steer', durable: true }),
        });
        genInterleaveSteerStatus = sr.status;

        // Replay loads winner B's snapshot & ETag into local cache!
        const rr = await fetch(`${actor.origin}/sessions/s-gen-interleave/events?after=0&durable=1`, {
          headers: { authorization: 'Bearer safety-secret' },
        });
        const rj = (await rr.json()) as { ownerGeneration?: string };
        genInterleaveReplayOwner = rj.ownerGeneration ?? '';
      }
    });
    const persistedAfterRace = parseSessionSnapshot(blobServer.getObject(genPath)!.body.toString('utf8'));
    record(
      'stale-owner-generation-rejected-after-replay',
      genInterleaveSteerStatus === 409 &&
        genInterleaveReplayOwner === 'owner-winner-B' &&
        genEvents.some((e) => e.type === 'turn.failed') &&
        persistedAfterRace?.ownerGeneration === 'owner-winner-B' &&
        persistedAfterRace?.revision === 99,
      `steer=${genInterleaveSteerStatus} replayOwner=${genInterleaveReplayOwner} persistedOwner=${persistedAfterRace?.ownerGeneration} rev=${persistedAfterRace?.revision}`
    );

    // 10. Overlapping turn rejection & completion fencing (Invariant #2) + concurrent steer
    let overlapStatus = 0;
    let overlapError = '';
    let steerStatus = 0;
    const overlapTurnRes = await fetch(`${actor.origin}/sessions/s-overlap/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-overlap-1', deliveryId: 'del-ov-1', caseName: 'tool-1', cadence: 'paced', durable: true, mode: 'fixed' }),
    });
    const overlapEvents = await readNdjsonStream(overlapTurnRes, async (ev) => {
      if (ev.type === 'turn.started') {
        const [ov, st] = await Promise.all([
          fetch(`${actor.origin}/sessions/s-overlap/turns`, {
            method: 'POST',
            headers: authHeaders,
            body: JSON.stringify({ runId: 'r-overlap-2', deliveryId: 'del-ov-2', caseName: 'chat', cadence: 'instant', durable: true, mode: 'fixed' }),
          }),
          fetch(`${actor.origin}/sessions/s-overlap/steer`, {
            method: 'POST',
            headers: authHeaders,
            body: JSON.stringify({ text: 'mid-stream-steer', deliveryId: 'del-ov-steer', durable: true }),
          }),
        ]);
        overlapStatus = ov.status;
        overlapError = ((await ov.json()) as { error?: string }).error ?? '';
        steerStatus = st.status;
      }
    });
    const overlapTerm = overlapEvents.find((e) => e.type === 'turn.completed');
    record(
      'overlapping-turn-rejected-and-concurrent-steer',
      overlapStatus === 409 &&
        overlapError === 'turn_in_progress' &&
        steerStatus === 200 &&
        overlapTerm?.type === 'turn.completed' &&
        overlapTerm?.steerCount === 1,
      `overlap=${overlapStatus}/${overlapError} steer=${steerStatus} termSteers=${overlapTerm?.steerCount}`
    );

    // 11. Cancel fencing (Invariant #1): commit before abort + duplicate old cancel does NOT cancel newer turn
    let firstCancelStatus = 0;
    const cancelTurn1Res = await fetch(`${actor.origin}/sessions/s-cancel-fence/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-cf-1', deliveryId: 'del-cf-1', caseName: 'tool-1', cadence: 'paced', durable: true, mode: 'fixed' }),
    });
    const cancelTurn1Events = await readNdjsonStream(cancelTurn1Res, async (ev) => {
      if (ev.type === 'turn.started' && firstCancelStatus === 0) {
        const cr = await fetch(`${actor.origin}/sessions/s-cancel-fence/cancel`, {
          method: 'POST',
          headers: authHeaders,
          body: JSON.stringify({ deliveryId: 'del-cancel-old', runId: 'r-cf-1', reason: 'stop1', durable: true }),
        });
        firstCancelStatus = cr.status;
      }
    });
    const cf1Canceled = cancelTurn1Events.some((e) => e.type === 'turn.canceled');

    let replayCancelStatus = 0;
    let replayCancelDup = false;
    const cancelTurn2Res = await fetch(`${actor.origin}/sessions/s-cancel-fence/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-cf-2', deliveryId: 'del-cf-2', caseName: 'chat', cadence: 'paced', durable: true, mode: 'fixed' }),
    });
    const cancelTurn2Events = await readNdjsonStream(cancelTurn2Res, async (ev) => {
      if (ev.type === 'turn.started' && replayCancelStatus === 0) {
        const cr = await fetch(`${actor.origin}/sessions/s-cancel-fence/cancel`, {
          method: 'POST',
          headers: authHeaders,
          body: JSON.stringify({ deliveryId: 'del-cancel-old', runId: 'r-cf-1', reason: 'stop1', durable: true }),
        });
        replayCancelStatus = cr.status;
        replayCancelDup = ((await cr.json()) as { duplicate?: boolean }).duplicate === true;
      }
    });
    const cf2Completed = cancelTurn2Events.some((e) => e.type === 'turn.completed');
    record(
      'cancel-fencing-delivery-and-commit-before-abort',
      firstCancelStatus === 200 && cf1Canceled && replayCancelStatus === 200 && replayCancelDup && cf2Completed,
      `cancel1=${firstCancelStatus}/canceled=${cf1Canceled} oldReplay=${replayCancelStatus}/dup=${replayCancelDup}/turn2Completed=${cf2Completed}`
    );

    // 12. Lost response / uncertain Blob commit reconciliation
    blobServer.injectNextPutCommitThenFail(buildBlobPathname('node-safety', 'default', 's-uncertain'));
    const uncRes = await fetch(`${actor.origin}/sessions/s-uncertain/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-unc-1', deliveryId: 'del-unc-1', caseName: 'chat', cadence: 'instant', durable: true, mode: 'fixed' }),
    });
    const uncBody = (await uncRes.json()) as { reconciled?: boolean; duplicate?: boolean; revision?: number };
    record(
      'uncertain-blob-response-reconciled',
      uncRes.status === 200 && uncBody.reconciled === true && uncBody.duplicate === true && uncBody.revision === 1,
      `status=${uncRes.status} reconciled=${uncBody.reconciled} rev=${uncBody.revision}`
    );

    // 13. Busy 503 retry THROUGH THE ACTUAL GATEWAY (max 2 retries before bytes with jitter + Retry-After inside 10s)
    busyCounter.count = 2;
    const gwRetryOkRes = await fetch(`${realGwOrigin}/sessions/s-busy/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-busy-1', deliveryId: 'del-busy-1', caseName: 'chat', cadence: 'instant', durable: false, mode: 'fixed' }),
    });
    const gwBusyEvents = await readNdjsonStream(gwRetryOkRes);
    const remainingAfterOk = busyCounter.count;

    busyCounter.count = 3; // 3 consecutive 503s -> gateway retries twice (3 attempts total), returns 503
    const gwRetryCapRes = await fetch(`${realGwOrigin}/sessions/s-busy/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-busy-2', deliveryId: 'del-busy-2', caseName: 'chat', cadence: 'instant', durable: false, mode: 'fixed' }),
    });
    await gwRetryCapRes.text().catch(() => '');
    const remainingAfterCap = busyCounter.count;
    record(
      'gateway-busy-503-retry-discipline',
      gwRetryOkRes.status === 200 &&
        remainingAfterOk === 0 &&
        gwBusyEvents.some((e) => e.type === 'turn.completed') &&
        gwRetryCapRes.status === 503 &&
        remainingAfterCap === 0,
      `okViaGw=${gwRetryOkRes.status} cappedViaGw=${gwRetryCapRes.status} attemptsConsumed=3`
    );

    // 14. Reserved completion headroom & oversize rejection (413 before acceptance)
    const oversizePad = 'x'.repeat(MAX_SESSION_OBJECT_BYTES - COMPLETION_RESERVE_BYTES + 1024);
    const oversizeRes = await fetch(`${actor.origin}/sessions/s-oversize/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        runId: 'r-over',
        deliveryId: 'del-over',
        caseName: 'chat',
        cadence: 'instant',
        durable: true,
        mode: 'fixed',
        metadata: { pad: oversizePad },
      }),
    });
    const oversizeBody = (await oversizeRes.json()) as { error?: string };
    record(
      'reserved-completion-headroom-oversize-413',
      oversizeRes.status === 413 && oversizeBody.error === 'session_oversize',
      `status=${oversizeRes.status} error=${oversizeBody.error}`
    );

    // 15. Repeated conditional Blob writes at 4 KiB, 64 KiB, and 256 KiB (p50 <= 100 ms, p95 <= 200 ms)
    const blobWriteSizes: BlobWriteSizeStats[] = [];
    for (const sizeKiB of [4, 64, 256] as const) {
      const targetBytes = sizeKiB * 1024;
      const pathname = `node-safety/size-bench-${sizeKiB}k.json`;
      const latencies: number[] = [];
      let etag: string | null = null;
      for (let i = 0; i < n; i++) {
        const header = JSON.stringify({ v: 1, sizeKiB, seq: i, pad: '' });
        const padLen = Math.max(0, targetBytes - Buffer.byteLength(header, 'utf8'));
        const payload = Buffer.from(JSON.stringify({ v: 1, sizeKiB, seq: i, pad: 'a'.repeat(padLen) }), 'utf8');
        const res = await blobStore.cas(pathname, payload, etag);
        etag = res.etag;
        latencies.push(res.latencyMs);
      }
      const stats = summarizeWithP95(latencies)!;
      const pass = stats.p50 <= 100 && stats.p95 <= 200;
      blobWriteSizes.push({ sizeKiB, n, stats, pass });
      log(`  [node-safety] blob-write ${sizeKiB}KiB (n=${n}): p50=${stats.p50}ms p95=${stats.p95}ms max=${stats.max}ms (${pass ? 'PASS' : 'FAIL'})`);
    }

    // 16. Eve next-turn continuity across SIGKILL restart vs uninterrupted 2-turn execution
    const childEnv: Record<string, string> = {
      BENCH_FIXTURE_URL: fixture.url,
      BENCH_FIXTURE_ALLOWED_ORIGINS: fixture.origin,
      BENCH_FIXTURE_TOKEN: fixture.token,
      BENCH_FIXTURE_ALLOW_LOCAL_HTTP: '1',
      BLOB_READ_WRITE_TOKEN: blobServer.token,
      BLOB_STORE_ID: blobServer.storeId,
      VERCEL_BLOB_API_URL: blobServer.url,
      NODE_ACTOR_BLOB_PREFIX: 'node-safety-kill',
      NODE_ACTOR_DURABLE: '1',
      NODE_ACTOR_AUTH_TOKEN: 'kill-secret',
    };
    const killAuthHeaders = {
      'content-type': 'application/json',
      authorization: 'Bearer kill-secret',
    };

    let currentProc = await spawnNodeActorProcess(childEnv);
    const killRounds: KillRecoveryRound[] = [];
    try {
      // Uninterrupted 2-turn Eve baseline on currentProc
      const baselineSid = `s-eve-base-${randomUUID().slice(0, 6)}`;
      await readNdjsonStream(
        await fetch(`${currentProc.origin}/sessions/${baselineSid}/turns`, {
          method: 'POST',
          headers: killAuthHeaders,
          body: JSON.stringify({ runId: 'r-parity-1', deliveryId: 'del-base-1', caseName: 'tool-1', cadence: 'instant', durable: true, mode: 'eve' }),
        })
      );
      const baseTurn2Events = await readNdjsonStream(
        await fetch(`${currentProc.origin}/sessions/${baselineSid}/turns`, {
          method: 'POST',
          headers: killAuthHeaders,
          body: JSON.stringify({ runId: 'r-parity-2', deliveryId: 'del-base-2', caseName: 'chat', cadence: 'instant', durable: true, mode: 'eve' }),
        })
      );
      const baseTurn2Term = baseTurn2Events.find((e) => e.type === 'turn.completed');

      // SIGKILL-restarted 2-turn Eve execution with the same runIds so every message, toolCallId, and checksum must match verbatim
      const restartSid = `s-eve-restart-${randomUUID().slice(0, 6)}`;
      await readNdjsonStream(
        await fetch(`${currentProc.origin}/sessions/${restartSid}/turns`, {
          method: 'POST',
          headers: killAuthHeaders,
          body: JSON.stringify({ runId: 'r-parity-1', deliveryId: 'del-res-1', caseName: 'tool-1', cadence: 'instant', durable: true, mode: 'eve' }),
        })
      );
      const preKillNonce = currentProc.processNonce;
      await currentProc.killHard();
      currentProc = await spawnNodeActorProcess(childEnv);
      const postKillNonce = currentProc.processNonce;

      const restartTurn2Events = await readNdjsonStream(
        await fetch(`${currentProc.origin}/sessions/${restartSid}/turns`, {
          method: 'POST',
          headers: killAuthHeaders,
          body: JSON.stringify({ runId: 'r-parity-2', deliveryId: 'del-res-2', caseName: 'chat', cadence: 'instant', durable: true, mode: 'eve' }),
        })
      );
      const restartTurn2Term = restartTurn2Events.find((e) => e.type === 'turn.completed');
      const baseSnap = parseSessionSnapshot(
        blobServer.getObject(buildBlobPathname('node-safety-kill', 'default', baselineSid))!.body.toString('utf8')
      );
      const restartSnap = parseSessionSnapshot(
        blobServer.getObject(buildBlobPathname('node-safety-kill', 'default', restartSid))!.body.toString('utf8')
      );
      const normalizeHistory = (hist: unknown): string => {
        const scrub = (v: unknown): unknown => {
          if (Array.isArray(v)) return v.map(scrub);
          if (v && typeof v === 'object') {
            const out: Record<string, unknown> = {};
            for (const key of Object.keys(v as Record<string, unknown>).sort()) {
              const val = (v as Record<string, unknown>)[key];
              if (key === 'toolProcessNonce') out[key] = '<NONCE>';
              else if (key === 'toolStartPerfMs' || key === 'toolEndPerfMs' || key === 'toolMs') out[key] = 0;
              else out[key] = scrub(val);
            }
            return out;
          }
          return v;
        };
        return JSON.stringify(scrub(hist));
      };
      const baseHistNorm = normalizeHistory(baseSnap?.eveHistory);
      const restartHistNorm = normalizeHistory(restartSnap?.eveHistory);
      const historyExactMatch =
        Array.isArray(baseSnap?.eveHistory) &&
        baseSnap.eveHistory.length > 2 &&
        baseHistNorm === restartHistNorm;
      record(
        'eve-next-turn-after-restart-matches-uninterrupted',
        preKillNonce !== postKillNonce &&
          typeof baseTurn2Term?.historyLength === 'number' &&
          (baseTurn2Term.historyLength as number) > 2 &&
          restartTurn2Term?.historyLength === baseTurn2Term.historyLength &&
          historyExactMatch &&
          Boolean(restartSnap?.ownerGeneration.startsWith(`${postKillNonce}:`)),
        `baseHist=${baseTurn2Term?.historyLength} restartHist=${restartTurn2Term?.historyLength} historyExactMatch=${historyExactMatch} newOwnerClaimed=${restartSnap?.ownerGeneration.startsWith(`${postKillNonce}:`)}`
      );

      // 17. N (default 20) real-process SIGKILL kill-to-recovery rounds on immediate reconnect
      for (let round = 0; round < n; round++) {
        const sessionId = `s-kill-${round}-${randomUUID().slice(0, 6)}`;
        const runId = `r-kill-${round}-${randomUUID().slice(0, 4)}`;
        const deliveryId = `del-kill-${round}`;
        const mode: 'eve' | 'fixed' = round % 2 === 0 ? 'eve' : 'fixed';
        const killPhase: 'mid-turn' | 'post-turn' = round % 2 === 0 ? 'post-turn' : 'mid-turn';
        const oldNonce = currentProc.processNonce;

        let killT0 = 0;
        if (killPhase === 'post-turn') {
          const turnRes = await fetch(`${currentProc.origin}/sessions/${sessionId}/turns`, {
            method: 'POST',
            headers: killAuthHeaders,
            body: JSON.stringify({ runId, deliveryId, caseName: 'tool-1', cadence: 'instant', durable: true, mode }),
          });
          await readNdjsonStream(turnRes);
          killT0 = performance.now();
          await currentProc.killHard();
        } else {
          const turnRes = await fetch(`${currentProc.origin}/sessions/${sessionId}/turns`, {
            method: 'POST',
            headers: killAuthHeaders,
            body: JSON.stringify({ runId, deliveryId, caseName: 'tool-1', cadence: 'paced', durable: true, mode }),
          });
          const reader = turnRes.body!.getReader();
          const dec = new TextDecoder();
          let buf = '';
          while (!buf.includes('turn.started')) {
            const { done, value } = await reader.read();
            if (done) break;
            buf += dec.decode(value, { stream: true });
          }
          killT0 = performance.now();
          await currentProc.killHard();
          await reader.cancel().catch(() => undefined);
        }

        const fixtureCallsBeforeRedelivery = fixture.requestCountsByRunId.get(runId) ?? 0;

        currentProc = await spawnNodeActorProcess(childEnv);
        const newNonce = currentProc.processNonce;

        const evRes = await fetch(`${currentProc.origin}/sessions/${sessionId}/events?after=0&durable=1`, {
          headers: { authorization: 'Bearer kill-secret' },
        });
        const evJson = (await evRes.json()) as {
          revision?: number;
          ownerGeneration?: string;
          events?: { seq: number; type: string }[];
        };
        const recoveredEvents = evJson.events ?? [];

        const redelivRes = await fetch(`${currentProc.origin}/sessions/${sessionId}/turns`, {
          method: 'POST',
          headers: killAuthHeaders,
          body: JSON.stringify({
            runId,
            deliveryId,
            caseName: 'tool-1',
            cadence: killPhase === 'post-turn' ? 'instant' : 'paced',
            durable: true,
            mode,
          }),
        });
        const redelivJson = (await redelivRes.json()) as { duplicate?: boolean };
        const fixtureCallsAfterRedelivery = fixture.requestCountsByRunId.get(runId) ?? 0;
        const recoveryMs = round3(performance.now() - killT0);

        // Verify persisted Blob ownership & revision directly against storage (not just HTTP reply).
        const persistedBlob = blobServer.getObject(buildBlobPathname('node-safety-kill', 'default', sessionId));
        const persistedSnap = persistedBlob ? parseSessionSnapshot(persistedBlob.body.toString('utf8')) : null;
        const persistedOwnerGen = persistedSnap?.ownerGeneration ?? '';

        const seqs = recoveredEvents.map((e) => e.seq);
        const uniqueSeqs = new Set(seqs);
        const lostAcceptedInput = !recoveredEvents.some((e) => e.type === 'turn.accepted');
        const duplicateEffect =
          redelivRes.status !== 200 ||
          redelivJson.duplicate !== true ||
          fixtureCallsAfterRedelivery !== fixtureCallsBeforeRedelivery;
        const repeatedCommittedEvent = uniqueSeqs.size !== seqs.length;
        const staleCommit =
          newNonce === oldNonce ||
          !persistedSnap ||
          persistedSnap.revision !== evJson.revision ||
          persistedOwnerGen !== evJson.ownerGeneration ||
          !persistedOwnerGen.startsWith(`${oldNonce}:`);

        killRounds.push({
          round: round + 1,
          mode,
          killPhase,
          oldNonce,
          newNonce,
          persistedOwnerGen,
          recoveryMs,
          eventsRecovered: recoveredEvents.length,
          fixtureCallsBeforeRedelivery,
          fixtureCallsAfterRedelivery,
          lostAcceptedInput,
          duplicateEffect,
          repeatedCommittedEvent,
          staleCommit,
        });
        log(
          `  [node-safety] kill-round ${round + 1}/${n} (${mode}/${killPhase}): ${recoveryMs}ms · events=${recoveredEvents.length} · extraEffects=${fixtureCallsAfterRedelivery - fixtureCallsBeforeRedelivery} · ownerVerified=${!staleCommit}`
        );
      }
    } finally {
      await currentProc.killHard();
    }

    const killStats = summarizeWithP95(killRounds.map((r) => r.recoveryMs))!;
    const lostAcceptedInputs = killRounds.filter((r) => r.lostAcceptedInput).length;
    const duplicateEffects = killRounds.filter((r) => r.duplicateEffect).length;
    const repeatedCommittedEvents = killRounds.filter((r) => r.repeatedCommittedEvent).length;
    const staleCommits = killRounds.filter((r) => r.staleCommit).length;
    const killPass =
      killStats.p50 <= 5100 &&
      killStats.p95 <= 10_000 &&
      lostAcceptedInputs === 0 &&
      duplicateEffects === 0 &&
      repeatedCommittedEvents === 0 &&
      staleCommits === 0;

    const allPass = checks.every((c) => c.pass) && blobWriteSizes.every((b) => b.pass) && killPass;

    return {
      schema: 'durable-harness-node-safety-v1',
      fixtureOnly: true,
      matrix: 'node-safety',
      meta: {
        startedAt,
        finishedAt: new Date().toISOString(),
        runner: options.runner ?? 'scripts/bench.mjs --fixture-only --matrix node-safety',
        n,
        deploymentId: options.deploymentId ?? 'local',
        sha: options.sha ?? null,
        region: options.region ?? 'local',
        ...(options.note ? { note: options.note } : {}),
      },
      checks,
      blobWriteSizes,
      killRecovery: {
        rounds: killRounds,
        stats: killStats,
        lostAcceptedInputs,
        duplicateEffects,
        repeatedCommittedEvents,
        staleCommits,
        pass: killPass,
      },
      blobStats: { ...blobServer.stats },
      pass: allPass,
    };
  } finally {
    await Promise.allSettled([
      actor.close(),
      noBlobActor.close(),
      blobServer.close(),
      fixture.close(),
      new Promise<void>((r) => realGwServer.close(() => r())),
      new Promise<void>((r) => noAuthGwServer.close(() => r())),
      new Promise<void>((r) => probeGwServer.close(() => r())),
      new Promise<void>((r) => probeWorker.close(() => r())),
    ]);
  }
}

export function formatNodeSafetyReport(report: NodeSafetyReport): string {
  const lines: string[] = [
    `=== Node Actor Safety Matrix (n=${report.meta.n}, overall=${report.pass ? 'PASS' : 'FAIL'}) ===`,
    '',
    'Safety & Fencing Invariants:',
    ...report.checks.map((c) => `  [${c.pass ? 'PASS' : 'FAIL'}] ${c.name} — ${c.detail}`),
    '',
    'Conditional Private Blob Writes (target: p50 <= 100 ms, p95 <= 200 ms):',
    ...report.blobWriteSizes.map(
      (b) => `  [${b.pass ? 'PASS' : 'FAIL'}] ${String(b.sizeKiB).padStart(3)} KiB (n=${b.n}): p50=${b.stats.p50} ms · p95=${b.stats.p95} ms · max=${b.stats.max} ms`
    ),
    '',
    `Kill-to-Recovery on Immediate Reconnect (n=${report.killRecovery.rounds.length}, target: p50 <= 5100 ms, p95 <= 10000 ms):`,
    `  [${report.killRecovery.pass ? 'PASS' : 'FAIL'}] p50=${report.killRecovery.stats.p50} ms · p95=${report.killRecovery.stats.p95} ms · max=${report.killRecovery.stats.max} ms`,
    `  lostAcceptedInputs=${report.killRecovery.lostAcceptedInputs} · duplicateEffects=${report.killRecovery.duplicateEffects} · repeatedCommittedEvents=${report.killRecovery.repeatedCommittedEvents} · staleCommits=${report.killRecovery.staleCommits}`,
    `  blobStats: gets=${report.blobStats.gets} puts=${report.blobStats.puts} conflicts=${report.blobStats.conflicts} uncertainFailures=${report.blobStats.uncertainFailures}`,
  ];
  return lines.join('\n');
}
