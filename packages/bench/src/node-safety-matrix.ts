import { spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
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
  createNodeActorGatewayHandler,
  fetchWithBusyRetry,
  NODE_ACTOR_AFFINITY_HEADER,
  NODE_ACTOR_LANE,
  NODE_ACTOR_LANE_HEADER,
  NODE_ACTOR_NONCE_HEADER,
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
  readonly recoveryMs: number;
  readonly eventsRecovered: number;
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
 * Runs Phase 0 PR 2's `--fixture-only --matrix node-safety` verification suite:
 * - In-memory N, durable N, and matched fixed route parity (with streaming before EOF & 2 Blob writes/turn)
 * - Fail-closed durable without Blob, gateway auth + tenant-scoped affinity overwrite
 * - Blob CAS races (412 -> 409 cas_conflict -> re-hydrate retry)
 * - Duplicate delivery, changed-payload conflict, cancel fencing (delivery+commit before abort)
 * - Overlapping turn rejection & completion fencing
 * - Uncertain/lost-response Blob commit reconciliation
 * - Busy 503 retry discipline (max 2 before bytes with jitter + Retry-After inside 10 s)
 * - Reserved completion headroom & oversize rejection (413)
 * - Repeated conditional Blob writes at 4, 64, and 256 KiB (p50 <= 100 ms, p95 <= 200 ms)
 * - `n` (default 20) real-process SIGKILL kill-to-recovery rounds on immediate reconnect
 *   (p50 <= 5.1 s, p95 <= 10 s; zero lost inputs, duplicate effects, repeated events, or stale commits).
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

  // Start a gateway in front of actor to prove auth + affinity header overwrite.
  const { createServer: createHttpServer } = await import('node:http');
  let capturedAffinity = '';
  const probeWorker = createHttpServer((req, res) => {
    capturedAffinity = String(req.headers[NODE_ACTOR_AFFINITY_HEADER] ?? '');
    res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify({ ok: true, affinity: capturedAffinity, path: req.url }));
  });
  await new Promise<void>((r) => probeWorker.listen(0, '127.0.0.1', () => r()));
  const probePort = (probeWorker.address() as { port: number }).port;
  const gwHandler = createNodeActorGatewayHandler({
    workerOrigin: `http://127.0.0.1:${probePort}`,
    authToken: 'gw-secret',
    defaultTenant: 'tenant-a',
  });
  const gwServer = createHttpServer((req, res) => {
    void gwHandler(req, res);
  });
  await new Promise<void>((r) => gwServer.listen(0, '127.0.0.1', () => r()));
  const gwPort = (gwServer.address() as { port: number }).port;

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
    // 1. Health & process nonce + Gateway auth/affinity header overwrite
    const healthRes = await fetch(`${actor.origin}/healthz`);
    const healthJson = (await healthRes.json()) as Record<string, unknown>;
    const healthOk =
      healthRes.status === 200 &&
      healthRes.headers.get(NODE_ACTOR_LANE_HEADER) === NODE_ACTOR_LANE &&
      healthRes.headers.get(NODE_ACTOR_NONCE_HEADER) === actor.processNonce &&
      healthJson.protocol === BENCH_FIXTURE_PROTOCOL &&
      healthJson.blobConfigured === true;
    record('health-and-nonce', healthOk, `lane=${healthJson.lane} nonce=${String(healthJson.processNonce).slice(0, 8)}`);

    const unauthRes = await fetch(`${gwServer ? `http://127.0.0.1:${gwPort}` : ''}/sessions/s1/events`);
    const gwRes = await fetch(`http://127.0.0.1:${gwPort}/sessions/s1/events`, {
      headers: {
        authorization: 'Bearer gw-secret',
        'x-tenant-id': 'acme',
        [NODE_ACTOR_AFFINITY_HEADER]: 'spoofed:attacker',
      },
    });
    const gwBody = (await gwRes.json()) as { affinity?: string; path?: string };
    const gwOk =
      unauthRes.status === 401 &&
      gwRes.status === 200 &&
      gwBody.affinity === 'acme:s1' &&
      capturedAffinity === 'acme:s1' &&
      gwBody.path === '/actors/eve/sessions/s1/events';
    record('gateway-auth-and-affinity-overwrite', gwOk, `unauth=${unauthRes.status} affinity=${gwBody.affinity} path=${gwBody.path}`);

    // 2. Fail closed when durable:true without private Blob configured (Invariant #3)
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

    // 3. In-memory N (@eve/core) + Durable N (@eve/core) + Matched Fixed Route (streaming before EOF + 2 writes/turn)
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

    // 4. Duplicate delivery idempotency & changed-payload conflict
    const dupRes = await fetch(`${actor.origin}/sessions/s-fixed/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-fixed', deliveryId: 'del-fixed-1', caseName: 'tool-10', cadence: 'instant', durable: true, mode: 'fixed' }),
    });
    const dupBody = (await dupRes.json()) as { duplicate?: boolean; priorStatus?: string };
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
        conflictRes.status === 409 &&
        conflictBody.error === 'delivery_conflict',
      `dup=${dupBody.duplicate}/${dupBody.priorStatus} conflict=${conflictRes.status}/${conflictBody.error}`
    );

    // 5. Blob CAS race (412 -> 409 cas_conflict -> cache invalidation -> uncached re-hydrate retry)
    const casPath = 'node-safety/sessions/s-fixed.json';
    const curObj = blobServer.getObject(casPath);
    if (!curObj) throw new Error('Expected s-fixed session object in Blob');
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

    // 6. Overlapping turn rejection & completion fencing (Invariant #2) + concurrent steer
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

    // 7. Cancel fencing (Invariant #1): commit before abort + duplicate old cancel does NOT cancel newer turn
    // First cancel a turn with deliveryId "del-cancel-old"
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

    // Now start a NEW paced turn and replay the OLD cancel deliveryId — must NOT cancel the new turn!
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

    // 8. Lost response / uncertain Blob commit reconciliation
    blobServer.injectNextPutCommitThenFail('node-safety/sessions/s-uncertain.json');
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

    // 9. Busy 503 retry before bytes (max 2 retries with jitter + Retry-After inside 10s)
    busyCounter.count = 2;
    const retryOk = await fetchWithBusyRetry(`${actor.origin}/sessions/s-busy/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-busy-1', deliveryId: 'del-busy-1', caseName: 'chat', cadence: 'instant', durable: false, mode: 'fixed' }),
    });
    const busyEvents = await readNdjsonStream(retryOk.response);
    busyCounter.count = 3; // exceeds max 2 retries -> must return 503 after exactly 2 retries
    const retryCap = await fetchWithBusyRetry(`${actor.origin}/sessions/s-busy/turns`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({ runId: 'r-busy-2', deliveryId: 'del-busy-2', caseName: 'chat', cadence: 'instant', durable: false, mode: 'fixed' }),
    });
    await retryCap.response.text().catch(() => '');
    record(
      'busy-503-retry-discipline',
      retryOk.response.status === 200 &&
        retryOk.retries === 2 &&
        busyEvents.some((e) => e.type === 'turn.completed') &&
        retryCap.response.status === 503 &&
        retryCap.retries === 2,
      `okAfter2=${retryOk.response.status}/retries=${retryOk.retries} cappedAt2=${retryCap.response.status}/retries=${retryCap.retries}`
    );

    // 10. Reserved completion headroom & oversize rejection (413 before acceptance)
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

    // 11. Repeated conditional Blob writes at 4 KiB, 64 KiB, and 256 KiB (p50 <= 100 ms, p95 <= 200 ms)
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

    // 12. N (default 20) real-process SIGKILL kill-to-recovery rounds on immediate reconnect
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

    const killRounds: KillRecoveryRound[] = [];
    let currentProc = await spawnNodeActorProcess(childEnv);
    try {
      for (let round = 0; round < n; round++) {
        const sessionId = `s-kill-${round}-${randomUUID().slice(0, 6)}`;
        const runId = `r-kill-${round}`;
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
          // Mid-turn kill immediately after input is durably accepted (`turn.started`) on a paced turn!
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

        // Immediate respawn + reconnect on fresh actor process
        currentProc = await spawnNodeActorProcess(childEnv);
        const newNonce = currentProc.processNonce;

        const evRes = await fetch(`${currentProc.origin}/sessions/${sessionId}/events?after=0&durable=1`, {
          headers: { authorization: 'Bearer kill-secret' },
        });
        const evJson = (await evRes.json()) as {
          revision?: number;
          events?: { seq: number; type: string }[];
        };
        const recoveredEvents = evJson.events ?? [];

        // Retry the exact same deliveryId after recovery -> must return duplicate:true (zero duplicate effects!)
        const redelivRes = await fetch(`${currentProc.origin}/sessions/${sessionId}/turns`, {
          method: 'POST',
          headers: killAuthHeaders,
          body: JSON.stringify({ runId, deliveryId, caseName: 'tool-1', cadence: killPhase === 'post-turn' ? 'instant' : 'paced', durable: true, mode }),
        });
        const redelivJson = (await redelivRes.json()) as { duplicate?: boolean };
        const recoveryMs = round3(performance.now() - killT0);

        const seqs = recoveredEvents.map((e) => e.seq);
        const uniqueSeqs = new Set(seqs);
        const lostAcceptedInput = !recoveredEvents.some((e) => e.type === 'turn.accepted');
        const duplicateEffect = redelivRes.status !== 200 || redelivJson.duplicate !== true;
        const repeatedCommittedEvent = uniqueSeqs.size !== seqs.length;
        const staleCommit = newNonce === oldNonce || (evJson.revision ?? 0) < 1;

        killRounds.push({
          round: round + 1,
          mode,
          killPhase,
          oldNonce,
          newNonce,
          recoveryMs,
          eventsRecovered: recoveredEvents.length,
          lostAcceptedInput,
          duplicateEffect,
          repeatedCommittedEvent,
          staleCommit,
        });
        log(
          `  [node-safety] kill-round ${round + 1}/${n} (${mode}/${killPhase}): ${recoveryMs}ms · events=${recoveredEvents.length} · newNonce=${newNonce !== oldNonce ? 'yes' : 'no'}`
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
      new Promise<void>((r) => gwServer.close(() => r())),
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
