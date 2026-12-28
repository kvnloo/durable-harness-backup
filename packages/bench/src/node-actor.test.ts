import { createServer } from 'node:http';
import { describe, expect, it } from 'vitest';
import {
  BlobOversizeError,
  CasConflictError,
  HttpBlobStore,
  MAX_SESSION_OBJECT_BYTES,
  parseStoreIdFromToken,
  startLocalBlobServer,
  strongEtag,
} from './blob-store.ts';
import { startLocalFixtureServer } from './eve-local.ts';
import {
  buildBlobPathname,
  checkDelivery,
  createNodeActorGatewayHandler,
  deriveTenantAffinityId,
  fetchWithBusyRetry,
  InvalidIdentifierError,
  parseSessionSnapshot,
  startNodeActorServer,
} from './node-actor.ts';
import { runNodeSafetyMatrix } from './node-safety-matrix.ts';

describe('blob-store & node-actor primitives', () => {
  it('strips weak ETag prefixes and parses Vercel Blob store IDs', () => {
    expect(strongEtag('W/"abc123"')).toBe('"abc123"');
    expect(strongEtag('"abc123"')).toBe('"abc123"');
    expect(parseStoreIdFromToken('vercel_blob_rw_storeXYZ_secret999')).toBe('storeXYZ');
    expect(parseStoreIdFromToken('invalid_token')).toBe('');
  });

  it('derives deterministic tenant-scoped affinity IDs', () => {
    expect(deriveTenantAffinityId('tenant-1', 'sess_42')).toBe('tenant-1:sess_42');
    expect(() => deriveTenantAffinityId('', 'sess')).toThrow();
  });

  it('enforces cold-restore version validation and delivery idempotency checks', () => {
    expect(parseSessionSnapshot(JSON.stringify({ v: 2, sessionId: 's1', revision: 1, cursor: 1 }))).toBeNull();
    const valid = parseSessionSnapshot(
      JSON.stringify({ v: 1, sessionId: 's1', revision: 2, ownerGeneration: 'g1', state: 'idle', cursor: 2, deliveries: [], events: [], steers: [], intents: [] })
    );
    expect(valid?.revision).toBe(2);

    const deliveries = [{ id: 'd1', fingerprint: 'fp1', status: 'completed' as const }];
    expect(checkDelivery(deliveries, 'd1', 'fp1')).toEqual({ found: true, conflict: false, priorStatus: 'completed', runId: undefined });
    expect(checkDelivery(deliveries, 'd1', 'fp-other').conflict).toBe(true);
    expect(checkDelivery(deliveries, 'd2', 'fp2').found).toBe(false);
  });

  it('enforces atomic conditional create/replace and size ceiling on HttpBlobStore', async () => {
    const server = await startLocalBlobServer();
    try {
      const store = new HttpBlobStore({ token: server.token, storeId: server.storeId, apiUrl: server.url });
      expect(await store.read('test/s1.json')).toBeNull();

      const first = await store.cas('test/s1.json', Buffer.from('{"v":1}'), null);
      expect(first.etag).toBeTruthy();

      // Create-only against existing object must fail with CasConflictError.
      await expect(store.cas('test/s1.json', Buffer.from('{"v":1}'), null)).rejects.toBeInstanceOf(CasConflictError);
      // Stale ETag must fail with CasConflictError.
      await expect(store.cas('test/s1.json', Buffer.from('{"v":1}'), '"stale"')).rejects.toBeInstanceOf(CasConflictError);
      // Matching strong ETag succeeds.
      const second = await store.cas('test/s1.json', Buffer.from('{"v":1,"n":2}'), `W/${first.etag}`);
      expect(second.etag).not.toBe(first.etag);

      // Oversize payload (>256 KiB) rejected before network.
      await expect(store.cas('test/big.json', new Uint8Array(MAX_SESSION_OBJECT_BYTES + 1), null)).rejects.toBeInstanceOf(
        BlobOversizeError
      );
    } finally {
      await server.close();
    }
  });

  it('does not signal abort when cancel Blob CAS fails with 412', async () => {
    const fixture = await startLocalFixtureServer();
    const blobServer = await startLocalBlobServer();
    const blobStore = new HttpBlobStore({ token: blobServer.token, storeId: blobServer.storeId, apiUrl: blobServer.url });
    const actor = await startNodeActorServer({
      fixtureUrl: fixture.url,
      allowedOrigins: [fixture.origin],
      fixtureToken: fixture.token,
      allowLocalHttp: true,
      blobStore,
      blobPrefix: 'cancel-cas-test',
    });

    try {
      let cancelStatus = 0;
      let cancelError = '';
      const turnRes = await fetch(`${actor.origin}/sessions/s-cas-cancel/turns`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ runId: 'r1', deliveryId: 'd1', caseName: 'chat', cadence: 'paced', durable: true, mode: 'fixed' }),
      });
      const reader = turnRes.body!.getReader();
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
          if (ev.type === 'turn.started' && cancelStatus === 0) {
            // Mutate Blob behind actor's back so cancel PUT hits 412!
            const path = buildBlobPathname('cancel-cas-test', 'default', 's-cas-cancel');
            const cur = blobServer.getObject(path)!;
            blobServer.setRaw(path, cur.body, '"etag-external-bump"');
            const cr = await fetch(`${actor.origin}/sessions/s-cas-cancel/cancel`, {
              method: 'POST',
              headers: { 'content-type': 'application/json' },
              body: JSON.stringify({ deliveryId: 'dc1', runId: 'r1', durable: true }),
            });
            cancelStatus = cr.status;
            cancelError = ((await cr.json()) as { error?: string }).error ?? '';
          }
        }
      }
      expect(cancelStatus).toBe(409);
      expect(cancelError).toBe('cas_conflict');
      // Because cancel failed CAS before signaling abort, the turn was NOT canceled.
      expect(events.some((e) => e.type === 'turn.canceled')).toBe(false);
    } finally {
      await Promise.allSettled([actor.close(), blobServer.close(), fixture.close()]);
    }
  });

  it('rejects unsupported tenant/session identifiers and query/body sessionId mismatches', async () => {
    expect(() => deriveTenantAffinityId('a+b', 's')).toThrow(InvalidIdentifierError);
    expect(() => buildBlobPathname('p', 'a+b', 's')).toThrow(InvalidIdentifierError);
    expect(deriveTenantAffinityId('a_b', 's')).toBe('a_b:s');
    expect(buildBlobPathname('p', 'a_b', 's')).toBe('p/tenants/a_b/sessions/s.json');

    const fixture = await startLocalFixtureServer();
    const actor = await startNodeActorServer({
      fixtureUrl: fixture.url,
      allowedOrigins: [fixture.origin],
      fixtureToken: fixture.token,
      allowLocalHttp: true,
    });
    const gwHandler = createNodeActorGatewayHandler({
      workerOrigin: actor.origin,
      authToken: 'test-gw-token',
    });
    const gwServer = createServer((req, res) => {
      void gwHandler(req, res);
    });
    await new Promise<void>((resolve) => gwServer.listen(0, '127.0.0.1', () => resolve()));
    const gwPort = (gwServer.address() as { port: number }).port;
    const gwOrigin = `http://127.0.0.1:${gwPort}`;

    try {
      // Unsupported tenant character rejected with 400
      const badTenantRes = await fetch(`${gwOrigin}/api/bench/n/fixed/turn`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: 'Bearer test-gw-token',
          'x-tenant-id': 'a+b',
        },
        body: JSON.stringify({ sessionId: 's1', caseName: 'chat', durable: false }),
      });
      expect(badTenantRes.status).toBe(400);

      // Query/body sessionId mismatch rejected with 400 at gateway and worker
      const mismatchGw = await fetch(`${gwOrigin}/api/bench/n/fixed/turn?sessionId=A`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: 'Bearer test-gw-token',
        },
        body: JSON.stringify({ sessionId: 'B', caseName: 'chat', durable: false }),
      });
      expect(mismatchGw.status).toBe(400);

      const mismatchWorker = await fetch(`${actor.origin}/api/bench/n/fixed/turn?sessionId=A`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ sessionId: 'B', caseName: 'chat', durable: false }),
      });
      expect(mismatchWorker.status).toBe(400);

      // Retry without explicit runId succeeds as duplicate; changing metadata returns 409 conflict
      const first = await fetch(`${gwOrigin}/api/bench/n/fixed/turn`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: 'Bearer test-gw-token',
        },
        body: JSON.stringify({
          sessionId: 's-fp',
          deliveryId: 'del-no-runid',
          caseName: 'chat',
          durable: false,
          metadata: { tag: 'v1' },
        }),
      });
      expect(first.status).toBe(200);
      await first.text();

      const dupRetry = await fetch(`${gwOrigin}/api/bench/n/fixed/turn`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: 'Bearer test-gw-token',
        },
        body: JSON.stringify({
          sessionId: 's-fp',
          deliveryId: 'del-no-runid',
          caseName: 'chat',
          durable: false,
          metadata: { tag: 'v1' },
        }),
      });
      expect(dupRetry.status).toBe(200);
      expect(((await dupRetry.json()) as { duplicate?: boolean }).duplicate).toBe(true);

      const changedMeta = await fetch(`${gwOrigin}/api/bench/n/fixed/turn`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: 'Bearer test-gw-token',
        },
        body: JSON.stringify({
          sessionId: 's-fp',
          deliveryId: 'del-no-runid',
          caseName: 'chat',
          durable: false,
          metadata: { tag: 'v2' },
        }),
      });
      expect(changedMeta.status).toBe(409);
      expect(((await changedMeta.json()) as { error?: string }).error).toBe('delivery_conflict');
    } finally {
      await new Promise<void>((resolve) => gwServer.close(() => resolve()));
      await Promise.allSettled([actor.close(), fixture.close()]);
    }
  });

  it('returns intact 503 when Retry-After exceeds budget and never jitters below Retry-After', async () => {
    let calls = 0;
    const { response, retries } = await fetchWithBusyRetry(
      'http://example.invalid/turn',
      { method: 'POST' },
      {
        maxTotalMs: 200,
        fetch: async () => {
          calls++;
          return new Response(JSON.stringify({ error: 'busy_long' }), {
            status: 503,
            headers: { 'retry-after': '30', 'content-type': 'application/json' },
          });
        },
      }
    );
    expect(calls).toBe(1);
    expect(retries).toBe(0);
    expect(response.status).toBe(503);
    expect(response.bodyUsed).toBe(false);
    expect(await response.json()).toEqual({ error: 'busy_long' });

    // Never jitters below Retry-After minimum
    let retryCalls = 0;
    const t0 = performance.now();
    const res2 = await fetchWithBusyRetry(
      'http://example.invalid/turn',
      { method: 'POST' },
      {
        maxTotalMs: 500,
        random: () => 0,
        fetch: async () => {
          retryCalls++;
          if (retryCalls === 1) {
            return new Response('busy', { status: 503, headers: { 'retry-after': '0.05' } });
          }
          return new Response('ok', { status: 200 });
        },
      }
    );
    const elapsedMs = performance.now() - t0;
    expect(res2.retries).toBe(1);
    expect(res2.response.status).toBe(200);
    expect(elapsedMs).toBeGreaterThanOrEqual(45);

    // Slow 503 body that closes past maxTotalMs must not start a retry and must return a readable 503
    let slowCalls = 0;
    const slowResult = await fetchWithBusyRetry(
      'http://example.invalid/turn',
      { method: 'POST' },
      {
        maxTotalMs: 100,
        fetch: async () => {
          slowCalls++;
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              setTimeout(() => {
                controller.enqueue(new TextEncoder().encode(JSON.stringify({ error: 'slow_503_body' })));
                controller.close();
              }, 180);
            },
          });
          return new Response(stream, {
            status: 503,
            headers: { 'retry-after': '0', 'content-type': 'application/json' },
          });
        },
      }
    );
    expect(slowCalls).toBe(1);
    expect(slowResult.retries).toBe(0);
    expect(slowResult.response.status).toBe(503);
    expect(slowResult.response.bodyUsed).toBe(false);
    expect(await slowResult.response.json()).toEqual({ error: 'slow_503_body' });
  });

  it('forwards healthz with affinity header, allowlists gateway response headers, and resets toolResultsCount on multi-turn Eve sessions', async () => {
    let seenHealthzAffinity = '';
    const mockWorker = createServer((req, res) => {
      if (req.url === '/healthz') {
        seenHealthzAffinity = String(req.headers['x-vercel-affinity-id'] ?? '');
        res.writeHead(200, {
          'content-type': 'application/json',
          'x-bench-lane': 'N',
          'x-bench-process-nonce': 'nonce-1',
        });
        res.end(JSON.stringify({ ok: true }));
        return;
      }
      res.writeHead(200, {
        'content-type': 'application/x-ndjson',
        'cache-control': 'no-cache',
        'x-accel-buffering': 'no',
        'x-bench-lane': 'N',
        'x-bench-process-nonce': 'nonce-1',
        'x-upstream-extra': 'should-be-stripped',
      });
      res.write('{"type":"turn.completed","ok":true}\n');
      res.end();
    });
    await new Promise<void>((resolve) => mockWorker.listen(0, '127.0.0.1', () => resolve()));
    const mockWorkerOrigin = `http://127.0.0.1:${(mockWorker.address() as { port: number }).port}`;

    const gwHandler = createNodeActorGatewayHandler({
      workerOrigin: mockWorkerOrigin,
      authToken: 'gw-tok',
    });
    const gwServer = createServer((req, res) => {
      void gwHandler(req, res);
    });
    await new Promise<void>((resolve) => gwServer.listen(0, '127.0.0.1', () => resolve()));
    const gwOrigin = `http://127.0.0.1:${(gwServer.address() as { port: number }).port}`;

    const fixture = await startLocalFixtureServer();
    const actor = await startNodeActorServer({
      fixtureUrl: fixture.url,
      allowedOrigins: [fixture.origin],
      fixtureToken: fixture.token,
      allowLocalHttp: true,
    });

    try {
      const hz = await fetch(`${gwOrigin}/healthz`);
      expect(hz.status).toBe(200);
      expect(seenHealthzAffinity).toBe('healthz');

      const turnRes = await fetch(`${gwOrigin}/api/bench/n/fixed/turn`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: 'Bearer gw-tok' },
        body: JSON.stringify({ sessionId: 's-hdr', caseName: 'chat', durable: false }),
      });
      expect(turnRes.status).toBe(200);
      expect(turnRes.headers.get('content-type')).toBe('application/x-ndjson');
      expect(turnRes.headers.get('x-accel-buffering')).toBe('no');
      expect(turnRes.headers.get('x-upstream-extra')).toBeNull();
      expect((await turnRes.text()).trim()).toBe('{"type":"turn.completed","ok":true}');

      // Multi-turn Eve session: turn 1 tool-1 followed by turn 2 tool-1 must execute 1 tool on turn 2
      const t1 = await fetch(`${actor.origin}/sessions/s-multi-tool/turns`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ runId: 'r-mt-1', deliveryId: 'd-mt-1', caseName: 'tool-1', cadence: 'instant', durable: false, mode: 'eve' }),
      });
      const t1Lines = (await t1.text()).trim().split('\n').map((l) => JSON.parse(l) as Record<string, unknown>);
      expect(t1Lines.find((e) => e.type === 'turn.completed')?.toolCount).toBe(1);

      const t2 = await fetch(`${actor.origin}/sessions/s-multi-tool/turns`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ runId: 'r-mt-2', deliveryId: 'd-mt-2', caseName: 'tool-1', cadence: 'instant', durable: false, mode: 'eve' }),
      });
      const t2Lines = (await t2.text()).trim().split('\n').map((l) => JSON.parse(l) as Record<string, unknown>);
      expect(t2Lines.find((e) => e.type === 'turn.completed')?.toolCount).toBe(1);
    } finally {
      await new Promise<void>((resolve) => gwServer.close(() => resolve()));
      await new Promise<void>((resolve) => mockWorker.close(() => resolve()));
      await Promise.allSettled([actor.close(), fixture.close()]);
    }
  });

  it('passes full node-safety matrix (n=2)', async () => {
    const report = await runNodeSafetyMatrix({ n: 2 });
    expect(report.pass).toBe(true);
    expect(report.checks.every((c) => c.pass)).toBe(true);
    expect(report.blobWriteSizes.every((b) => b.pass)).toBe(true);
    expect(report.killRecovery.pass).toBe(true);
    expect(report.killRecovery.lostAcceptedInputs).toBe(0);
    expect(report.killRecovery.duplicateEffects).toBe(0);
    expect(report.killRecovery.repeatedCommittedEvents).toBe(0);
    expect(report.killRecovery.staleCommits).toBe(0);
  }, 30_000);
});
