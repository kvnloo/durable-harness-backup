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
  deriveTenantAffinityId,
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
