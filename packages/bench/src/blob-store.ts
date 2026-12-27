import { createServer, type Server } from 'node:http';

/**
 * Private single-object Vercel Blob store client and local HTTP emulator.
 *
 * Implements the exact atomic conditional create/replace semantics from
 * `vercel-labs/actor-polyfill/packages/service/src/blob-store.ts` and
 * `vercel-labs/tse/apps/eve-tse/src/blob.tse` over Vercel Blob API v13
 * using native `fetch` (zero extra dependencies):
 * - Uncached read: `GET .../<pathname>?cache=0`
 * - Create-only PUT: `x-allow-overwrite: 0`
 * - Conditional replace PUT: `x-allow-overwrite: 1` + `x-if-match: <strongEtag>`
 */

export const BLOB_API_VERSION = '13' as const;
export const DEFAULT_BLOB_API_URL = 'https://vercel.com/api/blob' as const;
/** Bounded pilot session ceiling: 256 KiB. */
export const MAX_SESSION_OBJECT_BYTES = 262_144;
/** Reserved completion headroom so an accepted turn can always write its terminal commit. */
export const COMPLETION_RESERVE_BYTES = 16_384;

export class CasConflictError extends Error {
  readonly status: number;
  constructor(message = 'compare-and-swap conflict', status = 412) {
    super(message);
    this.name = 'CasConflictError';
    this.status = status;
  }
}

export class BlobOversizeError extends Error {
  readonly sizeBytes: number;
  readonly limitBytes: number;
  constructor(sizeBytes: number, limitBytes: number, message?: string) {
    super(message ?? `Session object (${sizeBytes} bytes) exceeds limit (${limitBytes} bytes).`);
    this.name = 'BlobOversizeError';
    this.sizeBytes = sizeBytes;
    this.limitBytes = limitBytes;
  }
}

/**
 * Thrown when a conditional PUT outcome is uncertain (e.g. transport reset,
 * timeout, or 5xx). Callers MUST re-read via uncached GET and reconcile the
 * exact operation rather than blindly re-executing side effects.
 */
export class BlobUncertainError extends Error {
  readonly status: number;
  constructor(message: string, status = 0) {
    super(message);
    this.name = 'BlobUncertainError';
    this.status = status;
  }
}

export interface StoredBlob {
  readonly bytes: Uint8Array;
  readonly etag: string;
  readonly latencyMs: number;
}

export interface CasResult {
  readonly etag: string;
  readonly latencyMs: number;
}

export interface BlobStoreLike {
  read(pathname: string): Promise<StoredBlob | null>;
  cas(pathname: string, bytes: Uint8Array, etag: string | null): Promise<CasResult>;
}

/**
 * Strips leading weak ETag prefix `W/` so conditional `x-if-match` always uses
 * a strong ETag (validated on Vercel Blob in `actor-polyfill`).
 */
export function strongEtag(etag: string): string {
  const trimmed = etag.trim();
  return trimmed.startsWith('W/') ? trimmed.slice(2) : trimmed;
}

/** Extracts `<storeId>` from `vercel_blob_rw_<storeId>_<secret>`. */
export function parseStoreIdFromToken(token: string): string {
  const prefix = 'vercel_blob_rw_';
  if (!token.startsWith(prefix)) return '';
  const rest = token.slice(prefix.length);
  const idx = rest.indexOf('_');
  return idx > 0 ? rest.slice(0, idx) : '';
}

function isConflictResponse(status: number, bodyText: string): boolean {
  if (status === 409 || status === 412) return true;
  if (status === 400 || status === 403) {
    return /precondition|already exists|conflicting operation|etag/i.test(bodyText);
  }
  return false;
}

const round3 = (n: number) => Math.round(n * 1000) / 1000;

export interface HttpBlobStoreOptions {
  readonly token: string;
  readonly storeId?: string;
  /** Override base URL (used for local HTTP Blob emulator in tests/safety matrix). */
  readonly apiUrl?: string;
  readonly timeoutMs?: number;
  readonly fetch?: typeof fetch;
}

export class HttpBlobStore implements BlobStoreLike {
  readonly #token: string;
  readonly #storeId: string;
  readonly #apiUrl: string;
  readonly #timeoutMs: number;
  readonly #fetch: typeof fetch;

  constructor(options: HttpBlobStoreOptions) {
    if (!options.token?.trim()) {
      throw new Error('HttpBlobStore requires a non-empty BLOB_READ_WRITE_TOKEN.');
    }
    this.#token = options.token.trim();
    this.#storeId = options.storeId?.trim() || parseStoreIdFromToken(this.#token);
    this.#apiUrl = (options.apiUrl ?? '').trim().replace(/\/+$/, '');
    this.#timeoutMs = options.timeoutMs ?? 15_000;
    this.#fetch = options.fetch ?? ((input, init) => globalThis.fetch(input, init));
  }

  get storeId(): string {
    return this.#storeId;
  }

  #readUrl(pathname: string): string {
    const clean = pathname.replace(/^\/+/, '');
    if (this.#apiUrl) return `${this.#apiUrl}/${clean}?cache=0`;
    if (!this.#storeId) {
      throw new Error('Private Blob read requires BLOB_STORE_ID or a vercel_blob_rw_<storeId>_... token.');
    }
    return `https://${this.#storeId}.private.blob.vercel-storage.com/${clean}?cache=0`;
  }

  #putUrl(pathname: string): string {
    const base = this.#apiUrl || DEFAULT_BLOB_API_URL;
    return `${base}/?pathname=${encodeURIComponent(pathname.replace(/^\/+/, ''))}`;
  }

  async read(pathname: string): Promise<StoredBlob | null> {
    const t0 = performance.now();
    const headers: Record<string, string> = {
      authorization: `Bearer ${this.#token}`,
      'x-api-version': BLOB_API_VERSION,
      'cache-control': 'no-store',
    };
    if (this.#storeId) headers['x-vercel-blob-store-id'] = this.#storeId;

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.#timeoutMs);
    let res: Response;
    try {
      res = await this.#fetch(this.#readUrl(pathname), {
        method: 'GET',
        headers,
        redirect: 'error',
        signal: controller.signal,
      });
    } finally {
      clearTimeout(timer);
    }

    const dt = round3(performance.now() - t0);
    if (res.status === 404) return null;
    if (res.status !== 200) {
      const text = await res.text().catch(() => '');
      throw new Error(`Blob GET HTTP ${res.status}: ${text.slice(0, 200)}`);
    }
    const etagHdr = res.headers.get('etag') ?? '';
    const buf = new Uint8Array(await res.arrayBuffer());
    return {
      bytes: buf,
      etag: strongEtag(etagHdr),
      latencyMs: dt,
    };
  }

  async cas(pathname: string, bytes: Uint8Array, etag: string | null): Promise<CasResult> {
    if (bytes.byteLength > MAX_SESSION_OBJECT_BYTES) {
      throw new BlobOversizeError(bytes.byteLength, MAX_SESSION_OBJECT_BYTES);
    }
    const t0 = performance.now();
    const headers: Record<string, string> = {
      authorization: `Bearer ${this.#token}`,
      'x-api-version': BLOB_API_VERSION,
      'x-vercel-blob-access': 'private',
      'x-add-random-suffix': '0',
      'x-content-type': 'application/json',
      'x-cache-control-max-age': '60',
      'content-type': 'application/json',
    };
    if (this.#storeId) headers['x-vercel-blob-store-id'] = this.#storeId;

    const cleanMatch = etag ? strongEtag(etag) : '';
    if (!cleanMatch) {
      headers['x-allow-overwrite'] = '0';
    } else {
      headers['x-allow-overwrite'] = '1';
      headers['x-if-match'] = cleanMatch;
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.#timeoutMs);
    let res: Response;
    try {
      res = await this.#fetch(this.#putUrl(pathname), {
        method: 'PUT',
        headers,
        body: Buffer.from(bytes),
        redirect: 'error',
        signal: controller.signal,
      });
    } catch (err) {
      throw new BlobUncertainError(`Blob PUT transport error: ${err instanceof Error ? err.message : String(err)}`);
    } finally {
      clearTimeout(timer);
    }

    const dt = round3(performance.now() - t0);
    const respText = await res.text().catch(() => '');
    if (res.status !== 200 && res.status !== 201) {
      if (isConflictResponse(res.status, respText)) {
        throw new CasConflictError(`CAS conflict (HTTP ${res.status}): ${respText.slice(0, 160)}`, res.status);
      }
      if (res.status >= 500 || res.status === 408 || res.status === 429) {
        throw new BlobUncertainError(`Blob PUT uncertain HTTP ${res.status}: ${respText.slice(0, 160)}`, res.status);
      }
      throw new Error(`Blob PUT HTTP ${res.status}: ${respText.slice(0, 200)}`);
    }

    let nextEtag = '';
    try {
      const parsed = JSON.parse(respText) as { etag?: unknown };
      if (typeof parsed?.etag === 'string') nextEtag = strongEtag(parsed.etag);
    } catch {
      // fall back to header
    }
    if (!nextEtag) {
      const hdr = res.headers.get('etag');
      if (hdr) nextEtag = strongEtag(hdr);
    }
    return { etag: nextEtag, latencyMs: dt };
  }
}

export interface LocalBlobServer {
  readonly url: string;
  readonly token: string;
  readonly storeId: string;
  readonly stats: {
    gets: number;
    puts: number;
    conflicts: number;
    uncertainFailures: number;
  };
  getObject(pathname: string): { body: Buffer; etag: string } | undefined;
  /** Simulate an external writer mutating the Blob object behind the actor's back. */
  setRaw(pathname: string, body: string | Buffer, etag?: string): string;
  /** Commit the next matching PUT atomically, then return HTTP 502 to exercise uncertain-response reconciliation. */
  injectNextPutCommitThenFail(pathname?: string): void;
  close(): Promise<void>;
}

/**
 * Starts a local loopback HTTP server implementing Vercel Blob v13 uncached
 * `GET ?cache=0` and atomic conditional `PUT /?pathname=...`.
 */
export async function startLocalBlobServer(options: { readonly token?: string; readonly artificialLatencyMs?: number } = {}): Promise<LocalBlobServer> {
  const storeId = 'localstore01';
  const token = options.token ?? `vercel_blob_rw_${storeId}_localsecret`;
  const latencyMs = options.artificialLatencyMs ?? 0;
  const objects = new Map<string, { body: Buffer; etag: string }>();
  const stats = { gets: 0, puts: 0, conflicts: 0, uncertainFailures: 0 };
  let etagCounter = 0;
  let commitThenFailTarget: { enabled: boolean; pathname?: string } = { enabled: false };

  const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

  const server: Server = createServer(async (req, res) => {
    try {
      if (latencyMs > 0) await sleep(latencyMs);
      if (req.headers.authorization !== `Bearer ${token}`) {
        res.writeHead(401, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'unauthorized' }));
        return;
      }
      if (req.headers['x-api-version'] !== BLOB_API_VERSION) {
        res.writeHead(400, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'expected x-api-version: 13' }));
        return;
      }
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');

      if (req.method === 'GET') {
        stats.gets++;
        if (url.searchParams.get('cache') !== '0') {
          res.writeHead(400, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'uncached GET requires ?cache=0' }));
          return;
        }
        const pathname = url.pathname.replace(/^\/+/, '');
        const existing = objects.get(pathname);
        if (!existing) {
          res.writeHead(404, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'not_found' }));
          return;
        }
        res.writeHead(200, {
          'content-type': 'application/json',
          etag: existing.etag,
          'cache-control': 'no-store',
        });
        res.end(existing.body);
        return;
      }

      if (req.method === 'PUT') {
        stats.puts++;
        const pathname = (url.searchParams.get('pathname') ?? '').replace(/^\/+/, '');
        if (!pathname) {
          res.writeHead(400, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'missing pathname' }));
          return;
        }
        const allowOverwrite = req.headers['x-allow-overwrite'];
        const ifMatch = typeof req.headers['x-if-match'] === 'string' ? req.headers['x-if-match'] : '';
        const existing = objects.get(pathname);

        if (allowOverwrite === '0') {
          if (existing) {
            stats.conflicts++;
            res.writeHead(412, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'blob already exists' }));
            return;
          }
        } else if (allowOverwrite === '1') {
          if (!existing || !ifMatch || existing.etag !== ifMatch) {
            stats.conflicts++;
            res.writeHead(412, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'precondition failed: etag mismatch' }));
            return;
          }
        } else {
          res.writeHead(400, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'missing x-allow-overwrite' }));
          return;
        }

        const chunks: Buffer[] = [];
        for await (const chunk of req) chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
        const body = Buffer.concat(chunks);
        if (body.byteLength > MAX_SESSION_OBJECT_BYTES) {
          res.writeHead(413, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'payload_too_large' }));
          return;
        }

        const etag = `"etag-v${++etagCounter}"`;
        objects.set(pathname, { body, etag });

        if (commitThenFailTarget.enabled && (!commitThenFailTarget.pathname || commitThenFailTarget.pathname === pathname)) {
          commitThenFailTarget = { enabled: false };
          stats.uncertainFailures++;
          res.writeHead(502, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'simulated_uncertain_commit' }));
          return;
        }

        res.writeHead(200, { 'content-type': 'application/json', etag });
        res.end(JSON.stringify({ url: `http://127.0.0.1/${pathname}`, pathname, etag }));
        return;
      }

      res.writeHead(405).end();
    } catch (err) {
      if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
    }
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error('Failed to bind local blob server');

  return {
    url: `http://127.0.0.1:${addr.port}`,
    token,
    storeId,
    stats,
    getObject(pathname: string) {
      return objects.get(pathname.replace(/^\/+/, ''));
    },
    setRaw(pathname: string, body: string | Buffer, etag?: string) {
      const clean = pathname.replace(/^\/+/, '');
      const next = etag ?? `"etag-ext-${++etagCounter}"`;
      objects.set(clean, { body: typeof body === 'string' ? Buffer.from(body, 'utf8') : body, etag: next });
      return next;
    },
    injectNextPutCommitThenFail(pathname?: string) {
      commitThenFailTarget = { enabled: true, pathname: pathname?.replace(/^\/+/, '') };
    },
    close: () => new Promise<void>((resolve, reject) => server.close((err) => (err ? reject(err) : resolve()))),
  };
}
