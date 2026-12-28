import { randomUUID } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { jsonSchema } from 'ai';
import { type EveClient, type EveEvent, EveTranslator } from './eve.ts';
import {
  BENCH_SAFE_TOOL_NAME,
  executeBenchSafeTool,
  type FixtureServerOptions,
  handleFixtureModelRequest,
} from './fixture-contract.ts';
import { createFixtureLanguageModel, type FixtureModelConfig } from './fixture-model.ts';

type CreateToolLoopHarnessFn = (config: {
  readonly resolveModel: () => Promise<unknown>;
  readonly tools: ReadonlyMap<string, unknown>;
  readonly handleEvent?: (event: EveEvent) => Promise<void>;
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

export interface LocalFixtureServer {
  readonly origin: string;
  readonly url: string;
  readonly token: string;
  readonly requestCountsByRunId: ReadonlyMap<string, number>;
  close(): Promise<void>;
}

/**
 * Starts a local loopback HTTP server exposing `POST /api/bench/fixture/model`
 * using the exact same `handleFixtureModelRequest` contract as the hosted Vercel
 * route. Used by local in-memory `L` and unit/integration tests.
 */
export async function startLocalFixtureServer(options: FixtureServerOptions = {}): Promise<LocalFixtureServer> {
  const token = options.expectedToken ?? `local_${randomUUID()}`;
  const requestCountsByRunId = new Map<string, number>();
  const server: Server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method !== 'POST' || url.pathname !== '/api/bench/fixture/model') {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'Not found' }));
        return;
      }
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
      const headers = new Headers();
      for (const [k, v] of Object.entries(req.headers)) {
        if (typeof v === 'string') headers.set(k, v);
        else if (Array.isArray(v)) headers.set(k, v.join(', '));
      }
      const bodyBuf = Buffer.concat(chunks);
      const runIdHdr = headers.get('x-bench-run-id');
      if (runIdHdr) requestCountsByRunId.set(runIdHdr, (requestCountsByRunId.get(runIdHdr) ?? 0) + 1);
      const webReq = new Request(url.toString(), {
        method: 'POST',
        headers,
        body: bodyBuf,
      });
      const webRes = await handleFixtureModelRequest(webReq, {
        ...options,
        expectedToken: token,
        deploymentId: options.deploymentId ?? 'local',
        region: options.region ?? 'local',
      });
      const outHeaders: Record<string, string> = {};
      webRes.headers.forEach((v, k) => {
        outHeaders[k] = v;
      });
      res.writeHead(webRes.status, outHeaders);
      if (!webRes.body) {
        res.end();
        return;
      }
      const reader = webRes.body.getReader();
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        res.write(Buffer.from(value));
      }
      res.end();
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
  if (!addr || typeof addr === 'string') throw new Error('Failed to bind local fixture server');
  const origin = `http://127.0.0.1:${addr.port}`;
  return {
    requestCountsByRunId,
    origin,
    url: `${origin}/api/bench/fixture/model`,
    token,
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.closeAllConnections();
        server.close((err) => (err ? reject(err) : resolve()));
      }),
  };
}

export interface LocalEveClientOptions {
  readonly fixture: Omit<FixtureModelConfig, 'lane'>;
}

/**
 * Local in-memory `@eve/core` (`L`) client backed by `eve`'s actual
 * `createToolLoopHarness` with zero Workflow / HTTP / DB overhead.
 */
export function localEveClient(options: LocalEveClientOptions): EveClient {
  const model = createFixtureLanguageModel({ ...options.fixture, lane: 'L' });
  const toolInputSchema = jsonSchema<{ seq: number; runId: string }>({
    type: 'object',
    properties: {
      seq: { type: 'number' },
      runId: { type: 'string' },
    },
    required: ['seq', 'runId'],
    additionalProperties: false,
  });

  const tools = new Map<string, unknown>([
    [
      BENCH_SAFE_TOOL_NAME,
      {
        name: BENCH_SAFE_TOOL_NAME,
        description: 'Deterministic safe benchmark tool with zero side effects.',
        inputSchema: toolInputSchema,
        execute: async (input: { seq: number; runId: string }) => executeBenchSafeTool(input),
      },
    ],
  ]);

  const sessions = new Map<
    string,
    {
      state: Record<string, unknown>;
      events: EveEvent[];
      listeners: Set<(e: any) => void>;
      translator: EveTranslator;
    }
  >();

  let seqCounter = 0;

  const createInitialSession = (id: string): Record<string, unknown> => ({
    sessionId: id,
    continuationToken: randomUUID(),
    history: [],
    compaction: { recentWindowSize: 6, threshold: 200_000 },
    agent: {
      system: 'You are a deterministic benchmark agent. Follow the benchmark fixture.',
      reasoning: 'none',
      modelReference: { id: 'bench-fixture/fixture-l' },
      tools: [
        {
          name: BENCH_SAFE_TOOL_NAME,
          description: 'Deterministic safe benchmark tool with zero side effects.',
          inputSchema: toolInputSchema,
        },
      ],
    },
  });

  const emitRaw = (s: { events: EveEvent[]; listeners: Set<(e: any) => void>; translator: EveTranslator }, raw: EveEvent) => {
    const stamped: EveEvent = {
      ...raw,
      meta: {
        ...raw.meta,
        at: raw.meta?.at ?? new Date().toISOString(),
        id: raw.meta?.id ?? `evt_${String(++seqCounter).padStart(6, '0')}`,
      },
    };
    s.events.push(stamped);
    for (const out of s.translator.feed(stamped)) {
      for (const fn of s.listeners) fn(out);
    }
  };

  const runTurn = async (id: string, text: string) => {
    const s = sessions.get(id);
    if (!s) throw new Error(`Unknown local Eve session ${id}`);
    const createToolLoopHarness = await loadCreateToolLoopHarness();
    const stepFn = createToolLoopHarness({
      resolveModel: async () => model,
      tools,
      handleEvent: async (event) => {
        emitRaw(s, event);
      },
    });
    let result = await stepFn(s.state, { message: text });
    s.state = result.session;
    while (typeof result.next === 'function') {
      const nextStep = result.next as (session: Record<string, unknown>) => Promise<{ next: unknown; session: Record<string, unknown> }>;
      result = await nextStep(s.state);
      s.state = result.session;
    }
  };

  return {
    signalsReady: true,
    async start() {
      const id = `local_${randomUUID()}`;
      sessions.set(id, {
        state: createInitialSession(id),
        events: [],
        listeners: new Set(),
        translator: new EveTranslator(),
      });
      return id;
    },
    async message(id, text) {
      const deliveryId = `d_${randomUUID()}`;
      void runTurn(id, text).catch((err) => {
        const s = sessions.get(id);
        if (s) {
          emitRaw(s, {
            type: 'turn.failed',
            data: { message: err instanceof Error ? err.message : String(err) },
          });
        }
      });
      return deliveryId;
    },
    async send(id, text) {
      void runTurn(id, text).catch((err) => {
        const s = sessions.get(id);
        if (s) {
          emitRaw(s, {
            type: 'turn.failed',
            data: { message: err instanceof Error ? err.message : String(err) },
          });
        }
      });
      return {};
    },
    async verifyReconnect(id) {
      const s = sessions.get(id);
      return Boolean(s?.events.some((e) => e.type === 'turn.completed'));
    },
    live(id, onEvent, onReady) {
      const s = sessions.get(id);
      if (!s) throw new Error(`Unknown local Eve session ${id}`);
      s.listeners.add(onEvent);
      onReady?.();
      return () => {
        s.listeners.delete(onEvent);
      };
    },
  };
}
