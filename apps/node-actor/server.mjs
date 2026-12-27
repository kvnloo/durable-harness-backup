#!/usr/bin/env node
// Node Actor (N) HTTP server for Vercel Container Runtime (`$PORT`, `0.0.0.0`).
// Supports `NODE_ACTOR_ROLE=worker` (default, strict Actor) and `NODE_ACTOR_ROLE=gateway`
// (auth + tenant-scoped affinity header overwrite forwarding to `NODE_ACTOR_WORKER_URL`).
import { createServer } from 'node:http';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { register } from 'tsx/esm/api';

register();

const root = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const { createNodeActorGatewayHandler, createNodeActorHandler } = await import(
  join(root, 'packages/bench/src/node-actor.ts')
);

const host = process.env.HOST || '0.0.0.0';
const port = Number(process.env.PORT || '8080');
const role = process.env.NODE_ACTOR_ROLE
  ? process.env.NODE_ACTOR_ROLE === 'gateway'
    ? 'gateway'
    : 'worker'
  : process.env.NODE_ACTOR_WORKER_URL
  ? 'gateway'
  : 'worker';

let requestHandler;
let nonce = '';

if (role === 'gateway') {
  const workerOrigin = process.env.NODE_ACTOR_WORKER_URL;
  if (!workerOrigin) {
    throw new Error('NODE_ACTOR_ROLE=gateway requires NODE_ACTOR_WORKER_URL');
  }
  requestHandler = createNodeActorGatewayHandler({
    workerOrigin,
    authToken: process.env.NODE_ACTOR_AUTH_TOKEN || '',
    defaultTenant: process.env.NODE_ACTOR_DEFAULT_TENANT || 'bench',
  });
} else {
  const actor = createNodeActorHandler();
  requestHandler = actor.handleRequest;
  nonce = actor.processNonce;
}

const server = createServer((req, res) => {
  void requestHandler(req, res).catch((err) => {
    if (!res.headersSent) {
      res.writeHead(500, { 'content-type': 'application/json' });
    }
    res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
  });
});

// Best-effort SIGTERM drain (safety never relies on graceful shutdown notice).
process.on('SIGTERM', () => {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
});

server.listen(port, host, () => {
  console.log(JSON.stringify({ event: 'listening', role, host, port, processNonce: nonce || undefined }));
});
