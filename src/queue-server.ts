#!/usr/bin/env node
/**
 * Queue service HTTP entry point.
 *
 * All behaviour lives in `QueueService`; this file maps Node HTTP requests
 * onto the transport-neutral service interface. The same core runs in-process
 * over `inproc://` without binding any port.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { join } from 'node:path';
import { QueueService } from './queue-core';
import {
  argNumber,
  argValue,
  jsonLog,
  parseArgs,
  readRaw,
  type ServiceMessage,
} from './lib/util';

const args = parseArgs();
const dataDir = argValue(args, 'data-dir', join(process.cwd(), '.data', 'queue'));
const fixtureDir = argValue(args, 'fixture-dir', join(process.cwd(), 'fixtures'));
const cacheUrl = argValue(args, 'cache-url', 'http://127.0.0.1:7100').replace(/\/+$/, '');
const port = argNumber(args, 'port', 7000);
const host = argValue(args, 'host', '127.0.0.1');
const fallbackCapacity = argNumber(args, 'capacity', 6);
const defaultLeaseMs = argNumber(args, 'lease-ms', 4000);

const service = new QueueService({
  dataDir,
  fixtureDir,
  cacheUrl,
  capacity: fallbackCapacity,
  leaseMs: defaultLeaseMs,
});

const server = createServer((req, res) => {
  Promise.resolve()
    .then(async () => {
      const body = await readRaw(req, 1_000_000);
      const headers: Record<string, string> = {};
      for (const [k, v] of Object.entries(req.headers)) {
        if (typeof v === 'string') headers[k.toLowerCase()] = v;
        else if (Array.isArray(v)) headers[k.toLowerCase()] = v.join(', ');
      }
      const message: ServiceMessage = {
        method: req.method ?? 'GET',
        path: req.url ?? '/',
        headers,
        body,
      };
      const out = await service.handle(message);
      res.writeHead(out.status, out.headers);
      res.end(out.body);
    })
    .catch((err) => {
      jsonLog('queue', 'error', { message: err instanceof Error ? err.message : String(err) });
      if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'internal_error', message: String(err) }));
    });
});

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
function shutdown(): void {
  // Fence immediately; pending cross-component replies must not be able to
  // write another snapshot once the process is on its way out.
  service.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}

async function main(): Promise<void> {
  await service.start();
  server.listen(port, host, () => {
    jsonLog('queue', 'listening', {
      host,
      port,
      dataDir,
      cacheUrl,
      transport: 'http',
    });
  });
}

main().catch((err: unknown) => {
  jsonLog('queue', 'fatal', { message: err instanceof Error ? err.message : String(err) });
  process.exit(1);
});
