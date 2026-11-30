#!/usr/bin/env node
/**
 * Cache service HTTP entry point.
 *
 * All behaviour lives in `CacheService`; this file only maps Node HTTP
 * requests onto the transport-neutral service interface and back. The same
 * core runs in-process over `inproc://` without binding any port.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { join } from 'node:path';
import { CacheService } from './cache-core';
import type { ServiceMessage } from './lib/util';
import {
  argNumber,
  argValue,
  jsonLog,
  parseArgs,
  readRaw,
} from './lib/util';

const args = parseArgs();
const dataDir = argValue(args, 'data-dir', join(process.cwd(), '.data', 'cache'));
const port = argNumber(args, 'port', 7100);
const host = argValue(args, 'host', '127.0.0.1');
const capacity = argNumber(args, 'capacity', 8);

const service = new CacheService({ dataDir, capacity });

const server = createServer((req, res) => {
  Promise.resolve()
    .then(async () => {
      const body = await readRaw(req, 32_000_000);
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
      jsonLog('cache', 'error', { message: err instanceof Error ? err.message : String(err) });
      if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'internal_error', message: String(err) }));
    });
});

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
function shutdown(): void {
  // Stop accepting and fence the instance immediately; pending requests in
  // other components must not keep this old instance alive or writable.
  service.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1500).unref();
}

async function main(): Promise<void> {
  await service.start();
  server.listen(port, host, () => {
    jsonLog('cache', 'listening', {
      host,
      port,
      dataDir,
      capacity,
      epoch: service.epoch,
      transport: 'http',
    });
  });
}

main().catch((err) => {
  jsonLog('cache', 'fatal', { message: err instanceof Error ? err.message : String(err) });
  process.exit(1);
});
