#!/usr/bin/env node
/**
 * Worker CLI.
 *
 *   node dist/worker.js --worker-id w1 --queue-url http://127.0.0.1:7000 \
 *                       --cache-url http://127.0.0.1:7100
 *
 * All behaviour lives in `Worker` (worker-core.ts); this entry only parses CLI
 * flags and wires the standard logger. The same core runs in-process over
 * `inproc://` URLs.
 */
import { join } from 'node:path';
import { FixtureStore, Worker } from './worker-core';
import { argNumber, argValue, parseArgs } from './lib/util';

const args = parseArgs();
const queueUrl = argValue(args, 'queue-url', 'http://127.0.0.1:7000').replace(/\/+$/, '');
const cacheUrl = argValue(args, 'cache-url', 'http://127.0.0.1:7100').replace(/\/+$/, '');
const fixtureDir = argValue(args, 'fixture-dir', join(process.cwd(), 'fixtures'));
const workerId = argValue(args, 'worker-id', `worker-${process.pid}`);
const leaseMs = argNumber(args, 'lease-ms', 4000);
const pollMs = argNumber(args, 'poll-ms', 60);
const once = argValue(args, 'once', 'false') === 'true';

const worker = new Worker(
  { workerId, queueUrl, cacheUrl, fixtureDir, leaseMs, pollMs, once },
  new FixtureStore(fixtureDir),
);

worker.start().catch((err: unknown) => {
  process.stderr.write(`${err instanceof Error ? err.stack ?? err.message : String(err)}\n`);
  process.exit(1);
});
