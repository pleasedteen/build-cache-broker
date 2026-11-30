/**
 * Worker: an independent cache-layer preparation process.
 *
 * It claims one request at a time from the queue, writes the request's missing
 * layers into the cache service from the local fixture, and finalizes the
 * group only while it still holds the lease. If the lease is taken over,
 * revoked, or expires, the worker abandons the request immediately — delivery
 * by a stale claimer is rejected by the queue.
 */
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { ClaimResult } from './lib/types';
import {
  argNumber,
  argValue,
  jsonLog,
  parseArgs,
  sleep,
} from './lib/util';
import { RemoteError, remoteJson, remoteJsonOk } from './lib/http-client';

const args = parseArgs();
const queueUrl = argValue(args, 'queue-url', 'http://127.0.0.1:7000').replace(/\/+$/, '');
const cacheUrl = argValue(args, 'cache-url', 'http://127.0.0.1:7100').replace(/\/+$/, '');
const fixtureDir = argValue(args, 'fixture-dir', join(process.cwd(), 'fixtures'));
const workerId = argValue(args, 'worker-id', `worker-${process.pid}`);
const leaseMs = argNumber(args, 'lease-ms', 4000);
const pollMs = argNumber(args, 'poll-ms', 60);
const once = argValue(args, 'once', 'false') === 'true';

interface LayerFixture {
  bytes: Buffer;
  checksum: string;
}

let fixtureIndex: Map<string, LayerFixture> | null = null;

async function loadFixtureIndex(): Promise<Map<string, LayerFixture>> {
  if (fixtureIndex) return fixtureIndex;
  const index = new Map<string, LayerFixture>();
  try {
    const manifest = JSON.parse(await readFile(join(fixtureDir, 'manifest.json'), 'utf8')) as {
      layers: Array<{ key: string; file: string; checksum: string }>;
    };
    for (const layer of manifest.layers) {
      const bytes = await readFile(join(fixtureDir, layer.file));
      index.set(layer.key, { bytes, checksum: layer.checksum });
    }
  } catch (err) {
    jsonLog(workerId, 'fixture_missing', {
      dir: fixtureDir,
      message: err instanceof Error ? err.message : String(err),
    });
  }
  fixtureIndex = index;
  return index;
}

/** Fall back to deterministic synthetic content if the fixture lacks a key. */
function synthesize(key: string): LayerFixture {
  const body = Buffer.from(
    JSON.stringify({
      layer: key,
      generator: 'ci-cache-warmup/synthetic',
      payload: Array.from({ length: 8 }, (_, i) => `${key}#${i}`),
    }),
    'utf8',
  );
  return { bytes: body, checksum: '' };
}

async function materialize(key: string): Promise<LayerFixture> {
  const index = await loadFixtureIndex();
  const hit = index.get(key);
  if (hit) return hit;
  return synthesize(key);
}

class Abandoned extends Error {}

async function must<T>(fn: () => Promise<T>, label: string, leaseDeadline: number): Promise<T> {
  // Retries transient failures while the lease is alive; a dead lease means the
  // request may already belong to someone else, so stop at once.
  let delay = 50;
  for (;;) {
    try {
      return await fn();
    } catch (err) {
      const retryable = err instanceof HttpErrorLike && (err.retryable || err.status === 503);
      if (retryable && Date.now() < leaseDeadline - 50) {
        await sleep(delay);
        delay = Math.min(500, delay * 2);
        continue;
      }
      if (err instanceof Abandoned) throw err;
      throw new Error(`${label}: ${err instanceof Error ? err.message : String(err)}`);
    }
  }
}

class HttpErrorLike extends Error {
  constructor(
    public status: number,
    public retryable: boolean,
    message: string,
  ) {
    super(message);
  }
}

function classify(err: unknown): never {
  if (err instanceof RemoteError) {
    const body = err.body as { error?: string; retryable?: boolean } | null;
    const code = body?.error ?? '';
    if (err.status === 409 && ['stale_claim', 'claim_revoked', 'lease_expired', 'not_claimable'].includes(code)) {
      throw new Abandoned(code);
    }
    // cache_full means admission was tighter than the cache's own limit; wait
    // for a revocation while keeping the lease, instead of leaving partial
    // slots behind for a takeover to clean up.
    const retryable =
      Boolean(body?.retryable) || err.status === 503 || code === 'cache_full';
    throw new HttpErrorLike(
      err.status,
      retryable,
      `${code || 'remote_error'}: ${err.message}`,
    );
  }
  if (err instanceof HttpErrorLike || err instanceof Abandoned) throw err;
  // Transport error from fetch surfaces as HttpError 503 in http-client.
  throw new HttpErrorLike(503, true, err instanceof Error ? err.message : String(err));
}

async function queue<T>(path: string, init: RequestInit = {}): Promise<T> {
  try {
    return await remoteJson<T>(`${queueUrl}${path}`, init, 1200);
  } catch (err) {
    return classify(err);
  }
}

async function cache<T>(path: string, init: RequestInit = {}, timeout = 5000): Promise<T> {
  try {
    return await remoteJson<T>(`${cacheUrl}${path}`, init, timeout);
  } catch (err) {
    return classify(err);
  }
}

async function prepareRequest(grant: NonNullable<ClaimResult['claim']>, request: NonNullable<ClaimResult['request']>, todo: string[]) {
  const id = request.id;
  // Anchor lease bookkeeping on the scheduler clock. If the local clock is
  // skewed, using `Date.now()` against `expiresAt` would renew too rarely (or
  // needlessly) and work could be taken over mid-flight.
  const offset = Date.now() - (grant.serverNow ?? grant.expiresAt - grant.leaseMs);
  const schedulerNow = () => Date.now() - offset;
  let deadline = grant.expiresAt;
  const prepareMs = request.prepareMs ?? 0;
  let renewedAt = schedulerNow();

  const renew = async () => {
    const res = await queue<{ claim: { expiresAt: number } }>(
      `/requests/${encodeURIComponent(id)}/heartbeat`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ token: grant.token, leaseMs }),
      },
    );
    deadline = res.claim.expiresAt;
    renewedAt = schedulerNow();
  };

  /**
   * Simulate expensive layer preparation while keeping the lease alive. A
   * long sleep in one go would outlive the lease and let another process take
   * over mid-work, so sleep in slices and heartbeat between them.
   */
  const simulateWork = async (ms: number) => {
    let remaining = ms;
    const slice = Math.max(50, Math.floor(leaseMs / 3));
    while (remaining > 0) {
      const step = Math.min(remaining, slice);
      await sleep(step);
      remaining -= step;
      if (remaining > 0 && schedulerNow() > renewedAt + leaseMs / 3) await renew();
    }
  };

  jsonLog(workerId, 'claimed', { request: id, todo: todo.length, attempt: grant.attempt });
  if (todo.length > 0) await renew();

  // One idempotency key per logical operation, stable across retries: the
  // cache records its effect under it, the queue records its acknowledgment
  // under it, and a retry after a lost response replays instead of doubling.
  const opPrefix = `${workerId}:${id}:a${grant.attempt}`;
  const layerOpId = (key: string) => `${opPrefix}:layer:${key}`;
  const finalizeOpId = `${opPrefix}:finalize`;

  try {
    for (const key of todo) {
      if (prepareMs > 0) await simulateWork(prepareMs);
      const content = await materialize(key);

      if (schedulerNow() > renewedAt + leaseMs / 2) await renew();

      const opId = layerOpId(key);
      const writeParams = new URLSearchParams({
        requestId: id,
        opId,
        attempt: String(grant.attempt),
        workerId,
      });
      const written = await must(
        () =>
          cache<{ size: number; checksum: string; deduplicated?: boolean; replayed?: boolean }>(
            `/layers/${encodeURIComponent(key)}?${writeParams}`,
            { method: 'PUT', body: content.bytes, headers: { 'content-type': 'application/octet-stream' } },
            5000,
          ),
        `write ${key}`,
        deadline,
      );

      await must(
        () =>
          queue<unknown>(`/requests/${encodeURIComponent(id)}/progress`, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({
              token: grant.token,
              leaseMs,
              opId,
              layers: [{ key, size: written.size, checksum: written.checksum }],
            }),
          }),
        `progress ${key}`,
        deadline,
      );
      jsonLog(workerId, 'layer_written', { request: id, key, bytes: written.size });
    }

    const done = await must(
      () =>
        queue<{ request: { state: string } }>(`/requests/${encodeURIComponent(id)}/finalize`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ token: grant.token, opId: finalizeOpId }),
        }),
      'finalize',
      deadline,
    );
    jsonLog(workerId, 'delivered', { request: id, state: done.request.state, layers: request.keys.length });
  } catch (err) {
    if (err instanceof Abandoned) {
      jsonLog(workerId, 'abandoned', { request: id, reason: err.message });
      return;
    }
    jsonLog(workerId, 'failed', {
      request: id,
      message: err instanceof Error ? err.message : String(err),
    });
  }
}

async function tick(): Promise<boolean> {
  let claim: ClaimResult | null = null;
  try {
    claim = await queue<ClaimResult>('/claims', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ workerId, leaseMs }),
    });
  } catch (err) {
    jsonLog(workerId, 'queue_unreachable', {
      message: err instanceof Error ? err.message : String(err),
    });
    return false;
  }
  if (!claim.claim || !claim.request) {
    if (claim.reason && claim.reason !== 'no_pending') {
      jsonLog(workerId, 'idle', { reason: claim.reason, detail: claim.detail ?? null });
    }
    return false;
  }
  await prepareRequest(claim.claim, claim.request, claim.todo);
  return true;
}

async function main(): Promise<void> {
  await loadFixtureIndex();
  jsonLog(workerId, 'started', { queueUrl, cacheUrl, leaseMs });

  for (;;) {
    let worked = false;
    try {
      worked = await tick();
    } catch (err) {
      jsonLog(workerId, 'tick_error', {
        message: err instanceof Error ? err.message : String(err),
      });
    }
    if (once) break;
    if (!worked) await sleep(pollMs);
  }
}

main().catch((err) => {
  jsonLog(workerId, 'fatal', { message: err instanceof Error ? err.message : String(err) });
  process.exit(1);
});
