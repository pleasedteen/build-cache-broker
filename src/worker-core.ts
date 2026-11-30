/**
 * Worker core: an independent cache-layer preparation loop.
 *
 * It claims one request at a time from the queue, writes the request's missing
 * layers into the cache service from the local fixture, and finalizes the
 * group only while it still holds the lease. If the lease is taken over,
 * revoked, or expires, the worker abandons the request immediately — delivery
 * by a stale claimer is rejected by the queue.
 *
 * Transport-neutral: the same implementation drives a CLI process
 * (`worker.ts`) and an in-process worker over `inproc://`.
 */
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { ClaimResult } from './lib/types';
import { makeLogger, sleep, type Logger } from './lib/util';
import { RemoteError, remoteJson } from './lib/http-client';

export interface WorkerOptions {
  workerId: string;
  queueUrl: string;
  cacheUrl: string;
  fixtureDir: string;
  leaseMs?: number;
  pollMs?: number;
  once?: boolean;
  log?: Logger;
}

interface LayerFixture {
  bytes: Buffer;
  checksum: string;
}

/** Read-only fixture index; safe to share between worker instances. */
export class FixtureStore {
  private index: Map<string, LayerFixture> | null = null;

  constructor(private readonly fixtureDir: string) {}

  async load(log?: Logger): Promise<Map<string, LayerFixture>> {
    if (this.index) return this.index;
    const index = new Map<string, LayerFixture>();
    try {
      const manifest = JSON.parse(await readFile(join(this.fixtureDir, 'manifest.json'), 'utf8')) as {
        layers: Array<{ key: string; file: string; checksum: string }>;
      };
      for (const layer of manifest.layers) {
        const bytes = await readFile(join(this.fixtureDir, layer.file));
        index.set(layer.key, { bytes, checksum: layer.checksum });
      }
    } catch (err) {
      log?.('fixture_missing', {
        dir: this.fixtureDir,
        message: err instanceof Error ? err.message : String(err),
      });
    }
    this.index = index;
    return index;
  }

  /** Fall back to deterministic synthetic content if the fixture lacks a key. */
  private synthesize(key: string): LayerFixture {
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

  async materialize(key: string): Promise<LayerFixture> {
    const index = await this.load();
    const hit = index.get(key);
    if (hit) return hit;
    return this.synthesize(key);
  }
}

class Abandoned extends Error {}

class HttpErrorLike extends Error {
  constructor(
    public status: number,
    public retryable: boolean,
    message: string,
  ) {
    super(message);
  }
}

export class Worker {
  private readonly log: Logger;
  private readonly leaseMs: number;
  private readonly pollMs: number;
  private readonly once: boolean;
  private stopping = false;
  private running: Promise<void> | null = null;

  constructor(
    private readonly options: WorkerOptions,
    private readonly fixtures: FixtureStore = new FixtureStore(options.fixtureDir),
  ) {
    this.log = options.log ?? makeLogger(options.workerId);
    this.leaseMs = options.leaseMs ?? 4000;
    this.pollMs = options.pollMs ?? 60;
    this.once = options.once ?? false;
  }

  get id(): string {
    return this.options.workerId;
  }

  isStopping(): boolean {
    return this.stopping;
  }

  start(): Promise<void> {
    if (this.running) return this.running;
    this.running = this.run();
    return this.running;
  }

  /** Signal the loop to exit after the current tick; never throws. */
  async stop(graceMs = 2000): Promise<void> {
    this.stopping = true;
    if (this.running) {
      await Promise.race([this.running.catch(() => undefined), sleep(graceMs)]);
    }
  }

  private classify(err: unknown): never {
    if (err instanceof RemoteError) {
      const body = err.body as { error?: string; retryable?: boolean } | null;
      const code = body?.error ?? '';
      if (
        err.status === 409 &&
        ['stale_claim', 'claim_revoked', 'lease_expired', 'not_claimable'].includes(code)
      ) {
        throw new Abandoned(code);
      }
      // cache_full means admission was tighter than the cache's own limit; wait
      // for a revocation while keeping the lease, instead of leaving partial
      // slots behind for a takeover to clean up.
      const retryable = Boolean(body?.retryable) || err.status === 503 || code === 'cache_full';
      throw new HttpErrorLike(
        err.status,
        retryable,
        `${code || 'remote_error'}: ${err.message}`,
      );
    }
    if (err instanceof HttpErrorLike || err instanceof Abandoned) throw err;
    // Transport error from fetch/localCall surfaces as HttpError 503.
    throw new HttpErrorLike(503, true, err instanceof Error ? err.message : String(err));
  }

  private async queueCall<T>(path: string, init: RequestInit = {}): Promise<T> {
    try {
      return await remoteJson<T>(`${this.options.queueUrl}${path}`, init, 1200);
    } catch (err) {
      return this.classify(err);
    }
  }

  private async cacheCall<T>(path: string, init: RequestInit = {}, timeout = 5000): Promise<T> {
    try {
      return await remoteJson<T>(`${this.options.cacheUrl}${path}`, init, timeout);
    } catch (err) {
      return this.classify(err);
    }
  }

  private async must<T>(fn: () => Promise<T>, label: string, leaseDeadline: number): Promise<T> {
    // Retries transient failures while the lease is alive; a dead lease means
    // the request may already belong to someone else, so stop at once.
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

  private async prepareRequest(
    grant: NonNullable<ClaimResult['claim']>,
    request: NonNullable<ClaimResult['request']>,
    todo: string[],
  ): Promise<void> {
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
      const res = await this.queueCall<{ claim: { expiresAt: number } }>(
        `/requests/${encodeURIComponent(id)}/heartbeat`,
        {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ token: grant.token, leaseMs: this.leaseMs }),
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
      const slice = Math.max(50, Math.floor(this.leaseMs / 3));
      while (remaining > 0) {
        const step = Math.min(remaining, slice);
        await sleep(step);
        remaining -= step;
        if (remaining > 0 && schedulerNow() > renewedAt + this.leaseMs / 3) await renew();
      }
    };

    this.log('claimed', { request: id, todo: todo.length, attempt: grant.attempt });
    if (todo.length > 0) await renew();

    try {
      for (const key of todo) {
        if (prepareMs > 0) await simulateWork(prepareMs);
        const content = await this.fixtures.materialize(key);

        if (schedulerNow() > renewedAt + this.leaseMs / 2) await renew();

        const written = await this.must(
          () =>
            this.cacheCall<{ size: number; checksum: string; deduplicated?: boolean }>(
              `/layers/${encodeURIComponent(key)}?requestId=${encodeURIComponent(id)}`,
              {
                method: 'PUT',
                body: content.bytes,
                headers: { 'content-type': 'application/octet-stream' },
              },
              5000,
            ),
          `write ${key}`,
          deadline,
        );

        await this.must(
          () =>
            this.queueCall<unknown>(`/requests/${encodeURIComponent(id)}/progress`, {
              method: 'POST',
              headers: { 'content-type': 'application/json' },
              body: JSON.stringify({
                token: grant.token,
                leaseMs: this.leaseMs,
                layers: [{ key, size: written.size, checksum: written.checksum }],
              }),
            }),
          `progress ${key}`,
          deadline,
        );
        this.log('layer_written', { request: id, key, bytes: written.size });
      }

      const done = await this.must(
        () =>
          this.queueCall<{ request: { state: string } }>(
            `/requests/${encodeURIComponent(id)}/finalize`,
            {
              method: 'POST',
              headers: { 'content-type': 'application/json' },
              body: JSON.stringify({ token: grant.token }),
            },
          ),
        'finalize',
        deadline,
      );
      this.log('delivered', {
        request: id,
        state: done.request.state,
        layers: request.keys.length,
      });
    } catch (err) {
      if (err instanceof Abandoned) {
        this.log('abandoned', { request: id, reason: err.message });
        return;
      }
      this.log('failed', {
        request: id,
        message: err instanceof Error ? err.message : String(err),
      });
    }
  }

  private async tick(): Promise<boolean> {
    let claim: ClaimResult | null = null;
    try {
      claim = await this.queueCall<ClaimResult>('/claims', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ workerId: this.id, leaseMs: this.leaseMs }),
      });
    } catch (err) {
      this.log('queue_unreachable', {
        message: err instanceof Error ? err.message : String(err),
      });
      return false;
    }
    if (!claim.claim || !claim.request) {
      if (claim.reason && claim.reason !== 'no_pending') {
        this.log('idle', { reason: claim.reason, detail: claim.detail ?? null });
      }
      return false;
    }
    await this.prepareRequest(claim.claim, claim.request, claim.todo);
    return true;
  }

  private async run(): Promise<void> {
    await this.fixtures.load(this.log);
    this.log('started', {
      queueUrl: this.options.queueUrl,
      cacheUrl: this.options.cacheUrl,
      leaseMs: this.leaseMs,
    });
    while (!this.stopping) {
      let worked = false;
      try {
        worked = await this.tick();
      } catch (err) {
        this.log('tick_error', {
          message: err instanceof Error ? err.message : String(err),
        });
      }
      if (this.once) break;
      if (!worked) {
        // Interruptible idle sleep so stop() is prompt even with large pollMs.
        const step = Math.min(this.pollMs, 25);
        for (let waited = 0; waited < this.pollMs && !this.stopping; waited += step) {
          await sleep(Math.min(step, this.pollMs - waited));
        }
      }
    }
    this.log('stopped', { workerId: this.id });
  }
}
