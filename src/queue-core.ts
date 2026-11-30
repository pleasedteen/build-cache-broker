/**
 * Queue service core.
 *
 * The durable authority for cache warm-up requests. It:
 *   - persists every request/claim/progress transition (atomic snapshot),
 *   - grants time-boxed leases to workers (only the lease holder may deliver),
 *   - admits a request for preparation only when its *entire* set of missing
 *     cache slots fits, so two requests can never each hold half a group and
 *     deadlock,
 *   - accepts revocation even while the cache service is down, keeping the
 *     request in `cancelling` until the cache confirms release,
 *   - reconciles with the cache on restart: ready groups survive, unfinished
 *     preparations resume, cancellations finish.
 *
 * Transport-neutral: HTTP mode (`queue-server.ts`) and in-process mode
 * (`lib/inproc.ts`) share this exact implementation. Each instance owns a
 * fence for its data directory, so a stopped or superseded queue cannot write
 * another snapshot when a late cross-component reply comes back.
 */
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { Mutex } from './lib/mutex';
import { Store, type StateSnapshot, type RequestRecord } from './lib/store';
import { Fence, InstanceClosedError } from './lib/fence';
import type { InprocService, ServiceRequest, ServiceResponse } from './lib/inproc';
import type {
  CacheUsage,
  ClaimResult,
  CreateRequestInput,
  HistoryEntry,
  LayerView,
  RequestView,
} from './lib/types';
import {
  decodeSegment,
  ensureDir,
  errorResponse,
  HttpError,
  jsonResponse,
  makeLogger,
  newId,
  serviceJson,
  type Logger,
  type ServiceMessage,
} from './lib/util';
import { RemoteError, remoteJson } from './lib/http-client';

interface CacheInfo {
  at: number;
  epoch: string;
  capacity: number;
  slotsUsed: number;
  keys: Map<string, { size: number; checksum: string }>;
  groups: Set<string>;
  stagedBy: Map<string, string[]>;
}

export interface QueueServiceOptions {
  dataDir: string;
  fixtureDir: string;
  cacheUrl: string;
  /** Fallback capacity used when the cache cannot be reached. */
  capacity: number;
  leaseMs: number;
  reconcileMs?: number;
  log?: Logger;
}

const maxLayers = 64;

export class QueueService implements InprocService {
  private cacheInfo: CacheInfo | null = null;
  private cacheUp = false;
  private readonly claimLock = new Mutex();
  private readonly store: Store;
  private readonly fence: Fence;
  private readonly log: Logger;
  private fixtureSets: Record<string, string[]> = {};
  private reconciling = false;
  private reconcileTimer: NodeJS.Timeout | null = null;
  private readonly reconcileMs: number;

  constructor(private readonly options: QueueServiceOptions) {
    this.fence = Fence.claim(options.dataDir);
    this.store = new Store(options.dataDir, this.fence);
    this.log = options.log ?? makeLogger('queue');
    this.reconcileMs = options.reconcileMs ?? 400;
  }

  get id(): string {
    return this.fence.id;
  }

  isOpen(): boolean {
    return this.fence.isOpen();
  }

  private get cacheUrl(): string {
    return this.options.cacheUrl;
  }

  private get defaultLeaseMs(): number {
    return this.options.leaseMs;
  }

  private get fallbackCapacity(): number {
    return this.options.capacity;
  }

  async start(): Promise<void> {
    this.fence.assertOpen();
    this.fixtureSets = await this.loadFixtureSets(this.options.fixtureDir);
    await ensureDir(this.options.dataDir);
    await this.store.load();
    this.reconcileTimer = setInterval(() => {
      void this.reconcileOnce();
    }, this.reconcileMs);
    this.reconcileTimer.unref();
    void this.reconcileOnce();
    this.log('started', {
      dataDir: this.options.dataDir,
      cacheUrl: this.cacheUrl,
      fixtureSets: Object.keys(this.fixtureSets),
    });
  }

  /** Fence immediately and drop the reconcile timer; never waits on calls. */
  close(): void {
    if (this.reconcileTimer) {
      clearInterval(this.reconcileTimer);
      this.reconcileTimer = null;
    }
    this.fence.close();
    this.log('stopped', { instance: this.id });
  }

  private async loadFixtureSets(dir: string): Promise<Record<string, string[]>> {
    try {
      const raw = await readFile(join(dir, 'sets.json'), 'utf8');
      const parsed = JSON.parse(raw) as Record<string, unknown>;
      const out: Record<string, string[]> = {};
      for (const [name, value] of Object.entries(parsed)) {
        if (!Array.isArray(value) || !value.every((v) => typeof v === 'string')) continue;
        out[name] = value as string[];
      }
      return out;
    } catch {
      return {};
    }
  }

  private validateKeys(input: unknown): string[] {
    if (!Array.isArray(input)) throw new HttpError(400, 'keys_required', 'keys must be an array');
    const keys = [...new Set(input.map(String).map((k) => k.trim()).filter(Boolean))];
    if (keys.length === 0) throw new HttpError(400, 'keys_required', 'at least one layer key required');
    if (keys.length > maxLayers) throw new HttpError(400, 'too_many_layers', `at most ${maxLayers} layers`);
    for (const key of keys) {
      if (key.length > 200) throw new HttpError(400, 'invalid_key', 'layer key too long');
      if (!/^[A-Za-z0-9._:\/-]+$/.test(key)) {
        throw new HttpError(400, 'invalid_key', `layer key contains unsupported characters: ${key}`);
      }
    }
    return keys;
  }

  private resolveKeys(body: CreateRequestInput): string[] {
    const keys: string[] = [];
    if (body.fixture) {
      const set = this.fixtureSets[body.fixture];
      if (!set) throw new HttpError(400, 'unknown_fixture', `unknown fixture set: ${body.fixture}`);
      keys.push(...set);
    }
    if (body.keys) keys.push(...body.keys.map(String));
    return this.validateKeys(keys);
  }

  private clampLease(value: number | undefined, fallback = this.defaultLeaseMs): number {
    const raw = typeof value === 'number' && Number.isFinite(value) ? value : fallback;
    return Math.min(60_000, Math.max(400, Math.round(raw)));
  }

  private pushHistory(req: RequestRecord, type: string, detail?: Record<string, unknown>): void {
    const entry: HistoryEntry = { at: new Date().toISOString(), type, ...(detail ? { detail } : {}) };
    req.history.push(entry);
    if (req.history.length > 60) req.history.splice(0, req.history.length - 60);
  }

  private occupiedKeys(state: StateSnapshot, cacheKeys?: Set<string>): Set<string> {
    const occupied = new Set<string>(cacheKeys ?? []);
    for (const req of Object.values(state.requests)) {
      if (req.state === 'preparing' || req.state === 'ready' || req.state === 'cancelling') {
        for (const key of req.keys) occupied.add(key);
      }
    }
    return occupied;
  }

  private capacityOf(state: StateSnapshot): { capacity: number; slotsUsed: number; freeSlots: number } {
    const fresh = this.cacheInfo && Date.now() - this.cacheInfo.at < 15_000 ? this.cacheInfo : null;
    const capacity = fresh?.capacity ?? this.fallbackCapacity;
    const occupied = this.occupiedKeys(state, fresh ? new Set(fresh.keys.keys()) : undefined);
    return { capacity, slotsUsed: occupied.size, freeSlots: Math.max(0, capacity - occupied.size) };
  }

  private view(req: RequestRecord): RequestView {
    const capacity = this.capacityOf(this.store.snapshot());
    const layers: LayerView[] = req.keys.map((key) => {
      const prep = req.prepared[key];
      const layerState: LayerView['state'] =
        req.state === 'ready' ? 'ready' : prep ? 'prepared' : 'waiting';
      return {
        key,
        state: layerState,
        size: prep?.size ?? null,
        checksum: prep?.checksum ?? null,
      };
    });
    const preparedCount = layers.filter((l) => l.state !== 'waiting').length;
    const ready = req.state === 'ready' ? req.keys.length : preparedCount;
    const readable =
      req.state === 'ready' || (req.state === 'cancelling' && req.readyAt !== null);
    return {
      id: req.id,
      state: req.state,
      keys: req.keys,
      layers,
      progress: {
        total: req.keys.length,
        ready,
        percent: req.keys.length === 0 ? 0 : Math.round((ready / req.keys.length) * 100),
      },
      claim: req.claim
        ? { workerId: req.claim.owner, expiresAt: req.claim.expiresAt, attempt: req.claim.attempt }
        : null,
      capacity,
      error: req.error,
      prepareMs: req.prepareMs,
      createdAt: req.createdAt,
      updatedAt: req.updatedAt,
      readyAt: req.readyAt,
      cancelRequestedAt: req.cancelRequestedAt,
      cancelledAt: req.cancelledAt,
      readable,
      cacheGroupUrl: readable ? `${this.cacheUrl}/groups/${encodeURIComponent(req.id)}` : null,
      history: req.history.slice(-10),
    };
  }

  private findRequest(draft: StateSnapshot, id: string): RequestRecord {
    const req = draft.requests[id];
    if (!req) throw new HttpError(404, 'request_not_found', `request ${id} not found`);
    return req;
  }

  private async fetchUsage(): Promise<CacheInfo | null> {
    try {
      const usage = await remoteJson<CacheUsage>(`${this.cacheUrl}/usage`, {}, 1200);
      const info: CacheInfo = {
        at: Date.now(),
        epoch: usage.epoch,
        capacity: usage.capacity,
        slotsUsed: usage.slotsUsed,
        keys: new Map(usage.layers.map((l) => [l.key, { size: l.size, checksum: l.checksum }])),
        groups: new Set(usage.groups),
        stagedBy: new Map(
          usage.layers.map((l) => [l.key, Array.isArray(l.stagedBy) ? l.stagedBy : []]),
        ),
      };
      this.cacheInfo = info;
      this.cacheUp = true;
      return info;
    } catch {
      this.cacheInfo = null;
      this.cacheUp = false;
      return null;
    }
  }

  private async cacheRelease(requestId: string): Promise<boolean> {
    try {
      await remoteJson(
        `${this.cacheUrl}/groups/${encodeURIComponent(requestId)}/release`,
        { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' },
        1200,
      );
      return true;
    } catch {
      return false;
    }
  }

  /** Expire stale leases. Called before every claim and on every reconcile tick. */
  private async expireLeases(): Promise<void> {
    const now = Date.now();
    const state = this.store.snapshot();
    const expired = Object.values(state.requests).some(
      (r) => r.state === 'preparing' && r.claim && r.claim.expiresAt <= now,
    );
    if (!expired) return;
    await this.store.mutate((draft) => {
      for (const req of Object.values(draft.requests)) {
        if (req.state === 'preparing' && req.claim && req.claim.expiresAt <= now) {
          const previousWorker = req.claim.owner;
          req.state = 'pending';
          req.claim = null;
          req.error = 'lease_expired';
          req.updatedAt = new Date().toISOString();
          this.pushHistory(req, 'lease_expired', { previousWorker });
        }
      }
    });
  }

  private async claimNext(
    workerId: string,
    leaseMs: number,
    targetId?: string,
  ): Promise<ClaimResult> {
    if (!workerId) throw new HttpError(400, 'worker_required', 'workerId is required');
    return this.claimLock.run(async () => {
      this.fence.assertOpen();
      await this.expireLeases();
      const usage = await this.fetchUsage();
      if (!usage) {
        return {
          claim: null,
          request: null,
          todo: [],
          reason: 'cache_unavailable',
          capacity: this.capacityOf(this.store.snapshot()),
        };
      }

      const state = this.store.snapshot();
      const occupied = this.occupiedKeys(state, new Set(usage.keys.keys()));
      let free = Math.max(0, usage.capacity - occupied.size);
      const capacitySnapshot = () => ({
        capacity: usage.capacity,
        slotsUsed: occupied.size,
        freeSlots: free,
      });

      const pending = Object.values(state.requests)
        .filter((r) => r.state === 'pending')
        .sort((a, b) => a.createdAt.localeCompare(b.createdAt) || a.id.localeCompare(b.id));

      if (targetId) {
        const target = state.requests[targetId];
        if (!target) throw new HttpError(404, 'request_not_found', `request ${targetId} not found`);
        if (target.state !== 'pending') {
          return {
            claim: null,
            request: null,
            todo: [],
            reason: 'not_claimable',
            detail: { state: target.state },
            capacity: capacitySnapshot(),
          };
        }
      }

      // Fairness / deadlock guard.
      //
      // A pending request can hold *partial* slots when its previous worker died
      // after writing some layers. Such a request is only stranded if a later
      // admission consumes the leaves it still needs. The invariant we keep is:
      // every pending partial holder's remaining need stays <= free slots.
      const cached = new Set(usage.keys.keys());
      const need = (r: RequestRecord) => r.keys.filter((k) => !cached.has(k)).length;
      const heldBy = new Map<string, Set<string>>();
      for (const [key, owners] of usage.stagedBy) {
        for (const owner of owners) {
          const set = heldBy.get(owner) ?? new Set<string>();
          set.add(key);
          heldBy.set(owner, set);
        }
      }
      const partialHolders = Object.values(state.requests).filter((r) => {
        const held = heldBy.get(r.id);
        return r.state === 'pending' && held !== undefined && held.size > 0 && need(r) > 0;
      });

      let blocked: {
        id: string;
        newKeys: number;
        free: number;
        stranded?: string[];
      } | null = null;

      for (const req of targetId ? pending.filter((r) => r.id === targetId) : pending) {
        const newKeys = req.keys.filter((k) => !occupied.has(k));
        if (newKeys.length > free) {
          blocked ??= { id: req.id, newKeys: newKeys.length, free };
          continue;
        }
        const freeAfter = free - newKeys.length;
        const stranded = partialHolders
          .filter((q) => q.id !== req.id && need(q) <= free && need(q) > freeAfter)
          .map((q) => q.id);
        if (stranded.length > 0) {
          blocked ??= { id: req.id, newKeys: newKeys.length, free, stranded };
          continue;
        }

        const attempt = req.attempts + 1;
        const token = randomUUID();
        const now = Date.now();
        const expiresAt = now + leaseMs;

        const granted = await this.store.mutate((draft) => {
          const live = draft.requests[req.id];
          if (!live || live.state !== 'pending') return null;
          live.state = 'preparing';
          live.claim = { owner: workerId, token, expiresAt, attempt };
          live.attempts = attempt;
          live.error = null;
          live.updatedAt = new Date(now).toISOString();
          // Seed progress from what the cache already holds (resume support).
          for (const key of live.keys) {
            const meta = usage.keys.get(key);
            if (meta) live.prepared[key] = { size: meta.size, checksum: meta.checksum };
          }
          this.pushHistory(live, 'claimed', {
            workerId,
            attempt,
            resumed: Object.keys(live.prepared).length,
          });
          return {
            id: live.id,
            keys: [...live.keys],
            preparedKeys: live.keys.filter((k) => Boolean(live.prepared[k])),
            prepareMs: live.prepareMs,
            state: live.state,
          };
        });

        if (!granted) {
          return {
            claim: null,
            request: null,
            todo: [],
            reason: 'not_claimable',
            capacity: capacitySnapshot(),
          };
        }

        for (const key of granted.keys) occupied.add(key);
        free = Math.max(0, usage.capacity - occupied.size);

        return {
          claim: { token, workerId, attempt, expiresAt, leaseMs, serverNow: Date.now() },
          request: granted,
          todo: granted.keys.filter((k) => !usage.keys.has(k)),
          capacity: capacitySnapshot(),
        };
      }

      const reason = pending.length === 0 ? 'no_pending' : 'capacity';
      return {
        claim: null,
        request: null,
        todo: [],
        reason,
        ...(blocked
          ? {
              detail: {
                blockedRequest: blocked.id,
                needsNewSlots: blocked.newKeys,
                freeSlots: blocked.free,
                ...(blocked.stranded ? { wouldStrandPartialHolders: blocked.stranded } : {}),
                note: blocked.stranded
                  ? 'another request already holds partial slots and must be able to finish first'
                  : 'admission is all-or-nothing; partially filling slots would deadlock',
              },
            }
          : {}),
        capacity: capacitySnapshot(),
      };
    });
  }

  // -------------------------------------------------------------------------
  // Transport entry point
  // -------------------------------------------------------------------------

  async handle(req: ServiceRequest): Promise<ServiceResponse> {
    try {
      this.fence.assertOpen();
      return await this.route(req);
    } catch (err) {
      if (!(err instanceof HttpError) && !(err instanceof InstanceClosedError)) {
        this.log('error', { message: err instanceof Error ? err.message : String(err) });
      }
      return errorResponse(err);
    }
  }

  private async route(req: ServiceRequest): Promise<ServiceResponse> {
    const url = new URL(req.path, 'http://localhost');
    const parts = url.pathname.split('/').filter(Boolean);
    const method = req.method;
    const now = Date.now();

    if (parts.length === 0) return jsonResponse(200, { service: 'queue', ok: true });

    if (parts[0] === 'health' && method === 'GET') {
      const state = this.store.snapshot();
      const cap = this.capacityOf(state);
      return jsonResponse(200, {
        ok: true,
        service: 'queue',
        seq: state.seq,
        requests: Object.keys(state.requests).length,
        capacity: cap,
        cache: {
          reachable: this.cacheUp,
          url: this.cacheUrl,
          epoch: this.cacheInfo?.epoch ?? null,
          lastSeenMsAgo: this.cacheInfo ? Date.now() - this.cacheInfo.at : null,
        },
      });
    }

    if (parts[0] === 'requests') {
      if (parts.length === 1 && method === 'GET') {
        const state = this.store.snapshot();
        const filter = url.searchParams.get('state');
        const list = Object.values(state.requests)
          .filter((r) => !filter || r.state === filter || (filter === 'open' && r.state !== 'cancelled'))
          .sort((a, b) => a.createdAt.localeCompare(b.createdAt))
          .map((r) => this.view(r));
        return jsonResponse(200, { requests: list, capacity: this.capacityOf(state) });
      }

      if (parts.length === 1 && method === 'POST') {
        const body = serviceJson<CreateRequestInput>(req);
        const keys = this.resolveKeys(body);
        const id = typeof body.id === 'string' && body.id.trim() ? body.id.trim() : newId('req');
        if (id.length > 120 || !/^[A-Za-z0-9._:-]+$/.test(id)) {
          throw new HttpError(400, 'invalid_id', 'id may contain letters, digits, . _ : -');
        }
        const prepareMs =
          typeof body.prepareMs === 'number' && Number.isFinite(body.prepareMs)
            ? Math.max(0, Math.min(120_000, Math.round(body.prepareMs)))
            : null;

        let created = false;
        const record = await this.store.mutate((draft) => {
          const existing = draft.requests[id];
          if (existing) return existing;
          const timestamp = new Date().toISOString();
          const rec: RequestRecord = {
            id,
            keys,
            state: 'pending',
            error: null,
            prepared: {},
            claim: null,
            attempts: 0,
            prepareMs,
            createdAt: timestamp,
            updatedAt: timestamp,
            readyAt: null,
            cancelRequestedAt: null,
            cancelledAt: null,
            cacheEpoch: null,
            history: [{ at: timestamp, type: 'created', detail: { keys } }],
          };
          draft.requests[id] = rec;
          created = true;
          return rec;
        });
        return jsonResponse(created ? 201 : 200, {
          request: this.view(record),
          created,
        });
      }

      const id = parts.length >= 2 ? decodeSegment(parts[1]) : '';
      const action = parts[2];

      if (parts.length === 2 && method === 'GET') {
        const state = this.store.snapshot();
        const record = state.requests[id];
        if (!record) throw new HttpError(404, 'request_not_found', `request ${id} not found`);
        return jsonResponse(200, { request: this.view(record) });
      }

      if (parts.length === 2 && method === 'DELETE') {
        return this.cancelRequest(id);
      }

      if (parts.length === 3 && action === 'cancel' && method === 'POST') {
        return this.cancelRequest(id);
      }

      if (parts.length === 3 && action === 'claim' && method === 'POST') {
        const body = serviceJson<{ workerId?: string; leaseMs?: number }>(req);
        const leaseMs = this.clampLease(body.leaseMs);
        const workerId = String(body.workerId ?? '').trim();
        if (!workerId) throw new HttpError(400, 'worker_required', 'workerId is required');
        const outcome = await this.claimNext(workerId, leaseMs, id);
        return jsonResponse(200, outcome);
      }

      if (parts.length === 3 && action === 'heartbeat' && method === 'POST') {
        const body = serviceJson<{ token?: string; leaseMs?: number }>(req);
        const token = String(body.token ?? '');
        const leaseMs = this.clampLease(body.leaseMs);
        const result = await this.store.mutate((draft) => {
          const record = this.findRequest(draft, id);
          this.assertActiveClaim(record, token, now);
          record.claim!.expiresAt = Date.now() + leaseMs;
          record.updatedAt = new Date().toISOString();
          return { expiresAt: record.claim!.expiresAt, state: record.state };
        });
        return jsonResponse(200, { ok: true, claim: result });
      }

      if (parts.length === 3 && action === 'progress' && method === 'POST') {
        const body = serviceJson<{
          token?: string;
          layers?: Array<{ key?: string; size?: number; checksum?: string }>;
          leaseMs?: number;
        }>(req);
        const token = String(body.token ?? '');
        const leaseMs = this.clampLease(body.leaseMs);
        const record = await this.store.mutate((draft) => {
          const live = this.findRequest(draft, id);
          this.assertActiveClaim(live, token, now);
          for (const layer of body.layers ?? []) {
            const key = String(layer.key ?? '');
            if (!live.keys.includes(key)) continue;
            live.prepared[key] = {
              size: typeof layer.size === 'number' ? layer.size : 0,
              checksum: typeof layer.checksum === 'string' ? layer.checksum : '',
            };
          }
          live.claim!.expiresAt = Date.now() + leaseMs;
          live.updatedAt = new Date().toISOString();
          return live;
        });
        return jsonResponse(200, { ok: true, request: this.view(record) });
      }

      if (parts.length === 3 && action === 'finalize' && method === 'POST') {
        const body = serviceJson<{ token?: string }>(req);
        const token = String(body.token ?? '');
        return this.finalizeRequest(id, token);
      }
    }

    if (parts[0] === 'claims' && parts.length === 1 && method === 'POST') {
      const body = serviceJson<{ workerId?: string; leaseMs?: number }>(req);
      const workerId = String(body.workerId ?? '').trim();
      const outcome = await this.claimNext(workerId, this.clampLease(body.leaseMs));
      return jsonResponse(200, outcome);
    }

    if (parts[0] === 'debug' && method === 'GET') {
      const state = this.store.snapshot();
      return jsonResponse(200, {
        seq: state.seq,
        cacheInfo: this.cacheInfo,
        requests: Object.values(state.requests).map((r) => this.view(r)),
      });
    }

    throw new HttpError(404, 'not_found', `unknown path ${url.pathname}`);
  }

  private assertActiveClaim(record: RequestRecord, token: string, now: number): void {
    if (record.state === 'cancelling' || record.state === 'cancelled') {
      throw new HttpError(409, 'claim_revoked', `request ${record.id} is being revoked`);
    }
    if (!record.claim || record.claim.token !== token) {
      throw new HttpError(409, 'stale_claim', 'this worker no longer holds the lease');
    }
    if (record.claim.expiresAt <= now) {
      throw new HttpError(409, 'lease_expired', 'the lease expired before delivery');
    }
    if (record.state !== 'preparing') {
      throw new HttpError(409, 'not_claimable', `request is ${record.state}`);
    }
  }

  private async finalizeRequest(id: string, token: string): Promise<ServiceResponse> {
    // Validate before touching the cache; only the current lease holder may try.
    const pre = this.store.snapshot().requests[id];
    if (!pre) throw new HttpError(404, 'request_not_found', `request ${id} not found`);
    this.assertActiveClaim(pre, token, Date.now());

    try {
      await remoteJson(
        `${this.cacheUrl}/groups/${encodeURIComponent(id)}/finalize`,
        {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ keys: pre.keys }),
        },
        2500,
      );
    } catch (err) {
      if (err instanceof RemoteError) {
        if (err.status === 409) {
          throw new HttpError(409, 'layers_missing', 'cache reports some layers are still missing', {
            detail: err.body,
          });
        }
        throw new HttpError(502, 'cache_rejected', err.message);
      }
      throw new HttpError(503, 'cache_unavailable', 'cache service unreachable during finalize', {
        retryable: true,
      });
    }

    let claimLost: Error | null = null;
    const updated = await this.store.mutate((draft) => {
      const live = this.findRequest(draft, id);
      // A cancellation or lease takeover may have raced with the cache call.
      try {
        this.assertActiveClaim(live, token, Date.now());
      } catch (err) {
        claimLost = err as Error;
        return null;
      }
      live.state = 'ready';
      live.readyAt = new Date().toISOString();
      live.updatedAt = live.readyAt;
      live.cacheEpoch = this.cacheInfo?.epoch ?? null;
      live.claim = null;
      live.error = null;
      for (const key of live.keys) {
        live.prepared[key] ??= { size: 0, checksum: '' };
      }
      this.pushHistory(live, 'finalized', { cacheEpoch: live.cacheEpoch });
      return live;
    }).catch((err) => {
      // Fenced while awaiting the cache: make sure the cache does not keep a
      // group a dead queue instance can no longer account for, when we still
      // own no successor state. A replacement instance reconciles anyway.
      if (err instanceof InstanceClosedError) claimLost = err;
      throw err;
    });

    if (!updated) {
      // The cache committed the group, but the claim changed while it did.
      // Undo the commit only when nobody else is delivering this request:
      //   - revoked / back to pending: release so it cannot stay readable;
      //   - now ready: another worker already delivered it, keep the group;
      //   - preparing under a newer claim: that worker's finalize will confirm
      //     the identical content, so deleting the group would only hurt.
      const live = this.store.snapshot().requests[id];
      if (!live || live.state === 'pending' || live.state === 'cancelling' || live.state === 'cancelled') {
        await this.cacheRelease(id);
      }
      throw claimLost ?? new HttpError(409, 'stale_claim', 'lease lost during finalize');
    }

    this.log('request_ready', { id, layers: updated.keys.length });
    return jsonResponse(200, { ok: true, request: this.view(updated) });
  }

  private async cancelRequest(id: string): Promise<ServiceResponse> {
    let changed = false;
    let already = false;
    const record = await this.store.mutate((draft) => {
      const live = this.findRequest(draft, id);
      if (live.state === 'cancelled') {
        already = true;
        return live;
      }
      if (live.state === 'cancelling') return live;
      live.state = 'cancelling';
      live.cancelRequestedAt = new Date().toISOString();
      live.updatedAt = live.cancelRequestedAt;
      // Revoke any lease immediately: the current worker must stop delivering.
      live.claim = null;
      this.pushHistory(live, 'cancel_requested');
      changed = true;
      return live;
    });

    // Probe the cache live and try to complete the revocation right away. If it
    // is unreachable the request stays in `cancelling` and the reconciler
    // retries; the status response always tells the truth about that.
    const reachable = changed ? Boolean(await this.fetchUsage()) : this.cacheUp;
    if (changed && reachable) void this.reconcileOnce();

    return jsonResponse(changed ? 202 : 200, {
      ok: true,
      request: this.view(record),
      cacheReachable: reachable,
      alreadyCancelled: already,
    });
  }

  // -------------------------------------------------------------------------
  // Reconciliation
  // -------------------------------------------------------------------------

  private async reconcileOnce(): Promise<void> {
    if (this.reconciling || !this.fence.isOpen()) return;
    this.reconciling = true;
    try {
      await this.expireLeases();
      const usage = await this.fetchUsage();
      if (!usage) return;

      const state = this.store.snapshot();

      // A ready request whose cache group vanished (e.g. cache data wiped) must
      // be rebuilt before builds can read it again.
      const lost = Object.values(state.requests).filter(
        (r) => r.state === 'ready' && !usage.groups.has(r.id),
      );
      if (lost.length > 0) {
        await this.store.mutate((draft) => {
          for (const candidate of lost) {
            const live = draft.requests[candidate.id];
            if (live?.state !== 'ready') continue;
            live.state = 'pending';
            live.claim = null;
            live.readyAt = null;
            live.prepared = {};
            live.error = 'cache_group_lost';
            live.updatedAt = new Date().toISOString();
            this.pushHistory(live, 'cache_group_lost');
          }
        });
      }

      // Finish revocations, including any that were accepted while the cache
      // was unreachable.
      for (const req of Object.values(state.requests)) {
        if (req.state !== 'cancelling') continue;
        const released = await this.cacheRelease(req.id);
        if (!released) continue;
        await this.store.mutate((draft) => {
          const live = draft.requests[req.id];
          if (live?.state !== 'cancelling') return;
          live.state = 'cancelled';
          live.cancelledAt = new Date().toISOString();
          live.updatedAt = live.cancelledAt;
          live.claim = null;
          this.pushHistory(live, 'cancelled');
        });
        this.log('request_cancelled', { id: req.id });
      }

      // Clean up any layer a worker managed to stage *after* its request was
      // cancelled: release is idempotent and only deletes unreferenced layers.
      const cancelled = Object.values(state.requests).filter((r) => r.state === 'cancelled');
      if (cancelled.length > 0) {
        const fresh = await this.fetchUsage();
        if (fresh) {
          for (const req of cancelled) {
            const hasGroup = fresh.groups.has(req.id);
            const staged = [...fresh.stagedBy.values()].some((ids) => ids.includes(req.id));
            if (hasGroup || staged) await this.cacheRelease(req.id);
          }
        }
      }
    } catch (err) {
      if (err instanceof InstanceClosedError) {
        // A late reconciliation tick on a stopped instance: stay silent.
      } else {
        this.log('reconcile_error', {
          message: err instanceof Error ? err.message : String(err),
        });
      }
    } finally {
      this.reconciling = false;
    }
  }
}
