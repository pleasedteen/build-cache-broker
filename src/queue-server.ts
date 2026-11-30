/**
 * Queue service.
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
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { Mutex } from './lib/mutex';
import { Store, type RequestState, type StateSnapshot, type RequestRecord } from './lib/store';
import type {
  CacheUsage,
  CreateRequestInput,
  HistoryEntry,
  LayerView,
  RequestView,
} from './lib/types';
import {
  argNumber,
  argValue,
  decodeSegment,
  ensureDir,
  HttpError,
  jsonLog,
  newId,
  parseArgs,
  readJson,
  sendError,
  sendJson,
  sleep,
} from './lib/util';
import { RemoteError, remoteJson } from './lib/http-client';

const args = parseArgs();
const dataDir = argValue(args, 'data-dir', join(process.cwd(), '.data', 'queue'));
const fixtureDir = argValue(args, 'fixture-dir', join(process.cwd(), 'fixtures'));
const cacheUrl = argValue(args, 'cache-url', 'http://127.0.0.1:7100').replace(/\/+$/, '');
const port = argNumber(args, 'port', 7000);
const host = argValue(args, 'host', '127.0.0.1');
const fallbackCapacity = argNumber(args, 'capacity', 6);
const defaultLeaseMs = argNumber(args, 'lease-ms', 4000);
const maxLayers = 64;

interface CacheInfo {
  at: number;
  epoch: string;
  capacity: number;
  slotsUsed: number;
  keys: Map<string, { size: number; checksum: string }>;
  groups: Set<string>;
  pendingGroups: Set<string>;
  stagedBy: Map<string, string[]>;
}

let cacheInfo: CacheInfo | null = null;
let cacheUp = false;
const claimLock = new Mutex();

/**
 * Delivery tokens whose recovery is in progress. Set the moment reconciliation
 * starts opening the cache group, before any durable state change, so a late
 * request from the old worker cannot roll the delivery back in the window
 * between the cache commit and the durable `ready` transition.
 */
const recoveryInFlight = new Set<string>();

/**
 * Requests whose delivery is currently executing inside the finalize HTTP
 * handler (possibly paused on a test failpoint). Reconciliation must not
 * touch these: the handler owns the state machine until it returns.
 */
const handlerDeliveries = new Set<string>();

const store = new Store(dataDir);
let fixtureSets: Record<string, string[]> = {};

async function loadFixtureSets(dir: string): Promise<Record<string, string[]>> {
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

function validateKeys(input: unknown): string[] {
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

function resolveKeys(body: CreateRequestInput): string[] {
  const keys: string[] = [];
  if (body.fixture) {
    const set = fixtureSets[body.fixture];
    if (!set) throw new HttpError(400, 'unknown_fixture', `unknown fixture set: ${body.fixture}`);
    keys.push(...set);
  }
  if (body.keys) keys.push(...body.keys.map(String));
  return validateKeys(keys);
}

function clampLease(value: number | undefined, fallback = defaultLeaseMs): number {
  const raw = typeof value === 'number' && Number.isFinite(value) ? value : fallback;
  return Math.min(60_000, Math.max(400, Math.round(raw)));
}

function pushHistory(req: RequestRecord, type: string, detail?: Record<string, unknown>): void {
  const entry: HistoryEntry = { at: new Date().toISOString(), type, ...(detail ? { detail } : {}) };
  req.history.push(entry);
  if (req.history.length > 60) req.history.splice(0, req.history.length - 60);
}

function occupiedKeys(state: StateSnapshot, cacheKeys?: Set<string>): Set<string> {
  const occupied = new Set<string>(cacheKeys ?? []);
  for (const req of Object.values(state.requests)) {
    if (req.state === 'preparing' || req.state === 'ready' || req.state === 'cancelling') {
      for (const key of req.keys) occupied.add(key);
    }
  }
  return occupied;
}

function capacityOf(state: StateSnapshot): { capacity: number; slotsUsed: number; freeSlots: number } {
  const fresh = cacheInfo && Date.now() - cacheInfo.at < 15_000 ? cacheInfo : null;
  const capacity = fresh?.capacity ?? fallbackCapacity;
  const occupied = occupiedKeys(state, fresh ? new Set(fresh.keys.keys()) : undefined);
  return { capacity, slotsUsed: occupied.size, freeSlots: Math.max(0, capacity - occupied.size) };
}

function view(req: RequestRecord): RequestView {
  const capacity = capacityOf(store.snapshot());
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
    cacheGroupUrl: readable ? `${cacheUrl}/groups/${encodeURIComponent(req.id)}` : null,
    history: req.history.slice(-10),
  };
}

function findRequest(draft: StateSnapshot, id: string): RequestRecord {
  const req = draft.requests[id];
  if (!req) throw new HttpError(404, 'request_not_found', `request ${id} not found`);
  return req;
}

async function fetchUsage(): Promise<CacheInfo | null> {
  try {
    const usage = await remoteJson<CacheUsage>(`${cacheUrl}/usage`, {}, 1200);
    const info: CacheInfo = {
      at: Date.now(),
      epoch: usage.epoch,
      capacity: usage.capacity,
      slotsUsed: usage.slotsUsed,
      keys: new Map(usage.layers.map((l) => [l.key, { size: l.size, checksum: l.checksum }])),
      groups: new Set(usage.groups),
      pendingGroups: new Set(usage.pendingGroups ?? []),
      stagedBy: new Map(
        usage.layers.map((l) => [l.key, Array.isArray(l.stagedBy) ? l.stagedBy : []]),
      ),
    };
    cacheInfo = info;
    cacheUp = true;
    return info;
  } catch {
    cacheInfo = null;
    cacheUp = false;
    return null;
  }
}

async function cacheRelease(requestId: string, reason = 'unspecified'): Promise<boolean> {
  try {
    await remoteJson(
      `${cacheUrl}/groups/${encodeURIComponent(requestId)}/release`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-release-reason': reason },
        body: '{}',
      },
      1200,
    );
    return true;
  } catch {
    return false;
  }
}

/**
 * Mirror a granted lease into the cache. Every cache-side write/delivery is
 * fenced on this token, so after a takeover or revocation a stale worker's
 * late writes cannot take slots, re-attribute layers or open the group.
 */
async function cacheRegisterLease(
  requestId: string,
  lease: { token: string; attempt: number; workerId: string; expiresAt: number },
): Promise<boolean> {
  try {
    await remoteJson(
      `${cacheUrl}/leases/${encodeURIComponent(requestId)}`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(lease),
      },
      1200,
    );
    return true;
  } catch {
    return false;
  }
}

/** Withdraw a lease that was mirrored to the cache but never durably granted. */
async function cacheWithdrawLease(requestId: string, token: string): Promise<void> {
  try {
    await remoteJson(
      `${cacheUrl}/leases/${encodeURIComponent(requestId)}?token=${encodeURIComponent(token)}`,
      { method: 'DELETE' },
      1200,
    );
  } catch {
    // Best effort: an unclaimed lease is harmless and overwritten by the next
    // registration for this request.
  }
}

/** Phase 2 of delivery: make the finalized (but still hidden) group visible. */
async function cacheCommitGroup(requestId: string, token: string): Promise<void> {
  await remoteJson(
    `${cacheUrl}/groups/${encodeURIComponent(requestId)}/commit`,
    {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ token }),
    },
    2500,
  );
}

/** Expire stale leases. Called before every claim and on every reconcile tick. */
async function expireLeases(): Promise<void> {
  const now = Date.now();
  const state = store.snapshot();
  const expired = Object.values(state.requests).some(
    (r) => r.state === 'preparing' && r.claim && r.claim.expiresAt <= now,
  );
  if (!expired) return;
  await store.mutate((draft) => {
    for (const req of Object.values(draft.requests)) {
      if (req.state === 'preparing' && req.claim && req.claim.expiresAt <= now) {
        const previousWorker = req.claim.owner;
        req.state = 'pending';
        req.claim = null;
        req.error = 'lease_expired';
        req.updatedAt = new Date().toISOString();
        pushHistory(req, 'lease_expired', { previousWorker });
      }
    }
  });
}

interface ClaimOutcome {
  claim: {
    token: string;
    workerId: string;
    attempt: number;
    expiresAt: number;
    leaseMs: number;
    /** Scheduler clock when granted, for detecting a stale/float lease. */
    serverNow: number;
  } | null;
  request: {
    id: string;
    keys: string[];
    preparedKeys: string[];
    prepareMs: number | null;
    state: RequestState;
  } | null;
  todo: string[];
  reason?: string;
  detail?: Record<string, unknown>;
  capacity: { capacity: number; slotsUsed: number; freeSlots: number };
}

async function claimNext(
  workerId: string,
  leaseMs: number,
  targetId?: string,
): Promise<ClaimOutcome> {
  if (!workerId) throw new HttpError(400, 'worker_required', 'workerId is required');
  return claimLock.run(async () => {
    await expireLeases();
    const usage = await fetchUsage();
    if (!usage) {
      return {
        claim: null,
        request: null,
        todo: [],
        reason: 'cache_unavailable',
        capacity: capacityOf(store.snapshot()),
      };
    }

    const state = store.snapshot();
    const occupied = occupiedKeys(state, new Set(usage.keys.keys()));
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
    // (It holds when the lease expires, and admissions are the only thing that
    // shrinks free, so guarding admissions keeps it forever.)
    const cached = new Set(usage.keys.keys());
    const need = (r: RequestRecord) => r.keys.filter((k) => !cached.has(k)).length;
    // A request holds partial slots only if *it* staged layers that are still
    // sitting in the cache. Sharing a cached key with someone else's group is
    // not holding a slot for it.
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
      // Only guard holders that could have finished right now (need <= free)
      // but would be starved by this admission. Blocking on a holder that is
      // already too large for the current free space would stall everyone and
      // would not help it; revoking another ready request is the way out.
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

      // Register the lease with the cache before the queue durably grants it.
      // If this fails the claim is not persisted, so the request stays pending
      // and a later claim retries cleanly with no stale state anywhere.
      const registered = await cacheRegisterLease(req.id, {
        token,
        attempt,
        workerId,
        expiresAt,
      });
      if (!registered) {
        return {
          claim: null,
          request: null,
          todo: [],
          reason: 'cache_unavailable',
          capacity: capacitySnapshot(),
        };
      }

      const granted = await store.mutate((draft) => {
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
        pushHistory(live, 'claimed', { workerId, attempt, resumed: Object.keys(live.prepared).length });
        return {
          id: live.id,
          keys: [...live.keys],
          preparedKeys: live.keys.filter((k) => Boolean(live.prepared[k])),
          prepareMs: live.prepareMs,
          state: live.state,
        };
      });

      if (!granted) {
        // The request moved (e.g. a concurrent cancellation) between the
        // admission check and the durable grant. Withdraw the just-registered
        // cache lease; the reconciler completes any required release.
        await cacheWithdrawLease(req.id, token);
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

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

async function route(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const parts = url.pathname.split('/').filter(Boolean);
  const method = req.method ?? 'GET';
  const now = Date.now();

  if (parts.length === 0) return sendJson(res, 200, { service: 'queue', ok: true });

  if (parts[0] === 'health' && method === 'GET') {
    const state = store.snapshot();
    const cap = capacityOf(state);
    return sendJson(res, 200, {
      ok: true,
      service: 'queue',
      seq: state.seq,
      requests: Object.keys(state.requests).length,
      capacity: cap,
      cache: {
        reachable: cacheUp,
        url: cacheUrl,
        epoch: cacheInfo?.epoch ?? null,
        lastSeenMsAgo: cacheInfo ? Date.now() - cacheInfo.at : null,
      },
    });
  }

  if (parts[0] === 'requests') {
    if (parts.length === 1 && method === 'GET') {
      const state = store.snapshot();
      const filter = url.searchParams.get('state');
      const list = Object.values(state.requests)
        .filter((r) => !filter || r.state === filter || (filter === 'open' && r.state !== 'cancelled'))
        .sort((a, b) => a.createdAt.localeCompare(b.createdAt))
        .map((r) => view(r));
      return sendJson(res, 200, { requests: list, capacity: capacityOf(state) });
    }

    if (parts.length === 1 && method === 'POST') {
      const body = await readJson<CreateRequestInput>(req);
      const keys = resolveKeys(body);
      const id = typeof body.id === 'string' && body.id.trim() ? body.id.trim() : newId('req');
      if (id.length > 120 || !/^[A-Za-z0-9._:-]+$/.test(id)) {
        throw new HttpError(400, 'invalid_id', 'id may contain letters, digits, . _ : -');
      }
      const prepareMs =
        typeof body.prepareMs === 'number' && Number.isFinite(body.prepareMs)
          ? Math.max(0, Math.min(120_000, Math.round(body.prepareMs)))
          : null;

      let created = false;
      const record = await store.mutate((draft) => {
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
          delivery: null,
          history: [{ at: timestamp, type: 'created', detail: { keys } }],
        };
        draft.requests[id] = rec;
        created = true;
        return rec;
      });
      return sendJson(res, created ? 201 : 200, {
        request: view(record),
        created,
      });
    }

    const id = parts.length >= 2 ? decodeSegment(parts[1]) : '';
    const action = parts[2];

    if (parts.length === 2 && method === 'GET') {
      const state = store.snapshot();
      const record = state.requests[id];
      if (!record) throw new HttpError(404, 'request_not_found', `request ${id} not found`);
      return sendJson(res, 200, { request: view(record) });
    }

    if (parts.length === 2 && method === 'DELETE') {
      // Aliases revocation for convenience.
      return cancelRequest(id, res);
    }

    if (parts.length === 3 && action === 'cancel' && method === 'POST') {
      return cancelRequest(id, res);
    }

    if (parts.length === 3 && action === 'claim' && method === 'POST') {
      const body = await readJson<{ workerId?: string; leaseMs?: number }>(req);
      const leaseMs = clampLease(body.leaseMs);
      const workerId = String(body.workerId ?? '').trim();
      if (!workerId) throw new HttpError(400, 'worker_required', 'workerId is required');
      const outcome = await claimNext(workerId, leaseMs, id);
      return sendJson(res, 200, outcome);
    }

    if (parts.length === 3 && action === 'heartbeat' && method === 'POST') {
      const body = await readJson<{ token?: string; leaseMs?: number }>(req);
      const token = String(body.token ?? '');
      const leaseMs = clampLease(body.leaseMs);
      const result = await store.mutate((draft) => {
        const record = findRequest(draft, id);
        assertActiveClaim(record, token, now);
        record.claim!.expiresAt = Date.now() + leaseMs;
        record.updatedAt = new Date().toISOString();
        return { expiresAt: record.claim!.expiresAt, state: record.state };
      });
      return sendJson(res, 200, { ok: true, claim: result });
    }

    if (parts.length === 3 && action === 'progress' && method === 'POST') {
      const body = await readJson<{
        token?: string;
        layers?: Array<{ key?: string; size?: number; checksum?: string }>;
        leaseMs?: number;
      }>(req);
      const token = String(body.token ?? '');
      const leaseMs = clampLease(body.leaseMs);
      const record = await store.mutate((draft) => {
        const live = findRequest(draft, id);
        assertActiveClaim(live, token, now);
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
      return sendJson(res, 200, { ok: true, request: view(record) });
    }

    if (parts.length === 3 && action === 'finalize' && method === 'POST') {
      const body = await readJson<{ token?: string }>(req);
      const token = String(body.token ?? '');
      return finalizeRequest(id, token, res);
    }
  }

  if (parts[0] === 'claims' && parts.length === 1 && method === 'POST') {
    const body = await readJson<{ workerId?: string; leaseMs?: number }>(req);
    const workerId = String(body.workerId ?? '').trim();
    const outcome = await claimNext(workerId, clampLease(body.leaseMs));
    return sendJson(res, 200, outcome);
  }

  if (parts[0] === 'debug' && method === 'GET') {
    const state = store.snapshot();
    return sendJson(res, 200, {
      seq: state.seq,
      cacheInfo,
      requests: Object.values(state.requests).map((r) => view(r)),
    });
  }

  throw new HttpError(404, 'not_found', `unknown path ${url.pathname}`);
}

function assertActiveClaim(record: RequestRecord, token: string, now: number): void {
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

async function finalizeRequest(id: string, token: string, res: ServerResponse): Promise<void> {
  // Validate before touching the cache; only the current lease holder may try.
  const pre = store.snapshot().requests[id];
  if (!pre) throw new HttpError(404, 'request_not_found', `request ${id} not found`);
  assertActiveClaim(pre, token, Date.now());

  const holdMs = Number(process.env.QUEUE_FINALIZE_HOLD_MS ?? 0);
  handlerDeliveries.add(id);
  try {
    await runFinalizeDelivery(id, token, holdMs, res);
  } finally {
    // Always release the in-handler marker, even on error: otherwise the
    // reconciler would skip this request forever after a failed delivery.
    handlerDeliveries.delete(id);
  }
}

async function runFinalizeDelivery(
  id: string,
  token: string,
  holdMs: number,
  res: ServerResponse,
): Promise<void> {
  const pre = store.snapshot().requests[id]!;

  // Step 1 — persist the delivery intent *before* any cache-side visibility
  // change. If the process dies afterwards, the snapshot proves a delivery was
  // in flight and reconciliation can recover or roll it back deterministically.
  await store.mutate((draft) => {
    const live = findRequest(draft, id);
    assertActiveClaim(live, token, Date.now());
    if (live.delivery && live.delivery.token !== token) {
      throw new HttpError(409, 'stale_claim', 'another delivery is already in flight');
    }
    if (!live.delivery) {
      live.delivery = {
        token,
        attempt: live.claim!.attempt,
        workerId: live.claim!.owner,
        expiresAt: live.claim!.expiresAt,
        at: new Date().toISOString(),
      };
      pushHistory(live, 'delivery_started', { attempt: live.claim!.attempt });
      live.updatedAt = new Date().toISOString();
    }
  });

  // Step 2 — cache phase 1: validate all layers and record the group as
  // *pending*. Read paths keep answering 409 until the commit in step 4, so
  // nothing becomes readable before the queue's durable confirmation.
  try {
    await remoteJson(
      `${cacheUrl}/groups/${encodeURIComponent(id)}/finalize`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ keys: pre.keys, token }),
      },
      2500,
    );
  } catch (err) {
    if (err instanceof RemoteError) {
      if (err.status === 409) {
        const body = err.body as { error?: string } | null;
        if (body?.error === 'stale_claim' || body?.error === 'claim_revoked') {
          // The cache already fenced this token. Roll back only if the
          // request is still ours to roll back; a recovered/ready group must
          // never be torn down by a late worker (rollbackDelivery enforces).
          await rollbackDelivery(id, token);
          throw new HttpError(409, body.error, 'the lease was lost before delivery');
        }
        throw new HttpError(409, 'layers_missing', 'cache reports some layers are still missing', {
          detail: err.body,
        });
      }
      throw new HttpError(502, 'cache_rejected', err.message);
    }
    // Transport failure: the intent stays durable; reconciliation retries
    // phase 1 (idempotent on the cache) while the lease is alive.
    throw new HttpError(503, 'cache_unavailable', 'cache service unreachable during finalize', {
      retryable: true,
    });
  }

  if (Number.isFinite(holdMs) && holdMs > 0) await sleep(holdMs);

  // Step 3 — durable confirmation. Only now does the queue consider the
  // request ready; the cache group is still hidden until step 4 succeeds.
  let claimLost: HttpError | null = null;
  const updated = await store.mutate((draft) => {
    const live = findRequest(draft, id);
    try {
      assertActiveClaim(live, token, Date.now());
    } catch (err) {
      claimLost = err as HttpError;
      return null;
    }
    live.state = 'ready';
    live.readyAt = new Date().toISOString();
    live.updatedAt = live.readyAt;
    live.cacheEpoch = cacheInfo?.epoch ?? null;
    live.claim = null;
    live.delivery = null;
    live.error = null;
    for (const key of live.keys) {
      live.prepared[key] ??= { size: 0, checksum: '' };
    }
    pushHistory(live, 'finalized', { cacheEpoch: live.cacheEpoch });
    return live;
  });

  if (!updated) {
    await rollbackDelivery(id, token);
    throw claimLost ?? new HttpError(409, 'stale_claim', 'lease lost during finalize');
  }

  // Step 4 — cache phase 2: open the group for reads. If this call fails, the
  // durable state already says `ready`; reconciliation retries the commit
  // until the cache catches up, and the group never opens under a lost lease
  // because the commit itself is token-fenced on the cache.
  try {
    await cacheCommitGroup(id, token);
  } catch (err) {
    jsonLog('queue', 'commit_pending_retry', {
      id,
      message: err instanceof Error ? err.message : String(err),
    });
  }

  jsonLog('queue', 'request_ready', { id, layers: updated.keys.length });
  sendJson(res, 200, { ok: true, request: view(updated) });
}

/**
 * Undo a delivery whose lease was lost before durable confirmation: clear the
 * in-flight intent and ask the cache to drop any pending group/staged layers.
 * Only safe while the request has not been delivered: once it is `ready` the
 * group belongs to the build side and a late stale worker must not touch it.
 */
async function rollbackDelivery(id: string, token: string): Promise<void> {
  // A recovery that has already opened (or is opening) the cache group owns
  // this request now; a late worker must not tear it down.
  if (recoveryInFlight.has(id)) return;
  const live = store.snapshot().requests[id];
  // The intent is ours to roll back while the request has not been delivered
  // or revoked: it is either still `preparing` under the stale claim, or the
  // lease expiry has already moved it back to `pending`.
  const rollbackable =
    live &&
    (live.state === 'preparing' || live.state === 'pending') &&
    live.delivery?.token === token;
  if (!rollbackable) {
    // Already delivered, revoked, or taken over by a newer delivery — the
    // cache state is owned by another state machine now.
    return;
  }
  await store.mutate((draft) => {
    const rec = draft.requests[id];
    if (
      rec &&
      (rec.state === 'preparing' || rec.state === 'pending') &&
      rec.delivery?.token === token
    ) {
      rec.delivery = null;
      rec.claim = null;
      rec.updatedAt = new Date().toISOString();
      pushHistory(rec, 'delivery_rolled_back');
    }
  });
  // Ask the cache to drop the hidden pending group and any staged layers. If
  // the request vanished entirely this is still a safe idempotent no-op that
  // plants the revocation tombstone.
  await cacheRelease(id, 'rollback-delivery');
}

async function cancelRequest(id: string, res: ServerResponse): Promise<void> {
  let changed = false;
  let already = false;
  const record = await store.mutate((draft) => {
    const live = findRequest(draft, id);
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
    pushHistory(live, 'cancel_requested');
    changed = true;
    return live;
  });

  // Probe the cache live and try to complete the revocation right away. If it
  // is unreachable the request stays in `cancelling` and the reconciler
  // retries; the status response always tells the truth about that.
  const reachable = changed ? Boolean(await fetchUsage()) : cacheUp;
  if (changed && reachable) void reconcileLocked();

  sendJson(res, changed ? 202 : 200, {
    ok: true,
    request: view(record),
    cacheReachable: reachable,
    alreadyCancelled: already,
  });
}

// ---------------------------------------------------------------------------
// Reconciliation
// ---------------------------------------------------------------------------

let reconcileChain: Promise<void> = Promise.resolve();

/**
 * Serialize reconciliation across the boot-time trigger, the interval timer
 * and ad-hoc post-cancellation runs. Two concurrent reconciles can otherwise
 * observe each other's half-finished state across their `await`s (e.g.
 * garbage-collecting a group another tick is about to recover).
 */
function reconcileLocked(): Promise<void> {
  const next = reconcileChain.then(() => reconcileOnce());
  reconcileChain = next.catch(() => undefined);
  return next;
}

async function reconcileOnce(): Promise<void> {
  // Serialization is provided by reconcileLocked(); this function only runs
  // one at a time.
  try {
    await expireLeases();
    let usage = await fetchUsage();
    if (!usage) return;
    const initialUsage = usage;

    let state = store.snapshot();

    // A ready request whose cache group vanished (e.g. cache data wiped) must
    // be rebuilt before builds can read it again.
    const lost = Object.values(state.requests).filter(
      (r) => r.state === 'ready' && !initialUsage.groups.has(r.id),
    );
    if (lost.length > 0) {
      await store.mutate((draft) => {
        for (const candidate of lost) {
          const live = draft.requests[candidate.id];
          if (live?.state !== 'ready') continue;
          live.state = 'pending';
          live.claim = null;
          live.readyAt = null;
          live.delivery = null;
          live.prepared = {};
          live.error = 'cache_group_lost';
          live.updatedAt = new Date().toISOString();
          pushHistory(live, 'cache_group_lost');
        }
      });
      state = store.snapshot();
    }

    // Recover or roll back deliveries interrupted between the durable intent
    // and the cache visibility commit. The intent snapshot is the authority:
    // the same lease still being valid means "recover automatically"; an
    // expired or revoked lease means "roll back and let a new claimant take
    // over".
    const inFlight = Object.values(state.requests).filter((r) => r.delivery !== null);
    for (const req of inFlight) {
      // The finalize HTTP handler owns this delivery right now (it may be
      // paused on a failpoint); never race it from a reconcile tick.
      if (handlerDeliveries.has(req.id)) continue;
      const delivery = req.delivery!;
      const stillOurs =
        req.state === 'preparing' &&
        req.claim !== null &&
        req.claim.token === delivery.token &&
        req.claim.expiresAt > Date.now();
      if (!stillOurs) {
        await rollbackDelivery(req.id, delivery.token);
        jsonLog('queue', 'delivery_rolled_back', { id: req.id });
        continue;
      }
      try {
        if (usage.pendingGroups.has(req.id) || !usage.groups.has(req.id)) {
          // Phase 1 durable (or missing): make sure the hidden group exists,
          // then open it. finalize is idempotent for the same lease, so this
          // is safe whether or not the pending record is already on disk.
          if (!usage.pendingGroups.has(req.id)) {
            await remoteJson(
              `${cacheUrl}/groups/${encodeURIComponent(req.id)}/finalize`,
              {
                method: 'POST',
                headers: { 'content-type': 'application/json' },
                body: JSON.stringify({ keys: req.keys, token: delivery.token }),
              },
              2500,
            );
          }
          // Claim the recovery before opening the group: any late worker
          // request racing us must observe that this delivery is no longer
          // eligible for rollback.
          recoveryInFlight.add(req.id);
          try {
            // Open the group *before* the durable ready transition: another
            // reconcile tick must never observe a "ready with no cache group"
            // and garbage-collect a delivery that is actually in flight.
            await cacheCommitGroup(req.id, delivery.token);
            const verify = await fetchUsage();
            if (!verify?.groups.has(req.id)) {
              throw new Error('commit did not make the group visible');
            }
          } catch (err) {
            recoveryInFlight.delete(req.id);
            throw err;
          }
        }
        // The cache now durably shows the group. Durably confirm ready and
        // retire the delivery intent.
        const updated = await store.mutate((draft) => {
          const live = draft.requests[req.id];
          if (!live || live.state !== 'preparing' || live.claim?.token !== delivery.token) {
            return null;
          }
          live.state = 'ready';
          live.readyAt = new Date().toISOString();
          live.updatedAt = live.readyAt;
          live.claim = null;
          live.delivery = null;
          live.error = null;
          for (const key of live.keys) live.prepared[key] ??= { size: 0, checksum: '' };
          pushHistory(live, 'delivery_recovered', { attempt: delivery.attempt });
          return live;
        });
        recoveryInFlight.delete(req.id);
        if (updated) jsonLog('queue', 'delivery_recovered', { id: req.id });
      } catch (err) {
        jsonLog('queue', 'delivery_recover_retry', {
          id: req.id,
          message: err instanceof Error ? err.message : String(err),
        });
      }
    }

    // Re-read usage after the recovery work before deciding about orphans.
    usage = (await fetchUsage()) ?? usage;
    state = store.snapshot();

    // Garbage-collect cache groups no queue state accounts for (e.g. a crash
    // before the delivery intent was durably recorded). Nothing may stay
    // readable that the queue has not durably confirmed. Requests that are
    // ready, preparing (possibly mid-delivery) or carry an in-flight intent
    // are always exempt: their group is owned by an active state machine.
    const known = new Set(Object.keys(state.requests));
    for (const groupId of usage.groups) {
      const req = state.requests[groupId];
      const owned =
        req &&
        (req.state === 'ready' ||
          req.state === 'preparing' ||
          req.state === 'cancelling' ||
          req.delivery !== null);
      if (!known.has(groupId) || !owned) {
        await cacheRelease(groupId, 'orphan-gc');
      }
    }

    // Finish revocations, including any that were accepted while the cache
    // was unreachable.
    for (const req of Object.values(state.requests)) {
      if (req.state !== 'cancelling') continue;
      const released = await cacheRelease(req.id, 'finish-cancellation');
      if (!released) continue;
      await store.mutate((draft) => {
        const live = draft.requests[req.id];
        if (live?.state !== 'cancelling') return;
        live.state = 'cancelled';
        live.cancelledAt = new Date().toISOString();
        live.updatedAt = live.cancelledAt;
        live.claim = null;
        live.delivery = null;
        pushHistory(live, 'cancelled');
      });
      jsonLog('queue', 'request_cancelled', { id: req.id });
    }

    // Clean up any layer a worker managed to stage *after* its request was
    // cancelled: the cache tombstones new writes, and release is idempotent
    // for anything already on disk.
    const cancelled = Object.values(state.requests).filter((r) => r.state === 'cancelled');
    if (cancelled.length > 0) {
      const fresh = await fetchUsage();
      if (fresh) {
        for (const req of cancelled) {
          const hasGroup = fresh.groups.has(req.id);
          const staged = [...fresh.stagedBy.values()].some((ids) => ids.includes(req.id));
          if (hasGroup || staged) await cacheRelease(req.id, 'cancelled-cleanup');
        }
      }
    }
  } catch (err) {
    jsonLog('queue', 'reconcile_error', {
      message: err instanceof Error ? err.message : String(err),
    });
  }
}

// ---------------------------------------------------------------------------
// Boot
// ---------------------------------------------------------------------------

const server = createServer((req, res) => {
  route(req, res).catch((err) => {
    if (!(err instanceof HttpError)) {
      jsonLog('queue', 'error', {
        message: err instanceof Error ? err.message : String(err),
      });
    }
    sendError(res, err);
  });
});

async function main(): Promise<void> {
  fixtureSets = await loadFixtureSets(fixtureDir);
  await ensureDir(dataDir);
  await store.load();
  server.listen(port, host, () => {
    jsonLog('queue', 'listening', {
      host,
      port,
      dataDir,
      cacheUrl,
      fixtureSets: Object.keys(fixtureSets),
    });
  });
  setInterval(() => {
    void reconcileLocked();
  }, 400).unref();
  void reconcileLocked();
}

main().catch((err) => {
  jsonLog('queue', 'fatal', { message: err instanceof Error ? err.message : String(err) });
  process.exit(1);
});

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
process.on('uncaughtException', (err) => {
  jsonLog('queue', 'fatal', { kind: 'uncaughtException', message: err instanceof Error ? err.stack ?? err.message : String(err) });
  process.exit(1);
});
process.on('unhandledRejection', (err) => {
  jsonLog('queue', 'fatal', { kind: 'unhandledRejection', message: err instanceof Error ? err.stack ?? String(err) : String(err) });
  process.exit(1);
});
function shutdown(): void {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}
