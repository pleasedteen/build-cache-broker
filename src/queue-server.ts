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
import { syntheticExpected, type ExpectedLayer } from './lib/content';

const args = parseArgs();
const dataDir = argValue(args, 'data-dir', join(process.cwd(), '.data', 'queue'));
const fixtureDir = argValue(args, 'fixture-dir', join(process.cwd(), 'fixtures'));
const cacheUrl = argValue(args, 'cache-url', 'http://127.0.0.1:7100').replace(/\/+$/, '');
const port = argNumber(args, 'port', 7000);
const host = argValue(args, 'host', '127.0.0.1');
const fallbackCapacity = argNumber(args, 'capacity', 6);
const defaultLeaseMs = argNumber(args, 'lease-ms', 4000);
const maxLayers = 64;
/** How long a worker that failed on a mismatched fixture is skipped per request. */
const MISMATCH_COOLDOWN_MS = 8000;

interface CacheInfo {
  at: number;
  epoch: string;
  capacity: number;
  slotsUsed: number;
  keys: Map<string, { size: number; checksum: string; expectedChecksum: string | null }>;
  groups: Set<string>;
  stagedBy: Map<string, string[]>;
}

let cacheInfo: CacheInfo | null = null;
let cacheUp = false;
const claimLock = new Mutex();

const store = new Store(dataDir);
let fixtureSets: Record<string, string[]> = {};
/** Layer metadata from the queue's configured fixture manifest. */
let fixtureManifest = new Map<string, ExpectedLayer>();

async function loadFixtureManifest(dir: string): Promise<Map<string, ExpectedLayer>> {
  const out = new Map<string, ExpectedLayer>();
  try {
    const raw = await readFile(join(dir, 'manifest.json'), 'utf8');
    const parsed = JSON.parse(raw) as {
      layers?: Array<{ key?: unknown; size?: unknown; checksum?: unknown }>;
    };
    for (const layer of parsed.layers ?? []) {
      if (typeof layer.key !== 'string' || typeof layer.checksum !== 'string') continue;
      out.set(layer.key, {
        key: layer.key,
        size: typeof layer.size === 'number' ? layer.size : 0,
        checksum: layer.checksum,
      });
    }
  } catch {
    /* no manifest: only pure-key requests are possible */
  }
  return out;
}

/**
 * The checksum every layer of a request must have, per the configured
 * manifest. Keys without a fixture have deterministic synthetic content, whose
 * expectation both queue and workers derive identically.
 */
function expectedChecksumsFor(keys: string[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (const key of keys) {
    const known = fixtureManifest.get(key);
    out[key] = known ? known.checksum : syntheticExpected(key).checksum;
  }
  return out;
}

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
    attempts: req.attempts,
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
      keys: new Map(
        usage.layers.map((l) => [
          l.key,
          {
            size: l.size,
            checksum: l.checksum,
            expectedChecksum: typeof l.expectedChecksum === 'string' ? l.expectedChecksum : null,
          },
        ]),
      ),
      groups: new Set(usage.groups),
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

async function cacheRelease(requestId: string): Promise<boolean> {
  try {
    await remoteJson(
      `${cacheUrl}/groups/${encodeURIComponent(requestId)}/release`,
      { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' },
      1200,
    );
    return true;
  } catch {
    return false;
  }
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
    expectedChecksums: Record<string, string>;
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

    // A cached layer only counts as prepared content if it matches the queue's
    // configured manifest. Anything else is a (possibly old, possibly staged by
    // another request) wrong blob that must not satisfy this request.
    const expectedFor = (r: RequestRecord): Record<string, string> => expectedChecksumsFor(r.keys);
    const validCached = (key: string, expectedChecksums: Record<string, string>): boolean => {
      const meta = usage.keys.get(key);
      if (!meta) return false;
      const expected = expectedChecksums[key];
      if (!expected) return true;
      const reference = meta.expectedChecksum ?? meta.checksum;
      return reference === expected && meta.checksum === expected;
    };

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

    // Workers that keep failing on a request (e.g. their fixture is missing or
    // holds different bytes) are skipped for a cooldown so a healthy worker can
    // take over without the request being re-submitted.
    const nowMs = Date.now();
    const recentlyFailed = (req: RequestRecord, worker: string): boolean => {
      const entry = req.workerBlocks?.[worker];
      return Boolean(entry && entry.until > nowMs);
    };

    // Fairness / deadlock guard.
    //
    // A pending request can hold *partial* slots when its previous worker died
    // after writing some layers. Such a request is only stranded if a later
    // admission consumes the leaves it still needs. The invariant we keep is:
    // every pending partial holder's remaining need stays <= free slots.
    // (It holds when the lease expires, and admissions are the only thing that
    // shrinks free, so guarding admissions keeps it forever.)
    const need = (r: RequestRecord) => {
      const expected = expectedFor(r);
      return r.keys.filter((k) => !validCached(k, expected)).length;
    };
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
    let skippedWorkers = 0;

    for (const req of targetId ? pending.filter((r) => r.id === targetId) : pending) {
      const expected = expectedFor(req);
      if (recentlyFailed(req, workerId)) {
        skippedWorkers += 1;
        continue;
      }
      // Missing = not in the cache at all, or present with the wrong content
      // (an old/wrong staging that replacement must overwrite, not reuse).
      const missingKeys = req.keys.filter((k) => !validCached(k, expected));
      const newKeys = missingKeys.filter((k) => !occupied.has(k));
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

      const granted = await store.mutate((draft) => {
        const live = draft.requests[req.id];
        if (!live || live.state !== 'pending') return null;
        live.state = 'preparing';
        live.claim = { owner: workerId, token, expiresAt, attempt };
        live.attempts = attempt;
        live.error = null;
        // Fresh worker for this request: drop any stale progress from a
        // predecessor that pointed at non-matching bytes.
        live.prepared = {};
        for (const key of live.keys) {
          const meta = usage.keys.get(key);
          if (validCached(key, expected)) {
            live.prepared[key] = { size: meta!.size, checksum: meta!.checksum };
          }
        }
        live.updatedAt = new Date(now).toISOString();
        pushHistory(live, 'claimed', { workerId, attempt, resumed: Object.keys(live.prepared).length });
        return {
          id: live.id,
          keys: [...live.keys],
          preparedKeys: live.keys.filter((k) => Boolean(live.prepared[k])),
          prepareMs: live.prepareMs,
          state: live.state,
          expectedChecksums: expected,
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

      const todo = granted.keys.filter((k) => !validCached(k, expected));
      for (const key of granted.keys) occupied.add(key);
      free = Math.max(0, usage.capacity - occupied.size);

      return {
        claim: { token, workerId, attempt, expiresAt, leaseMs, serverNow: Date.now() },
        request: granted,
        todo,
        capacity: capacitySnapshot(),
      };
    }

    const reason =
      pending.length === 0 ? 'no_pending' : skippedWorkers > 0 ? 'worker_cooldown' : 'capacity';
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

    if (parts.length === 3 && action === 'abandon' && method === 'POST') {
      // A worker that cannot supply the configured bytes (missing fixture or
      // mismatched local content) stands down at once instead of holding the
      // lease until expiry or publishing a substitute.
      const body = await readJson<{ token?: string; reason?: string; key?: string }>(req);
      const token = String(body.token ?? '');
      const reason = typeof body.reason === 'string' && body.reason ? body.reason : 'worker_failed';
      const record = await store.mutate((draft) => {
        const live = findRequest(draft, id);
        try {
          assertActiveClaim(live, token, now);
        } catch {
          return null;
        }
        const claimOwner = live.claim!.owner;
        const until = Date.now() + MISMATCH_COOLDOWN_MS;
        live.workerBlocks ??= {};
        live.workerBlocks[claimOwner] = { until, reason };
        live.state = 'pending';
        live.claim = null;
        live.error = reason;
        live.prepared = {};
        live.updatedAt = new Date().toISOString();
        pushHistory(live, 'worker_abandoned', {
          workerId: claimOwner,
          reason,
          key: typeof body.key === 'string' ? body.key : null,
          cooldownMs: MISMATCH_COOLDOWN_MS,
        });
        return live;
      });
      if (!record) {
        throw new HttpError(409, 'stale_claim', 'this worker no longer holds the lease');
      }
      jsonLog('queue', 'worker_abandoned', { id, reason });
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

  const expectedChecksums = expectedChecksumsFor(pre.keys);
  try {
    await remoteJson(
      `${cacheUrl}/groups/${encodeURIComponent(id)}/finalize`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ keys: pre.keys, expectedChecksums }),
      },
      2500,
    );
  } catch (err) {
    if (err instanceof RemoteError) {
      if (err.status === 409) {
        throw new HttpError(409, 'layers_missing', 'cache refused to publish the group', {
          detail: err.body,
        });
      }
      throw new HttpError(502, 'cache_rejected', err.message);
    }
    throw new HttpError(503, 'cache_unavailable', 'cache service unreachable during finalize', {
      retryable: true,
    });
  }

  let claimLost: HttpError | null = null;
  const updated = await store.mutate((draft) => {
    const live = findRequest(draft, id);
    // A cancellation or lease takeover may have raced with the cache call.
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
    live.error = null;
    for (const key of live.keys) {
      live.prepared[key] ??= { size: 0, checksum: '' };
    }
    pushHistory(live, 'finalized', { cacheEpoch: live.cacheEpoch });
    return live;
  });

  if (!updated) {
    // The cache committed the group, but the claim changed while it did.
    // Undo the commit only when nobody else is delivering this request:
    //   - revoked / back to pending: release so it cannot stay readable;
    //   - now ready: another worker already delivered it, keep the group;
    //   - preparing under a newer claim: that worker's finalize will confirm
    //     the identical content, so deleting the group would only hurt.
    const live = store.snapshot().requests[id];
    if (!live || live.state === 'pending' || live.state === 'cancelling' || live.state === 'cancelled') {
      await cacheRelease(id);
    }
    throw claimLost ?? new HttpError(409, 'stale_claim', 'lease lost during finalize');
  }

  jsonLog('queue', 'request_ready', { id, layers: updated.keys.length });
  sendJson(res, 200, { ok: true, request: view(updated) });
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
  if (changed && reachable) void reconcileOnce();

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

let reconciling = false;

async function reconcileOnce(): Promise<void> {
  if (reconciling) return;
  reconciling = true;
  try {
    await expireLeases();
    const usage = await fetchUsage();
    if (!usage) return;

    const state = store.snapshot();

    // A ready request whose cache group vanished (e.g. cache data wiped) must
    // be rebuilt before builds can read it again.
    const lost = Object.values(state.requests).filter(
      (r) => r.state === 'ready' && !usage.groups.has(r.id),
    );
    if (lost.length > 0) {
      await store.mutate((draft) => {
        for (const candidate of lost) {
          const live = draft.requests[candidate.id];
          if (live?.state !== 'ready') continue;
          live.state = 'pending';
          live.claim = null;
          live.readyAt = null;
          live.prepared = {};
          live.error = 'cache_group_lost';
          live.updatedAt = new Date().toISOString();
          pushHistory(live, 'cache_group_lost');
        }
      });
    }

    // Finish revocations, including any that were accepted while the cache
    // was unreachable.
    for (const req of Object.values(state.requests)) {
      if (req.state !== 'cancelling') continue;
      const released = await cacheRelease(req.id);
      if (!released) continue;
      await store.mutate((draft) => {
        const live = draft.requests[req.id];
        if (live?.state !== 'cancelling') return;
        live.state = 'cancelled';
        live.cancelledAt = new Date().toISOString();
        live.updatedAt = live.cancelledAt;
        live.claim = null;
        pushHistory(live, 'cancelled');
      });
      jsonLog('queue', 'request_cancelled', { id: req.id });
    }

    // Clean up any layer a worker managed to stage *after* its request was
    // cancelled: release is idempotent and only deletes unreferenced layers.
    const cancelled = Object.values(state.requests).filter((r) => r.state === 'cancelled');
    if (cancelled.length > 0) {
      const fresh = await fetchUsage();
      if (fresh) {
        for (const req of cancelled) {
          const hasGroup = fresh.groups.has(req.id);
          const staged = [...fresh.stagedBy.values()].some((ids) => ids.includes(req.id));
          if (hasGroup || staged) await cacheRelease(req.id);
        }
      }
    }
  } catch (err) {
    jsonLog('queue', 'reconcile_error', {
      message: err instanceof Error ? err.message : String(err),
    });
  } finally {
    reconciling = false;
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
  fixtureManifest = await loadFixtureManifest(fixtureDir);
  await ensureDir(dataDir);
  await store.load();
  server.listen(port, host, () => {
    jsonLog('queue', 'listening', {
      host,
      port,
      dataDir,
      cacheUrl,
      fixtureSets: Object.keys(fixtureSets),
      manifestLayers: fixtureManifest.size,
    });
  });
  setInterval(() => {
    void reconcileOnce();
  }, 400).unref();
  void reconcileOnce();
}

main().catch((err) => {
  jsonLog('queue', 'fatal', { message: err instanceof Error ? err.message : String(err) });
  process.exit(1);
});

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
function shutdown(): void {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}
