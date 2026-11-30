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
  CacheTimelineResponse,
  CacheUsage,
  CreateRequestInput,
  HistoryEntry,
  LayerView,
  MergedTimelineEntry,
  OperationCorrelation,
  OperationStatus,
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
  timelineGaps,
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
/** Max diagnostic-timeline entries kept per request on this side. */
const timelineRetention = Math.max(1, argNumber(args, 'timeline-retention', 50));
const maxLayers = 64;

interface CacheInfo {
  at: number;
  epoch: string;
  capacity: number;
  slotsUsed: number;
  keys: Map<string, { size: number; checksum: string }>;
  groups: Set<string>;
  stagedBy: Map<string, string[]>;
}

let cacheInfo: CacheInfo | null = null;
let cacheUp = false;
const claimLock = new Mutex();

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

/**
 * Append to the request's diagnostic timeline and enforce this side's
 * retention. Sequence numbers keep increasing across pruning, so the merged
 * view can mark exactly where entries are missing.
 */
function pushTimeline(
  req: RequestRecord,
  type: string,
  meta: {
    attempt?: number | null;
    workerId?: string | null;
    opId?: string | null;
    key?: string | null;
    detail?: Record<string, unknown>;
  } = {},
): void {
  req.timelineSeq += 1;
  req.timeline.push({
    seq: req.timelineSeq,
    at: new Date().toISOString(),
    type,
    attempt: meta.attempt ?? null,
    workerId: meta.workerId ?? null,
    opId: meta.opId ?? null,
    key: meta.key ?? null,
    ...(meta.detail ? { detail: meta.detail } : {}),
  });
  if (req.timeline.length > timelineRetention) {
    const excess = req.timeline.length - timelineRetention;
    req.timeline.splice(0, excess);
    req.timelinePruned += excess;
  }
}

/** Queue-side entries that acknowledge a cache-side effect. */
const QUEUE_ACK_TYPES = new Set([
  'progress_ack',
  'finalize_ack',
  'cancel_release_ack',
  'finalize_rollback',
]);

function hasAck(req: RequestRecord, type: string, opId: string): boolean {
  return req.timeline.some((e) => e.type === type && e.opId === opId);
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

async function cacheRelease(requestId: string, opId?: string | null): Promise<boolean> {
  try {
    await remoteJson(
      `${cacheUrl}/groups/${encodeURIComponent(requestId)}/release`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(opId ? { opId } : {}),
      },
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
        const previousAttempt = req.claim.attempt;
        req.state = 'pending';
        req.claim = null;
        req.error = 'lease_expired';
        req.updatedAt = new Date().toISOString();
        pushHistory(req, 'lease_expired', { previousWorker });
        pushTimeline(req, 'lease_expired', { attempt: previousAttempt, workerId: previousWorker });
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
        pushTimeline(live, 'claimed', {
          workerId,
          attempt,
          detail: { resumed: Object.keys(live.prepared).length },
        });
        // Layers already in the cache (shared with another build, or staged
        // by a previous claimer) are reused by this claim: record the hit so
        // it is attributed to this request and claim attempt.
        const reused = live.keys.filter((k) => usage.keys.has(k));
        if (reused.length > 0) {
          pushTimeline(live, 'cache_reused', { workerId, attempt, detail: { keys: reused } });
        }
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
          timeline: [],
          timelineSeq: 0,
          timelinePruned: 0,
          releaseOpId: null,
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
        opId?: string;
      }>(req);
      const token = String(body.token ?? '');
      const leaseMs = clampLease(body.leaseMs);
      const opId = typeof body.opId === 'string' && body.opId ? body.opId : null;
      const reported = (body.layers ?? [])
        .map((l) => ({
          key: String(l.key ?? ''),
          size: typeof l.size === 'number' ? l.size : 0,
          checksum: typeof l.checksum === 'string' ? l.checksum : '',
        }))
        .filter((l) => l.key);
      const outcome = await store.mutate((draft) => {
        const live = findRequest(draft, id);
        // A retried report (its first acknowledgement was lost) replays the
        // recorded state instead of recording a second acknowledgment.
        if (opId && hasAck(live, 'progress_ack', opId)) {
          return { replayed: true as const, live };
        }
        assertActiveClaim(live, token, now);
        for (const layer of reported) {
          if (!live.keys.includes(layer.key)) continue;
          live.prepared[layer.key] = { size: layer.size, checksum: layer.checksum };
        }
        live.claim!.expiresAt = Date.now() + leaseMs;
        live.updatedAt = new Date().toISOString();
        const accepted = reported.filter((l) => live.keys.includes(l.key));
        if (accepted.length > 0) {
          pushTimeline(live, 'progress_ack', {
            attempt: live.claim!.attempt,
            workerId: live.claim!.owner,
            opId,
            key: accepted[0].key,
            detail: {
              layers: accepted.map((l) => l.key),
              size: accepted[0].size,
              checksum: accepted[0].checksum,
            },
          });
        }
        return { replayed: false as const, live };
      });
      return sendJson(res, 200, { ok: true, replayed: outcome.replayed, request: view(outcome.live) });
    }

    if (parts.length === 3 && action === 'finalize' && method === 'POST') {
      const body = await readJson<{ token?: string; opId?: string }>(req);
      const token = String(body.token ?? '');
      const opId = typeof body.opId === 'string' && body.opId ? body.opId : null;
      return finalizeRequest(id, token, opId, res);
    }

    if (parts.length === 3 && action === 'timeline' && method === 'GET') {
      return requestTimeline(id, res);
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

async function finalizeRequest(
  id: string,
  token: string,
  opId: string | null,
  res: ServerResponse,
): Promise<void> {
  // Validate before touching the cache; only the current lease holder may try.
  const pre = store.snapshot().requests[id];
  if (!pre) throw new HttpError(404, 'request_not_found', `request ${id} not found`);
  if (opId && hasAck(pre, 'finalize_ack', opId)) {
    // This finalize already landed; the caller just never received the
    // acknowledgement. Replay the recorded outcome.
    return sendJson(res, 200, { ok: true, replayed: true, request: view(pre) });
  }
  assertActiveClaim(pre, token, Date.now());
  const attempt = pre.claim!.attempt;
  const workerId = pre.claim!.owner;

  try {
    await remoteJson(
      `${cacheUrl}/groups/${encodeURIComponent(id)}/finalize`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        // The opId travels with the operation so the cache records its effect
        // under the same idempotency key the queue records its ack under.
        body: JSON.stringify({ keys: pre.keys, ...(opId ? { opId } : {}), attempt, workerId }),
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

  let claimLost: HttpError | null = null;
  const updated = await store.mutate((draft) => {
    const live = findRequest(draft, id);
    // A concurrent retry with the same opId may have landed first.
    if (opId && hasAck(live, 'finalize_ack', opId)) {
      return { replayed: true as const, live };
    }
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
    pushTimeline(live, 'finalize_ack', {
      attempt,
      workerId,
      opId,
      detail: { cacheEpoch: live.cacheEpoch },
    });
    return { replayed: false as const, live };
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
      const rollbackOpId = `rollback:${opId ?? randomUUID()}`;
      const released = await cacheRelease(id, rollbackOpId);
      if (released) {
        await store.mutate((draft) => {
          const cur = draft.requests[id];
          if (!cur) return;
          pushTimeline(cur, 'finalize_rollback', {
            opId: rollbackOpId,
            detail: { finalizeOpId: opId },
          });
        });
      }
    }
    throw claimLost ?? new HttpError(409, 'stale_claim', 'lease lost during finalize');
  }

  if (updated.replayed) {
    return sendJson(res, 200, { ok: true, replayed: true, request: view(updated.live) });
  }
  jsonLog('queue', 'request_ready', { id, layers: updated.live.keys.length });
  sendJson(res, 200, { ok: true, request: view(updated.live) });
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
    // One idempotency key for the whole cancellation: every release call for
    // it (now, after a restart, in the reconciler) replays the same effect.
    live.releaseOpId ??= `rel-${id}-${randomUUID().slice(0, 8)}`;
    pushHistory(live, 'cancel_requested');
    pushTimeline(live, 'cancel_requested', { detail: { releaseOpId: live.releaseOpId } });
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
// Diagnostic timeline
// ---------------------------------------------------------------------------

/**
 * Merged per-request view: this side's persisted claims/acknowledgments plus
 * the cache side's persisted effects, correlated by operation id. Works with
 * the cache offline — queue-acknowledged records are still returned, marked
 * as not cross-checkable right now.
 */
async function requestTimeline(id: string, res: ServerResponse): Promise<void> {
  const state = store.snapshot();
  const record = state.requests[id];
  if (!record) throw new HttpError(404, 'request_not_found', `request ${id} not found`);

  let cacheSide: CacheTimelineResponse | null = null;
  try {
    cacheSide = await remoteJson<CacheTimelineResponse>(
      `${cacheUrl}/timeline/${encodeURIComponent(id)}`,
      {},
      1200,
    );
  } catch {
    cacheSide = null;
  }

  const queueEntries = record.timeline;
  const cacheEntries = cacheSide?.entries ?? [];
  const queuePruned = record.timelinePruned;
  const cachePruned = cacheSide?.pruned ?? 0;

  // Correlate operations by their shared idempotency key.
  const ops = new Map<string, OperationCorrelation>();
  const opFor = (opId: string): OperationCorrelation => {
    let op = ops.get(opId);
    if (!op) {
      op = { opId, attempt: null, key: null, queue: null, cache: null, status: 'confirmed' };
      ops.set(opId, op);
    }
    return op;
  };
  for (const e of queueEntries) {
    if (!e.opId || !QUEUE_ACK_TYPES.has(e.type)) continue;
    const op = opFor(e.opId);
    op.queue = { seq: e.seq, at: e.at, type: e.type };
    op.attempt ??= e.attempt;
    op.key ??= e.key;
  }
  for (const e of cacheEntries) {
    if (!e.opId) continue;
    const op = opFor(e.opId);
    op.cache = { seq: e.seq, at: e.at, type: e.type };
    op.attempt ??= e.attempt;
    op.key ??= e.key;
  }
  for (const op of ops.values()) {
    if (op.queue && op.cache) op.status = 'confirmed';
    else if (op.cache) op.status = queuePruned > 0 ? 'cache_only_queue_pruned' : 'cache_effect_only';
    else if (!cacheSide) op.status = 'ack_only_unverified';
    else op.status = cachePruned > 0 ? 'ack_only_cache_pruned' : 'ack_only_missing';
  }
  const statusOf = new Map([...ops.values()].map((o) => [o.opId, o.status] as const));

  const toMerged = (source: 'queue' | 'cache') => (e: (typeof queueEntries)[number]): MergedTimelineEntry => ({
    source,
    seq: e.seq,
    at: e.at,
    type: e.type,
    attempt: e.attempt,
    workerId: e.workerId,
    opId: e.opId,
    key: e.key,
    ...(e.detail ? { detail: e.detail } : {}),
    correlation: e.opId ? statusOf.get(e.opId) ?? null : null,
  });
  const entries: MergedTimelineEntry[] = [
    ...queueEntries.map(toMerged('queue')),
    ...cacheEntries.map(toMerged('cache')),
  ].sort((a, b) => {
    const byTime = a.at.localeCompare(b.at);
    if (byTime !== 0) return byTime;
    if (a.source !== b.source) return a.source === 'cache' ? -1 : 1;
    return a.seq - b.seq;
  });

  const unverifiedCacheRecords = cacheSide
    ? []
    : queueEntries
        .filter((e) => e.opId && QUEUE_ACK_TYPES.has(e.type))
        .map((e) => ({ opId: e.opId, key: e.key, type: e.type, seq: e.seq }));

  sendJson(res, 200, {
    requestId: id,
    state: record.state,
    generatedAt: new Date().toISOString(),
    cache: { reachable: cacheSide !== null, epoch: cacheSide?.epoch ?? null, url: cacheUrl },
    retention: { queue: timelineRetention, cache: cacheSide?.retention ?? null },
    pruned: { queue: queuePruned, cache: cacheSide ? cacheSide.pruned : null },
    gaps: {
      queue: timelineGaps(queueEntries.map((e) => e.seq)),
      cache: cacheSide ? cacheSide.gaps : null,
    },
    entries,
    operations: [...ops.values()].sort(
      (a, b) => (a.queue?.seq ?? a.cache?.seq ?? 0) - (b.queue?.seq ?? b.cache?.seq ?? 0),
    ),
    unverifiedCacheRecords,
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
          pushTimeline(live, 'cache_group_lost');
        }
      });
    }

    // Finish revocations, including any that were accepted while the cache
    // was unreachable.
    for (const req of Object.values(state.requests)) {
      if (req.state !== 'cancelling') continue;
      const released = await cacheRelease(req.id, req.releaseOpId);
      if (!released) continue;
      await store.mutate((draft) => {
        const live = draft.requests[req.id];
        if (live?.state !== 'cancelling') return;
        live.state = 'cancelled';
        live.cancelledAt = new Date().toISOString();
        live.updatedAt = live.cancelledAt;
        live.claim = null;
        pushHistory(live, 'cancelled');
        pushTimeline(live, 'cancel_release_ack', { opId: live.releaseOpId });
        pushTimeline(live, 'cancelled');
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
          if (hasGroup || staged) await cacheRelease(req.id, req.releaseOpId);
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
