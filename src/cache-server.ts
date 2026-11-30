/**
 * Cache service.
 *
 * Slots are fixed (`--capacity`). A layer write takes its slot immediately,
 * keyed globally, so equal layers are shared rather than duplicated.
 *
 * Reads of a *group* are all-or-nothing: layers can be staged by workers at
 * any time, but a group's manifest, and hence the whole group, only becomes
 * readable after the queue calls `finalize`. Before that, the group endpoint
 * answers 409 and no member layer is exposed, so a build can never read a
 * half-prepared group.
 *
 * Revocation (`release`) drops the group and deletes only layers no other
 * group or staging request still references; shared layers keep serving other
 * builds.
 *
 * All state is persisted under `--data-dir`, so the service can be killed and
 * restarted independently of the queue and workers.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Mutex } from './lib/mutex';
import type { CacheTimelineEntry, CacheTimelineType, CacheUsage } from './lib/types';
import {
  argNumber,
  argValue,
  atomicWriteJson,
  decodeSegment,
  ensureDir,
  HttpError,
  jsonLog,
  parseArgs,
  readJson,
  readRaw,
  sendError,
  sendJson,
  sha256,
  timelineGaps,
} from './lib/util';

interface StoredLayer {
  key: string;
  data: string; // base64
  size: number;
  checksum: string;
  epoch: string;
  createdAt: string;
}

interface GroupRecord {
  keys: string[];
  epoch: string;
  committedAt: string;
}

/** A previously applied operation, replayable after a lost response. */
interface CacheOpRecord {
  opId: string;
  requestId: string;
  /** Timeline sequence of the effect this operation recorded. */
  seq: number;
  type: CacheTimelineType;
  /** The exact success body to return on a retry. */
  result: Record<string, unknown>;
}

interface CacheState {
  version: 1;
  capacity: number;
  epoch: string;
  slots: Record<string, StoredLayer>;
  groups: Record<string, GroupRecord>;
  /** requestId -> keys staged by that request but not yet finalized. */
  staging: Record<string, { keys: string[] }>;
  /**
   * Per-request diagnostic timeline of the effects this service actually
   * applied (staging, sharing, publishing, release). Persisted so the
   * effects stay traceable across restarts — even when the response that
   * acknowledged them was lost on the wire.
   */
  timeline: Record<string, CacheTimelineEntry[]>;
  /** Last handed-out timeline sequence per request (survives pruning). */
  timelineSeq: Record<string, number>;
  /** How many timeline entries retention has pruned per request. */
  timelinePruned: Record<string, number>;
  /** Applied operations by idempotency key (`opId`). */
  ops: Record<string, CacheOpRecord>;
}

const args = parseArgs();
const dataDir = argValue(args, 'data-dir', join(process.cwd(), '.data', 'cache'));
const port = argNumber(args, 'port', 7100);
const host = argValue(args, 'host', '127.0.0.1');
const capacity = argNumber(args, 'capacity', 8);
/** Max timeline entries kept per request on this side. */
const timelineRetention = Math.max(1, argNumber(args, 'timeline-retention', 50));
/** Test-only: enables /fault/inject to drop responses after persisting. */
const faultInjection = argValue(args, 'fault-injection', 'false') === 'true';

const stateFile = join(dataDir, 'cache-state.json');
const lock = new Mutex();
let state: CacheState;

function newEpoch(): string {
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

async function load(): Promise<void> {
  await ensureDir(dataDir);
  try {
    const parsed = JSON.parse(await readFile(stateFile, 'utf8')) as CacheState;
    if (parsed.version !== 1) throw new Error('unsupported cache snapshot');
    state = parsed;
    // Backfill fields introduced after the snapshot was written.
    state.timeline ??= {};
    state.timelineSeq ??= {};
    state.timelinePruned ??= {};
    state.ops ??= {};
    jsonLog('cache', 'state_loaded', {
      slots: Object.keys(state.slots).length,
      groups: Object.keys(state.groups).length,
      staging: Object.keys(state.staging).length,
      timelineRequests: Object.keys(state.timeline).length,
    });
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
    state = {
      version: 1,
      capacity,
      epoch: '',
      slots: {},
      groups: {},
      staging: {},
      timeline: {},
      timelineSeq: {},
      timelinePruned: {},
      ops: {},
    };
  }
  state.capacity = capacity;
  state.epoch = newEpoch();
  // Staging survives restarts on purpose: layers already in slots stay
  // attributed to their request, so a later revocation can still free them.
  await persist();
  jsonLog('cache', 'started', {
    epoch: state.epoch,
    capacity,
    timelineRetention,
    slotsUsed: Object.keys(state.slots).length,
    groups: Object.keys(state.groups).length,
  });
}

async function persist(): Promise<void> {
  await atomicWriteJson(stateFile, state);
}

/**
 * Append an applied effect to the request's timeline and enforce retention.
 * The sequence number keeps increasing across pruning, so consumers can see
 * exactly where entries are missing.
 */
function recordEffect(
  requestId: string,
  type: CacheTimelineType,
  meta: {
    attempt: number | null;
    workerId: string | null;
    opId: string | null;
    key?: string | null;
    detail?: Record<string, unknown>;
  },
): CacheTimelineEntry {
  const seq = (state.timelineSeq[requestId] ?? 0) + 1;
  state.timelineSeq[requestId] = seq;
  const entry: CacheTimelineEntry = {
    seq,
    at: new Date().toISOString(),
    type,
    requestId,
    attempt: meta.attempt,
    workerId: meta.workerId,
    opId: meta.opId,
    key: meta.key ?? null,
    ...(meta.detail ? { detail: meta.detail } : {}),
  };
  const list = (state.timeline[requestId] ??= []);
  list.push(entry);
  const excess = list.length - timelineRetention;
  if (excess > 0) {
    const removed = list.splice(0, excess);
    state.timelinePruned[requestId] = (state.timelinePruned[requestId] ?? 0) + removed.length;
    // Operation records whose effect was pruned can no longer be replayed or
    // cross-checked; drop them with the same cut.
    const maxRemovedSeq = removed[removed.length - 1].seq;
    for (const [opId, op] of Object.entries(state.ops)) {
      if (op.requestId === requestId && op.seq <= maxRemovedSeq) delete state.ops[opId];
    }
  }
  return entry;
}

/** Look up a previously applied operation by its idempotency key. */
function replayOp(opId: string | null): CacheOpRecord | null {
  if (!opId) return null;
  return state.ops[opId] ?? null;
}

function rememberOp(requestId: string, entry: CacheTimelineEntry, result: Record<string, unknown>): void {
  if (!entry.opId) return;
  state.ops[entry.opId] = {
    opId: entry.opId,
    requestId,
    seq: entry.seq,
    type: entry.type,
    result,
  };
}

// ---------------------------------------------------------------------------
// Fault injection (test-only, requires --fault-injection)
// ---------------------------------------------------------------------------

interface DropRule {
  method: string;
  match: string;
  times: number;
}

const dropRules: DropRule[] = [];

/**
 * If a drop rule matches this request, consume it: the handler still runs and
 * persists, but the response is never sent (the socket is destroyed), so the
 * client observes a lost acknowledgement while the effect survives on disk.
 */
function consumeDrop(method: string, pathname: string): boolean {
  if (!faultInjection) return false;
  for (const rule of dropRules) {
    if (rule.times > 0 && rule.method === method && pathname.includes(rule.match)) {
      rule.times -= 1;
      return true;
    }
  }
  return false;
}

function stageKey(requestId: string, key: string): void {
  const entry = (state.staging[requestId] ??= { keys: [] });
  if (!entry.keys.includes(key)) entry.keys.push(key);
}

function isReferenced(key: string): boolean {
  for (const g of Object.values(state.groups)) if (g.keys.includes(key)) return true;
  for (const s of Object.values(state.staging)) if (s.keys.includes(key)) return true;
  return false;
}

function groupsReferencing(key: string): string[] {
  return Object.entries(state.groups)
    .filter(([, g]) => g.keys.includes(key))
    .map(([id]) => id);
}

function usage(): CacheUsage {
  return {
    capacity: state.capacity,
    slotsUsed: Object.keys(state.slots).length,
    slotsFree: Math.max(0, state.capacity - Object.keys(state.slots).length),
    epoch: state.epoch,
    layers: Object.keys(state.slots).map((key) => ({
      key,
      size: state.slots[key].size,
      checksum: state.slots[key].checksum,
      groups: groupsReferencing(key),
      stagedBy: Object.entries(state.staging)
        .filter(([, s]) => s.keys.includes(key))
        .map(([id]) => id),
    })),
    groups: Object.keys(state.groups),
  };
}

function manifestFor(requestId: string, group: GroupRecord) {
  return {
    requestId,
    epoch: group.epoch,
    committedAt: group.committedAt,
    layers: group.keys.map((key) => {
      const l = state.slots[key];
      return {
        key,
        size: l.size,
        checksum: l.checksum,
        epoch: l.epoch,
        createdAt: l.createdAt,
        downloadUrl: `/groups/${encodeURIComponent(requestId)}/layers/${encodeURIComponent(key)}`,
      };
    }),
  };
}

const server = createServer((req, res) => {
  let pathname = '/';
  try {
    pathname = new URL(req.url ?? '/', 'http://localhost').pathname;
  } catch {
    /* malformed URL: let the router produce the error */
  }
  if (consumeDrop(req.method ?? 'GET', pathname)) {
    // Swallow the response: the effect has been applied and persisted by the
    // handler, but the client sees a reset connection (a lost packet).
    res.writeHead = (() => res) as unknown as typeof res.writeHead;
    res.end = (() => {
      req.socket.destroy();
      return res;
    }) as unknown as typeof res.end;
  }
  route(req, res).catch((err) => {
    if (!(err instanceof HttpError)) {
      jsonLog('cache', 'error', {
        message: err instanceof Error ? err.message : String(err),
      });
    }
    sendError(res, err);
  });
});

async function route(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const parts = url.pathname.split('/').filter(Boolean);
  const method = req.method ?? 'GET';

  if (parts.length === 0) {
    return sendJson(res, 200, { service: 'cache', ok: true });
  }

  switch (parts[0]) {
    case 'health':
      return sendJson(res, 200, {
        ok: true,
        service: 'cache',
        epoch: state.epoch,
        capacity: state.capacity,
        slotsUsed: Object.keys(state.slots).length,
        groups: Object.keys(state.groups).length,
      });
    case 'usage':
      return sendJson(res, 200, usage());
    case 'layers':
      return handleLayer(parts.slice(1), url, method, req, res);
    case 'groups':
      return handleGroup(parts.slice(1), method, req, res);
    case 'timeline':
      if (parts.length === 2 && method === 'GET') {
        const requestId = decodeSegment(parts[1]);
        const entries = state.timeline[requestId] ?? [];
        return sendJson(res, 200, {
          requestId,
          epoch: state.epoch,
          retention: timelineRetention,
          kept: entries.length,
          pruned: state.timelinePruned[requestId] ?? 0,
          maxSeq: state.timelineSeq[requestId] ?? 0,
          entries,
          gaps: timelineGaps(entries.map((e) => e.seq)),
        });
      }
      break;
    case 'fault':
      if (!faultInjection) break;
      if (parts.length === 1 && method === 'GET') {
        return sendJson(res, 200, { drops: dropRules });
      }
      if (parts.length === 2 && parts[1] === 'inject' && method === 'POST') {
        const body = await readJson<{ drops?: Array<Partial<DropRule>> }>(req);
        dropRules.length = 0;
        for (const d of body.drops ?? []) {
          if (!d || typeof d.method !== 'string' || typeof d.match !== 'string') continue;
          const times = Math.max(0, Math.min(10, Math.floor(Number(d.times) || 0)));
          if (times > 0) dropRules.push({ method: d.method.toUpperCase(), match: d.match, times });
        }
        return sendJson(res, 200, { ok: true, drops: dropRules });
      }
      break;
    default:
      throw new HttpError(404, 'not_found', `unknown path ${url.pathname}`);
  }
  throw new HttpError(404, 'not_found', `unknown path ${url.pathname}`);
}

async function handleLayer(
  parts: string[],
  url: URL,
  method: string,
  req: IncomingMessage,
  res: ServerResponse,
): Promise<void> {
  if (parts.length === 0 && method === 'GET') {
    return sendJson(res, 200, {
      layers: Object.entries(state.slots).map(([key, l]) => ({
        key,
        size: l.size,
        checksum: l.checksum,
        groups: groupsReferencing(key),
        stagedBy: Object.entries(state.staging)
          .filter(([, s]) => s.keys.includes(key))
          .map(([id]) => id),
      })),
    });
  }

  if (parts.length === 1 && method === 'GET') {
    const key = decodeSegment(parts[0]);
    const l = state.slots[key];
    if (!l) throw new HttpError(404, 'layer_not_found', `layer ${key} not found`);
    // Only layers belonging to a finalized group are readable. Staged layers
    // stay invisible so no build can observe a partial group.
    if (groupsReferencing(key).length === 0) {
      throw new HttpError(409, 'layer_not_ready', `layer ${key} is not part of a finalized group`);
    }
    const body = Buffer.from(l.data, 'base64');
    res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'content-length': body.length,
      'x-layer-key': key,
      'x-layer-checksum': l.checksum,
      'x-cache-epoch': state.epoch,
      'cache-control': 'no-store',
    });
    res.end(body);
    return;
  }

  if (parts.length === 1 && (method === 'PUT' || method === 'POST')) {
    const key = decodeSegment(parts[0]);
    const requestId = url.searchParams.get('requestId') ?? req.headers['x-request-id'];
    const opId = url.searchParams.get('opId');
    const attemptParam = url.searchParams.get('attempt');
    const attemptNum = attemptParam === null ? NaN : Number(attemptParam);
    const attempt = Number.isInteger(attemptNum) ? attemptNum : null;
    const workerParam = url.searchParams.get('workerId');
    const workerId = workerParam && workerParam.length > 0 ? workerParam : null;
    const body = await readRaw(req, 32_000_000);
    const checksum = sha256(body);
    const attributedTo = typeof requestId === 'string' && requestId ? requestId : null;
    return lock.run(async () => {
      // Idempotent replay: this operation was applied and persisted earlier,
      // but its acknowledgement may never have reached the caller. Return the
      // recorded outcome; do not record a second effect.
      const previous = replayOp(opId);
      if (previous) {
        sendJson(res, 200, { ...previous.result, replayed: true });
        return;
      }
      let deduplicated = false;
      if (state.slots[key]) {
        if (state.slots[key].checksum !== checksum) {
          throw new HttpError(
            409,
            'layer_conflict',
            `layer ${key} already exists with different content`,
            { key, checksum: state.slots[key].checksum },
          );
        }
        deduplicated = true;
      } else {
        if (Object.keys(state.slots).length >= state.capacity) {
          throw new HttpError(409, 'cache_full', `cache is full (${state.capacity} slots)`, {
            capacity: state.capacity,
            slotsUsed: Object.keys(state.slots).length,
          });
        }
        state.slots[key] = {
          key,
          data: body.toString('base64'),
          size: body.length,
          checksum,
          epoch: state.epoch,
          createdAt: new Date().toISOString(),
        };
      }
      if (attributedTo) stageKey(attributedTo, key);
      const result = {
        ok: true,
        key,
        size: state.slots[key].size,
        checksum,
        epoch: state.slots[key].epoch,
        slotsUsed: Object.keys(state.slots).length,
        capacity: state.capacity,
        deduplicated,
      };
      if (attributedTo) {
        // A deduplicated write is still an effect worth diagnosing: the layer
        // was shared with whoever staged it first, attributed to *this*
        // request and claim attempt.
        const entry = recordEffect(attributedTo, deduplicated ? 'layer_shared' : 'layer_staged', {
          attempt,
          workerId,
          opId: opId || null,
          key,
          detail: { size: result.size, checksum, deduplicated },
        });
        rememberOp(attributedTo, entry, result);
      }
      await persist();
      if (!deduplicated) {
        jsonLog('cache', 'layer_staged', {
          key,
          requestId: requestId ?? null,
          slotsUsed: Object.keys(state.slots).length,
        });
      }
      sendJson(res, deduplicated ? 200 : 201, result);
    });
  }

  if (parts.length === 1 && method === 'DELETE') {
    const key = decodeSegment(parts[0]);
    return lock.run(async () => {
      if (isReferenced(key)) {
        throw new HttpError(409, 'layer_in_use', `layer ${key} is still referenced`, {
          key,
          groups: groupsReferencing(key),
        });
      }
      delete state.slots[key];
      await persist();
      sendJson(res, 200, { ok: true, key, deleted: true, slotsUsed: Object.keys(state.slots).length });
    });
  }

  throw new HttpError(404, 'not_found', `${method} not supported on /layers`);
}

async function handleGroup(
  parts: string[],
  method: string,
  req: IncomingMessage,
  res: ServerResponse,
): Promise<void> {
  const requestId = parts.length >= 1 ? decodeSegment(parts[0]) : '';
  const action = parts[1];

  if (parts.length === 1 && method === 'GET') {
    const group = state.groups[requestId];
    if (!group) {
      throw new HttpError(409, 'group_incomplete', `group ${requestId} is not readable yet`);
    }
    return sendJson(res, 200, manifestFor(requestId, group));
  }

  // Group-scoped layer read: the only read path a build should use. It exists
  // only for a finalized group, so a half-prepared group exposes nothing.
  if (parts.length === 3 && parts[1] === 'layers' && method === 'GET') {
    const group = state.groups[requestId];
    if (!group) {
      throw new HttpError(409, 'group_incomplete', `group ${requestId} is not readable yet`);
    }
    const key = decodeSegment(parts[2]);
    if (!group.keys.includes(key)) {
      throw new HttpError(404, 'layer_not_in_group', `layer ${key} is not part of group ${requestId}`);
    }
    const l = state.slots[key];
    const body = Buffer.from(l.data, 'base64');
    res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'content-length': body.length,
      'x-layer-key': key,
      'x-layer-checksum': l.checksum,
      'x-cache-epoch': state.epoch,
      'cache-control': 'no-store',
    });
    res.end(body);
    return;
  }

  if (parts.length === 2 && action === 'finalize' && method === 'POST') {
    const body = await readJson<{ keys?: string[]; opId?: string; attempt?: number; workerId?: string }>(req);
    const keys = [...new Set((body.keys ?? []).map(String))];
    if (keys.length === 0) throw new HttpError(400, 'keys_required', 'keys must be non-empty');
    const opId = typeof body.opId === 'string' && body.opId ? body.opId : null;
    const attempt =
      typeof body.attempt === 'number' && Number.isInteger(body.attempt) ? body.attempt : null;
    const workerId = typeof body.workerId === 'string' && body.workerId ? body.workerId : null;
    return lock.run(async () => {
      const previous = replayOp(opId);
      if (previous) {
        sendJson(res, 200, { ...previous.result, replayed: true });
        return;
      }
      const missing = keys.filter((k) => !state.slots[k]);
      if (missing.length > 0) {
        throw new HttpError(409, 'layers_missing', 'every layer must exist before finalize', {
          missing,
        });
      }
      const existing = state.groups[requestId];
      state.groups[requestId] = {
        keys,
        epoch: existing?.epoch ?? state.epoch,
        committedAt: existing?.committedAt ?? new Date().toISOString(),
      };
      delete state.staging[requestId];
      const entry = recordEffect(requestId, 'group_published', {
        attempt,
        workerId,
        opId,
        detail: { keys, epoch: state.groups[requestId].epoch },
      });
      const result = {
        ok: true,
        requestId,
        keys,
        epoch: state.groups[requestId].epoch,
        slotsUsed: Object.keys(state.slots).length,
      };
      rememberOp(requestId, entry, result);
      await persist();
      jsonLog('cache', 'group_finalized', { requestId, keys });
      sendJson(res, 200, result);
    });
  }

  if (parts.length === 2 && action === 'release' && method === 'POST') {
    const body = await readJson<{ opId?: string }>(req);
    const opId = typeof body.opId === 'string' && body.opId ? body.opId : null;
    return lock.run(async () => {
      const previous = replayOp(opId);
      if (previous) {
        sendJson(res, 200, { ...previous.result, replayed: true });
        return;
      }
      const group = state.groups[requestId];
      const staged = state.staging[requestId];
      if (!group && !staged) {
        const result = {
          ok: true,
          requestId,
          released: false,
          alreadyAbsent: true,
          freed: [] as string[],
          shared: [] as string[],
        };
        // With an opId the caller wants this recorded once (so its own
        // acknowledgment has a counterpart); without one, stay silent so
        // repeated reconciliation sweeps do not spam the timeline.
        if (opId) {
          const entry = recordEffect(requestId, 'group_released', {
            attempt: null,
            workerId: null,
            opId,
            detail: { freed: [], shared: [], alreadyAbsent: true },
          });
          rememberOp(requestId, entry, result);
          await persist();
        }
        sendJson(res, 200, result);
        return;
      }
      const candidates = new Set<string>([...(group?.keys ?? []), ...(staged?.keys ?? [])]);
      delete state.groups[requestId];
      delete state.staging[requestId];
      const freed: string[] = [];
      const shared: string[] = [];
      for (const key of candidates) {
        if (isReferenced(key)) shared.push(key);
        else if (state.slots[key]) {
          delete state.slots[key];
          freed.push(key);
        }
      }
      const entry = recordEffect(requestId, 'group_released', {
        attempt: null,
        workerId: null,
        opId,
        detail: { freed, shared },
      });
      const result = {
        ok: true,
        requestId,
        released: true,
        freed,
        shared,
        slotsUsed: Object.keys(state.slots).length,
      };
      rememberOp(requestId, entry, result);
      await persist();
      jsonLog('cache', 'group_released', { requestId, freed, shared });
      sendJson(res, 200, result);
    });
  }

  if (parts.length === 1 && method === 'DELETE') {
    // Convenience alias for release without a body.
    const group = state.groups[requestId];
    if (!group) {
      throw new HttpError(404, 'group_not_found', `group ${requestId} not found`);
    }
    return lock.run(async () => {
      delete state.groups[requestId];
      await persist();
      sendJson(res, 200, { ok: true, requestId, released: true });
    });
  }

  throw new HttpError(404, 'not_found', `${method} not supported on /groups`);
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
function shutdown(): void {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1500).unref();
}

async function main(): Promise<void> {
  await load();
  server.listen(port, host, () => {
    jsonLog('cache', 'listening', { host, port, dataDir, capacity, epoch: state.epoch });
  });
}

main().catch((err) => {
  jsonLog('cache', 'fatal', { message: err instanceof Error ? err.message : String(err) });
  process.exit(1);
});
