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
import type { CacheUsage } from './lib/types';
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

interface PendingGroup {
  keys: string[];
  /** Lease token that owned the phase-1 finalize; required again to commit. */
  token: string;
  epoch: string;
  finalizedAt: string;
}

interface RegisteredLease {
  token: string;
  attempt: number;
  workerId: string;
  expiresAt: number;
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
   * Leases the queue has granted, registered here so every write/delivery can
   * be fenced against stale tokens after a takeover or revocation.
   */
  leases: Record<string, RegisteredLease>;
  /** Groups whose finalize succeeded but whose visibility commit is pending. */
  pendingGroups: Record<string, PendingGroup>;
  /**
   * Requests whose revocation was confirmed. A tombstone survives restarts so
   * a late write from a dead worker can never re-stage layers (or re-open the
   * group) after the release completed.
   */
  revokedRequests: Record<string, { at: string }>;
}

const args = parseArgs();
const dataDir = argValue(args, 'data-dir', join(process.cwd(), '.data', 'cache'));
const port = argNumber(args, 'port', 7100);
const host = argValue(args, 'host', '127.0.0.1');
const capacity = argNumber(args, 'capacity', 8);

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
    jsonLog('cache', 'state_loaded', {
      slots: Object.keys(state.slots).length,
      groups: Object.keys(state.groups).length,
      staging: Object.keys(state.staging).length,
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
      leases: {},
      pendingGroups: {},
      revokedRequests: {},
    };
  }
  state.capacity = capacity;
  state.epoch = newEpoch();
  // Forward-compatibility for snapshots written by older builds.
  state.leases ??= {};
  state.pendingGroups ??= {};
  state.revokedRequests ??= {};
  // Staging survives restarts on purpose: layers already in slots stay
  // attributed to their request, so a later revocation can still free them.
  await persist();
  jsonLog('cache', 'started', {
    epoch: state.epoch,
    capacity,
    slotsUsed: Object.keys(state.slots).length,
    groups: Object.keys(state.groups).length,
  });
}

async function persist(): Promise<void> {
  await atomicWriteJson(stateFile, state);
}

function stageKey(requestId: string, key: string): void {
  const entry = (state.staging[requestId] ??= { keys: [] });
  if (!entry.keys.includes(key)) entry.keys.push(key);
}

function isReferenced(key: string): boolean {
  for (const g of Object.values(state.groups)) if (g.keys.includes(key)) return true;
  for (const g of Object.values(state.pendingGroups)) if (g.keys.includes(key)) return true;
  for (const s of Object.values(state.staging)) if (s.keys.includes(key)) return true;
  return false;
}

/**
 * Fencing check shared by every mutating request-scoped call (writes,
 * finalize, commit). A write is only accepted on behalf of the exact lease
 * the queue last granted; a token from a taken-over lease, a revoked request
 * or an already-committed group is rejected and therefore can never re-take a
 * slot, change layer ownership or re-open a released group.
 *
 * A `pendingGroups` entry is a delivery that already passed phase 1 and is
 * waiting to be opened. If the cache restarted, in-memory lease state is gone
 * while the pending record survived on disk; the pending record's own token
 * then becomes the authority for completing (or retrying) that delivery.
 */
function assertLiveLease(requestId: string, token: unknown): RegisteredLease {
  if (typeof token !== 'string' || !token) {
    throw new HttpError(401, 'lease_token_required', 'a current claim token is required');
  }
  if (state.revokedRequests[requestId]) {
    throw new HttpError(409, 'claim_revoked', `request ${requestId} has been revoked`);
  }
  const pending = state.pendingGroups[requestId];
  if (pending) {
    // A pending group pins the delivery token that created it. The queue may
    // still register a *newer* lease after rolling that delivery back; the
    // newer lease then supersedes the stale pending token.
    if (pending.token === token) {
      return { token, attempt: 0, workerId: 'recovered-delivery', expiresAt: Number.POSITIVE_INFINITY };
    }
    const lease = state.leases[requestId];
    if (lease && lease.token === token) {
      return lease;
    }
    throw new HttpError(409, 'stale_claim', 'the finalizing lease no longer holds');
  }
  const lease = state.leases[requestId];
  if (!lease) {
    throw new HttpError(409, 'stale_claim', `no active lease registered for request ${requestId}`);
  }
  if (lease.token !== token) {
    throw new HttpError(409, 'stale_claim', 'this token no longer holds the lease');
  }
  return lease;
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
    pendingGroups: Object.keys(state.pendingGroups),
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
        pendingGroups: Object.keys(state.pendingGroups).length,
      });
    case 'usage':
      return sendJson(res, 200, usage());
    case 'layers':
      return handleLayer(parts.slice(1), url, method, req, res);
    case 'groups':
      return handleGroup(parts.slice(1), method, req, res);
    case 'leases':
      return handleLease(parts.slice(1), method, req, res);
    default:
      throw new HttpError(404, 'not_found', `unknown path ${url.pathname}`);
  }
}

/**
 * Queue -> cache lease registration. The queue is the only caller: every
 * granted claim is mirrored here before any worker write is accepted, so the
 * cache can fence stale tokens without consulting the queue per write.
 */
async function handleLease(
  parts: string[],
  method: string,
  req: IncomingMessage,
  res: ServerResponse,
): Promise<void> {
  if (parts.length !== 1 || (method !== 'POST' && method !== 'DELETE')) {
    throw new HttpError(404, 'not_found', `${method} not supported on /leases`);
  }
  const requestId = decodeSegment(parts[0]);
  if (method === 'DELETE') {
    const token = String(new URL(req.url ?? '/', 'http://localhost').searchParams.get('token') ?? '');
    return handleLeaseDelete(requestId, token, res);
  }
  const body = await readJson<{
    token?: string;
    attempt?: number;
    workerId?: string;
    expiresAt?: number;
  }>(req);
  const token = String(body.token ?? '');
  const attempt = Number(body.attempt);
  const expiresAt = Number(body.expiresAt);
  if (!token || !Number.isFinite(attempt) || !Number.isFinite(expiresAt)) {
    throw new HttpError(400, 'invalid_lease', 'token, attempt and expiresAt are required');
  }
  return lock.run(async () => {
    if (state.revokedRequests[requestId]) {
      throw new HttpError(409, 'claim_revoked', `request ${requestId} has been revoked`);
    }
    if (state.groups[requestId]) {
      throw new HttpError(409, 'group_finalized', `group ${requestId} is already delivered`);
    }
    const previous = state.leases[requestId];
    if (previous && previous.token !== token && attempt <= previous.attempt) {
      // A re-registration must move the fencing epoch forward.
      throw new HttpError(409, 'stale_claim', 'a newer lease is already registered');
    }
    state.leases[requestId] = {
      token,
      attempt,
      workerId: String(body.workerId ?? ''),
      expiresAt,
    };
    await persist();
    sendJson(res, 200, { ok: true, requestId, token, attempt, expiresAt });
  });
}

/** Drop a lease that was registered but never durably granted by the queue. */
async function handleLeaseDelete(requestId: string, token: string, res: ServerResponse): Promise<void> {
  return lock.run(async () => {
    const lease = state.leases[requestId];
    if (lease && lease.token === token) {
      delete state.leases[requestId];
      await persist();
    }
    sendJson(res, 200, { ok: true, requestId, withdrawn: Boolean(lease) });
  });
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
    const token = url.searchParams.get('token') ?? req.headers['x-claim-token'];
    const body = await readRaw(req, 32_000_000);
    const checksum = sha256(body);
    if (typeof requestId !== 'string' || !requestId) {
      throw new HttpError(400, 'request_id_required', 'writes must be attributed to a request');
    }
    return lock.run(async () => {
      // Fence first: a late write from a taken-over or revoked lease must not
      // take a slot, attach ownership or resurrect a released group.
      assertLiveLease(requestId, token);
      if (state.groups[requestId] || state.pendingGroups[requestId]) {
        throw new HttpError(409, 'group_finalized', `group ${requestId} is already delivered`);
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
      stageKey(requestId, key);
      await persist();
      if (!deduplicated) {
        jsonLog('cache', 'layer_staged', {
          key,
          requestId: requestId ?? null,
          slotsUsed: Object.keys(state.slots).length,
        });
      }
      sendJson(res, deduplicated ? 200 : 201, {
        ok: true,
        key,
        size: state.slots[key].size,
        checksum,
        epoch: state.slots[key].epoch,
        slotsUsed: Object.keys(state.slots).length,
        capacity: state.capacity,
        deduplicated,
      });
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
    const body = await readJson<{ keys?: string[]; token?: string }>(req);
    const keys = [...new Set((body.keys ?? []).map(String))];
    if (keys.length === 0) throw new HttpError(400, 'keys_required', 'keys must be non-empty');
    return lock.run(async () => {
      assertLiveLease(requestId, body.token);
      // Idempotent phase 1 for retries of the same lease.
      const already = state.pendingGroups[requestId];
      if (already && already.token === body.token) {
        return sendJson(res, 200, {
          ok: true,
          requestId,
          phase: 'finalized',
          keys: already.keys,
          epoch: already.epoch,
          slotsUsed: Object.keys(state.slots).length,
        });
      }
      if (state.groups[requestId]) {
        throw new HttpError(409, 'group_finalized', `group ${requestId} is already delivered`);
      }
      if (already) {
        // A previous lease's delivery was rolled back and a newer lease is
        // re-delivering the identical content. The lease fencing above proved
        // this token is current, so adopt it as the new pending delivery.
        const missing = keys.filter((k) => !state.slots[k]);
        if (missing.length > 0) {
          throw new HttpError(409, 'layers_missing', 'every layer must exist before finalize', {
            missing,
          });
        }
        state.pendingGroups[requestId] = {
          keys,
          token: body.token as string,
          epoch: state.epoch,
          finalizedAt: new Date().toISOString(),
        };
        delete state.staging[requestId];
        await persist();
        jsonLog('cache', 'group_finalized_replaced', { requestId, keys });
        sendJson(res, 200, {
          ok: true,
          requestId,
          phase: 'finalized',
          keys,
          epoch: state.epoch,
          slotsUsed: Object.keys(state.slots).length,
        });
        return;
      }
      const missing = keys.filter((k) => !state.slots[k]);
      if (missing.length > 0) {
        throw new HttpError(409, 'layers_missing', 'every layer must exist before finalize', {
          missing,
        });
      }
      const epoch = state.epoch;
      state.pendingGroups[requestId] = {
        keys,
        token: body.token as string,
        epoch,
        finalizedAt: new Date().toISOString(),
      };
      delete state.staging[requestId];
      await persist();
      jsonLog('cache', 'group_finalized_pending', { requestId, keys });
      sendJson(res, 200, {
        ok: true,
        requestId,
        phase: 'finalized',
        keys,
        epoch,
        slotsUsed: Object.keys(state.slots).length,
      });
    });
  }

  // Phase 2: make the group visible. The queue only calls this after the
  // durable delivery confirmation, so a build can never observe a group the
  // queue has not durably acknowledged. The same lease token that ran phase 1
  // must be presented; a takeover in between cannot open the old delivery.
  if (parts.length === 2 && action === 'commit' && method === 'POST') {
    const body = await readJson<{ token?: string }>(req);
    return lock.run(async () => {
      assertLiveLease(requestId, body.token);
      const existing = state.groups[requestId];
      if (existing) {
        return sendJson(res, 200, {
          ok: true,
          requestId,
          phase: 'committed',
          keys: existing.keys,
          epoch: existing.epoch,
          slotsUsed: Object.keys(state.slots).length,
        });
      }
      const pending = state.pendingGroups[requestId];
      if (!pending) {
        throw new HttpError(409, 'group_incomplete', 'finalize must run before commit');
      }
      if (pending.token !== body.token) {
        throw new HttpError(409, 'stale_claim', 'the finalizing lease no longer holds');
      }
      state.groups[requestId] = {
        keys: pending.keys,
        epoch: pending.epoch,
        committedAt: new Date().toISOString(),
      };
      delete state.pendingGroups[requestId];
      delete state.leases[requestId];
      await persist();
      jsonLog('cache', 'group_committed', { requestId, keys: pending.keys });
      sendJson(res, 200, {
        ok: true,
        requestId,
        phase: 'committed',
        keys: pending.keys,
        epoch: pending.epoch,
        slotsUsed: Object.keys(state.slots).length,
      });
    });
  }

  if (parts.length === 2 && action === 'release' && method === 'POST') {
    return lock.run(async () => {
      const group = state.groups[requestId];
      const staged = state.staging[requestId];
      const pending = state.pendingGroups[requestId];
      const reason = String(req.headers['x-release-reason'] ?? 'unspecified');
      // A delivery rollback is not a permanent revocation: the request goes
      // back to the queue for a new claimant, so it must remain re-claimable.
      // Only genuine cancellations plant the tombstone that fences all future
      // writes from any (including restarted-late) worker.
      const permanent = reason !== 'rollback-delivery';
      if (!group && !staged && !pending) {
        if (permanent) state.revokedRequests[requestId] ??= { at: new Date().toISOString() };
        delete state.leases[requestId];
        await persist();
        jsonLog('cache', 'release_noop', { requestId, reason });
        sendJson(res, 200, { ok: true, requestId, released: false, alreadyAbsent: true });
        return;
      }
      const candidates = new Set<string>([
        ...(group?.keys ?? []),
        ...(staged?.keys ?? []),
        ...(pending?.keys ?? []),
      ]);
      delete state.groups[requestId];
      delete state.staging[requestId];
      delete state.pendingGroups[requestId];
      delete state.leases[requestId];
      if (permanent) state.revokedRequests[requestId] = { at: new Date().toISOString() };
      const freed: string[] = [];
      const shared: string[] = [];
      for (const key of candidates) {
        if (isReferenced(key)) shared.push(key);
        else if (state.slots[key]) {
          delete state.slots[key];
          freed.push(key);
        }
      }
      await persist();
      jsonLog('cache', 'group_released', { requestId, freed, shared, reason });
      sendJson(res, 200, {
        ok: true,
        requestId,
        released: true,
        freed,
        shared,
        slotsUsed: Object.keys(state.slots).length,
      });
    });
  }

  if (parts.length === 1 && method === 'DELETE') {
    // Same semantics as POST /release (including the revocation tombstone).
    return lock.run(async () => {
      const group = state.groups[requestId];
      const staged = state.staging[requestId];
      const pending = state.pendingGroups[requestId];
      const candidates = new Set<string>([
        ...(group?.keys ?? []),
        ...(staged?.keys ?? []),
        ...(pending?.keys ?? []),
      ]);
      delete state.groups[requestId];
      delete state.staging[requestId];
      delete state.pendingGroups[requestId];
      delete state.leases[requestId];
      state.revokedRequests[requestId] = { at: new Date().toISOString() };
      const freed: string[] = [];
      for (const key of candidates) {
        if (!isReferenced(key) && state.slots[key]) {
          delete state.slots[key];
          freed.push(key);
        }
      }
      await persist();
      sendJson(res, 200, { ok: true, requestId, released: true, freed });
    });
  }

  throw new HttpError(404, 'not_found', `${method} not supported on /groups`);
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('uncaughtException', (err) => {
  jsonLog('cache', 'fatal', { kind: 'uncaughtException', message: err instanceof Error ? err.stack ?? err.message : String(err) });
  process.exit(1);
});
process.on('unhandledRejection', (err) => {
  jsonLog('cache', 'fatal', { kind: 'unhandledRejection', message: err instanceof Error ? err.stack ?? String(err) : String(err) });
  process.exit(1);
});
function shutdown(signal: string): void {
  jsonLog('cache', 'shutdown', { signal });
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
