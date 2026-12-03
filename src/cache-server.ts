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

interface CacheState {
  version: 1;
  capacity: number;
  epoch: string;
  slots: Record<string, StoredLayer>;
  groups: Record<string, GroupRecord>;
  /** requestId -> keys staged by that request but not yet finalized. */
  staging: Record<string, { keys: string[] }>;
  /**
   * Expected checksum per layer key, learned from the queue's configured
   * manifest (via writes and finalize). A staged layer whose bytes do not match
   * this expectation must never count as prepared or be published.
   */
  expectations: Record<string, string>;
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
      expectations: {},
    };
  }
  state.capacity = capacity;
  state.expectations ??= {};
  state.epoch = newEpoch();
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
      expectedChecksum: state.expectations[key] ?? null,
      groups: groupsReferencing(key),
      stagedBy: Object.entries(state.staging)
        .filter(([, s]) => s.keys.includes(key))
        .map(([id]) => id),
    })),
    groups: Object.keys(state.groups),
  };
}

/** Layers that are published as part of a finalized group. */
function isPublished(key: string): boolean {
  return groupsReferencing(key).length > 0;
}

/** The checksum the queue's configured manifest expects for a layer, if known. */
function expectedFor(key: string, fromBody?: Record<string, string>): string | undefined {
  return fromBody?.[key] ?? state.expectations[key];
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
        // The queue's configured manifest expectation, when known. Builds use
        // this to prove the delivered bytes are the configured ones, not merely
        // self-consistent with whatever the cache happens to hold.
        expectedChecksum: state.expectations[key] ?? null,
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
      });
    case 'usage':
      return sendJson(res, 200, usage());
    case 'layers':
      return handleLayer(parts.slice(1), url, method, req, res);
    case 'groups':
      return handleGroup(parts.slice(1), method, req, res);
    default:
      throw new HttpError(404, 'not_found', `unknown path ${url.pathname}`);
  }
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
    const expectedParam = url.searchParams.get('expectedChecksum');
    const body = await readRaw(req, 32_000_000);
    const checksum = sha256(body);
    return lock.run(async () => {
      // The queue's manifest expectation wins over a worker-supplied hint; a
      // supplied expectation is recorded so later writes are validated against
      // the same configured content.
      if (typeof expectedParam === 'string' && expectedParam) {
        const known = state.expectations[key];
        if (known && known !== expectedParam) {
          throw new HttpError(
            409,
            'expectation_conflict',
            `layer ${key} expectation conflicts with the configured manifest`,
            { key, expectedChecksum: known },
          );
        }
        state.expectations[key] = expectedParam;
      }
      const expected = state.expectations[key];
      if (expected && checksum !== expected) {
        throw new HttpError(
          409,
          'content_mismatch',
          `layer ${key} content does not match the configured manifest`,
          { key, expectedChecksum: expected, receivedChecksum: checksum },
        );
      }

      const existing = state.slots[key];
      if (existing && existing.checksum !== checksum) {
        if (isPublished(key)) {
          // Never mutate bytes a build may already be reading.
          throw new HttpError(
            409,
            'layer_conflict',
            `layer ${key} is published with different content`,
            { key, checksum: existing.checksum },
          );
        }
        // Unpublished wrong staging (e.g. from a worker missing its fixture) is
        // replaced by the correct content; it never becomes visible as-is.
        delete state.slots[key];
      }
      if (!state.slots[key]) {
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
      if (typeof requestId === 'string' && requestId) stageKey(requestId, key);
      await persist();
      const deduplicated = Boolean(existing) && existing.checksum === checksum;
      if (!deduplicated) {
        jsonLog('cache', 'layer_staged', {
          key,
          requestId: requestId ?? null,
          replacedConflict: Boolean(existing),
          slotsUsed: Object.keys(state.slots).length,
        });
      }
      sendJson(res, deduplicated ? 200 : 201, {
        ok: true,
        key,
        size: state.slots[key].size,
        checksum,
        expectedChecksum: expected ?? null,
        matchesExpected: expected ? checksum === expected : true,
        epoch: state.slots[key].epoch,
        slotsUsed: Object.keys(state.slots).length,
        capacity: state.capacity,
        deduplicated,
        replacedConflict: Boolean(existing),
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
    const body = await readJson<{
      keys?: string[];
      expectedChecksums?: Record<string, string>;
    }>(req);
    const keys = [...new Set((body.keys ?? []).map(String))];
    if (keys.length === 0) throw new HttpError(400, 'keys_required', 'keys must be non-empty');
    const expectedBody = body.expectedChecksums ?? {};
    return lock.run(async () => {
      const missing = keys.filter((k) => !state.slots[k]);
      if (missing.length > 0) {
        throw new HttpError(409, 'layers_missing', 'every layer must exist before finalize', {
          missing,
        });
      }
      // Record configured expectations, then refuse to publish anything that
      // does not match them. Wrong staged bytes never become readable.
      for (const key of keys) {
        const expected = expectedFor(key, expectedBody);
        if (!expected) continue;
        const known = state.expectations[key];
        if (known && known !== expected) {
          throw new HttpError(
            409,
            'expectation_conflict',
            `layer ${key} expectation conflicts with the configured manifest`,
            { key, expectedChecksum: known },
          );
        }
        state.expectations[key] = expected;
      }
      const mismatched = keys
        .filter((k) => state.expectations[k] && state.slots[k].checksum !== state.expectations[k])
        .map((k) => ({
          key: k,
          expectedChecksum: state.expectations[k],
          actualChecksum: state.slots[k].checksum,
          published: isPublished(k),
        }));
      if (mismatched.length > 0) {
        await persist();
        throw new HttpError(
          409,
          'content_mismatch',
          'some layers do not match the configured manifest',
          { mismatch: mismatched },
        );
      }
      const existing = state.groups[requestId];
      state.groups[requestId] = {
        keys,
        epoch: existing?.epoch ?? state.epoch,
        committedAt: existing?.committedAt ?? new Date().toISOString(),
      };
      delete state.staging[requestId];
      await persist();
      jsonLog('cache', 'group_finalized', { requestId, keys });
      sendJson(res, 200, {
        ok: true,
        requestId,
        keys,
        epoch: state.groups[requestId].epoch,
        slotsUsed: Object.keys(state.slots).length,
      });
    });
  }

  if (parts.length === 2 && action === 'release' && method === 'POST') {
    return lock.run(async () => {
      const group = state.groups[requestId];
      const staged = state.staging[requestId];
      if (!group && !staged) {
        sendJson(res, 200, { ok: true, requestId, released: false, alreadyAbsent: true });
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
      await persist();
      jsonLog('cache', 'group_released', { requestId, freed, shared });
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
