/**
 * Cache service core.
 *
 * Slots are fixed (`capacity`). A layer write takes its slot immediately,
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
 * All state is persisted under `dataDir`, so a service can be stopped and
 * restarted independently of the queue and workers. Each instance owns a
 * fence for its directory: once closed (or superseded by a replacement
 * instance), no late call can mutate state or publish another snapshot.
 *
 * The core is transport-neutral. HTTP mode (`cache-server.ts`) and in-process
 * mode (`lib/inproc.ts`) both feed it plain ServiceMessages.
 */
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Mutex } from './lib/mutex';
import type { CacheUsage } from './lib/types';
import type { InprocService, ServiceRequest, ServiceResponse } from './lib/inproc';
import { Fence, InstanceClosedError } from './lib/fence';
import {
  atomicWriteJson,
  binaryResponse,
  decodeSegment,
  ensureDir,
  errorResponse,
  HttpError,
  jsonResponse,
  makeLogger,
  serviceBody,
  serviceJson,
  sha256,
  type Logger,
  type ServiceMessage,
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
}

export interface CacheServiceOptions {
  dataDir: string;
  capacity: number;
  log?: Logger;
  /**
   * Test seam: delay applied inside the serialized write critical section,
   * before the snapshot rename. Undefined in normal operation. Used to make a
   * write genuinely in flight while an instance is fenced, proving the
   * rename-gate assertion blocks a late snapshot deterministically.
   */
  writeDelayMs?: number;
}

function newEpoch(): string {
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

export class CacheService implements InprocService {
  readonly stateFile: string;
  private state!: CacheState;
  private readonly lock = new Mutex();
  private readonly fence: Fence;
  private readonly log: Logger;

  constructor(private readonly options: CacheServiceOptions) {
    this.stateFile = join(options.dataDir, 'cache-state.json');
    this.fence = Fence.claim(options.dataDir);
    this.log = options.log ?? makeLogger('cache');
  }

  get id(): string {
    return this.fence.id;
  }

  get epoch(): string {
    return this.state.epoch;
  }

  isOpen(): boolean {
    return this.fence.isOpen();
  }

  async start(): Promise<void> {
    const { dataDir, capacity } = this.options;
    await ensureDir(dataDir);
    try {
      const parsed = JSON.parse(await readFile(this.stateFile, 'utf8')) as CacheState;
      if (parsed.version !== 1) throw new Error('unsupported cache snapshot');
      this.state = parsed;
      this.log('state_loaded', {
        slots: Object.keys(this.state.slots).length,
        groups: Object.keys(this.state.groups).length,
        staging: Object.keys(this.state.staging).length,
      });
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      this.state = { version: 1, capacity, epoch: '', slots: {}, groups: {}, staging: {} };
    }
    this.state.capacity = capacity;
    this.state.epoch = newEpoch();
    // Staging survives restarts on purpose: layers already in slots stay
    // attributed to their request, so a later revocation can still free them.
    await this.persist();
    this.log('started', {
      epoch: this.state.epoch,
      capacity,
      slotsUsed: Object.keys(this.state.slots).length,
      groups: Object.keys(this.state.groups).length,
    });
  }

  /** Release the directory ownership; never throws and never waits on calls. */
  close(): void {
    this.fence.close();
    this.log('stopped', { instance: this.id });
  }

  private async persist(): Promise<void> {
    const delay = this.options.writeDelayMs;
    if (delay && delay > 0) {
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
    // Fence check at the write boundary: a late reply reaching an old instance
    // after the directory was reopened cannot land another snapshot.
    await atomicWriteJson(this.stateFile, this.state, () => this.fence.assertWritable());
  }

  private stageKey(requestId: string, key: string): void {
    const entry = (this.state.staging[requestId] ??= { keys: [] });
    if (!entry.keys.includes(key)) entry.keys.push(key);
  }

  private isReferenced(key: string): boolean {
    for (const g of Object.values(this.state.groups)) if (g.keys.includes(key)) return true;
    for (const s of Object.values(this.state.staging)) if (s.keys.includes(key)) return true;
    return false;
  }

  private groupsReferencing(key: string): string[] {
    return Object.entries(this.state.groups)
      .filter(([, g]) => g.keys.includes(key))
      .map(([id]) => id);
  }

  usage(): CacheUsage {
    return {
      capacity: this.state.capacity,
      slotsUsed: Object.keys(this.state.slots).length,
      slotsFree: Math.max(0, this.state.capacity - Object.keys(this.state.slots).length),
      epoch: this.state.epoch,
      layers: Object.keys(this.state.slots).map((key) => ({
        key,
        size: this.state.slots[key].size,
        checksum: this.state.slots[key].checksum,
        groups: this.groupsReferencing(key),
        stagedBy: Object.entries(this.state.staging)
          .filter(([, s]) => s.keys.includes(key))
          .map(([id]) => id),
      })),
      groups: Object.keys(this.state.groups),
    };
  }

  private manifestFor(requestId: string, group: GroupRecord) {
    return {
      requestId,
      epoch: group.epoch,
      committedAt: group.committedAt,
      layers: group.keys.map((key) => {
        const l = this.state.slots[key];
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

  // -------------------------------------------------------------------------
  // Transport entry point (inproc transport and the HTTP adapter both use it)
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

    if (parts.length === 0) {
      return jsonResponse(200, { service: 'cache', ok: true });
    }

    switch (parts[0]) {
      case 'health':
        return jsonResponse(200, {
          ok: true,
          service: 'cache',
          epoch: this.state.epoch,
          capacity: this.state.capacity,
          slotsUsed: Object.keys(this.state.slots).length,
          groups: Object.keys(this.state.groups).length,
        });
      case 'usage':
        return jsonResponse(200, this.usage());
      case 'layers':
        return this.handleLayer(parts.slice(1), url, method, req);
      case 'groups':
        return this.handleGroup(parts.slice(1), method, req);
      default:
        throw new HttpError(404, 'not_found', `unknown path ${url.pathname}`);
    }
  }

  private async handleLayer(
    parts: string[],
    url: URL,
    method: string,
    req: ServiceRequest,
  ): Promise<ServiceResponse> {
    if (parts.length === 0 && method === 'GET') {
      return jsonResponse(200, {
        layers: Object.entries(this.state.slots).map(([key, l]) => ({
          key,
          size: l.size,
          checksum: l.checksum,
          groups: this.groupsReferencing(key),
          stagedBy: Object.entries(this.state.staging)
            .filter(([, s]) => s.keys.includes(key))
            .map(([id]) => id),
        })),
      });
    }

    if (parts.length === 1 && method === 'GET') {
      const key = decodeSegment(parts[0]);
      const l = this.state.slots[key];
      if (!l) throw new HttpError(404, 'layer_not_found', `layer ${key} not found`);
      // Only layers belonging to a finalized group are readable. Staged layers
      // stay invisible so no build can observe a partial group.
      if (this.groupsReferencing(key).length === 0) {
        throw new HttpError(409, 'layer_not_ready', `layer ${key} is not part of a finalized group`);
      }
      const body = Buffer.from(l.data, 'base64');
      return binaryResponse(200, body, {
        'x-layer-key': key,
        'x-layer-checksum': l.checksum,
        'x-cache-epoch': this.state.epoch,
      });
    }

    if (parts.length === 1 && (method === 'PUT' || method === 'POST')) {
      const key = decodeSegment(parts[0]);
      const requestId = url.searchParams.get('requestId') ?? req.headers['x-request-id'];
      const body = serviceBody(req, 32_000_000);
      const checksum = sha256(body);
      return this.lock.run(async () => {
        this.fence.assertOpen();
        let deduplicated = false;
        if (this.state.slots[key]) {
          if (this.state.slots[key].checksum !== checksum) {
            throw new HttpError(
              409,
              'layer_conflict',
              `layer ${key} already exists with different content`,
              { key, checksum: this.state.slots[key].checksum },
            );
          }
          deduplicated = true;
        } else {
          if (Object.keys(this.state.slots).length >= this.state.capacity) {
            throw new HttpError(409, 'cache_full', `cache is full (${this.state.capacity} slots)`, {
              capacity: this.state.capacity,
              slotsUsed: Object.keys(this.state.slots).length,
            });
          }
          this.state.slots[key] = {
            key,
            data: body.toString('base64'),
            size: body.length,
            checksum,
            epoch: this.state.epoch,
            createdAt: new Date().toISOString(),
          };
        }
        if (typeof requestId === 'string' && requestId) this.stageKey(requestId, key);
        await this.persist();
        if (!deduplicated) {
          this.log('layer_staged', {
            key,
            requestId: requestId ?? null,
            slotsUsed: Object.keys(this.state.slots).length,
          });
        }
        return jsonResponse(deduplicated ? 200 : 201, {
          ok: true,
          key,
          size: this.state.slots[key].size,
          checksum,
          epoch: this.state.slots[key].epoch,
          slotsUsed: Object.keys(this.state.slots).length,
          capacity: this.state.capacity,
          deduplicated,
        });
      });
    }

    if (parts.length === 1 && method === 'DELETE') {
      const key = decodeSegment(parts[0]);
      return this.lock.run(async () => {
        this.fence.assertOpen();
        if (this.isReferenced(key)) {
          throw new HttpError(409, 'layer_in_use', `layer ${key} is still referenced`, {
            key,
            groups: this.groupsReferencing(key),
          });
        }
        delete this.state.slots[key];
        await this.persist();
        return jsonResponse(200, {
          ok: true,
          key,
          deleted: true,
          slotsUsed: Object.keys(this.state.slots).length,
        });
      });
    }

    throw new HttpError(404, 'not_found', `${method} not supported on /layers`);
  }

  private async handleGroup(
    parts: string[],
    method: string,
    req: ServiceRequest,
  ): Promise<ServiceResponse> {
    const requestId = parts.length >= 1 ? decodeSegment(parts[0]) : '';
    const action = parts[1];

    if (parts.length === 1 && method === 'GET') {
      const group = this.state.groups[requestId];
      if (!group) {
        throw new HttpError(409, 'group_incomplete', `group ${requestId} is not readable yet`);
      }
      return jsonResponse(200, this.manifestFor(requestId, group));
    }

    // Group-scoped layer read: the only read path a build should use. It exists
    // only for a finalized group, so a half-prepared group exposes nothing.
    if (parts.length === 3 && parts[1] === 'layers' && method === 'GET') {
      const group = this.state.groups[requestId];
      if (!group) {
        throw new HttpError(409, 'group_incomplete', `group ${requestId} is not readable yet`);
      }
      const key = decodeSegment(parts[2]);
      if (!group.keys.includes(key)) {
        throw new HttpError(404, 'layer_not_in_group', `layer ${key} is not part of group ${requestId}`);
      }
      const l = this.state.slots[key];
      const body = Buffer.from(l.data, 'base64');
      return binaryResponse(200, body, {
        'x-layer-key': key,
        'x-layer-checksum': l.checksum,
        'x-cache-epoch': this.state.epoch,
      });
    }

    if (parts.length === 2 && action === 'finalize' && method === 'POST') {
      const body = serviceJson<{ keys?: string[] }>(req);
      const keys = [...new Set((body.keys ?? []).map(String))];
      if (keys.length === 0) throw new HttpError(400, 'keys_required', 'keys must be non-empty');
      return this.lock.run(async () => {
        this.fence.assertOpen();
        const missing = keys.filter((k) => !this.state.slots[k]);
        if (missing.length > 0) {
          throw new HttpError(409, 'layers_missing', 'every layer must exist before finalize', {
            missing,
          });
        }
        const existing = this.state.groups[requestId];
        this.state.groups[requestId] = {
          keys,
          epoch: existing?.epoch ?? this.state.epoch,
          committedAt: existing?.committedAt ?? new Date().toISOString(),
        };
        delete this.state.staging[requestId];
        await this.persist();
        this.log('group_finalized', { requestId, keys });
        return jsonResponse(200, {
          ok: true,
          requestId,
          keys,
          epoch: this.state.groups[requestId].epoch,
          slotsUsed: Object.keys(this.state.slots).length,
        });
      });
    }

    if (parts.length === 2 && action === 'release' && method === 'POST') {
      return this.lock.run(async () => {
        this.fence.assertOpen();
        const group = this.state.groups[requestId];
        const staged = this.state.staging[requestId];
        if (!group && !staged) {
          return jsonResponse(200, { ok: true, requestId, released: false, alreadyAbsent: true });
        }
        const candidates = new Set<string>([...(group?.keys ?? []), ...(staged?.keys ?? [])]);
        delete this.state.groups[requestId];
        delete this.state.staging[requestId];
        const freed: string[] = [];
        const shared: string[] = [];
        for (const key of candidates) {
          if (this.isReferenced(key)) shared.push(key);
          else if (this.state.slots[key]) {
            delete this.state.slots[key];
            freed.push(key);
          }
        }
        await this.persist();
        this.log('group_released', { requestId, freed, shared });
        return jsonResponse(200, {
          ok: true,
          requestId,
          released: true,
          freed,
          shared,
          slotsUsed: Object.keys(this.state.slots).length,
        });
      });
    }

    if (parts.length === 1 && method === 'DELETE') {
      // Convenience alias for release without a body.
      const group = this.state.groups[requestId];
      if (!group) {
        throw new HttpError(404, 'group_not_found', `group ${requestId} not found`);
      }
      return this.lock.run(async () => {
        this.fence.assertOpen();
        delete this.state.groups[requestId];
        await this.persist();
        return jsonResponse(200, { ok: true, requestId, released: true });
      });
    }

    throw new HttpError(404, 'not_found', `${method} not supported on /groups`);
  }
}
