/**
 * Durable state store for the queue service.
 *
 * The queue is the single writer. Every mutation goes through `Store.mutate`,
 * which applies the change to a draft, atomically persists the full snapshot
 * (temp file + fsync + rename), and only then swaps it in. A crash leaves the
 * last acknowledged snapshot on disk; a restart replays it.
 */
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Mutex } from './mutex';
import type { QueueTimelineEntry } from './types';
import { atomicWriteJson, jsonLog } from './util';

export type RequestState = 'pending' | 'preparing' | 'ready' | 'cancelling' | 'cancelled';

export interface HistoryEntry {
  at: string;
  type: string;
  detail?: Record<string, unknown>;
}

export interface PreparedLayer {
  size: number;
  checksum: string;
}

export interface Claim {
  owner: string;
  token: string;
  expiresAt: number;
  attempt: number;
}

export interface RequestRecord {
  id: string;
  /** Every cache layer key this request's build needs. */
  keys: string[];
  state: RequestState;
  error: string | null;
  /** Layers already written to the cache by the lease holder (or a predecessor). */
  prepared: Record<string, PreparedLayer>;
  claim: Claim | null;
  attempts: number;
  /** Simulated per-layer preparation cost (ms) for the local fixture. */
  prepareMs: number | null;
  createdAt: string;
  updatedAt: string;
  readyAt: string | null;
  cancelRequestedAt: string | null;
  cancelledAt: string | null;
  /** Cache epoch observed when the group became readable. */
  cacheEpoch: string | null;
  history: HistoryEntry[];
  /**
   * Diagnostic timeline: queue-side lifecycle events and acknowledgments
   * (claims, progress/finalize/release acks), correlated with cache-side
   * effects by `opId`. Persisted with the snapshot; pruned per request by
   * the configured retention.
   */
  timeline: QueueTimelineEntry[];
  /** Last handed-out timeline sequence number (survives pruning). */
  timelineSeq: number;
  /** How many timeline entries retention has pruned so far. */
  timelinePruned: number;
  /** Idempotency key of the cache release for the ongoing cancellation. */
  releaseOpId: string | null;
}

export interface StateSnapshot {
  version: 1;
  seq: number;
  requests: Record<string, RequestRecord>;
}

export type StoreListener = (ev: { type: string; requestId?: string; state?: string }) => void;

const EMPTY: StateSnapshot = { version: 1, seq: 0, requests: {} };

function clone<T>(v: T): T {
  return JSON.parse(JSON.stringify(v)) as T;
}

export class Store {
  private state: StateSnapshot = clone(EMPTY);
  private readonly lock = new Mutex();
  private readonly listeners = new Set<StoreListener>();
  private readonly file: string;

  constructor(private readonly dataDir: string) {
    this.file = join(dataDir, 'queue-state.json');
  }

  async load(): Promise<void> {
    await this.lock.run(async () => {
      try {
        const raw = await readFile(this.file, 'utf8');
        const parsed = JSON.parse(raw) as StateSnapshot;
        if (parsed?.version !== 1 || typeof parsed.requests !== 'object') {
          throw new Error('unsupported queue snapshot format');
        }
        // Backfill fields introduced after the snapshot was written.
        for (const req of Object.values(parsed.requests)) {
          req.timeline ??= [];
          req.timelineSeq ??= req.timeline.length;
          req.timelinePruned ??= 0;
          req.releaseOpId ??= null;
        }
        this.state = parsed;
        jsonLog('queue', 'state_loaded', {
          seq: parsed.seq,
          requests: Object.keys(parsed.requests).length,
        });
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
          // A brand new queue has no snapshot yet.
          jsonLog('queue', 'state_empty', {});
          return;
        }
        throw err;
      }
    });
  }

  snapshot(): StateSnapshot {
    return clone(this.state);
  }

  subscribe(fn: StoreListener): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  /** Serialized read-modify-write with an atomic, fsynced snapshot. */
  mutate<T>(fn: (draft: StateSnapshot) => T): Promise<T> {
    return this.lock.run(async () => {
      const prev = this.state;
      const draft = clone(prev);
      const result = fn(draft);
      draft.seq = prev.seq + 1;
      await atomicWriteJson(this.file, draft);
      this.state = draft;
      this.emitChanges(prev, draft);
      return result;
    });
  }

  private emitChanges(prevState: StateSnapshot, next: StateSnapshot): void {
    // Fired only after the snapshot is durable, so observers never see state a
    // crash would forget.
    const prev = new Map(Object.entries(prevState.requests));
    for (const [id, req] of Object.entries(next.requests)) {
      const before = prev.get(id);
      if (!before) {
        this.publish({ type: 'request-created', requestId: id, state: req.state });
      } else if (before.state !== req.state) {
        this.publish({ type: 'request-updated', requestId: id, state: req.state });
      }
    }
    for (const id of prev.keys()) {
      if (!next.requests[id]) this.publish({ type: 'request-deleted', requestId: id });
    }
  }

  private publish(ev: { type: string; requestId?: string; state?: string }): void {
    for (const fn of this.listeners) {
      try {
        fn(ev);
      } catch {
        /* listeners are advisory */
      }
    }
  }
}
