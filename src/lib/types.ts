/** Shared wire types for the queue service, workers and cache service. */

export type RequestState = 'pending' | 'preparing' | 'ready' | 'cancelling' | 'cancelled';

export type LayerProgressState = 'waiting' | 'prepared' | 'ready';

export interface LayerView {
  key: string;
  state: LayerProgressState;
  size: number | null;
  checksum: string | null;
}

export interface HistoryEntry {
  at: string;
  type: string;
  detail?: Record<string, unknown>;
}

export interface CapacityView {
  capacity: number;
  slotsUsed: number;
  freeSlots: number;
}

export interface RequestView {
  id: string;
  state: RequestState;
  keys: string[];
  layers: LayerView[];
  progress: { total: number; ready: number; percent: number };
  claim: { workerId: string; expiresAt: number; attempt: number } | null;
  capacity: CapacityView;
  error: string | null;
  prepareMs: number | null;
  createdAt: string;
  updatedAt: string;
  readyAt: string | null;
  cancelRequestedAt: string | null;
  cancelledAt: string | null;
  /** True when a build may fetch every layer of this group from the cache. */
  readable: boolean;
  cacheGroupUrl: string | null;
  history: HistoryEntry[];
}

export interface CreateRequestInput {
  id?: string;
  keys?: string[];
  /** Fixture set name; expands to the set's layer keys. */
  fixture?: string;
  /** Simulated per-layer preparation cost, in milliseconds. */
  prepareMs?: number;
}

export interface ClaimLease {
  token: string;
  workerId: string;
  attempt: number;
  expiresAt: number;
  leaseMs: number;
  /** Scheduler clock when the lease was granted. */
  serverNow?: number;
}

export interface ClaimGrant {
  claim: ClaimLease;
  request: {
    id: string;
    keys: string[];
    preparedKeys: string[];
    prepareMs: number | null;
    state: RequestState;
  };
  todo: string[];
  capacity: CapacityView;
}

export interface ClaimResult {
  claim: ClaimLease | null;
  request: ClaimGrant['request'] | null;
  todo: string[];
  reason?: string;
  detail?: Record<string, unknown>;
  capacity: CapacityView;
}

export interface CacheGroupManifest {
  requestId: string;
  epoch: string;
  committedAt: string;
  layers: Array<{
    key: string;
    size: number;
    checksum: string;
    epoch: string;
    createdAt: string;
    downloadUrl: string;
  }>;
}

export interface CacheUsage {
  capacity: number;
  slotsUsed: number;
  slotsFree: number;
  epoch: string;
  layers: Array<{
    key: string;
    size: number;
    checksum: string;
    groups: string[];
    stagedBy: string[];
  }>;
  groups: string[];
}

// ---------------------------------------------------------------------------
// Diagnostic warm-up timeline
//
// Both sides keep a per-request, persisted timeline. The queue records claims
// and its own acknowledgments; the cache records the effects it actually
// applied. Every mutating operation carries a caller-chosen `opId`: retries
// with the same opId replay the recorded outcome instead of recording a
// second effect, and the same opId links the cache-side effect with the
// queue-side acknowledgment so the two snapshots can be cross-checked after
// independent restarts.
// ---------------------------------------------------------------------------

/** A run of pruned sequence numbers: entries `from..to` (inclusive) are gone. */
export interface TimelineGap {
  from: number;
  to: number;
}

export interface QueueTimelineEntry {
  /** Per-request monotonic sequence; survives pruning so gaps stay visible. */
  seq: number;
  at: string;
  type: string;
  /** Claim attempt this entry belongs to, when applicable. */
  attempt: number | null;
  workerId: string | null;
  /** Idempotency key shared with the cache-side effect, when applicable. */
  opId: string | null;
  key: string | null;
  detail?: Record<string, unknown>;
}

export type CacheTimelineType =
  | 'layer_staged'
  | 'layer_shared'
  | 'group_published'
  | 'group_released';

export interface CacheTimelineEntry {
  seq: number;
  at: string;
  type: CacheTimelineType;
  requestId: string;
  attempt: number | null;
  workerId: string | null;
  opId: string | null;
  key: string | null;
  detail?: Record<string, unknown>;
}

export interface CacheTimelineResponse {
  requestId: string;
  epoch: string;
  retention: number;
  kept: number;
  pruned: number;
  maxSeq: number;
  entries: CacheTimelineEntry[];
  gaps: TimelineGap[];
}

export type OperationStatus =
  /** Both sides hold a record for this opId. */
  | 'confirmed'
  /** Cache applied the effect; the queue never acknowledged it. */
  | 'cache_effect_only'
  /** Cache record kept; the queue side was pruned by retention. */
  | 'cache_only_queue_pruned'
  /** Queue acknowledged; the cache is offline so it cannot be checked now. */
  | 'ack_only_unverified'
  /** Queue acknowledged; the cache side was pruned by retention. */
  | 'ack_only_cache_pruned'
  /** Queue acknowledged; the cache is reachable but has no such record. */
  | 'ack_only_missing';

export interface OperationCorrelation {
  opId: string;
  attempt: number | null;
  key: string | null;
  queue: { seq: number; at: string; type: string } | null;
  cache: { seq: number; at: string; type: string } | null;
  status: OperationStatus;
}

export interface MergedTimelineEntry {
  source: 'queue' | 'cache';
  seq: number;
  at: string;
  type: string;
  attempt: number | null;
  workerId: string | null;
  opId: string | null;
  key: string | null;
  detail?: Record<string, unknown>;
  /** Correlation status of the operation this entry belongs to, if any. */
  correlation: OperationStatus | null;
}

export interface RequestTimelineResponse {
  requestId: string;
  state: RequestState;
  generatedAt: string;
  cache: { reachable: boolean; epoch: string | null; url: string };
  retention: { queue: number; cache: number | null };
  pruned: { queue: number; cache: number | null };
  gaps: { queue: TimelineGap[]; cache: TimelineGap[] | null };
  entries: MergedTimelineEntry[];
  operations: OperationCorrelation[];
  /** Queue-side acknowledgments of cache effects that cannot be cross-checked
   *  right now because the cache is offline. */
  unverifiedCacheRecords: Array<{
    opId: string | null;
    key: string | null;
    type: string;
    seq: number;
  }>;
}
