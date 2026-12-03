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
  /** How many times a worker has been granted this request. */
  attempts: number;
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
    /** Checksums from the queue's configured manifest, per layer key. */
    expectedChecksums: Record<string, string>;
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
    /** Checksum the queue's configured manifest expects, if known. */
    expectedChecksum?: string | null;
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
    expectedChecksum: string | null;
    groups: string[];
    stagedBy: string[];
  }>;
  groups: string[];
}
