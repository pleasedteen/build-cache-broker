/**
 * Build-side reader. A build NEVER reads layers directly; it asks the cache for
 * its group manifest, which only exists after the queue finalized the whole
 * group. Then it downloads every layer and checks checksums.
 */
import { createHash } from 'node:crypto';
import type { CacheGroupManifest } from './types';

export interface LayerReadResult {
  key: string;
  size: number;
  checksum: string;
  bytes: Buffer;
  checksumOk: boolean;
  /** True when the bytes match the configured manifest, not just the cache's own record. */
  matchesExpected: boolean;
}

export interface GroupReadResult {
  requestId: string;
  epoch: string;
  layers: LayerReadResult[];
  ok: boolean;
}

export class GroupNotReadyError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
  ) {
    super(message);
  }
}

function sha256(buf: Buffer): string {
  return createHash('sha256').update(buf).digest('hex');
}

export async function readGroup(cacheUrl: string, requestId: string): Promise<GroupReadResult> {
  const base = cacheUrl.replace(/\/+$/, '');
  const manifestRes = await fetch(`${base}/groups/${encodeURIComponent(requestId)}`, {
    signal: AbortSignal.timeout(3000),
  });
  if (!manifestRes.ok) {
    const body = (await manifestRes.json().catch(() => ({}))) as { error?: string; message?: string };
    throw new GroupNotReadyError(
      manifestRes.status,
      body.error ?? 'group_error',
      body.message ?? `group ${requestId} is not readable`,
    );
  }
  const manifest = (await manifestRes.json()) as CacheGroupManifest;
  // Fetch in parallel: a build's wall-clock cost should not be the sum of the
  // layer downloads, and the group is already guaranteed committed.
  const layers = await Promise.all(
    manifest.layers.map(async (layer): Promise<LayerReadResult> => {
      const res = await fetch(`${base}${layer.downloadUrl}`, { signal: AbortSignal.timeout(3000) });
      if (!res.ok) {
        throw new GroupNotReadyError(res.status, 'layer_unreadable', `layer ${layer.key} unreadable`);
      }
      const bytes = Buffer.from(await res.arrayBuffer());
      const checksum = sha256(bytes);
      // The manifest states both the bytes the cache published and the bytes
      // the queue's configured manifest expects. A build only succeeds when
      // the delivered bytes are the configured ones; self-consistent but wrong
      // content (e.g. a stale/wrong staging) must never pass.
      const matchesExpected =
        typeof layer.expectedChecksum === 'string' && layer.expectedChecksum.length > 0
          ? checksum === layer.expectedChecksum
          : true;
      return {
        key: layer.key,
        size: bytes.length,
        checksum,
        bytes,
        checksumOk: checksum === layer.checksum,
        matchesExpected,
      };
    }),
  );
  return {
    requestId,
    epoch: manifest.epoch,
    layers,
    ok: layers.every((l) => l.checksumOk && l.matchesExpected),
  };
}
