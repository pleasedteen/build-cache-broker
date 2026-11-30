/**
 * Build-side reader. A build NEVER reads layers directly; it asks the cache for
 * its group manifest, which only exists after the queue finalized the whole
 * group. Then it downloads every layer and checks checksums.
 */
import { createHash } from 'node:crypto';
import { sleep } from './util';
import type { CacheGroupManifest } from './types';

export interface LayerReadResult {
  key: string;
  size: number;
  checksum: string;
  bytes: Buffer;
  checksumOk: boolean;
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
  // The queue marks a request ready a moment before the cache visibility
  // commit lands (the commit is retried by reconciliation if it fails). Retry
  // the manifest briefly so a build racing that window still gets the complete
  // group instead of a spurious 409.
  const deadline = Date.now() + 4000;
  let manifestRes: Response;
  for (;;) {
    manifestRes = await fetch(`${base}/groups/${encodeURIComponent(requestId)}`, {
      signal: AbortSignal.timeout(3000),
    });
    if (manifestRes.status !== 409 || Date.now() >= deadline) break;
    await sleep(60);
  }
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
      return {
        key: layer.key,
        size: bytes.length,
        checksum,
        bytes,
        checksumOk: checksum === layer.checksum,
      };
    }),
  );
  return {
    requestId,
    epoch: manifest.epoch,
    layers,
    ok: layers.every((l) => l.checksumOk),
  };
}
