/**
 * Build-side reader. A build NEVER reads layers directly; it asks the cache for
 * its group manifest, which only exists after the queue finalized the whole
 * group. Then it downloads every layer and checks checksums.
 *
 * Works over both HTTP(S) and in-process `inproc://` cache URLs.
 */
import { createHash } from 'node:crypto';
import type { CacheGroupManifest } from './types';
import { remoteCall } from './http-client';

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
  const manifestRes = await remoteCall(
    `${base}/groups/${encodeURIComponent(requestId)}`,
    {},
    3000,
  );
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
      const res = await remoteCall(`${base}${layer.downloadUrl}`, {}, 3000);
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
