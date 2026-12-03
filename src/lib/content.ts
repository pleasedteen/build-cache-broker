/**
 * Canonical layer content.
 *
 * Named layers come from the local fixture manifest. Keys without a fixture
 * still have to be prepared (pure key requests), so both the queue (which owns
 * the configured manifest) and workers derive the *same* deterministic bytes
 * for them. The queue can therefore state an expected checksum for every layer
 * of every request, and a worker can tell whether its local fixture actually
 * matches that expectation instead of silently substituting other content.
 */
import { sha256 } from './util';

export interface ExpectedLayer {
  key: string;
  size: number;
  checksum: string;
}

/** Deterministic bytes used for keys that have no fixture (pure key requests). */
export function syntheticLayerBytes(key: string): Buffer {
  const body = Buffer.from(
    JSON.stringify({
      layer: key,
      generator: 'ci-cache-warmup/synthetic',
      payload: Array.from({ length: 8 }, (_, i) => `${key}#${i}`),
    }),
    'utf8',
  );
  return body;
}

export function syntheticExpected(key: string): ExpectedLayer {
  const bytes = syntheticLayerBytes(key);
  return { key, size: bytes.length, checksum: sha256(bytes) };
}
