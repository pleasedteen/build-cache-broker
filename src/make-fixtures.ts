#!/usr/bin/env node
/**
 * Generates the local fixtures (`fixtures/manifest.json`, per-layer files and
 * `fixtures/sets.json`). Deterministic, so checksums are stable across runs.
 *
 *   node dist/make-fixtures.js [--out fixtures]
 */
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { argValue, parseArgs, sha256 } from './lib/util';

const LAYERS: Array<{ key: string; fixture: string; size: number }> = [
  { key: 'base:alpine-3.20', fixture: 'alpine', size: 4096 },
  { key: 'deps:npm-lock-9f2a', fixture: 'npm-deps', size: 65536 },
  { key: 'toolchain:rust-1.80', fixture: 'rust-toolchain', size: 32768 },
  { key: 'app:web-frontend', fixture: 'web-app', size: 16384 },
  { key: 'app:api-service', fixture: 'api-app', size: 16384 },
  { key: 'test:unit-fixtures', fixture: 'unit-fixtures', size: 8192 },
  { key: 'test:e2e-fixtures', fixture: 'e2e-fixtures', size: 8192 },
  { key: 'assets:images', fixture: 'images', size: 12288 },
  { key: 'assets:fonts', fixture: 'fonts', size: 6144 },
  { key: 'docs:site', fixture: 'docs', size: 2048 },
];

const SETS: Record<string, string[]> = {
  'web-build': ['base:alpine-3.20', 'deps:npm-lock-9f2a', 'app:web-frontend', 'test:unit-fixtures'],
  'api-build': ['base:alpine-3.20', 'deps:npm-lock-9f2a', 'app:api-service', 'test:e2e-fixtures'],
  'rust-build': ['base:alpine-3.20', 'toolchain:rust-1.80', 'deps:npm-lock-9f2a'],
  'docs-build': ['base:alpine-3.20', 'docs:site'],
  'assets-build': ['base:alpine-3.20', 'assets:images', 'assets:fonts'],
};

function payload(fixture: string, size: number): Buffer {
  // Deterministic, compressible-but-distinct bytes per fixture.
  const seed = sha256(`fixture:${fixture}`);
  const block = Buffer.from(seed + '\n', 'utf8');
  const out = Buffer.alloc(size);
  for (let i = 0; i < size; i++) out[i] = block[i % block.length] ^ (i & 0xff);
  return out;
}

async function main(): Promise<void> {
  const args = parseArgs();
  const outDir = argValue(args, 'out', join(process.cwd(), 'fixtures'));
  await mkdir(join(outDir, 'layers'), { recursive: true });

  const layers: Array<{ key: string; file: string; size: number; checksum: string }> = [];
  for (const def of LAYERS) {
    const bytes = payload(def.fixture, def.size);
    const file = join('layers', `${def.fixture}.bin`);
    await writeFile(join(outDir, file), bytes);
    layers.push({ key: def.key, file, size: bytes.length, checksum: sha256(bytes) });
  }

  await writeFile(
    join(outDir, 'manifest.json'),
    JSON.stringify(
      {
        generator: 'ci-cache-warmup/make-fixtures',
        note: 'Deterministic local fixtures used by workers to prepare cache layers.',
        layers,
      },
      null,
      2,
    ) + '\n',
  );
  await writeFile(join(outDir, 'sets.json'), JSON.stringify(SETS, null, 2) + '\n');
  process.stdout.write(
    `wrote ${layers.length} layers and ${Object.keys(SETS).length} sets to ${outDir}\n`,
  );
}

main().catch((err) => {
  process.stderr.write(`${err instanceof Error ? err.stack ?? err.message : String(err)}\n`);
  process.exit(1);
});
