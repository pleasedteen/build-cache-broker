#!/usr/bin/env node
/**
 * Build-side CLI:
 *
 *   node dist/build.js --request <id> [--cache-url http://127.0.0.1:7100]
 *
 * Exit code 0 means every layer of the group was readable and checksum-valid.
 * Exit code 2 means the group is not ready yet (409 group_incomplete).
 */
import { readGroup, GroupNotReadyError } from './lib/build-reader';
import { argValue, parseArgs } from './lib/util';

async function main(): Promise<void> {
  const args = parseArgs();
  const cacheUrl = argValue(args, 'cache-url', 'http://127.0.0.1:7100');
  const requestId = argValue(args, 'request', '').trim();
  if (!requestId) {
    process.stderr.write('usage: build.js --request <id> [--cache-url URL]\n');
    process.exit(64);
  }
  try {
    const result = await readGroup(cacheUrl, requestId);
    for (const layer of result.layers) {
      process.stdout.write(
        `${result.ok && layer.checksumOk && layer.matchesExpected ? 'OK  ' : 'BAD '} ${layer.key} ` +
          `${layer.size}B sha256=${layer.checksum.slice(0, 16)}…${layer.matchesExpected ? '' : ' (differs from manifest)'}\n`,
      );
    }
    process.stdout.write(
      result.ok
        ? `group ${requestId} readable: ${result.layers.length}/${result.layers.length} layers verified against manifest\n`
        : `group ${requestId} read FAILED manifest/checksum verification\n`,
    );
    process.exit(result.ok ? 0 : 1);
  } catch (err) {
    if (err instanceof GroupNotReadyError) {
      process.stderr.write(`group ${requestId} not readable (${err.status} ${err.code}): ${err.message}\n`);
      process.exit(2);
    }
    throw err;
  }
}

main().catch((err) => {
  process.stderr.write(`${err instanceof Error ? err.stack ?? err.message : String(err)}\n`);
  process.exit(1);
});
