import { createHash, randomUUID } from 'node:crypto';
import { mkdir, open, rename, unlink } from 'node:fs/promises';
import { dirname } from 'node:path';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { FenceRevokedError, InstanceClosedError } from './fence';

export function parseArgs(argv = process.argv.slice(2)): Record<string, string> {
  const out: Record<string, string> = {};
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    if (!token.startsWith('--')) continue;
    const eq = token.indexOf('=');
    if (eq !== -1) {
      out[token.slice(2, eq)] = token.slice(eq + 1);
    } else {
      const next = argv[i + 1];
      if (next !== undefined && !next.startsWith('--')) {
        out[token.slice(2)] = next;
        i++;
      } else {
        out[token.slice(2)] = 'true';
      }
    }
  }
  return out;
}

export function argValue(args: Record<string, string>, key: string, fallback: string): string {
  const v = args[key] ?? process.env[key.replace(/-/g, '_').toUpperCase()];
  return v ?? fallback;
}

export function argNumber(args: Record<string, string>, key: string, fallback: number): number {
  const raw = argValue(args, key, '');
  if (raw === '') return fallback;
  const n = Number(raw);
  return Number.isFinite(n) ? n : fallback;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function sha256(data: Buffer | string): string {
  return createHash('sha256').update(data).digest('hex');
}

export function newId(prefix: string): string {
  return `${prefix}-${randomUUID().slice(0, 8)}`;
}

export async function ensureDir(dir: string): Promise<void> {
  await mkdir(dir, { recursive: true });
}

/**
 * Durable-ish atomic write: write a sibling temp file, fsync it, then rename.
 * A crash leaves either the old file or the new file, never a partial JSON.
 *
 * `guard` is invoked synchronously immediately before the rename. Services pass
 * their instance fence so a stopped or fenced-off instance cannot publish a
 * snapshot even if a late in-flight call reaches the write stage.
 */
export async function atomicWriteFile(
  file: string,
  data: string | Buffer,
  guard?: () => void,
): Promise<void> {
  await ensureDir(dirname(file));
  const tmp = `${file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
  const fh = await open(tmp, 'w');
  try {
    await fh.writeFile(data);
    await fh.sync();
  } finally {
    await fh.close();
  }
  try {
    guard?.();
    await rename(tmp, file);
  } catch (err) {
    await unlink(tmp).catch(() => undefined);
    throw err;
  }
  // Make the rename itself durable where the platform allows it.
  try {
    const dir = await open(dirname(file), 'r');
    try {
      await dir.sync();
    } finally {
      await dir.close();
    }
  } catch {
    /* not supported on every platform/filesystem */
  }
}

export async function atomicWriteJson(
  file: string,
  value: unknown,
  guard?: () => void,
): Promise<void> {
  await atomicWriteFile(file, JSON.stringify(value), guard);
}

export async function readJson<T>(req: IncomingMessage, limit = 1_000_000): Promise<T> {
  const body = await readRaw(req, limit);
  if (body.length === 0) return {} as T;
  try {
    return JSON.parse(body.toString('utf8')) as T;
  } catch {
    throw new HttpError(400, 'invalid_json', 'request body is not valid JSON');
  }
}

export async function readRaw(req: IncomingMessage, limit = 8_000_000): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > limit) throw new HttpError(413, 'body_too_large', `body exceeds ${limit} bytes`);
    chunks.push(buf);
  }
  return Buffer.concat(chunks);
}

export class HttpError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
    public extra: Record<string, unknown> = {},
  ) {
    super(message);
  }
}

export function sendJson(res: ServerResponse, status: number, value: unknown): void {
  const body = JSON.stringify(value);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  res.end(body);
}

export function sendError(res: ServerResponse, err: unknown): void {
  if (err instanceof HttpError) {
    sendJson(res, err.status, { error: err.code, message: err.message, ...err.extra });
    return;
  }
  const message = err instanceof Error ? err.message : String(err);
  sendJson(res, 500, { error: 'internal_error', message });
}

// ---------------------------------------------------------------------------
// Transport-neutral service messages (shared by HTTP and inproc transports)
// ---------------------------------------------------------------------------

export interface ServiceMessage {
  method: string;
  path: string;
  headers: Record<string, string>;
  body: Buffer;
}

export function jsonResponse(status: number, value: unknown): { status: number; headers: Record<string, string>; body: Buffer } {
  const body = Buffer.from(JSON.stringify(value), 'utf8');
  return {
    status,
    headers: {
      'content-type': 'application/json; charset=utf-8',
      'content-length': String(body.length),
      'cache-control': 'no-store',
    },
    body,
  };
}

export function binaryResponse(
  status: number,
  body: Buffer,
  extraHeaders: Record<string, string> = {},
): { status: number; headers: Record<string, string>; body: Buffer } {
  return {
    status,
    headers: {
      'content-type': 'application/octet-stream',
      'content-length': String(body.length),
      'cache-control': 'no-store',
      ...extraHeaders,
    },
    body,
  };
}

export function errorResponse(err: unknown): { status: number; headers: Record<string, string>; body: Buffer } {
  if (err instanceof HttpError) {
    return jsonResponse(err.status, { error: err.code, message: err.message, ...err.extra });
  }
  // A stopped/fenced instance answering a late call: explicitly a retryable
  // 503 rather than an opaque 500, so workers and queues back off and retry
  // against the replacement instance.
  if (err instanceof InstanceClosedError) {
    return jsonResponse(503, {
      error: 'instance_closed',
      message: err.message,
      instanceId: err.instanceId,
      retryable: true,
    });
  }
  if (err instanceof FenceRevokedError) {
    return jsonResponse(503, {
      error: 'fence_revoked',
      message: err.message,
      instanceId: err.instanceId,
      ownerId: err.ownerId,
      retryable: true,
    });
  }
  const message = err instanceof Error ? err.message : String(err);
  return jsonResponse(500, { error: 'internal_error', message });
}

export function serviceBody(req: ServiceMessage, limit = 8_000_000): Buffer {
  if (req.body.length > limit) throw new HttpError(413, 'body_too_large', `body exceeds ${limit} bytes`);
  return req.body;
}

export function serviceJson<T>(req: ServiceMessage, limit = 1_000_000): T {
  const body = serviceBody(req, limit);
  if (body.length === 0) return {} as T;
  try {
    return JSON.parse(body.toString('utf8')) as T;
  } catch {
    throw new HttpError(400, 'invalid_json', 'request body is not valid JSON');
  }
}

export type Logger = (event: string, data?: Record<string, unknown>) => void;

export function makeLogger(service: string): Logger {
  return (event: string, data: Record<string, unknown> = {}) => jsonLog(service, event, data);
}

export function jsonLog(service: string, event: string, data: Record<string, unknown> = {}): void {
  const line = JSON.stringify({ ts: new Date().toISOString(), service, event, ...data });
  process.stdout.write(line + '\n');
}

export function decodeSegment(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch {
    throw new HttpError(400, 'bad_path', 'invalid URL encoding');
  }
}

export function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${label} timed out after ${ms}ms`)), ms);
    promise.then(
      (v) => {
        clearTimeout(timer);
        resolve(v);
      },
      (e) => {
        clearTimeout(timer);
        reject(e);
      },
    );
  });
}
