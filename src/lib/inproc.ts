/**
 * In-process service transport.
 *
 * A full service stack (queue + cache + workers) can run inside the same Node
 * process without listening on any TCP port. Services register under an
 * `inproc://<name>` base URL; clients call them through plain async function
 * invocations that return standard `Response` objects, so the existing
 * `fetch`-based clients work unchanged over both transports.
 *
 * Each registered service is an independent instance with its own state and
 * fence: two stacks in one process never share slots, leases or progress.
 */
import { HttpError } from './util';

export interface ServiceRequest {
  method: string;
  /** Pathname + query, e.g. `/groups/g1/release`. */
  path: string;
  /** Lower-cased header names. */
  headers: Record<string, string>;
  /** Raw request bytes, empty for bodyless calls. */
  body: Buffer;
}

export interface ServiceResponse {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
}

export interface InprocService {
  /** Handle one request; thrown errors become 500 unless they are HttpErrors. */
  handle(req: ServiceRequest): Promise<ServiceResponse>;
}

export class ServiceClosedError extends Error {
  constructor(public readonly name: string) {
    super(`inproc service ${name} is not available`);
    this.name = 'ServiceClosedError';
  }
}

/** name (URL host) -> live service instance */
const registry = new Map<string, InprocService>();

export function publishService(name: string, service: InprocService): void {
  if (registry.has(name)) {
    throw new Error(`inproc service ${name} is already registered`);
  }
  registry.set(name, service);
}

export function unpublishService(name: string): void {
  registry.delete(name);
}

export function isInprocUrl(url: string): boolean {
  return url.startsWith('inproc://');
}

function headersToObject(headers: Headers): Record<string, string> {
  const out: Record<string, string> = {};
  headers.forEach((value, key) => {
    out[key.toLowerCase()] = value;
  });
  return out;
}

function toServiceRequest(url: URL, init: RequestInit): ServiceRequest {
  const method = String(init.method ?? 'GET').toUpperCase();
  const headers = headersToObject(new Headers(init.headers ?? {}));
  let body: Buffer = Buffer.alloc(0);
  if (init.body !== undefined && init.body !== null) {
    if (typeof init.body === 'string') body = Buffer.from(init.body, 'utf8');
    else if (Buffer.isBuffer(init.body)) body = Buffer.from(init.body);
    else if (init.body instanceof Uint8Array) body = Buffer.from(init.body);
    else body = Buffer.from(String(init.body), 'utf8');
    if (!headers['content-length']) headers['content-length'] = String(body.length);
  }
  return { method, path: `${url.pathname}${url.search}`, headers, body };
}

/**
 * Resolve an `inproc://` URL to a live Response. Transport-level failures
 * (unknown/stopped service, timeout) reject with the same 503 HttpError the
 * HTTP client produces, so retry and reconciliation code stays identical.
 */
export async function localCall(url: string, init: RequestInit = {}, timeoutMs = 1500): Promise<Response> {
  const parsed = new URL(url);
  const name = parsed.host;
  const service = registry.get(name);
  if (!service) {
    throw new HttpError(503, 'service_unavailable', `inproc service ${name} is not registered`);
  }
  const serviceReq = toServiceRequest(parsed, init);

  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new HttpError(503, 'service_unavailable', `inproc call to ${name} timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
    if (typeof timer.unref === 'function') timer.unref();
  });

  try {
    const res = await Promise.race([Promise.resolve().then(() => service.handle(serviceReq)), timeout]);
    return new Response(res.body, {
      status: res.status,
      headers: res.headers,
    });
  } finally {
    if (timer) clearTimeout(timer);
  }
}
