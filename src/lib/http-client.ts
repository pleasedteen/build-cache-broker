import { HttpError } from './util';
import { isInprocUrl, localCall } from './inproc';

export class RemoteError extends Error {
  constructor(
    public status: number,
    public body: unknown,
    message: string,
  ) {
    super(message);
    this.name = 'RemoteError';
  }
}

export async function remoteCall(
  url: string,
  init: RequestInit = {},
  timeoutMs = 1500,
): Promise<Response> {
  if (isInprocUrl(url)) {
    try {
      return await localCall(url, init, timeoutMs);
    } catch (err) {
      if (err instanceof HttpError) throw err;
      throw new HttpError(503, 'service_unavailable', `inproc call failed: ${(err as Error).message}`);
    }
  }
  try {
    return await fetch(url, { ...init, signal: AbortSignal.timeout(timeoutMs) });
  } catch (err) {
    const cause = err instanceof Error ? err.message : String(err);
    throw new HttpError(503, 'cache_unavailable', `cache service unreachable: ${cause}`);
  }
}

export async function remoteJson<T>(
  url: string,
  init: RequestInit = {},
  timeoutMs = 1500,
): Promise<T> {
  const res = await remoteCall(url, init, timeoutMs);
  const text = await res.text();
  let body: unknown = null;
  if (text.length) {
    try {
      body = JSON.parse(text);
    } catch {
      body = text;
    }
  }
  if (!res.ok) {
    const b = body as { error?: string; message?: string } | null;
    throw new RemoteError(
      res.status,
      body,
      b?.message ? `${b.error ?? 'remote_error'}: ${b.message}` : `remote error ${res.status}`,
    );
  }
  return body as T;
}

export async function remoteJsonOk<T>(
  url: string,
  init: RequestInit = {},
  timeoutMs = 1500,
): Promise<T | null> {
  try {
    return await remoteJson<T>(url, init, timeoutMs);
  } catch (err) {
    if (err instanceof RemoteError) return null;
    throw err;
  }
}
