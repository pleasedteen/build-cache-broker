/**
 * Instance fencing.
 *
 * Every stateful service instance (queue or cache) owns a `Fence` for its data
 * directory. The fence has two jobs:
 *
 *   1. `assertOpen()` — once an instance is stopped it must not mutate any
 *      state anymore, even if a cross-component call it had already accepted
 *      comes back late.
 *   2. `assertWritable()` — a durable snapshot may only be written while the
 *      instance is still the registered owner of the directory. When a
 *      replacement instance reopens the same directory, ownership transfers,
 *      so a stale predecessor can never land another snapshot on disk, even if
 *      some in-flight work survived the stop.
 *
 * Ownership is tracked per process: the in-process transport runs several
 * full service stacks inside one Node process, which is exactly where an old
 * and a new instance could otherwise coexist briefly.
 */
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';

export class InstanceClosedError extends Error {
  constructor(
    public readonly instanceId: string,
    public readonly dataDir: string,
  ) {
    super(`service instance ${instanceId} is closed`);
    this.name = 'InstanceClosedError';
  }
}

export class FenceRevokedError extends Error {
  constructor(
    public readonly instanceId: string,
    public readonly dataDir: string,
    public readonly ownerId: string,
  ) {
    super(`instance ${instanceId} no longer owns ${dataDir} (owner is ${ownerId})`);
    this.name = 'FenceRevokedError';
  }
}

interface Ownership {
  instanceId: string;
  fence: Fence;
}

/** process-wide registry: resolved data directory -> live owner */
const owners = new Map<string, Ownership>();

export class Fence {
  readonly id = randomUUID();
  private closed = false;
  readonly dir: string;

  private constructor(dataDir: string) {
    this.dir = resolve(dataDir);
  }

  /** Claim exclusive ownership of a data directory for a new instance. */
  static claim(dataDir: string): Fence {
    const dir = resolve(dataDir);
    const current = owners.get(dir);
    if (current) {
      throw new Error(
        `data directory ${dir} is already owned by live instance ${current.instanceId}; ` +
          'stop it before reopening the directory',
      );
    }
    const fence = new Fence(dir);
    owners.set(dir, { instanceId: fence.id, fence });
    return fence;
  }

  isOpen(): boolean {
    return !this.closed;
  }

  /** Reject any work that reaches an instance after it was stopped. */
  assertOpen(): void {
    if (this.closed) throw new InstanceClosedError(this.id, this.dir);
  }

  /**
   * Gate for durable writes, checking registry ownership rather than the local
   * closed flag. This matters when an old instance is awaiting a cross-
   * component call while a replacement reopens the same directory: ownership
   * has transferred even if the old instance never noticed, and its late
   * snapshot must fail with `FenceRevokedError` at the rename boundary.
   */
  assertWritable(): void {
    const owner = owners.get(this.dir);
    if (!owner || owner.instanceId !== this.id) {
      throw new FenceRevokedError(this.id, this.dir, owner?.instanceId ?? '<none>');
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    const owner = owners.get(this.dir);
    if (owner?.instanceId === this.id) owners.delete(this.dir);
  }
}
