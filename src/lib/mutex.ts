/** A tiny promise-chain mutex used to serialize store mutations and queue scheduling. */
export class Mutex {
  private tail: Promise<unknown> = Promise.resolve();

  run<T>(fn: () => Promise<T> | T): Promise<T> {
    const next = this.tail.then(fn, fn);
    // Keep the chain alive even if fn rejects.
    this.tail = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  }
}
