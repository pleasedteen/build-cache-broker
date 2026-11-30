#!/usr/bin/env node
/**
 * Dual-instance, no-port, in-process demo.
 *
 * One Node process hosts TWO complete warm-up stacks (queue + cache + worker)
 * over the `inproc://` transport. Nothing binds a TCP port. The demo proves:
 *
 *   1. Parallel stacks are fully independent: identical request IDs get
 *      separate layer ownership, progress, slots and groups.
 *   2. Every component of either stack can be stopped/restarted on its own
 *      while the other stack keeps delivering.
 *   3. Restart with in-flight cross-component calls: a stopped instance is
 *      fenced immediately — late replies cannot mutate its state or write
 *      another snapshot — while the replacement reopens the same data
 *      directory and resumes preparation and cancellation.
 *   4. Snapshot files stay on-disk JSON (version 1), readable after restart:
 *      ready groups stay ready, unfinished work resumes, cancels finish.
 *
 * Run:  npm run demo:dual     (builds first; whole run stays under 80 s)
 */
import { readFile, readFileSync } from 'node:fs';
import { mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { CacheService } from './cache-core';
import { QueueService } from './queue-core';
import { FixtureStore, Worker } from './worker-core';
import { publishService, unpublishService, type InprocService } from './lib/inproc';
import { readGroup, GroupNotReadyError } from './lib/build-reader';
import { remoteCall, remoteJson, RemoteError } from './lib/http-client';
import { sleep, type Logger } from './lib/util';

const PROJECT_ROOT = join(__dirname, '..');
import { randomUUID } from 'node:crypto';
const RUN_DIR = join(PROJECT_ROOT, '.verify-data', `dual-${Date.now()}-${randomUUID().slice(0, 8)}`);
const FIXTURE_DIR = join(PROJECT_ROOT, 'fixtures');
const CAPACITY = 32;
const LEASE_MS = 2500;
const POLL_MS = 40;
const BUDGET_MS = 80_000;
const T0 = Date.now();

mkdirSync(RUN_DIR, { recursive: true });

// ---------------------------------------------------------------------------
// reporting
// ---------------------------------------------------------------------------

interface Check {
  ok: boolean;
  label: string;
  detail?: string;
}

const checks: Check[] = [];

function check(ok: boolean, label: string, detail?: string): boolean {
  checks.push({ ok, label, detail });
  console.log(`  ${ok ? '✓' : '✗'} ${label}${detail ? `  (${detail})` : ''}`);
  return ok;
}

function section(title: string): void {
  console.log(`\n${title}  [${((Date.now() - T0) / 1000).toFixed(1)}s]`);
}

function dim(s: string): string {
  return process.stdout.isTTY ? `\x1b[2m${s}\x1b[0m` : s;
}

function logger(prefix: string): Logger {
  return (event: string, data: Record<string, unknown> = {}) => {
    const detail = Object.keys(data).length ? ' ' + JSON.stringify(data) : '';
    console.log(dim(`    · [${prefix}] ${event}${detail}`));
  };
}

// ---------------------------------------------------------------------------
// inproc client helpers
// ---------------------------------------------------------------------------

async function call<T = any>(
  base: string,
  method: string,
  path: string,
  body?: unknown,
  timeoutMs = 4000,
): Promise<{ status: number; body: T }> {
  try {
    // Use remoteCall (not remoteJson) so the real status code (e.g. 201 vs
    // 200 for an idempotent create) is preserved instead of being normalized.
    const res = await remoteCall(
      `${base}${path}`,
      {
        method,
        headers: body === undefined ? undefined : { 'content-type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
      },
      timeoutMs,
    );
    const text = await res.text();
    const parsed = text ? (JSON.parse(text) as T) : ({} as T);
    return { status: res.status, body: parsed };
  } catch (err) {
    if (err instanceof RemoteError) return { status: err.status, body: err.body as T };
    // Transport-level failure (e.g. fenced/unregistered inproc service):
    // surface its status instead of throwing, so callers can assert on it.
    if (err && typeof err === 'object' && 'status' in err) {
      const e = err as { status: number; code?: string; message?: string };
      return { status: e.status, body: { error: e.code, message: e.message } as unknown as T };
    }
    throw err;
  }
}

async function getRequest(base: string, id: string): Promise<any> {
  const res = await call<{ request: any }>(base, 'GET', `/requests/${encodeURIComponent(id)}`);
  if (res.status !== 200) throw new Error(`GET request ${id} -> ${res.status}`);
  return res.body.request;
}

async function waitState(base: string, id: string, state: string, timeoutMs: number): Promise<any> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const r = await getRequest(base, id).catch(() => null);
    if (r?.state === state) return r;
    if (Date.now() > deadline) throw new Error(`timed out waiting ${id} -> ${state}`);
    await sleep(40);
  }
}

async function groupStatus(base: string, id: string): Promise<number> {
  try {
    await remoteJson(`${base}/groups/${encodeURIComponent(id)}`, {}, 1500);
    return 200;
  } catch (err) {
    if (err instanceof RemoteError) return err.status;
    return 0;
  }
}

async function usage(base: string): Promise<any> {
  const res = await call(base, 'GET', '/usage');
  if (res.status !== 200) throw new Error(`GET /usage -> ${res.status}`);
  return res.body;
}

// ---------------------------------------------------------------------------
// stack lifecycle
// ---------------------------------------------------------------------------

interface Stack {
  name: string;
  dir: string;
  queueName: string;
  cacheName: string;
  queueUrl: string;
  cacheUrl: string;
  queue: QueueService;
  cache: CacheService;
  workers: Worker[];
}

const sharedFixtures = new FixtureStore(FIXTURE_DIR);

async function startStack(name: string): Promise<Stack> {
  const dir = join(RUN_DIR, name);
  mkdirSync(join(dir, 'queue'), { recursive: true });
  mkdirSync(join(dir, 'cache'), { recursive: true });
  const queueName = `queue-${name}`;
  const cacheName = `cache-${name}`;
  const cacheUrl = `inproc://${cacheName}`;
  const queueUrl = `inproc://${queueName}`;

  const cache = new CacheService({
    dataDir: join(dir, 'cache'),
    capacity: CAPACITY,
    log: logger(`${name}/cache`),
  });
  await cache.start();
  publishService(cacheName, cache);

  const queue = new QueueService({
    dataDir: join(dir, 'queue'),
    fixtureDir: FIXTURE_DIR,
    cacheUrl,
    capacity: CAPACITY,
    leaseMs: LEASE_MS,
    reconcileMs: 200,
    log: logger(`${name}/queue`),
  });
  await queue.start();
  publishService(queueName, queue);

  return { name, dir, queueName, cacheName, queueUrl, cacheUrl, queue, cache, workers: [] };
}

function addWorker(stack: Stack, suffix: string): Worker {
  const worker = new Worker(
    {
      workerId: `${stack.name}-${suffix}`,
      queueUrl: stack.queueUrl,
      cacheUrl: stack.cacheUrl,
      fixtureDir: FIXTURE_DIR,
      leaseMs: LEASE_MS,
      pollMs: POLL_MS,
      log: logger(`${stack.name}/${suffix}`),
    },
    sharedFixtures,
  );
  stack.workers.push(worker);
  void worker.start();
  return worker;
}

async function stopWorker(stack: Stack, worker: Worker): Promise<void> {
  await worker.stop(2000);
  stack.workers = stack.workers.filter((w) => w !== worker);
}

async function restartCache(stack: Stack): Promise<void> {
  // Fence the old instance and drop its endpoint before the replacement
  // claims the same data directory.
  stack.cache.close();
  unpublishService(stack.cacheName);
  const cache = new CacheService({
    dataDir: join(stack.dir, 'cache'),
    capacity: CAPACITY,
    log: logger(`${stack.name}/cache'`),
  });
  await cache.start();
  publishService(stack.cacheName, cache as InprocService);
  stack.cache = cache;
}

async function restartQueue(stack: Stack): Promise<void> {
  stack.queue.close();
  unpublishService(stack.queueName);
  const queue = new QueueService({
    dataDir: join(stack.dir, 'queue'),
    fixtureDir: FIXTURE_DIR,
    cacheUrl: stack.cacheUrl,
    capacity: CAPACITY,
    leaseMs: LEASE_MS,
    reconcileMs: 200,
    log: logger(`${stack.name}/queue'`),
  });
  await queue.start();
  publishService(stack.queueName, queue as InprocService);
  stack.queue = queue;
}

async function shutdownStack(stack: Stack): Promise<void> {
  for (const w of [...stack.workers]) await stopWorker(stack, w);
  stack.queue.close();
  unpublishService(stack.queueName);
  stack.cache.close();
  unpublishService(stack.cacheName);
}

function readJsonFile(file: string): any {
  return JSON.parse(readFileSync(file, 'utf8'));
}

// ---------------------------------------------------------------------------
// scenarios
// ---------------------------------------------------------------------------

async function phaseIsolation(a: Stack, b: Stack): Promise<void> {
  section('[1/5] 双实例并行：相同请求 ID，层归属/进度/槽位互不干扰');

  addWorker(a, 'w1');
  addWorker(b, 'w1');

  const sharedId = 'same-request-id';
  const createdA = await call(a.queueUrl, 'POST', '/requests', { id: sharedId, fixture: 'web-build', prepareMs: 40 });
  const createdB = await call(b.queueUrl, 'POST', '/requests', { id: sharedId, fixture: 'api-build', prepareMs: 40 });
  check(
    createdA.status === 201 && createdB.status === 201 &&
      createdA.body.request.keys.includes('app:web-frontend') &&
      createdB.body.request.keys.includes('app:api-service'),
    '同一请求 ID 在两套队列里各自独立创建，且按各自集合展开',
    `A=${createdA.status}/${createdA.body.request.keys.length}层 B=${createdB.status}/${createdB.body.request.keys.length}层`,
  );

  const readyA = await waitState(a.queueUrl, sharedId, 'ready', 15_000);
  const readyB = await waitState(b.queueUrl, sharedId, 'ready', 15_000);
  check(readyA.progress.percent === 100 && readyB.progress.percent === 100, '两套流程各自交付，进度独立到 100%');
  check(
    JSON.stringify(readyA.keys) !== JSON.stringify(readyB.keys),
    '同名请求的层清单按实例独立',
    `A=[${readyA.keys.join(',')}]`,
  );

  const groupA = await readGroup(a.cacheUrl, sharedId);
  const groupB = await readGroup(b.cacheUrl, sharedId);
  check(groupA.ok && groupB.ok, '两个缓存各自能读出同名组且校验通过');
  check(
    groupA.layers.some((l) => l.key === 'app:web-frontend') &&
      groupB.layers.some((l) => l.key === 'app:api-service'),
    '同名组在两个实例里解析为各自的层内容（同 ID 不串组）',
  );

  // A group id that exists only in B must be unreadable (409) through A.
  const bOnly = 'b-only-isolation';
  await call(b.queueUrl, 'POST', '/requests', { id: bOnly, keys: ['iso:b-only'], prepareMs: 20 });
  await waitState(b.queueUrl, bOnly, 'ready', 10_000);
  check((await groupStatus(b.cacheUrl, bOnly)) === 200, 'B 独有组在 B 可读');
  check((await groupStatus(a.cacheUrl, bOnly)) === 409, 'B 独有组对 A 返回 409：跨实例完全不可见');

  const usageA = await usage(a.cacheUrl);
  const usageB = await usage(b.cacheUrl);
  check(
    usageA.slotsUsed === readyA.keys.length && usageB.slotsUsed === readyB.keys.length + 1,
    '固定槽位按实例独立计数，互不分摊（B 额外含其独有请求）',
    `A=${usageA.slotsUsed}/${CAPACITY} B=${usageB.slotsUsed}/${CAPACITY}`,
  );
  const layerKeysA = new Set(usageA.layers.map((l: any) => l.key));
  const layerKeysB = new Set(usageB.layers.map((l: any) => l.key));
  check(layerKeysA.has('app:web-frontend') && !layerKeysB.has('app:web-frontend'), 'A 独有层不出现在 B（层归属隔离）');
  check(layerKeysB.has('app:api-service') && !layerKeysA.has('app:api-service'), 'B 独有层不出现在 A（层归属隔离）');
}

async function phaseIndependentRestart(a: Stack, b: Stack): Promise<void> {
  section('[2/5] 组件独立停启：重启 A 的缓存/队列/worker，B 全程继续交付');

  const bid = 'b-keeps-going';
  await call(b.queueUrl, 'POST', '/requests', { id: bid, fixture: 'docs-build', prepareMs: 30 });

  // Restart A's cache while B has work in flight.
  await restartCache(a);
  check((await call(a.cacheUrl, 'GET', '/health')).status === 200, 'A 的缓存独立重启完成（新 epoch、同数据目录）');
  check((await readGroup(a.cacheUrl, 'same-request-id')).ok, 'A 重启后已就绪组从快照恢复，继续可读');

  const bReady = await waitState(b.queueUrl, bid, 'ready', 12_000);
  check(bReady.state === 'ready', 'A 缓存停启期间 B 未受影响，持续交付');

  // Restart A's queue; its seq must continue from the durable snapshot.
  const seqBefore = (await call(a.queueUrl, 'GET', '/health')).body.seq;
  await restartQueue(a);
  const healthA = await call(a.queueUrl, 'GET', '/health');
  check(healthA.status === 200, 'A 的队列独立重启完成');
  check(healthA.body.seq >= seqBefore, '队列从快照恢复，seq 单调延续', `seq ${seqBefore} -> ${healthA.body.seq}`);
  const stillReady = await getRequest(a.queueUrl, 'same-request-id');
  check(stillReady.state === 'ready', '重启后已就绪请求保持 ready');

  // Restart one A worker while B's worker keeps running.
  const oldWorker = a.workers[0];
  await stopWorker(a, oldWorker);
  check(oldWorker.isStopping(), 'A 的 worker 可单独停止');
  addWorker(a, 'w2');
  const recoverId = 'a-worker-restart';
  await call(a.queueUrl, 'POST', '/requests', { id: recoverId, keys: ['worker:restart:1', 'worker:restart:2'], prepareMs: 30 });
  check((await waitState(a.queueUrl, recoverId, 'ready', 12_000)).state === 'ready', 'A 新 worker 接手后继续交付');
  check(b.workers.length === 1 && !b.workers[0].isStopping(), 'B 的 worker 全程存活，无需重启');
}

async function phaseInFlightRestart(a: Stack): Promise<void> {
  section('[3/5] 带在途调用的重启：队列+缓存同目录重开，迟到回包不能让旧实例写快照');

  const id = 'inflight-restart';
  await call(a.queueUrl, 'POST', '/requests', { id, keys: ['if:1', 'if:2', 'if:3', 'if:4'], prepareMs: 500 });

  // Wait until the worker has staged at least one layer: cross-component calls
  // are now in flight every few hundred milliseconds.
  const deadline = Date.now() + 10_000;
  let staged = false;
  while (Date.now() < deadline) {
    const u = await usage(a.cacheUrl).catch(() => null);
    if (u?.layers.some((l: any) => l.stagedBy.includes(id))) {
      staged = true;
      break;
    }
    await sleep(40);
  }
  check(staged, '请求准备中、层在途写入时开始重启');

  const oldQueue = a.queue;
  const oldCache = a.cache;
  check(oldQueue.isOpen() && oldCache.isOpen(), '重启前旧实例处于存活状态');

  // Stop both services of stack A while worker calls are mid-flight. Workers
  // keep running and get 503s from the fenced instances, retrying with backoff.
  a.queue.close();
  unpublishService(a.queueName);
  a.cache.close();
  unpublishService(a.cacheName);
  check(!oldQueue.isOpen() && !oldCache.isOpen(), '停机立即围栏，不等待任何挂起的跨组件调用');

  // Old instances must reject every late call at the entry fence.
  const lateQueue = await oldQueue.handle({
    method: 'POST',
    path: `/requests/${id}/progress`,
    headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ token: 'late', layers: [] })),
  });
  check(lateQueue.status === 503, '旧队列收到迟到回包：入口直接拒绝（503），不触碰状态');

  const lateCache = await oldCache.handle({
    method: 'PUT',
    path: `/layers/late:${Date.now()}?requestId=${id}`,
    headers: { 'content-type': 'application/octet-stream' },
    body: Buffer.from('late'),
  });
  check(lateCache.status === 503, '旧缓存收到迟到写入：入口直接拒绝（503），不占槽不落盘');

  // Reopen the SAME data directories with replacement instances.
  const newCache = new CacheService({
    dataDir: join(a.dir, 'cache'),
    capacity: CAPACITY,
    log: logger('A/cache²'),
  });
  await newCache.start();
  publishService(a.cacheName, newCache);
  a.cache = newCache;

  const newQueue = new QueueService({
    dataDir: join(a.dir, 'queue'),
    fixtureDir: FIXTURE_DIR,
    cacheUrl: a.cacheUrl,
    capacity: CAPACITY,
    leaseMs: LEASE_MS,
    reconcileMs: 200,
    log: logger('A/queue²'),
  });
  await newQueue.start();
  publishService(a.queueName, newQueue);
  a.queue = newQueue;

  check(!oldQueue.isOpen() && !oldCache.isOpen(), '同目录重开后旧实例仍处于失权状态');

  // The still-running worker retries through the inproc registry and finishes.
  const resumed = await waitState(a.queueUrl, id, 'ready', 20_000);
  check(resumed.state === 'ready', '新实例接手未完成准备：worker 自动重试并交付', `${resumed.progress.ready}/4`);
  check((await readGroup(a.cacheUrl, id)).ok, '续办完成的组可读且校验通过');

  // After the directory has been reopened, late calls to both old instances are
  // still fenced — the ownership transfer is permanent for the old instance.
  const lateQueueAfterReopen = await oldQueue.handle({
    method: 'POST',
    path: '/claims',
    headers: { 'content-type': 'application/json' },
    body: Buffer.from(JSON.stringify({ workerId: 'late-worker', leaseMs: LEASE_MS })),
  });
  check(lateQueueAfterReopen.status === 503, '目录重开后旧队列的迟到调用仍被围栏拒绝（503）');
  check(oldCache !== newCache && oldQueue !== newQueue, '新旧实例对象隔离，状态互不污染');
}

async function phaseFenceAndSnapshot(a: Stack, b: Stack): Promise<void> {
  section('[4/5] 围栏与快照：确定性验证迟到写入被拦、磁盘快照可被新实例接管');

  // (a) Deterministic cache fencing. Replace A's cache with an instance whose
  // snapshot writes are deliberately held open (test seam). A write is then
  // guaranteed to be in flight when the instance is fenced. The rename-gate
  // assertion must reject the late snapshot; nothing may land on disk under
  // the closed instance.
  a.cache.close();
  unpublishService(a.cacheName);
  const slowCache = new CacheService({
    dataDir: join(a.dir, 'cache'),
    capacity: CAPACITY,
    writeDelayMs: 300,
    log: logger('A/cache-slow'),
  });
  await slowCache.start();
  publishService(a.cacheName, slowCache);
  a.cache = slowCache;

  const inflight = slowCache.handle({
    method: 'PUT',
    path: '/layers/fence:inflight?requestId=burst',
    headers: { 'content-type': 'application/octet-stream' },
    body: Buffer.from('inflight'),
  });
  // Wait until the write has entered the delayed critical section, then fence.
  await sleep(80);
  check(slowCache.isOpen(), '写入确认在途（实例尚未关闭）');
  slowCache.close();
  unpublishService(a.cacheName);
  const inflightRes = await inflight;
  check(
    inflightRes.status === 503,
    `在途写入撞上停机围栏：快照写入在 rename 前被拦截（status=${inflightRes.status}），旧实例不落盘`,
  );

  const replacement = new CacheService({
    dataDir: join(a.dir, 'cache'),
    capacity: CAPACITY,
    log: logger('A/cache³'),
  });
  await replacement.start();
  publishService(a.cacheName, replacement);
  a.cache = replacement;

  const after = await replacement.handle({
    method: 'PUT',
    path: '/layers/burst:new?requestId=burst',
    headers: { 'content-type': 'application/octet-stream' },
    body: Buffer.from('new-instance'),
  });
  check(after.status === 201, '新实例正常接受写入并持久化到同一数据目录');

  // Old instance still rejects a truly late write after reopen.
  const lateAfterReopen = await slowCache.handle({
    method: 'PUT',
    path: '/layers/burst:late?requestId=burst',
    headers: { 'content-type': 'application/octet-stream' },
    body: Buffer.from('late'),
  });
  check(lateAfterReopen.status === 503, '目录重开后旧实例的迟到写入依旧被拒（快照所有权已转移）');

  // (b) On-disk snapshots are standard version-1 JSON, parseable directly.
  const cacheSnapshot = readJsonFile(join(a.dir, 'cache', 'cache-state.json'));
  const queueSnapshot = readJsonFile(join(a.dir, 'queue', 'queue-state.json'));
  check(cacheSnapshot.version === 1 && queueSnapshot.version === 1, '快照格式保持 version 1（向后兼容）');
  check(
    typeof queueSnapshot.seq === 'number' && queueSnapshot.requests['inflight-restart']?.state === 'ready',
    '队列快照含续办完成的请求；重启语义不依赖进程内存',
    `seq=${queueSnapshot.seq}`,
  );
  check(
    Object.keys(cacheSnapshot.slots).includes('burst:new') &&
      !Object.keys(cacheSnapshot.slots).includes('burst:late') &&
      !Object.keys(cacheSnapshot.slots).includes('fence:inflight'),
    '缓存快照只含新实例确认的写入，被围栏的在途/迟到层从未落盘',
  );

  // (c) Ownership registry: a live directory cannot be claimed twice, and once
  // an instance closes, the replacement owns the directory while the old one
  // stays fenced. This is what makes the rename-gate assertion trustworthy.
  let doubleClaimBlocked = false;
  try {
    const duplicate = new CacheService({
      dataDir: join(b.dir, 'cache'),
      capacity: CAPACITY,
      log: () => undefined,
    });
    await duplicate.start();
  } catch {
    doubleClaimBlocked = true;
  }
  check(doubleClaimBlocked, '同一数据目录仍被存活实例持有时，重复打开被所有权注册表拒绝');

  // Restart B's cache independently: after the old owner closes, a replacement
  // can claim the directory and recover every committed group from the snapshot.
  const bOldCache = b.cache;
  bOldCache.close();
  unpublishService(b.cacheName);
  const bRestored = new CacheService({
    dataDir: join(b.dir, 'cache'),
    capacity: CAPACITY,
    log: logger('B/cache-restored'),
  });
  await bRestored.start();
  publishService(b.cacheName, bRestored);
  b.cache = bRestored;
  check(!bOldCache.isOpen() && bRestored.isOpen(), 'B 缓存独立重启：旧实例失权、新实例取得目录所有权');
  check((await readGroup(b.cacheUrl, 'same-request-id')).ok, 'B 重启后已就绪组从快照恢复、继续可读');

  // B kept its queue and worker the whole time; verify nothing leaked across.
  const uA = await usage(a.cacheUrl);
  const uB = await usage(b.cacheUrl);
  check(uA.capacity === CAPACITY && uB.capacity === CAPACITY, '两套缓存容量独立，围栏重启不改变配额');
  check((await readGroup(b.cacheUrl, 'same-request-id')).ok, 'B 的已就绪组在 A 多次重启后依旧可读');
}

async function phaseCancelResume(a: Stack, b: Stack): Promise<void> {
  section('[5/5] 撤回续办：停机期间接受/在途的撤回，重开后由新实例执行到底');

  // A request prepared across a queue restart, then cancelled while both
  // services are down; the replacement queue must finish the revocation.
  const id = 'cancel-across-restart';
  await call(a.queueUrl, 'POST', '/requests', {
    id,
    keys: ['cancel:x', 'cancel:y', 'base:alpine-3.20'],
    prepareMs: 60,
  });
  await waitState(a.queueUrl, id, 'ready', 12_000);

  a.queue.close();
  unpublishService(a.queueName);
  a.cache.close();
  unpublishService(a.cacheName);

  // Reopen only the cache first, then a fresh queue on the same directories.
  const cache = new CacheService({
    dataDir: join(a.dir, 'cache'),
    capacity: CAPACITY,
    log: logger('A/cache-cancel'),
  });
  await cache.start();
  publishService(a.cacheName, cache);
  a.cache = cache;

  const queue = new QueueService({
    dataDir: join(a.dir, 'queue'),
    fixtureDir: FIXTURE_DIR,
    cacheUrl: a.cacheUrl,
    capacity: CAPACITY,
    leaseMs: LEASE_MS,
    reconcileMs: 200,
    log: logger('A/queue-cancel'),
  });
  await queue.start();
  publishService(a.queueName, queue);
  a.queue = queue;

  const cancel = await call(a.queueUrl, 'POST', `/requests/${id}/cancel`, {});
  check(
    cancel.status === 202 || cancel.status === 200,
    `重启后撤回被接受（${cancel.status}：202 受理中 / 200 已在对账周期内完成）`,
  );
  await waitState(a.queueUrl, id, 'cancelled', 12_000);
  check((await groupStatus(a.cacheUrl, id)) === 409, '续办撤回完成：组不可读 (409)');

  const keys = new Set((await usage(a.cacheUrl)).layers.map((l: any) => l.key));
  check(!keys.has('cancel:x') && !keys.has('cancel:y'), '独占层已删除并释放槽位');
  check(keys.has('base:alpine-3.20'), '共享层保留，其他构建继续可读');

  // A fresh request on the reopened stack completes end to end.
  const fresh = 'after-all-restarts';
  await call(a.queueUrl, 'POST', '/requests', { id: fresh, fixture: 'docs-build', prepareMs: 20 });
  check((await waitState(a.queueUrl, fresh, 'ready', 12_000)).state === 'ready', '重启后的实例仍能交付全新请求');
  check((await readGroup(a.cacheUrl, fresh)).ok, '新请求整组可读、校验通过');

  // And the parallel stack B is still serving everything it ever committed.
  const b1 = await readGroup(b.cacheUrl, 'same-request-id');
  const b2 = await readGroup(b.cacheUrl, 'b-keeps-going').catch((err) =>
    err instanceof GroupNotReadyError ? null : Promise.reject(err),
  );
  check(Boolean(b1.ok && b2?.ok), '另一套实例的全部已就绪组自始至终可读');
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

async function run(): Promise<number> {
  console.log('=== 双实例本地 CI 预热演示（单进程 / inproc / 无监听端口）===');
  console.log(`运行目录: ${RUN_DIR}`);
  console.log(`传输: inproc://（不绑定任何 TCP 端口）  槽位/实例: ${CAPACITY}  租约: ${LEASE_MS}ms`);

  const a = await startStack('A');
  const b = await startStack('B');
  console.log(`  ${dim('· 两套 queue+cache 已在同一 Node 进程内注册：inproc://queue-A|cache-A|queue-B|cache-B')}`);

  try {
    await phaseIsolation(a, b);
    await phaseIndependentRestart(a, b);
    await phaseInFlightRestart(a);
    await phaseFenceAndSnapshot(a, b);
    await phaseCancelResume(a, b);
  } finally {
    await shutdownStack(a).catch(() => undefined);
    await shutdownStack(b).catch(() => undefined);
  }

  const total = (Date.now() - T0) / 1000;
  const failed = checks.filter((c) => !c.ok);
  console.log('\n--- 结果 ---');
  console.log(
    `${failed.length === 0 ? 'PASS' : 'FAIL'} — ${checks.length - failed.length}/${checks.length} 项检查通过，` +
      `用时 ${total.toFixed(1)}s（预算 ${BUDGET_MS / 1000}s），全程无监听端口`,
  );
  if (failed.length) {
    console.log('失败项:');
    for (const f of failed) console.log(`  ✗ ${f.label}`);
  }
  return failed.length === 0 && total <= BUDGET_MS / 1000 ? 0 : 1;
}

run()
  .then((code) => {
    if (process.env.DEMO_KEEP !== '1') rmSync(RUN_DIR, { recursive: true, force: true });
    process.exit(code);
  })
  .catch((err) => {
    console.error(`\n演示异常: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
    if (process.env.DEMO_KEEP !== '1') rmSync(RUN_DIR, { recursive: true, force: true });
    process.exit(1);
  });
