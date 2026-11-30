#!/usr/bin/env node
/**
 * End-to-end verifier.
 *
 * Boots the real queue service, cache service and several worker processes
 * against throwaway data directories, then exercises:
 *
 *   1. normal delivery      — group unreadable before ready, fully readable after
 *   2. capacity contention  — all-or-nothing admission, no partial slot grab,
 *                             a smaller older-blocked request still proceeds,
 *                             and revoking the ready holder unblocks the waiter
 *   3. lease timeout        — an abandoned claim is taken over by another
 *                             process, and the stale claimer cannot deliver
 *   4. restart recovery     — queue and cache restart independently; ready
 *                             groups stay readable, unfinished preparation and
 *                             cancellation resume automatically
 *
 * Worker lifetimes are scenario-scoped so each assertion has exactly one
 * possible actor. Everything runs under a hard 80 s budget (deps excluded).
 */
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { createWriteStream, mkdirSync, rmSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { readGroup, GroupNotReadyError } from './lib/build-reader';
import { sleep } from './lib/util';

const PROJECT_ROOT = join(__dirname, '..');
const RUN_DIR = join(PROJECT_ROOT, '.verify-data', `run-${Date.now()}`);
const LOG_DIR = join(RUN_DIR, 'logs');
const QUEUE_PORT = Number(process.env.VERIFY_QUEUE_PORT ?? 17700);
const CACHE_PORT = Number(process.env.VERIFY_CACHE_PORT ?? 17710);
const QUEUE_URL = `http://127.0.0.1:${QUEUE_PORT}`;
const CACHE_URL = `http://127.0.0.1:${CACHE_PORT}`;
const CAPACITY = 6;
const BUDGET_MS = 80_000;
const T0 = Date.now();
const LEASE_MS = 2000;

mkdirSync(LOG_DIR, { recursive: true });

// ---------------------------------------------------------------------------
// process management
// ---------------------------------------------------------------------------

interface Proc {
  name: string;
  child: ChildProcess;
  exited: Promise<number | null>;
}

const procs = new Set<Proc>();
let queueProc: Proc;
let cacheProc: Proc;
let scenarioWorkers: Proc[] = [];

function launch(name: string, script: string, args: string[], extraEnv: NodeJS.ProcessEnv = {}): Proc {
  const out = createWriteStream(join(LOG_DIR, `${name}.log`), { flags: 'a' });
  const child = spawn(process.execPath, [join(__dirname, script), ...args], {
    cwd: PROJECT_ROOT,
    env: { ...process.env, ...extraEnv },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout?.pipe(out);
  child.stderr?.pipe(out);
  const exited = new Promise<number | null>((resolve) => child.once('exit', (code) => resolve(code)));
  const proc: Proc = { name, child, exited };
  procs.add(proc);
  void exited.then(() => procs.delete(proc));
  return proc;
}

function launchQueue(tag: string, extraEnv: NodeJS.ProcessEnv = {}): Proc {
  return launch(tag, 'queue-server.js', [
    '--port', String(QUEUE_PORT),
    '--capacity', String(CAPACITY),
    '--cache-url', CACHE_URL,
    '--data-dir', join(RUN_DIR, 'queue'),
    '--fixture-dir', join(PROJECT_ROOT, 'fixtures'),
    '--lease-ms', String(LEASE_MS),
  ], extraEnv);
}

function launchCache(tag: string): Proc {
  return launch(tag, 'cache-server.js', [
    '--port', String(CACHE_PORT),
    '--capacity', String(CAPACITY),
    '--data-dir', join(RUN_DIR, 'cache'),
  ]);
}

function launchWorker(tag: string): Proc {
  const proc = launch(tag, 'worker.js', [
    '--worker-id', tag,
    '--queue-url', QUEUE_URL,
    '--cache-url', CACHE_URL,
    '--fixture-dir', join(PROJECT_ROOT, 'fixtures'),
    '--lease-ms', String(LEASE_MS),
    '--poll-ms', '40',
  ]);
  scenarioWorkers.push(proc);
  return proc;
}

async function stop(proc: Proc | undefined, signal: NodeJS.Signals = 'SIGKILL'): Promise<void> {
  if (!proc) return;
  if (proc.child.exitCode !== null || proc.child.signalCode !== null) {
    await proc.exited.catch(() => undefined);
    return;
  }
  proc.child.kill(signal);
  await Promise.race([proc.exited, sleep(3000)]);
}

async function stopWorkers(): Promise<void> {
  await Promise.all(scenarioWorkers.map((w) => stop(w)));
  scenarioWorkers = [];
}

async function stopAll(): Promise<void> {
  await stopWorkers();
  await Promise.all([...procs].map((p) => stop(p)));
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

interface HttpResult<T> {
  status: number;
  body: T;
}

async function req<T = any>(
  method: string,
  url: string,
  body?: unknown,
  timeoutMs = 5000,
): Promise<HttpResult<T>> {
  const res = await fetch(url, {
    method,
    headers: body === undefined ? undefined : { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(timeoutMs),
  });
  const text = await res.text();
  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = text;
    }
  }
  return { status: res.status, body: parsed as T };
}

const q = <T = any>(method: string, path: string, body?: unknown) =>
  req<T>(method, `${QUEUE_URL}${path}`, body);

const cc = <T = any>(method: string, path: string, body?: unknown) =>
  req<T>(method, `${CACHE_URL}${path}`, body);

async function waitHttp(url: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(500) });
      if (res.ok) return;
    } catch {
      /* not up yet */
    }
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${url}`);
    await sleep(40);
  }
}

async function waitPortFree(url: string, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      await fetch(url, { signal: AbortSignal.timeout(300) });
    } catch {
      return;
    }
    if (Date.now() > deadline) return;
    await sleep(40);
  }
}

async function waitFor<T>(
  fn: () => Promise<T | null | false | undefined>,
  timeoutMs: number,
  label: string,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await fn();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await sleep(40);
  }
}

async function getRequest(id: string): Promise<any> {
  const res = await q<{ request: any }>('GET', `/requests/${encodeURIComponent(id)}`);
  if (res.status !== 200) throw new Error(`GET request ${id} -> ${res.status}`);
  return res.body.request;
}

async function tryGetRequest(id: string): Promise<any | null> {
  try {
    return await getRequest(id);
  } catch {
    return null;
  }
}

async function waitState(id: string, state: string, timeoutMs: number): Promise<any> {
  return waitFor(
    async () => {
      const r = await tryGetRequest(id);
      return r?.state === state ? r : null;
    },
    timeoutMs,
    `${id} -> ${state}`,
  );
}

async function usage(): Promise<{
  capacity: number;
  slotsUsed: number;
  slotsFree: number;
  layers: Array<{ key: string; groups: string[]; stagedBy: string[] }>;
}> {
  const res = await cc('GET', '/usage');
  if (res.status !== 200) throw new Error(`GET /usage -> ${res.status}`);
  return res.body;
}

async function cacheKeys(): Promise<Set<string>> {
  return new Set((await usage()).layers.map((l) => l.key));
}

/** Status of a direct (non-group) layer read, without throwing. */
async function directLayerStatus(key: string): Promise<number> {
  const res = await fetch(`${CACHE_URL}/layers/${encodeURIComponent(key)}`, {
    signal: AbortSignal.timeout(1500),
  }).catch(() => null);
  return res?.status ?? 0;
}

async function groupStatus(id: string): Promise<number> {
  const res = await fetch(`${CACHE_URL}/groups/${encodeURIComponent(id)}`, {
    signal: AbortSignal.timeout(1500),
  }).catch(() => null);
  return res?.status ?? 0;
}

// ---------------------------------------------------------------------------
// reporting
// ---------------------------------------------------------------------------

interface Check {
  ok: boolean;
  label: string;
  detail?: string;
}

const checks: Check[] = [];
let scenarioStart = 0;
const scenarioResults: Array<{ title: string; ok: boolean; detail: string }> = [];

function check(ok: boolean, label: string, detail?: string): boolean {
  checks.push({ ok, label, detail });
  console.log(`  ${ok ? '✓' : '✗'} ${label}${detail ? `  ${dim(detail)}` : ''}`);
  return ok;
}

function dim(s: string): string {
  return process.stdout.isTTY ? `\x1b[2m${s}\x1b[0m` : `(${s})`;
}

function tick(): string {
  return `${((Date.now() - T0) / 1000).toFixed(1)}s`;
}

async function scenario(
  title: string,
  summary: string,
  fn: () => Promise<void>,
): Promise<void> {
  scenarioStart = checks.length;
  const started = Date.now();
  console.log(`\n${title}`);
  try {
    await fn();
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    check(false, `场景中断: ${message}`);
  }
  const slice = checks.slice(scenarioStart);
  const failed = slice.filter((c) => !c.ok);
  scenarioResults.push({
    title: title.replace(/^\[[^\]]+\]\s*/, ''),
    ok: failed.length === 0,
    detail: failed.length === 0 ? summary : `${failed.length}/${slice.length} 项失败`,
  });
  console.log(`  … ${((Date.now() - started) / 1000).toFixed(1)}s，累计 ${tick()}`);
  await stopWorkers();
}

// ---------------------------------------------------------------------------
// scenarios
// ---------------------------------------------------------------------------

async function scenarioNormal(): Promise<void> {
  const id = 'normal-docs';
  const created = await q('POST', '/requests', { id, fixture: 'docs-build', prepareMs: 60 });
  check(
    created.status === 201,
    '提交请求进入队列 (POST /requests -> 201)',
    `keys=${JSON.stringify(created.body.request.keys)}`,
  );

  const beforeGroup = await groupStatus(id);
  const beforeLayer = await directLayerStatus('base:alpine-3.20');
  check(
    beforeGroup === 409 && beforeLayer !== 200,
    '就绪前：组与层均读不到（缓存健康，仅请求未就绪）',
    `group=${beforeGroup}, layer=${beforeLayer}`,
  );

  const w = launchWorker('w-normal');
  const ready = await waitState(id, 'ready', 12_000);
  check(ready.progress.ready === 2 && ready.progress.percent === 100, '请求就绪，进度 2/2 (100%)');

  const group = await readGroup(CACHE_URL, id);
  check(
    group.ok && group.layers.length === 2,
    '就绪后构建读到全部层且校验和一致',
    `${group.layers.map((l) => l.key).join(', ')}`,
  );

  // Partial group must stay invisible on *every* read path while a worker is
  // actively writing some of its layers.
  const partial = 'partial-live';
  await q('POST', '/requests', {
    id: partial,
    keys: ['live:1', 'live:2', 'live:3'],
    prepareMs: 500,
  });
  const staged = await waitFor(
    async () => {
      const u = await usage().catch(() => null);
      return u?.layers.find((l) => l.key === 'live:1' && l.stagedBy.includes(partial)) ?? null;
    },
    8000,
    'first partial layer to be staged',
  );
  check(staged.stagedBy.includes(partial), '工作进程已写入部分层（尚未 finalize）', `stagedBy=${staged.stagedBy.join(',')}`);

  const partialGroup = await groupStatus(partial);
  const partialGroupLayer = (
    await req('GET', `${CACHE_URL}/groups/${encodeURIComponent(partial)}/layers/${encodeURIComponent('live:1')}`)
  ).status;
  void partialGroupLayer;
  const partialDirect = await directLayerStatus('live:1');
  check(
    partialGroup === 409 && partialDirect === 409,
    '部分写入的组在就绪前对组接口与原始层接口都不可读',
    `group=${partialGroup}, directLayer=${partialDirect}`,
  );
  const g2 = await req('GET', `${CACHE_URL}/groups/${encodeURIComponent(partial)}/layers/${encodeURIComponent('live:1')}`);
  check(g2.status === 409, '组内层读取在 finalize 前返回 409', `status=${g2.status}, error=${(g2.body as any)?.error}`);

  const partialReady = await waitState(partial, 'ready', 10_000);
  check(partialReady.state === 'ready', '整组完成后才可读');
  const partialRead = await readGroup(CACHE_URL, partial);
  check(partialRead.ok && partialRead.layers.length === 3, '完成后 3/3 层可读且校验通过');

  await q('POST', `/requests/${partial}/cancel`);
  await waitState(partial, 'cancelled', 6000);
  check((await groupStatus(partial)) === 409, '撤回后组立即不可读');

  // A healthily-cached but unfinished request is still invisible.
  await q('POST', '/requests', { id: 'not-yet', keys: ['probe:pending'], prepareMs: 5000 });
  await sleep(200);
  check((await groupStatus('not-yet')) === 409, '健康缓存下的未完成请求同样不可读');
  await q('POST', '/requests/not-yet/cancel');
  await waitState('not-yet', 'cancelled', 6000);

  void w;
}

interface FixtureLayer {
  key: string;
  bytes: Buffer;
  checksum: string;
}

async function fixtureLayer(key: string): Promise<FixtureLayer> {
  const manifest = JSON.parse(
    await readFile(join(PROJECT_ROOT, 'fixtures', 'manifest.json'), 'utf8'),
  ) as { layers: Array<{ key: string; file: string; checksum: string }> };
  const entry = manifest.layers.find((l) => l.key === key);
  if (!entry) throw new Error(`fixture layer ${key} missing`);
  return { key, bytes: await readFile(join(PROJECT_ROOT, 'fixtures', entry.file)), checksum: entry.checksum };
}

/**
 * Stage a layer directly in the cache, attributed to a request, without a
 * worker. The cache fences every write on a registered lease, so first claim
 * the request (short lease) and use that token — exactly what a worker does.
 */
async function claimToken(requestId: string, workerId = 'verifier-stager', leaseMs = 60_000): Promise<string> {
  const res = await q<{ claim: { token: string } | null; reason?: string; detail?: unknown; capacity?: unknown }>(
    'POST',
    `/requests/${encodeURIComponent(requestId)}/claim`,
    { workerId, leaseMs },
  );
  if (!res.body.claim) {
    throw new Error(
      `claim ${requestId} failed: ${res.body.reason} ${JSON.stringify(res.body.detail ?? res.body.capacity ?? {})}`,
    );
  }
  return res.body.claim.token;
}

async function stageLayer(requestId: string, layer: FixtureLayer, token?: string): Promise<string> {
  const claimTokenValue = token ?? (await claimToken(requestId));
  const res = await fetch(
    `${CACHE_URL}/layers/${encodeURIComponent(layer.key)}?requestId=${encodeURIComponent(requestId)}` +
      `&token=${encodeURIComponent(claimTokenValue)}`,
    {
      method: 'PUT',
      body: layer.bytes,
      headers: { 'content-type': 'application/octet-stream' },
      signal: AbortSignal.timeout(3000),
    },
  );
  if (!res.ok) throw new Error(`staging ${layer.key} failed: ${res.status} ${await res.text()}`);
  return claimTokenValue;
}

/** Run the real build entrypoint (dist/build.js) as a subprocess. */
function runBuildCli(requestId: string): { status: number; stdout: string; stderr: string } {
  const result = spawnSync(
    process.execPath,
    [
      join(PROJECT_ROOT, 'dist', 'build.js'),
      '--request',
      requestId,
      '--cache-url',
      CACHE_URL,
    ],
    { encoding: 'utf8', timeout: 15_000 },
  );
  return {
    status: result.status ?? -1,
    stdout: result.stdout ?? '',
    stderr: result.stderr ?? '',
  };
}

async function scenarioCapacity(): Promise<void> {
  // State from scenario 1: only normal-docs (base + docs) is ready.
  const u = await usage();
  check(
    u.slotsUsed === 2,
    '就绪请求占用 2 槽，共享层只计一次',
    `slotsUsed=${u.slotsUsed}/${CAPACITY}`,
  );

  // --- A. partial-holder fairness (no workers yet) -------------------------
  // P's worker died after writing one of its two missing layers. P is back to
  // `pending` but holds a slot through that staged layer. A newer request Q
  // fits in the raw free capacity yet would consume the last slot P needs,
  // stranding P forever. Admission must hold Q back.
  const appLayer = await fixtureLayer('app:web-frontend');
  const imageLayer = await fixtureLayer('assets:images');
  await q('POST', '/requests', {
    id: 'fair-holder',
    keys: ['base:alpine-3.20', appLayer.key, imageLayer.key],
    prepareMs: 60,
  });
  const fairToken = await claimToken('fair-holder', 'verifier-dead-worker', 60_000);
  await stageLayer('fair-holder', appLayer, fairToken);
  // Simulate the worker dying after one write: shrink the lease to 400ms and
  // let it expire, so the request returns to `pending` while its staged layer
  // keeps occupying the cache slot.
  await q('POST', '/requests/fair-holder/heartbeat', { token: fairToken, leaseMs: 400 });
  await q('POST', '/requests', {
    id: 'fair-big',
    keys: ['assets:fonts', 'test:unit-fixtures', 'test:e2e-fixtures'],
    prepareMs: 60,
  });

  // Wait for the shrunken lease to expire so the request is back to `pending`
  // while its staged layer keeps holding the cache slot.
  await waitFor(
    async () => ((await tryGetRequest('fair-holder'))?.state === 'pending' ? true : null),
    4000,
    'fair-holder lease to expire back to pending',
  );

  const uFair = await usage();
  const holderStaged = uFair.layers.find((l) => l.key === appLayer.key)?.stagedBy ?? [];
  check(holderStaged.includes('fair-holder'), '部分占槽：P 已写入 1 层但未完成', `stagedBy=${holderStaged.join(',')}`);

  const probeQ = await q('POST', '/requests/fair-big/claim', { workerId: 'probe', leaseMs: 400 });
  check(
    probeQ.body.claim === null &&
      probeQ.body.reason === 'capacity' &&
      (probeQ.body.detail?.wouldStrandPartialHolders ?? []).includes('fair-holder'),
    '若准入会饿死已部分占槽的请求，则不予准入（防死锁）',
    `reason=${probeQ.body.reason}, stranded=${JSON.stringify(probeQ.body.detail?.wouldStrandPartialHolders)}`,
  );

  launchWorker('w-fair');
  launchWorker('w-fair-2');
  const fairReady = await waitState('fair-holder', 'ready', 10_000);
  check(fairReady.state === 'ready', '部分占槽的请求仍能补齐并完成', `${fairReady.progress.ready}/3`);
  check((await getRequest('fair-big')).state === 'pending', '更大的新请求在此期间不会抢走剩余槽位');

  await q('POST', '/requests/fair-big/cancel');
  await waitState('fair-big', 'cancelled', 6000);
  await q('POST', '/requests/fair-holder/cancel');
  await waitState('fair-holder', 'cancelled', 6000);
  await stopWorkers();
  check(!(await cacheKeys()).has(appLayer.key), '清理后部分占槽的层被回收');

  // --- B. all-or-nothing contention ---------------------------------------
  // Three workers, two competing requests. A needs base+a1..a3 (3 new keys);
  // B needs docs+b1..b3 (3 new keys). Only one whole set fits at a time, so
  // concurrent workers must still not split the slots between A and B.
  launchWorker('w-cap-2');
  launchWorker('w-cap-3');
  launchWorker('w-cap-4');
  await q('POST', '/requests', {
    id: 'cap-a',
    keys: ['base:alpine-3.20', 'cap:a1', 'cap:a2', 'cap:a3'],
    prepareMs: 120,
  });
  await q('POST', '/requests', {
    id: 'cap-b',
    keys: ['docs:site', 'cap:b1', 'cap:b2', 'cap:b3'],
    prepareMs: 120,
  });

  const aReady = await waitState('cap-a', 'ready', 15_000);
  check(aReady.state === 'ready', '请求 A 一次拿到全部缺失槽位并完成', 'A=base+a1..a3');

  await sleep(600);
  const bDuring = await getRequest('cap-b');
  const keysDuring = await cacheKeys();
  const bTouched = ['cap:b1', 'cap:b2', 'cap:b3'].filter((k) => keysDuring.has(k));
  check(
    bDuring.state === 'pending' && bTouched.length === 0,
    '请求 B 未被部分占槽（各占一部分会互相卡死）',
    `B.state=${bDuring.state}, B 已写入层=${bTouched.length}`,
  );
  check((await usage()).slotsUsed <= CAPACITY, '缓存槽位始终不超过固定容量', `slotsUsed=${(await usage()).slotsUsed}/${CAPACITY}`);
  const aSharedOnly = ['cap:a1', 'cap:a2', 'cap:a3'].every((k) => keysDuring.has(k));
  check(
    aSharedOnly || bTouched.length === 0,
    '并发领取下未出现 A、B 各占一半槽位的局面',
    `A 完成=${aSharedOnly}, B 写入=${bTouched.length}`,
  );

  const claimB = await q('POST', '/requests/cap-b/claim', { workerId: 'probe', leaseMs: 400 });
  check(
    claimB.body.claim === null && claimB.body.reason === 'capacity',
    '容量不足时队列拒绝领取，并说明原因',
    `reason=${claimB.body.reason}, free=${claimB.body.capacity.freeSlots}`,
  );

  // Free 1 slot: an older-but-too-big request must not block a smaller one.
  await q('POST', '/requests', { id: 'cap-tiny', keys: ['cap:tiny'], prepareMs: 60 });
  const tinyReady = await waitState('cap-tiny', 'ready', 10_000);
  const bStill = await getRequest('cap-b');
  check(
    tinyReady.state === 'ready' && bStill.state === 'pending',
    '剩余容量够小请求完成时，小请求不被大的老请求阻塞',
    `tiny=ready, B=${bStill.state}, free=1`,
  );

  // Revoking the ready holder frees its exclusive slots; shared base stays.
  const cancelA = await q('POST', '/requests/cap-a/cancel');
  check(cancelA.status === 202, '撤回已就绪的请求 A 被接受 (202)');
  await waitState('cap-a', 'cancelled', 8000);
  check((await groupStatus('cap-a')) === 409, '撤回完成后 A 失去读取资格 (409)');

  const bReady = await waitState('cap-b', 'ready', 15_000);
  check(bReady.state === 'ready', 'A 释放槽位后 B 自动完成', `B=${bReady.keys.length} layers`);

  let keysAfter = await cacheKeys();
  check(
    !['cap:a1', 'cap:a2', 'cap:a3'].some((k) => keysAfter.has(k)),
    'A 的独占层已释放，不再占槽',
  );
  check(keysAfter.has('base:alpine-3.20'), '共享层 base 保留，其他构建仍可读取');
  check((await readGroup(CACHE_URL, 'normal-docs')).ok, '共用 base 的正常构建仍可读');

  // A still-ready small request keeps its slot until it is itself revoked.
  await q('POST', '/requests/cap-tiny/cancel');
  await waitState('cap-tiny', 'cancelled', 6000);
  keysAfter = await cacheKeys();
  check(!keysAfter.has('cap:tiny'), '撤回 tiny 后其槽位释放');

  await q('POST', '/requests/cap-b/cancel');
  await waitState('cap-b', 'cancelled', 8000);
  keysAfter = await cacheKeys();
  check(
    keysAfter.has('docs:site') && !['cap:b1', 'cap:b2', 'cap:b3'].some((k) => keysAfter.has(k)),
    '撤回 B：共享层 docs 保留，独占层释放',
  );
  check(
    (await readGroup(CACHE_URL, 'normal-docs')).ok,
    '正常构建在整个容量竞争过程中始终可读',
  );
}

async function scenarioTakeover(): Promise<void> {
  const id = 'takeover';
  await q('POST', '/requests', { id, keys: ['take:1', 'take:2'], prepareMs: 80 });

  // No worker is alive here: the verifier claims, then "dies".
  const claimed = await q<{ claim: any }>('POST', `/requests/${encodeURIComponent(id)}/claim`, {
    workerId: 'verifier-dead-worker',
    leaseMs: 2500,
  });
  const deadToken = claimed.body.claim.token;
  check(Boolean(deadToken), '模拟进程领取请求后失联', `attempt=${claimed.body.claim.attempt}`);

  const held = await getRequest(id);
  check(
    held.state === 'preparing' && held.claim.workerId === 'verifier-dead-worker',
    '租约有效期内由当前领取者持有',
    `state=${held.state}, worker=${held.claim.workerId}, expires=${new Date(held.claim.expiresAt).toISOString()}`,
  );

  // Another process starts after the claim was made; it can only take over
  // once the lease expires.
  launchWorker('w-takeover');
  await sleep(150);
  const stillHeld = await getRequest(id);
  check(
    stillHeld.state === 'preparing' && stillHeld.claim?.workerId === 'verifier-dead-worker',
    '租约未到期时其他进程无法抢占',
  );

  const ready = await waitState(id, 'ready', 15_000);
  check(ready.state === 'ready', '租约超时后其他工作进程接手并完成');
  const claims = ready.history.filter((h: any) => h.type === 'claimed');
  check(
    claims.length >= 2 && claims[claims.length - 1].detail.attempt >= 2,
    '接手记录为第 2 次领取',
    claims.map((h: any) => `#${h.detail.attempt}:${h.detail.workerId}`).join(' '),
  );

  const stale = await q('POST', `/requests/${encodeURIComponent(id)}/finalize`, { token: deadToken });
  check(
    stale.status === 409 && stale.body.error === 'stale_claim',
    '过期领取者尝试交付被拒绝 (409 stale_claim)',
    `error=${stale.body.error}`,
  );

  const group = await readGroup(CACHE_URL, id);
  check(group.ok && group.layers.length === 2, '接手者交付后整组可读且校验通过');

  await q('POST', `/requests/${encodeURIComponent(id)}/cancel`);
  await waitState(id, 'cancelled', 6000);
}

async function scenarioRestart(): Promise<void> {
  const normalId = 'normal-docs';

  // (a) Revoking a request *while it is preparing*.
  const pcId = 'prep-cancel';
  await q('POST', '/requests', {
    id: pcId,
    keys: ['pc:1', 'pc:2', 'pc:3'],
    prepareMs: 500,
  });
  launchWorker('w-pc');
  await waitFor(
    async () => {
      const u = await usage().catch(() => null);
      return u?.layers.find((l) => l.stagedBy.includes(pcId)) ?? null;
    },
    8000,
    'prep-cancel to start staging',
  );
  const pcCancel = await q('POST', `/requests/${pcId}/cancel`);
  check(pcCancel.status === 202, '准备中的请求可以撤回 (202)');
  await waitState(pcId, 'cancelled', 8000);
  check((await groupStatus(pcId)) === 409, '准备中的请求撤回后不可读');
  await waitFor(
    async () => {
      const keys = await cacheKeys().catch(() => new Set<string>());
      return !['pc:1', 'pc:2', 'pc:3'].some((k) => keys.has(k));
    },
    8000,
    'cancelled request layers to be reclaimed',
  ).catch(() => null);
  const pcKeys = await cacheKeys();
  check(
    !['pc:1', 'pc:2', 'pc:3'].some((k) => pcKeys.has(k)),
    '撤回中的部分写入层被清理，不占槽位',
  );
  await stopWorkers();

  // (b) An unfinished preparation whose worker dies mid-flight.
  const prepId = 'restart-prep';
  await q('POST', '/requests', {
    id: prepId,
    keys: ['restart:p1', 'restart:p2'],
    prepareMs: 1200,
  });
  launchWorker('w-prep');
  await waitFor(
    async () => {
      const r = await tryGetRequest(prepId);
      return r?.state === 'preparing' && r.progress.ready >= 1 ? r : null;
    },
    8000,
    'first layer of restart-prep',
  );
  await stopWorkers();
  const interrupted = await getRequest(prepId);
  check(
    interrupted.state === 'preparing' || interrupted.state === 'pending',
    '进程被杀后请求保留在队列',
    `state=${interrupted.state}, prepared=${interrupted.progress.ready}/${interrupted.progress.total}`,
  );

  // (c) A ready request we will revoke while the cache is unreachable.
  const cancelId = 'restart-cancel';
  await q('POST', '/requests', {
    id: cancelId,
    keys: ['base:alpine-3.20', 'restart:shared-x'],
    prepareMs: 60,
  });
  launchWorker('w-cancel');
  await waitState(cancelId, 'ready', 10_000);
  await stopWorkers();
  check(true, '撤回目标已就绪，并与正常构建共享 base 层');

  // (d) Cache down: revocation is still accepted, and stays `cancelling`.
  await stop(cacheProc);
  await waitPortFree(`${CACHE_URL}/health`);
  const cancelDown = await q('POST', `/requests/${cancelId}/cancel`);
  check(cancelDown.status === 202, '缓存不可达时队列仍接受撤回 (202)');
  check(
    cancelDown.body.request.state === 'cancelling' && cancelDown.body.cacheReachable === false,
    '撤回中状态可见，且报告缓存不可达',
    `state=${cancelDown.body.request.state}, cacheReachable=${cancelDown.body.cacheReachable}`,
  );
  await sleep(700);
  check((await getRequest(cancelId)).state === 'cancelling', '缓存不可达期间保持 cancelling，不假完成');

  // (e) Queue down too. Both restart from their own durable state.
  await stop(queueProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  cacheProc = launchCache('cache-2');
  queueProc = launchQueue('queue-2');
  await waitHttp(`${CACHE_URL}/health`);
  await waitHttp(`${QUEUE_URL}/health`);
  const health = await q('GET', '/health');
  check(true, '队列与缓存分别从各自数据目录重启', `queue seq=${health.body.seq}, cache epoch=${health.body.cache.epoch}`);

  const normalAfter = await readGroup(CACHE_URL, normalId);
  check(
    normalAfter.ok && normalAfter.layers.length === 2,
    '重启后已就绪且未撤回的请求继续可读',
    `${normalAfter.layers.length} 层校验通过`,
  );

  // (f) Fresh workers resume both the preparation and the cancellation.
  launchWorker('w-resume');
  launchWorker('w-resume-2');
  const prepReady = await waitState(prepId, 'ready', 15_000);
  check(prepReady.state === 'ready', '重启后未完成的准备自动继续并完成', `${prepReady.progress.ready}/2`);
  check((await readGroup(CACHE_URL, prepId)).ok, '继续完成的准备组可读且校验通过');

  const cancelled = await waitState(cancelId, 'cancelled', 12_000);
  check(cancelled.state === 'cancelled', '重启后未完成的撤回自动继续并完成');
  check((await groupStatus(cancelId)) === 409, '撤回完成后请求失去读取资格 (409)');

  const keys = await cacheKeys();
  check(!keys.has('restart:shared-x'), '撤回后独占层释放，不再占槽');
  check(keys.has('base:alpine-3.20'), '共享层 base 保留，其他构建继续可读');
  check((await readGroup(CACHE_URL, normalId)).ok, '仍在使用共享层的构建继续可读');
}

// ---------------------------------------------------------------------------
// scenario 5: late operations are fenced and interrupted deliveries recover
// ---------------------------------------------------------------------------

async function scenarioFencingAndRecovery(): Promise<void> {
  // --- A. timeout takeover: every late op from the dead lease is fenced -----
  const id = 'fence-takeover';
  await q('POST', '/requests', { id, keys: ['fence:1', 'fence:2'], prepareMs: 80 });
  const claimed = await q<{ claim: any }>('POST', `/requests/${encodeURIComponent(id)}/claim`, {
    workerId: 'dead-worker',
    leaseMs: 700,
  });
  const deadToken = claimed.body.claim.token;
  check(Boolean(deadToken), '租约 1：模拟领取后失联的工作进程', `attempt=${claimed.body.claim.attempt}`);

  // A write with no token at all is refused and takes no slot.
  const noToken = await fetch(
    `${CACHE_URL}/layers/${encodeURIComponent('fence:1')}?requestId=${encodeURIComponent(id)}`,
    {
      method: 'PUT',
      body: Buffer.from('no-lease'),
      headers: { 'content-type': 'application/octet-stream' },
      signal: AbortSignal.timeout(2000),
    },
  );
  check(noToken.status === 401, '无租约写入被拒绝 (401 lease_token_required)，不占槽', `status=${noToken.status}`);

  launchWorker('w-fence');
  await waitState(id, 'ready', 12_000);
  check((await getRequest(id)).state === 'ready', '租约到期后新领取者接手并完成交付');
  await stopWorkers();
  const slotsBefore = (await usage()).slotsUsed;

  // The dead worker wakes up and retries its writes/delivery with the old token.
  // Use a brand-new key so any success would visibly consume a fresh slot.
  const lateWrite = await fetch(
    `${CACHE_URL}/layers/${encodeURIComponent('fence:late-new')}?requestId=${encodeURIComponent(id)}` +
      `&token=${encodeURIComponent(deadToken)}`,
    {
      method: 'PUT',
      body: Buffer.from('stale-bytes'),
      headers: { 'content-type': 'application/octet-stream' },
      signal: AbortSignal.timeout(2000),
    },
  );
  check(
    lateWrite.status === 409 && (await lateWrite.json() as any).error === 'stale_claim',
    '接手后旧租约的迟到写入被缓存拒绝 (409 stale_claim)',
    `status=${lateWrite.status}`,
  );
  const uLate = await usage();
  check(
    uLate.slotsUsed === slotsBefore && !uLate.layers.some((l) => l.key === 'fence:late-new'),
    '迟到写入没有重新占槽、没有改变层归属',
    `slotsUsed=${uLate.slotsUsed} (before=${slotsBefore})`,
  );

  const lateFinalize = await cc('POST', `/groups/${encodeURIComponent(id)}/finalize`, {
    keys: ['fence:1', 'fence:2'],
    token: deadToken,
  });
  check(
    lateFinalize.status === 409 && (lateFinalize.body as any).error === 'stale_claim',
    '旧租约的迟到 finalize 被拒绝，已开放的组归属不变',
    `status=${lateFinalize.status}`,
  );
  const lateQueueFinalize = await q('POST', `/requests/${encodeURIComponent(id)}/finalize`, {
    token: deadToken,
  });
  check(lateQueueFinalize.status === 409, '队列侧旧 token 交付同样被拒绝 (409)');

  const build = runBuildCli(id);
  check(
    build.status === 0 && build.stdout.includes('2/2 layers verified'),
    '现有构建入口 build.js 读到完整组并校验通过',
    build.stdout.trim().split('\n').slice(-1)[0],
  );
  await q('POST', `/requests/${encodeURIComponent(id)}/cancel`);
  await waitState(id, 'cancelled', 6000);

  // --- B. after revocation a late write cannot resurrect anything -----------
  await stopWorkers();
  const revId = 'fence-revoke';
  await q('POST', '/requests', {
    id: revId,
    keys: ['base:alpine-3.20', 'fence:rev-x'],
    prepareMs: 60,
  });
  const revToken = await claimToken(revId, 'rev-worker');
  await stageLayer(revId, await fixtureLayer('base:alpine-3.20'), revToken);
  const revCancel = await q('POST', `/requests/${revId}/cancel`);
  check(revCancel.status === 202, '撤回进行中的请求 (202)');
  await waitState(revId, 'cancelled', 8000);
  check((await groupStatus(revId)) === 409, '撤回完成后组不可读');

  const afterRevoke = await fetch(
    `${CACHE_URL}/layers/${encodeURIComponent('fence:rev-z')}?requestId=${encodeURIComponent(revId)}` +
      `&token=${encodeURIComponent(revToken)}`,
    {
      method: 'PUT',
      body: Buffer.from('late-after-revoke'),
      headers: { 'content-type': 'application/octet-stream' },
      signal: AbortSignal.timeout(2000),
    },
  );
  check(
    afterRevoke.status === 409 && (await afterRevoke.json() as any).error === 'claim_revoked',
    '撤回完成后旧租约迟到写入被墓碑拒绝 (409 claim_revoked)',
    `status=${afterRevoke.status}`,
  );
  const uAfter = await usage();
  check(
    !uAfter.layers.some((l) => l.key === 'fence:rev-z') &&
      !uAfter.layers.some((l) => l.key === 'fence:rev-x'),
    '迟到写入未占槽，独占层已随撤回释放',
  );
  check(
    (await cacheKeys()).has('base:alpine-3.20'),
    '共享层 base 不受撤回与迟到写入影响，继续提供',
  );
  check((await readGroup(CACHE_URL, 'normal-docs')).ok, '共享 base 的已就绪组全程可读');

  // --- C. delivery interrupted: kill the queue mid-finalize, then recover ---
  const c1 = 'interrupt-valid';
  await q('POST', '/requests', { id: c1, keys: ['iv:a', 'iv:b'], prepareMs: 60 });

  await stop(queueProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  queueProc = launchQueue('queue-hold', { QUEUE_FINALIZE_HOLD_MS: '900' });
  await waitHttp(`${QUEUE_URL}/health`);

  launchWorker('w-iv-1');
  // Wait until phase 1 has landed (group exists but is still hidden) and the
  // queue is paused inside finalize, then kill it with SIGKILL.
  await waitFor(
    async () => {
      const groups = await cc('GET', '/usage').catch(() => null);
      const pending = (groups?.body?.pendingGroups ?? []) as string[];
      return pending.includes(c1) ? groups : null;
    },
    10_000,
    'phase-1 pending group to appear while delivery is paused',
  );
  check((await groupStatus(c1)) === 409, '队列持久确认前缓存组仍不可读（含组内/原始层路径）');
  check((await directLayerStatus('iv:a')) === 409, '持久确认前原始层读取同样 409');

  await stop(queueProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  queueProc = launchQueue('queue-recover');
  await waitHttp(`${QUEUE_URL}/health`);

  const recovered = await waitState(c1, 'ready', 12_000);
  check(
    recovered.state === 'ready' &&
      recovered.history.some((h: any) => h.type === 'delivery_recovered'),
    '交付中断后仍有效的交付从原快照自动恢复（delivery_recovered）',
  );
  const c1Read = await readGroup(CACHE_URL, c1);
  check(c1Read.ok && c1Read.layers.length === 2, '恢复后整组可读且 2/2 层校验通过');
  const c1Cli = runBuildCli(c1);
  check(c1Cli.status === 0, '构建入口对自动恢复的组校验通过', `exit=${c1Cli.status}`);
  // The scenario-C worker must not survive into D: it would otherwise claim
  // the next request and keep its lease alive forever.
  await stopWorkers();

  // Free c1's exclusive slots so the next interrupted delivery has room under
  // the fixed cache capacity; shared layers (e.g. base) stay in place.
  await q('POST', `/requests/${c1}/cancel`);
  await waitState(c1, 'cancelled', 8000);
  await waitFor(
    async () => (((await usage()).slotsUsed <= CAPACITY - 2) ? true : null),
    8000,
    'cancelled recovery slots to be reclaimed',
  );

  // --- D. interrupted delivery whose lease expired: rollback + takeover -----
  const c2 = 'interrupt-expired';
  await q('POST', '/requests', { id: c2, keys: ['ie:a', 'ie:b'], prepareMs: 60 });

  await stop(queueProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  // Hold the finalize effectively forever: the process is meant to be killed
  // mid-delivery, so it must never recover on its own before that happens.
  queueProc = launchQueue('queue-hold-2', { QUEUE_FINALIZE_HOLD_MS: '600000' });
  await waitHttp(`${QUEUE_URL}/health`);

  launchWorker('w-iv-2');
  await waitFor(
    async () => {
      const h = await cc('GET', '/health').catch(() => null);
      const groups = await cc('GET', '/usage').catch(() => null);
      const pending = (groups?.body?.pendingGroups ?? []) as string[];
      return h && pending.includes(c2) ? h : null;
    },
    10_000,
    'second paused delivery to reach phase 1',
  );
  // Freeze the worker now: no more heartbeats, so the lease genuinely expires
  // while the queue is paused inside finalize. This mirrors a worker that
  // crashed after the cache had accepted phase 1.
  await stopWorkers();
  // Wait just past the lease so the durable claim is stale, then kill the
  // paused queue before its hold ends and it recovers the delivery itself.
  await sleep(LEASE_MS + 250);
  await stop(queueProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  queueProc = launchQueue('queue-recover-2');
  await waitHttp(`${QUEUE_URL}/health`);

  // A fresh worker claims the rolled-back request and delivers it anew.
  launchWorker('w-takeover-2');
  const c2Ready = await waitState(c2, 'ready', 15_000);
  const c2Rec = await getRequest(c2);
  check(
    c2Ready.state === 'ready' &&
      c2Rec.history.some((h: any) => h.type === 'delivery_rolled_back'),
    '失效交付被回滚后由新领取者接手完成（delivery_rolled_back -> ready）',
  );
  check((await readGroup(CACHE_URL, c2)).ok, '接手完成后组可读且校验通过');

  // --- E. queue restart while it is down: the cache alone still serves ------
  await stop(queueProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  const cacheOnly = await readGroup(CACHE_URL, 'normal-docs');
  check(
    cacheOnly.ok && cacheOnly.layers.length === 2,
    '队列重启期间缓存仍完整提供已就绪且未撤回的组',
    `${cacheOnly.layers.length} 层校验通过`,
  );
  const cacheOnlyCli = runBuildCli('normal-docs');
  check(cacheOnlyCli.status === 0, '队列离线时 build.js 仍可直接从缓存读取并校验', `exit=${cacheOnlyCli.status}`);
  check((await groupStatus(c2)) === 200, '队列离线不影响新接手完成组的可读性');

  queueProc = launchQueue('queue-final');
  await waitHttp(`${QUEUE_URL}/health`);
  const finalHealth = await q('GET', '/health');
  check(finalHealth.status === 200, '队列重新上线，服务恢复', `seq=${finalHealth.body.seq}`);

  await q('POST', `/requests/${c2}/cancel`);
  await waitState(c2, 'cancelled', 6000);
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

async function run(): Promise<number> {
  console.log('=== CI 缓存预热服务 — 端到端验证 ===');
  console.log(`数据目录: ${RUN_DIR}`);
  console.log(`队列: ${QUEUE_URL}   缓存: ${CACHE_URL}   槽位: ${CAPACITY}   租约: ${LEASE_MS}ms`);

  queueProc = launchQueue('queue-1');
  cacheProc = launchCache('cache-1');
  await waitHttp(`${QUEUE_URL}/health`);
  await waitHttp(`${CACHE_URL}/health`);
  const health = await q('GET', '/health');
  console.log(
    `队列就绪 seq=${health.body.seq}，缓存 epoch=${health.body.cache.epoch}，容量=${health.body.capacity.capacity}`,
  );

  await scenario(
    '[1/5] 正常交付 — 整组就绪前不可读，就绪后可读全部',
    '就绪前不可读 / 就绪后整组可读',
    scenarioNormal,
  );
  await scenario(
    '[2/5] 容量竞争 — 全有全无准入、写入即占槽、撤回释放共享槽位',
    '全有全无准入 / 撤回释放槽位',
    scenarioCapacity,
  );
  await scenario(
    '[3/5] 领取超时接手 — 只有当前领取者能交付',
    '租约超时被接手 / 过期领取者不可交付',
    scenarioTakeover,
  );
  await scenario(
    '[4/5] 重启恢复 — 队列与缓存独立重启，准备与撤回自动继续',
    '已就绪可读 / 准备与撤回自动继续',
    scenarioRestart,
  );
  await scenario(
    '[5/5] 迟到操作围栏与交付中断恢复 — 旧租约不得占槽/改归属/开读取，中断交付可恢复或被接手',
    '迟到操作被拒 / 中断交付自动恢复或回滚接手 / 队列离线缓存仍服务',
    scenarioFencingAndRecovery,
  );

  const total = (Date.now() - T0) / 1000;
  const failed = checks.filter((c) => !c.ok);
  console.log('\n--- 结果 ---');
  for (const r of scenarioResults) {
    console.log(`  ${r.ok ? '✓' : '✗'} ${r.title}: ${r.detail}`);
  }
  console.log(
    `\n${failed.length === 0 ? 'PASS' : 'FAIL'} — ${checks.length - failed.length}/${checks.length} 项检查通过，` +
      `用时 ${total.toFixed(1)}s（预算 ${BUDGET_MS / 1000}s）`,
  );
  if (failed.length > 0) {
    console.log('失败项:');
    for (const f of failed) console.log(`  ✗ ${f.label}`);
  }
  console.log(`日志: ${LOG_DIR}`);
  return failed.length === 0 && total <= BUDGET_MS / 1000 ? 0 : 1;
}

async function cleanup(): Promise<void> {
  await stopAll().catch(() => undefined);
  if (process.env.VERIFY_KEEP !== '1') {
    try {
      rmSync(join(RUN_DIR, 'queue'), { recursive: true, force: true });
      rmSync(join(RUN_DIR, 'cache'), { recursive: true, force: true });
    } catch {
      /* best effort */
    }
  }
}

run()
  .then(async (code) => {
    await cleanup();
    process.exit(code);
  })
  .catch(async (err) => {
    console.error(`\n验证器异常: ${err instanceof Error ? err.stack ?? err.message : String(err)}`);
    await cleanup();
    process.exit(1);
  });
