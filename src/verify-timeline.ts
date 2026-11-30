#!/usr/bin/env node
/**
 * Diagnostic-timeline verifier.
 *
 * Boots the real queue and cache services (the cache with test-only fault
 * injection enabled) against throwaway data directories, then exercises the
 * per-request warm-up diagnostic timeline:
 *
 *   1. lost responses        — the cache applies + persists an effect but the
 *                              response is dropped on the wire; a retry with
 *                              the same opId replays the recorded outcome, the
 *                              timeline shows the effect exactly once, and the
 *                              retained effect stays traceable on the cache
 *                              side, distinct from queue acknowledgments
 *   2. attribution +         — shared layers and lease takeovers are attributed
 *      independent restarts    to the right request and claim attempt; after
 *                              the queue and the cache restart independently
 *                              from their own snapshots, the correlations
 *                              still check out
 *   3. retention limit       — each side keeps its configured per-request
 *                              number of entries and marks the pruned gaps;
 *                              with the cache offline the queue still answers
 *                              within its retention and marks which cache
 *                              records cannot be cross-checked right now
 *
 * Everything runs under a hard 80 s budget (deps excluded).
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createWriteStream, mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { sleep } from './lib/util';

const PROJECT_ROOT = join(__dirname, '..');
const RUN_DIR = join(PROJECT_ROOT, '.verify-data', `run-timeline-${Date.now()}`);
const LOG_DIR = join(RUN_DIR, 'logs');
const QUEUE_PORT = Number(process.env.VERIFY_QUEUE_PORT ?? 18800);
const CACHE_PORT = Number(process.env.VERIFY_CACHE_PORT ?? 18810);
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

function launch(name: string, script: string, args: string[]): Proc {
  const out = createWriteStream(join(LOG_DIR, `${name}.log`), { flags: 'a' });
  const child = spawn(process.execPath, [join(__dirname, script), ...args], {
    cwd: PROJECT_ROOT,
    env: process.env,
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

function queueArgs(extra: string[] = []): string[] {
  return [
    '--port', String(QUEUE_PORT),
    '--capacity', String(CAPACITY),
    '--cache-url', CACHE_URL,
    '--data-dir', join(RUN_DIR, 'queue'),
    '--fixture-dir', join(PROJECT_ROOT, 'fixtures'),
    '--lease-ms', String(LEASE_MS),
    ...extra,
  ];
}

function cacheArgs(extra: string[] = []): string[] {
  return [
    '--port', String(CACHE_PORT),
    '--capacity', String(CAPACITY),
    '--data-dir', join(RUN_DIR, 'cache'),
    '--fault-injection',
    ...extra,
  ];
}

function launchQueue(tag: string, extra: string[] = []): Proc {
  return launch(tag, 'queue-server.js', queueArgs(extra));
}

function launchCache(tag: string, extra: string[] = []): Proc {
  return launch(tag, 'cache-server.js', cacheArgs(extra));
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

async function tryGetRequest(id: string): Promise<any | null> {
  try {
    const res = await q<{ request: any }>('GET', `/requests/${encodeURIComponent(id)}`);
    if (res.status !== 200) return null;
    return res.body.request;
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

async function cacheKeys(): Promise<Set<string>> {
  const res = await cc('GET', '/usage');
  if (res.status !== 200) throw new Error(`GET /usage -> ${res.status}`);
  return new Set(res.body.layers.map((l: any) => l.key));
}

// ---------------------------------------------------------------------------
// timeline helpers
// ---------------------------------------------------------------------------

interface TlEntry {
  source: 'queue' | 'cache';
  seq: number;
  at: string;
  type: string;
  attempt: number | null;
  workerId: string | null;
  opId: string | null;
  key: string | null;
  correlation: string | null;
  detail?: Record<string, unknown>;
}

interface TlOperation {
  opId: string;
  attempt: number | null;
  key: string | null;
  queue: { seq: number; at: string; type: string } | null;
  cache: { seq: number; at: string; type: string } | null;
  status: string;
}

interface MergedTimeline {
  requestId: string;
  state: string;
  cache: { reachable: boolean; epoch: string | null };
  retention: { queue: number; cache: number | null };
  pruned: { queue: number; cache: number | null };
  gaps: { queue: Array<{ from: number; to: number }>; cache: Array<{ from: number; to: number }> | null };
  entries: TlEntry[];
  operations: TlOperation[];
  unverifiedCacheRecords: Array<{ opId: string | null; key: string | null; type: string; seq: number }>;
}

async function timeline(id: string): Promise<MergedTimeline> {
  const res = await q<MergedTimeline>('GET', `/requests/${encodeURIComponent(id)}/timeline`);
  if (res.status !== 200) throw new Error(`GET timeline ${id} -> ${res.status}`);
  return res.body;
}

async function cacheTimeline(id: string): Promise<any> {
  const res = await cc('GET', `/timeline/${encodeURIComponent(id)}`);
  if (res.status !== 200) throw new Error(`GET cache timeline ${id} -> ${res.status}`);
  return res.body;
}

/** Stage a layer directly in the cache, attributed to a request + attempt. */
async function rawPut(
  requestId: string,
  key: string,
  bytes: Buffer,
  opId: string,
  attempt: number,
  workerId: string,
): Promise<any> {
  const params = new URLSearchParams({
    requestId,
    opId,
    attempt: String(attempt),
    workerId,
  });
  const res = await fetch(`${CACHE_URL}/layers/${encodeURIComponent(key)}?${params}`, {
    method: 'PUT',
    body: bytes,
    headers: { 'content-type': 'application/octet-stream' },
    signal: AbortSignal.timeout(3000),
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`PUT ${key} -> ${res.status}: ${text}`);
  return JSON.parse(text);
}

function renderTimeline(t: MergedTimeline, max = 16): void {
  const cacheSide = t.cache.reachable ? `缓存可达 epoch=${t.cache.epoch}` : '缓存离线';
  console.log(
    `    时间线 ${t.requestId}（${cacheSide}；保留 队列${t.retention.queue}/缓存${t.retention.cache ?? '?'}，` +
      `已裁剪 队列${t.pruned.queue}/缓存${t.pruned.cache ?? '?'}）`,
  );
  for (const e of t.entries.slice(-max)) {
    const who = e.attempt != null ? ` 尝试#${e.attempt}` : '';
    const worker = e.workerId ? ` ${e.workerId}` : '';
    const key = e.key ? ` ${e.key}` : '';
    const corr = e.correlation ? `  [${e.correlation}]` : '';
    console.log(`      ${e.source === 'queue' ? '队列' : '缓存'}#${e.seq} ${e.type}${who}${worker}${key}${corr}`);
  }
  if (t.gaps.queue.length > 0) {
    console.log(`      队列缺口: ${t.gaps.queue.map((g) => `${g.from}..${g.to}`).join(', ')}`);
  }
  if (t.gaps.cache && t.gaps.cache.length > 0) {
    console.log(`      缓存缺口: ${t.gaps.cache.map((g) => `${g.from}..${g.to}`).join(', ')}`);
  }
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

async function scenarioLostResponses(): Promise<void> {
  // The next layer-write response and the next finalize response are applied
  // and persisted by the cache, then dropped on the wire.
  const inject = await cc('POST', '/fault/inject', {
    drops: [
      { method: 'PUT', match: '/layers/', times: 1 },
      { method: 'POST', match: '/finalize', times: 1 },
    ],
  });
  check(inject.status === 200, '故障注入就绪：将丢弃 1 次暂存回包 + 1 次发布回包');

  await q('POST', '/requests', { id: 'lost-resp', keys: ['lr:1', 'lr:2'], prepareMs: 40 });
  launchWorker('w-lost');
  const ready = await waitState('lost-resp', 'ready', 15_000);
  check(ready.state === 'ready', '回包丢失后按同一 opId 重试，请求仍正常就绪');

  const faults = await cc('GET', '/fault');
  check(
    faults.status === 200 && faults.body.drops.every((d: any) => d.times === 0),
    '两次回包确实被丢弃（注入计数归零）',
    JSON.stringify(faults.body.drops),
  );

  const ct = await cacheTimeline('lost-resp');
  const staged = ct.entries.filter((e: any) => e.type === 'layer_staged');
  check(
    staged.length === 2 && new Set(staged.map((e: any) => e.key)).size === 2,
    '同一操作重试只显示一次实际效果（2 层各 1 条暂存）',
    staged.map((e: any) => `${e.key}#${e.seq}`).join(', '),
  );
  check(
    staged.every((e: any) => e.opId && e.attempt === 1 && e.workerId === 'w-lost'),
    '暂存记录归属到对应请求与领取尝试',
    staged.map((e: any) => `${e.key}→尝试#${e.attempt}`).join(', '),
  );
  const published = ct.entries.filter((e: any) => e.type === 'group_published');
  check(published.length === 1, '发布同样只记录一次（队列重试被缓存去重）');

  const t1 = await timeline('lost-resp');
  check(
    t1.operations.length === 3 && t1.operations.every((o) => o.status === 'confirmed'),
    '队列确认与缓存效果按 opId 一一对应（2 次暂存 + 1 次发布）',
    t1.operations.map((o) => `${o.key ?? 'finalize'}:${o.status}`).join(', '),
  );
  check(
    t1.entries.some((e) => e.source === 'queue' && e.type === 'finalize_ack') &&
      t1.entries.some((e) => e.source === 'cache' && e.type === 'group_published'),
    '缓存实际效果与队列确认在时间线中分侧标注',
  );
  renderTimeline(t1);

  // A response lost after the effect was persisted, and the client gives up:
  // the retained effect must still be traceable on the cache side.
  await q('POST', '/requests', { id: 'lost-manual', keys: ['lm:1'] });
  await cc('POST', '/fault/inject', { drops: [{ method: 'PUT', match: '/layers/', times: 1 }] });
  let putError: Error | null = null;
  try {
    await rawPut('lost-manual', 'lm:1', Buffer.from('lost-response-probe'), 'manual-op-1', 1, 'verifier');
  } catch (err) {
    putError = err as Error;
  }
  check(putError !== null, '回包在效果落盘后被丢弃（客户端只看到连接重置）');

  const cm = await cacheTimeline('lost-manual');
  check(
    cm.entries.some((e: any) => e.type === 'layer_staged' && e.opId === 'manual-op-1'),
    '缓存落盘的效果保留在时间线中，回包丢失仍可追溯',
  );
  const tm = await timeline('lost-manual');
  const manualOp = tm.operations.find((o) => o.opId === 'manual-op-1');
  check(
    manualOp?.status === 'cache_effect_only',
    '该效果与队列确认区分开：缓存已生效、队列未确认',
    `status=${manualOp?.status}`,
  );

  const replay = await rawPut('lost-manual', 'lm:1', Buffer.from('lost-response-probe'), 'manual-op-1', 1, 'verifier');
  check(replay.replayed === true, '同一操作重试返回已记录的结果 (replayed=true)');
  const cm2 = await cacheTimeline('lost-manual');
  check(
    cm2.entries.filter((e: any) => e.opId === 'manual-op-1').length === 1,
    '重试之后时间线仍只有一条实际效果',
  );

  // Revocation: the cache-side release correlates with the queue-side ack.
  await q('POST', '/requests/lost-resp/cancel');
  await waitState('lost-resp', 'cancelled', 8000);
  await q('POST', '/requests/lost-manual/cancel');
  await waitState('lost-manual', 'cancelled', 8000);
  const tc = await timeline('lost-resp');
  const releaseOp = tc.operations.find((o) => o.cache?.type === 'group_released');
  check(
    Boolean(releaseOp && releaseOp.status === 'confirmed' && releaseOp.queue?.type === 'cancel_release_ack'),
    '撤回释放与队列确认对应（同一 release opId 双侧一致）',
    releaseOp?.opId ?? 'missing',
  );
  check((await cacheKeys()).size === 0, '两个请求撤回后槽位全部释放');
}

async function scenarioAttributionRestart(): Promise<void> {
  // Two requests prepared concurrently share base:alpine-3.20. The slower one
  // writes it second, hits the shared copy, and that hit must be attributed
  // to *its* request and claim attempt.
  await q('POST', '/requests', { id: 'tl-a', keys: ['base:alpine-3.20', 'sh:a'], prepareMs: 600 });
  await q('POST', '/requests', { id: 'tl-b', keys: ['base:alpine-3.20', 'sh:b'], prepareMs: 30 });
  launchWorker('w-a');
  launchWorker('w-b');
  await waitState('tl-a', 'ready', 15_000);
  await waitState('tl-b', 'ready', 15_000);

  const tA0 = await timeline('tl-a');
  const claimA = tA0.entries.find((e) => e.source === 'queue' && e.type === 'claimed');
  const ctA = await cacheTimeline('tl-a');
  const shared = ctA.entries.find((e: any) => e.type === 'layer_shared' && e.key === 'base:alpine-3.20');
  check(Boolean(shared), '共享层命中记入缓存时间线（layer_shared，后写者去重）', shared ? `op=${shared.opId}` : 'missing');
  check(
    shared?.attempt === claimA?.attempt && shared?.workerId === claimA?.workerId,
    '共享记录归属到 tl-a 自己的领取尝试',
    shared ? `attempt=${shared.attempt}, worker=${shared.workerId}` : 'missing',
  );
  const sharedOp = tA0.operations.find((o) => o.key === 'base:alpine-3.20');
  check(
    sharedOp?.status === 'confirmed' && sharedOp.cache?.type === 'layer_shared',
    '共享层的队列确认与缓存记录对应一致',
    `status=${sharedOp?.status}`,
  );

  // Lease takeover: the first claimer stages one layer, reports it, then
  // "dies"; another worker takes over after the lease expires. Stop the
  // workers first so the manual claim below cannot be beaten to it.
  await stopWorkers();
  await q('POST', '/requests', { id: 'tl-take', keys: ['to:1', 'to:2'], prepareMs: 40 });
  const claimed = await q('POST', '/requests/tl-take/claim', { workerId: 'dead-worker', leaseMs: 1000 });
  const token = claimed.body.claim?.token;
  check(claimed.body.claim?.attempt === 1, '第一次领取（随后该进程失联）', `attempt=${claimed.body.claim?.attempt}`);
  await rawPut('tl-take', 'to:1', Buffer.from('takeover-layer-1'), 'dead-worker:tl-take:a1:layer:to:1', 1, 'dead-worker');
  const prog = await q('POST', '/requests/tl-take/progress', {
    token,
    leaseMs: 1000,
    opId: 'dead-worker:tl-take:a1:layer:to:1',
    layers: [{ key: 'to:1', size: 17, checksum: 'manual' }],
  });
  check(prog.status === 200, '第一次领取的暂存已获队列确认');

  launchWorker('w-take');
  const readyTake = await waitState('tl-take', 'ready', 15_000);
  check(readyTake.state === 'ready', '租约超时后其他进程接手并完成');

  const tT = await timeline('tl-take');
  const claimEntries = tT.entries.filter((e) => e.source === 'queue' && e.type === 'claimed');
  check(
    claimEntries.length === 2 && claimEntries[0].attempt === 1 && claimEntries[1].attempt === 2,
    '各次领取（含接手）都记录在队列时间线',
    claimEntries.map((e) => `#${e.attempt}:${e.workerId}`).join(' '),
  );
  check(
    tT.entries.some((e) => e.source === 'queue' && e.type === 'lease_expired' && e.attempt === 1),
    '租约过期也有记录（接手的触发点）',
  );
  check(
    tT.entries.some(
      (e) =>
        e.type === 'cache_reused' &&
        e.attempt === 2 &&
        ((e.detail?.keys as string[] | undefined) ?? []).includes('to:1'),
    ),
    '接手时已在缓存的层记为复用，归到第 2 次领取尝试',
  );
  const takeoverWorker = claimEntries[1]?.workerId;
  const ctT = await cacheTimeline('tl-take');
  const s1 = ctT.entries.find((e: any) => e.key === 'to:1');
  const s2 = ctT.entries.find((e: any) => e.key === 'to:2');
  check(
    s1?.attempt === 1 && s1?.workerId === 'dead-worker' && s2?.attempt === 2 && s2?.workerId === takeoverWorker,
    '接手前后的暂存各归各的请求与领取尝试',
    `to:1→尝试#${s1?.attempt}/${s1?.workerId}, to:2→尝试#${s2?.attempt}/${s2?.workerId}`,
  );
  check(
    tT.operations.filter((o) => o.status === 'confirmed').length === 3,
    '跨接手的暂存与发布均双侧确认',
  );
  renderTimeline(tT);

  // Revocation of a ready, shared request.
  await q('POST', '/requests/tl-b/cancel');
  await waitState('tl-b', 'cancelled', 8000);
  const tBc = await timeline('tl-b');
  const rel = tBc.operations.find((o) => o.cache?.type === 'group_released');
  check(
    rel?.status === 'confirmed' && rel.queue?.type === 'cancel_release_ack',
    '撤回释放与队列确认对应',
    rel?.opId ?? 'missing',
  );

  // --- Independent restarts: correlations must survive on both sides. ---
  const before = await timeline('tl-take');
  const confirmedBefore = before.operations.filter((o) => o.status === 'confirmed').length;

  await stop(cacheProc);
  await waitPortFree(`${CACHE_URL}/health`);
  cacheProc = launchCache('cache-2');
  await waitHttp(`${CACHE_URL}/health`);
  const afterCache = await timeline('tl-take');
  check(
    afterCache.operations.filter((o) => o.status === 'confirmed').length === confirmedBefore,
    '缓存独立从快照重启后，关联仍可核对',
    `confirmed=${confirmedBefore}, epoch=${afterCache.cache.epoch}`,
  );

  await stop(queueProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  queueProc = launchQueue('queue-2');
  await waitHttp(`${QUEUE_URL}/health`);
  const afterQueue = await timeline('tl-take');
  check(
    afterQueue.operations.filter((o) => o.status === 'confirmed').length === confirmedBefore,
    '队列独立从快照重启后，关联仍可核对',
  );

  await stop(queueProc);
  await stop(cacheProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  await waitPortFree(`${CACHE_URL}/health`);
  cacheProc = launchCache('cache-3');
  queueProc = launchQueue('queue-3');
  await waitHttp(`${CACHE_URL}/health`);
  await waitHttp(`${QUEUE_URL}/health`);
  const afterBoth = await timeline('tl-take');
  check(
    afterBoth.operations.filter((o) => o.status === 'confirmed').length === confirmedBefore &&
      afterBoth.entries.some((e) => e.source === 'cache' && e.attempt === 1) &&
      afterBoth.entries.some((e) => e.source === 'cache' && e.attempt === 2),
    '两侧各自从快照重启后，跨领取尝试的关联仍可核对',
  );
  const afterBothA = await timeline('tl-a');
  check(
    afterBothA.operations.length === 3 && afterBothA.operations.every((o) => o.status === 'confirmed'),
    '另一请求的全部操作在双重启后仍确认一致',
  );

  // Free slots for the next scenario.
  await q('POST', '/requests/tl-a/cancel');
  await q('POST', '/requests/tl-take/cancel');
  await waitState('tl-a', 'cancelled', 8000);
  await waitState('tl-take', 'cancelled', 8000);
}

async function scenarioRetention(): Promise<void> {
  // Restart both sides with tiny per-request retention limits.
  await stop(queueProc);
  await stop(cacheProc);
  await waitPortFree(`${QUEUE_URL}/health`);
  await waitPortFree(`${CACHE_URL}/health`);
  queueProc = launchQueue('queue-4', ['--timeline-retention', '4']);
  cacheProc = launchCache('cache-4', ['--timeline-retention', '3']);
  await waitHttp(`${QUEUE_URL}/health`);
  await waitHttp(`${CACHE_URL}/health`);
  check(true, '两侧分别配置每个请求的保留条数（队列 4 / 缓存 3）');

  await q('POST', '/requests', { id: 'tl-ret', keys: ['rt:1', 'rt:2', 'rt:3'], prepareMs: 30 });
  launchWorker('w-ret');
  await waitState('tl-ret', 'ready', 12_000);

  const t = await timeline('tl-ret');
  check(
    t.retention.queue === 4 && t.retention.cache === 3,
    '时间线报告两侧各自的保留配置',
    `queue=${t.retention.queue}, cache=${t.retention.cache}`,
  );
  check(
    t.pruned.queue === 1 && t.gaps.queue.some((g) => g.from === 1 && g.to === 1),
    '队列裁剪后标出缺口',
    `pruned=${t.pruned.queue}, gaps=${JSON.stringify(t.gaps.queue)}`,
  );
  check(
    t.pruned.cache === 1 && (t.gaps.cache ?? []).some((g) => g.from === 1 && g.to === 1),
    '缓存裁剪后标出缺口',
    `pruned=${t.pruned.cache}, gaps=${JSON.stringify(t.gaps.cache)}`,
  );
  const rt1 = t.operations.find((o) => o.key === 'rt:1');
  check(
    rt1?.status === 'ack_only_cache_pruned',
    '被裁剪的缓存记录在对应关系中标明（而非误报缺失）',
    `rt:1=${rt1?.status}`,
  );
  const fin = t.operations.find((o) => o.queue?.type === 'finalize_ack');
  check(fin?.status === 'confirmed', '保留范围内的发布记录仍双侧确认');
  renderTimeline(t);

  await q('POST', '/requests/tl-ret/cancel');
  await waitState('tl-ret', 'cancelled', 8000);
  const t2 = await timeline('tl-ret');
  check(
    t2.pruned.queue >= 3 && t2.gaps.queue.length > 0 && t2.gaps.queue[0].to >= 3,
    '继续写入后裁剪推进，缺口随更新',
    `pruned=${t2.pruned.queue}, gap→${t2.gaps.queue[0]?.to}`,
  );
  const rel = t2.operations.find((o) => o.cache?.type === 'group_released');
  check(rel?.status === 'confirmed', '撤回释放在保留范围内仍双侧确认');

  // Cache offline: the queue still answers from its own retained records.
  await stop(cacheProc);
  await waitPortFree(`${CACHE_URL}/health`);
  const offline = await timeline('tl-ret');
  check(offline.cache.reachable === false, '缓存离线时时间线接口仍可用');
  check(
    offline.entries.some((e) => e.source === 'queue' && e.type === 'finalize_ack') &&
      offline.entries.some((e) => e.source === 'queue' && e.type === 'cancel_release_ack'),
    '保留范围内队列已确认的结果仍然返回',
  );
  check(
    offline.unverifiedCacheRecords.length >= 2 &&
      offline.unverifiedCacheRecords.some((r) => r.type === 'finalize_ack'),
    '标明哪些缓存记录暂时无法核对',
    offline.unverifiedCacheRecords.map((r) => `${r.type}${r.key ? `:${r.key}` : ''}`).join(', '),
  );
  check(
    offline.operations.filter((o) => o.status === 'ack_only_unverified').length >= 2,
    '对应操作标记为「缓存离线，暂时无法核对」',
  );
  renderTimeline(offline);

  // Cache back: cross-checks recover.
  cacheProc = launchCache('cache-5', ['--timeline-retention', '3']);
  await waitHttp(`${CACHE_URL}/health`);
  const back = await timeline('tl-ret');
  check(
    back.cache.reachable && back.operations.some((o) => o.status === 'confirmed'),
    '缓存恢复后核对关系恢复',
  );
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

async function run(): Promise<number> {
  console.log('=== CI 缓存预热服务 — 预热诊断时间线验证 ===');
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
    '[1/3] 丢回包 — 效果落盘后可追溯，同一操作重试只记一次',
    '丢回包可追溯 / 重试去重 / 与队列确认分侧',
    scenarioLostResponses,
  );
  await scenario(
    '[2/3] 独立重启 — 共享与接手归属到请求和领取尝试，重启后仍可核对',
    '共享与接手归属 / 双侧独立重启后关联可核对',
    scenarioAttributionRestart,
  );
  await scenario(
    '[3/3] 留存上限 — 两侧分别保留、裁剪标缺口、缓存离线仍答已确认',
    '分别保留 / 裁剪标缺口 / 离线标未核对',
    scenarioRetention,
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
