# CI 缓存预热服务

构建开始前，把「这组构建需要哪些缓存层」提交给队列；多个独立工作进程从本地夹具准备这些层，写入一个可独立重启的本地缓存服务；构建通过缓存服务读取整组层。

目标环境：Node.js ≥ 20（已在 Node 22 上验证），TypeScript 5，零运行时依赖（仅 `@types/node` + `typescript` 为开发依赖）。

---

## 快速开始

```bash
npm install          # 仅需一次，依赖安装时间不计入验证预算
npm run verify       # 构建 + 生成夹具 + 端到端验证，约 10s 内完成（预算 80s）
npm run verify:timeline  # 预热诊断时间线验证（丢回包 / 独立重启 / 留存上限），约 5s
```

`npm run verify` 会自行拉起队列、缓存与多个工作进程，在临时数据目录里跑完四个场景并打印可读结果；结束时自动清理进程。

手动运行全套服务：

```bash
npm run build && npm run fixtures

node dist/cache-server.js  --port 7100 --capacity 6 --data-dir .data/cache
node dist/queue-server.js  --port 7000 --capacity 6 --cache-url http://127.0.0.1:7100 --data-dir .data/queue
node dist/worker.js        --worker-id w1 --queue-url http://127.0.0.1:7000 --cache-url http://127.0.0.1:7100

# 提交一组要准备的层，并查询进度
curl -s -X POST localhost:7000/requests -H 'content-type: application/json' \
  -d '{"fixture":"web-build"}'
curl -s localhost:7000/requests/<id>

# 构建侧读取（整组就绪前返回 409；就绪后校验每一层的 sha256）
node dist/build.js --request <id> --cache-url http://127.0.0.1:7100
```

依赖关系：队列与工作进程需要缓存服务可达才能推进准备；**撤回**不依赖缓存服务（见下）。

---

## 组件

| 进程 | 入口 | 职责 |
| --- | --- | --- |
| 队列服务 | `dist/queue-server.js` | 请求持久化、进度、租约、容量准入、撤回协调、重启对账 |
| 缓存服务 | `dist/cache-server.js` | 固定槽位、按 key 共享的层存储、整组原子可见、撤回释放 |
| 工作进程 | `dist/worker.js` | 领取请求 → 从本地夹具读取层 → 写入缓存 → 交付 |
| 构建读取 | `dist/build.js` | 只读客户端：取组清单并下载、校验全部层 |

所有服务都通过 `--data-dir` 持久化到 JSON 快照（临时文件 + `fsync` + `rename` + 目录 `fsync` 原子替换），可在任意时刻被 `kill -9` 并独立重启。

---

## 语义与不变量

1. **整组就绪前不可读**：工作组 `finalize` 之前，`GET /groups/:id`、`GET /groups/:id/layers/:key`、原始 `GET /layers/:key` 均返回 `409 group_incomplete`；`finalize` 成功后全部层可读。
2. **固定槽位，写入即占槽，同层共享**：容量按不同层 key 计数；多个请求引用同一 key 只占一个槽。缓存容量不足时写入返回 `409 cache_full`。
3. **全有全无准入**：请求只有在「它缺的全部层能一次性放下」时才可能被领取。因此两个请求不会各占一部分槽而互相卡死。
4. **公平（防饿死）**：已持有部分槽的 `pending` 请求（前任工人死后遗留）在剩余容量耗尽前必须仍能补齐。若新准入会把它饿死，队列拒绝该准入（`reason=capacity`，`detail.wouldStrandPartialHolders`）。
5. **只有当前领取者能交付**：领取返回一次性 `token` 与到期时间。`finalize`（以及进度/续租）校验 token 与到期时间，过期接手后旧 token 一律 `409 stale_claim`。即使缓存侧已提交又与交接竞争，队列会立即回滚该组。
6. **撤回**：准备中、已就绪均可撤回（`202`，`state=cancelling`）。队列立刻作废租约；缓存可达时随即释放。**缓存不可达时仍接受撤回**，请求停在 `cancelling` 并在对账循环中重试，直到缓存确认释放才变 `cancelled`。撤回完成后该组不可读、独占层被删除并释放槽位；与其他构建共享的层继续服务。
7. **重启恢复**：队列与缓存各自从独立快照恢复。已就绪且未撤回的组继续可读；未完成的准备被重新领取（已写入的层被跳过）；未完成的撤回被继续执行。缓存重启会生成新 `epoch`；若已就绪组的缓存内容遗失，队列会把它降回 `pending` 重新准备，避免「可读但内容缺失」。
8. **诊断时间线**：队列与缓存各自为每个请求持久化一条诊断时间线（队列记领取与确认，缓存记实际暂存/发布/释放），按 `opId` 关联；同一操作重试只记一次实际效果，落盘后即使回包丢失也可追溯、可重放。两侧分别按 `--timeline-retention` 保留条数，裁剪后标出缺口；独立重启后关联仍可核对。见下文「预热诊断时间线」。

---

## 接口

### 队列服务（默认 `:7000`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/health` | 服务、容量、缓存可达性 |
| `POST` | `/requests` | 新建请求（幂等：相同 `id` 返回已存在记录，`201` 新建 / `200` 已存在） |
| `GET` | `/requests?state=open` | 列出请求与进度 |
| `GET` | `/requests/:id` | 单个请求及进度 |
| `POST` | `/requests/:id/cancel`（别名 `DELETE /requests/:id`） | 撤回；`202` 进入 `cancelling`，缓存不可达也接受 |
| `POST` | `/claims` | 工作进程领取一个可准入的请求 |
| `POST` | `/requests/:id/claim` | 定向领取 |
| `POST` | `/requests/:id/heartbeat` | 续租 `{token, leaseMs}` |
| `POST` | `/requests/:id/progress` | 上报已写入层并续租 `{token, leaseMs, opId?, layers:[{key,size,checksum}]}` |
| `POST` | `/requests/:id/finalize` | 交付 `{token, opId?}`；仅当前租约持有者可用 |
| `GET` | `/requests/:id/timeline` | 预热诊断时间线（合并缓存侧记录，见下） |

`POST /requests` 请求体：

```jsonc
{
  "id": "optional-id",          // 省略则自动生成
  "keys": ["base:alpine-3.20"], // 该构建需要的层
  "fixture": "web-build",       // 可选：展开 fixtures/sets.json 里的集合
  "prepareMs": 120              // 可选：本地夹具中每层模拟耗时
}
```

`POST /claims` 请求体：`{ "workerId": "w1", "leaseMs": 3000 }`。响应：

```jsonc
{
  "claim": { "token": "...", "workerId": "w1", "attempt": 1,
             "expiresAt": 1790000000000, "leaseMs": 3000 },
  "request": { "id": "req-...", "keys": [...], "preparedKeys": [...], "prepareMs": 120, "state": "preparing" },
  "todo": ["cap:a1"],              // 本次还需写入的层
  "capacity": { "capacity": 6, "slotsUsed": 3, "freeSlots": 3 }
}
```

无请求可领取时 `claim` 为 `null`，`reason` 为 `no_pending` / `capacity` / `cache_unavailable` / `not_claimable`。

`GET /requests/:id` 响应（节选）：

```jsonc
{
  "request": {
    "id": "req-...", "state": "preparing",      // pending|preparing|ready|cancelling|cancelled
    "keys": ["..."],
    "layers": [{ "key": "...", "state": "prepared", "size": 4096, "checksum": "..." }],
    "progress": { "total": 4, "ready": 2, "percent": 50 },
    "claim": { "workerId": "w1", "expiresAt": 1790000000000, "attempt": 1 },
    "readable": false,
    "cacheGroupUrl": null,
    "history": [{ "at": "...", "type": "claimed", "detail": { "workerId": "w1", "attempt": 1 } }]
  }
}
```

### 缓存服务（默认 `:7100`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/health`、`/usage` | 健康、槽位、各层归属（含 `stagedBy`）|
| `PUT` | `/layers/:key?requestId=:id&opId=:op&attempt=:n&workerId=:w` | 写入层（原始字节）。立即占槽；同 key 同内容去重；满则 `409 cache_full`；`opId` 幂等 |
| `GET` | `/layers/:key` | 仅当该层属于某个已 `finalize` 的组时可读 |
| `GET` | `/groups/:id` | 组清单；未 finalize 返回 `409 group_incomplete` |
| `GET` | `/groups/:id/layers/:key` | 组内层读取（构建推荐路径）|
| `POST` | `/groups/:id/finalize` | `{keys, opId?, attempt?, workerId?}` 让整组一次性可见 |
| `POST` | `/groups/:id/release` | `{opId?}` 撤回：删除组并回收无其他引用的层 |
| `GET` | `/layers` | 列出所有层及其归属组 |
| `GET` | `/timeline/:id` | 缓存侧诊断时间线（含保留/裁剪/缺口） |
| `POST` | `/fault/inject` | **仅测试**（需 `--fault-injection`）：丢弃接下来 N 次匹配响应 |

### 构建读取

```bash
node dist/build.js --request <id> [--cache-url http://127.0.0.1:7100]
# 退出码 0 = 全部层可读且校验通过；2 = 尚未就绪(409)；1 = 校验失败/其他错误
```

---

## 预热诊断时间线

每个请求的预热过程在**两侧各自持久化**一条诊断时间线，随各自快照落盘，独立重启后仍可互相对账：

- **队列侧**（领取与确认）：`claimed`（各次领取，含接手后的新尝试）、`lease_expired`、`cache_reused`（领取时已在缓存的共享/遗留层，归到本次尝试）、`progress_ack`、`finalize_ack`、`cancel_requested`、`cancel_release_ack`、`cancelled`、`finalize_rollback`、`cache_group_lost`。
- **缓存侧**（实际效果）：`layer_staged`（实际暂存）、`layer_shared`（同内容去重命中，仍归到该请求与领取尝试）、`group_published`（发布）、`group_released`（撤回释放）。

**opId 关联与重试去重**：工作进程为每个逻辑操作生成幂等键（`worker:request:a<尝试>:layer:<key>` / `...:finalize`；撤回的释放用队列生成的 `rel-<id>-*`）。同一 opId 同时标记缓存侧效果与队列侧确认；**同一操作重试只显示一次实际效果**——缓存/队列按 opId 去重并直接重放已记录的结果（`replayed: true`）。因此**缓存落盘后即使回包丢失**，效果仍保留在缓存时间线中可追溯，客户端重试即可取回结果，且与队列确认始终是分侧的两类记录。

**合并查询**：`GET /requests/:id/timeline` 返回按时间合并的双侧记录、按 opId 对齐的操作对应关系、两侧的保留/裁剪/缺口。操作状态：

| 状态 | 含义 |
| --- | --- |
| `confirmed` | 双侧记录一致 |
| `cache_effect_only` | 缓存已生效、队列未确认（如回包丢失后未再上报） |
| `cache_only_queue_pruned` | 缓存侧保留，队列侧已被保留策略裁剪 |
| `ack_only_unverified` | 队列已确认，但缓存离线，暂时无法核对 |
| `ack_only_cache_pruned` | 队列已确认，缓存侧已被保留策略裁剪 |
| `ack_only_missing` | 队列已确认，缓存可达但无此记录（异常信号） |

**保留与缺口**：两侧分别用 `--timeline-retention` 配置每个请求的保留条数（默认 50）。条目带单调递增的 `seq`，裁剪不重置编号；响应里的 `gaps`（`{from,to}`）标出被裁掉的区间，`pruned` 给出累计裁剪数。

**缓存离线**：时间线接口仍返回保留范围内队列已确认的结果（`cache.reachable=false`），并在 `unverifiedCacheRecords` 中列出哪些缓存记录暂时无法核对（对应操作标为 `ack_only_unverified`）。

```bash
curl -s localhost:7000/requests/<id>/timeline   # 合并视图（队列侧）
curl -s localhost:7100/timeline/<id>            # 仅缓存侧
```

---

## 本地夹具

`fixtures/` 由 `npm run fixtures`（`dist/make-fixtures.js`）确定性生成：

- `fixtures/manifest.json`：层 key → 文件、大小、`sha256`。
- `fixtures/layers/*.bin`：每层的内容。
- `fixtures/sets.json`：命名构建集合（`web-build`、`api-build`、`rust-build`、`docs-build`、`assets-build`）。

工作进程优先从夹具取层；夹具中没有的 key 会退化为确定性合成内容，因此任意 key 都可被准备。

---

## 配置项

| 参数 | 默认 | 适用 |
| --- | --- | --- |
| `--port` / `--host` | `7000`(队列) / `7100`(缓存) / `127.0.0.1` | 服务 |
| `--data-dir` | `.data/queue`、`.data/cache` | 队列、缓存 |
| `--capacity` | `8`(缓存) / `6`(队列兜底) | 队列、缓存 |
| `--cache-url` | `http://127.0.0.1:7100` | 队列、工作进程 |
| `--queue-url` | `http://127.0.0.1:7000` | 工作进程 |
| `--lease-ms` | `4000` | 队列、工作进程 |
| `--poll-ms` | `60` | 工作进程 |
| `--fixture-dir` | `./fixtures` | 队列（集合）、工作进程（层） |
| `--timeline-retention` | `50` | 队列、缓存（每个请求的诊断时间线保留条数） |
| `--fault-injection` | 关 | 缓存（**仅测试**：启用 `/fault/inject` 丢回包） |

---

## 验证内容（`npm run verify`）

| 场景 | 覆盖点 |
| --- | --- |
| 正常交付 | 就绪前组/层均不可读（含写入中的部分组）；就绪后全部层可读且 sha256 通过 |
| 容量竞争 | 同层共享只占一槽；全有全无准入；部分占槽请求不被饿死；撤回就绪请求释放独占槽位、保留共享层 |
| 超时接手 | 领取后失联，其他进程在租约到期后接手；旧领取者交付被 `409 stale_claim` 拒绝 |
| 重启恢复 | 缓存不可达时撤回仍被接受并显示 `cancelling`；队列与缓存分别重启；已就绪保持可读；未完成准备与撤回自动继续；撤回后失去读取资格、释放槽位 |

验证器在临时目录 `.verify-data/` 下运行，日志保留在 `run-*/logs/`，状态目录默认在退出时清理（`VERIFY_KEEP=1` 可保留）。

## 时间线验证内容（`npm run verify:timeline`）

| 场景 | 覆盖点 |
| --- | --- |
| 丢回包 | 缓存落盘后丢弃暂存/发布回包；按同一 opId 重试只记一次实际效果并可重放结果；效果保留可追溯；缓存效果与队列确认分侧标注；撤回释放与队列确认对应 |
| 独立重启 | 共享层命中（`layer_shared`/`cache_reused`）与租约接手都归到对应请求和领取尝试；缓存、队列各自及同时从快照重启后，opId 关联仍可核对 |
| 留存上限 | 两侧分别按 `--timeline-retention` 保留；裁剪后 `gaps` 标出缺口、被裁记录标明而非误报缺失；缓存离线时仍返回保留范围内队列已确认的结果，并标出暂时无法核对的缓存记录 |

---

## 源码结构

```
src/
  queue-server.ts       队列服务（HTTP + 持久化 + 调度 + 对账 + 诊断时间线）
  cache-server.ts       缓存服务（固定槽位 + 整组可见性 + 撤回 + 效果时间线/opId 重放）
  worker.ts             工作进程（领取 → 准备 → 交付；opId 幂等）
  build.ts              构建侧 CLI
  make-fixtures.ts      夹具生成
  verify.ts             端到端验证器
  verify-timeline.ts    诊断时间线验证器（丢回包/独立重启/留存上限）
  lib/
    store.ts            队列持久化快照（单写者、原子 fsync）
    types.ts            共享类型（含时间线/操作对应关系）
    build-reader.ts     构建读取（组清单 + 校验）
    http-client.ts      带超时的远端调用
    mutex.ts            串行化锁
    util.ts             HTTP/文件/参数工具（含时间线缺口计算）
```
