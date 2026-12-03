# CI 缓存预热服务

构建开始前，把「这组构建需要哪些缓存层」提交给队列；多个独立工作进程从本地夹具准备这些层，写入一个可独立重启的本地缓存服务；构建通过缓存服务读取整组层。

目标环境：Node.js ≥ 20（已在 Node 22 上验证），TypeScript 5，零运行时依赖（仅 `@types/node` + `typescript` 为开发依赖）。

---

## 快速开始

```bash
npm install          # 仅需一次，依赖安装时间不计入验证预算
npm run verify       # 构建 + 生成夹具 + 端到端验证，约 10s 内完成（预算 80s）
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
6. **交付字节必须符合队列配置的清单**：队列从 `fixtures/manifest.json` 读取每个命名层的 `sha256`（无夹具的纯 key 请求使用确定性合成内容，队列与工作进程以同一算法推导同一期望值）。
   - 工作进程领取时收到每个层的 `expectedChecksums`。夹具缺失、或**同名文件内容不符**时，工作进程**不会**发布替代内容：它上报 `POST /requests/:id/abandon`（`reason=fixture_mismatch`），请求不会就绪，本工作进程在短暂冷却期内不再领取该请求。
   - 缓存写入与 `finalize` 都按配置清单校验：内容不符的写入返回 `409 content_mismatch`；**旧的错误暂存即便同 key 也不能被当作已准备或直接发布**——未发布的错误层会被正确内容覆盖（`replacedConflict=true`），已发布的层则拒绝改写。
   - 容量充足时，即使错配的工作进程持续轮询，健康工作进程也会在冷却期后**自动接手并完成原请求，无须重提**。
   - 同 key 且内容正确的层继续共享同一槽位；已有使用者（已 finalize 的组）仍可读取，纯 key 请求照常完成。
   - 构建侧 `readGroup` 同时校验组清单中的 `expectedChecksum`，最终字节必须等于队列配置的清单，而不只是与缓存自洽。
7. **撤回**：准备中、已就绪均可撤回（`202`，`state=cancelling`）。队列立刻作废租约；缓存可达时随即释放。**缓存不可达时仍接受撤回**，请求停在 `cancelling` 并在对账循环中重试，直到缓存确认释放才变 `cancelled`。撤回完成后该组不可读、独占层被删除并释放槽位；与其他构建共享的层继续服务。
8. **重启恢复**：队列与缓存各自从独立快照恢复。已就绪且未撤回的组继续可读；未完成的准备被重新领取（已写入的层被跳过）；未完成的撤回被继续执行。缓存重启会生成新 `epoch`；若已就绪组的缓存内容遗失，队列会把它降回 `pending` 重新准备，避免「可读但内容缺失」。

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
| `POST` | `/requests/:id/progress` | 上报已写入层并续租 `{token, leaseMs, layers:[{key,size,checksum}]}` |
| `POST` | `/requests/:id/abandon` | 工作进程无法提供配置字节时放弃 `{token, reason, key}`；请求回到 `pending` |
| `POST` | `/requests/:id/finalize` | 交付 `{token}`；仅当前租约持有者可用 |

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
  "request": { "id": "req-...", "keys": [...], "preparedKeys": [...], "prepareMs": 120, "state": "preparing",
               "expectedChecksums": { "cap:a1": "<sha256>" } },
  "todo": ["cap:a1"],              // 本次还需写入的层
  "capacity": { "capacity": 6, "slotsUsed": 3, "freeSlots": 3 }
}
```

无请求可领取时 `claim` 为 `null`，`reason` 为 `no_pending` / `capacity` / `cache_unavailable` / `not_claimable` / `worker_cooldown`（该工作进程刚因夹具/内容不符放弃过此请求，等待健康工作进程接手）。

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
| `PUT` | `/layers/:key?requestId=:id` | 写入层（原始字节）。立即占槽；同 key 同内容去重；内容不符配置清单或已发布层内容冲突返回 `409`；未发布的错误暂存可被正确内容覆盖 |
| `GET` | `/layers/:key` | 仅当该层属于某个已 `finalize` 的组时可读 |
| `GET` | `/groups/:id` | 组清单（含 `expectedChecksum`）；未 finalize 返回 `409 group_incomplete` |
| `GET` | `/groups/:id/layers/:key` | 组内层读取（构建推荐路径）|
| `POST` | `/groups/:id/finalize` | `{keys, expectedChecksums}` 让整组一次性可见；与清单不符的层拒绝发布 |
| `POST` | `/groups/:id/release` | 撤回：删除组并回收无其他引用的层 |
| `GET` | `/layers` | 列出所有层及其归属组 |

### 构建读取

```bash
node dist/build.js --request <id> [--cache-url http://127.0.0.1:7100]
# 退出码 0 = 全部层可读且校验通过；2 = 尚未就绪(409)；1 = 校验失败/其他错误
```

---

## 本地夹具

`fixtures/` 由 `npm run fixtures`（`dist/make-fixtures.js`）确定性生成：

- `fixtures/manifest.json`：层 key → 文件、大小、`sha256`。
- `fixtures/layers/*.bin`：每层的内容。
- `fixtures/sets.json`：命名构建集合（`web-build`、`api-build`、`rust-build`、`docs-build`、`assets-build`）。

工作进程优先从夹具取层；夹具中没有的 key 会退化为确定性合成内容，因此任意 key 都可被准备。无论来自夹具还是合成，交付字节都必须匹配队列从 `manifest.json` 推导的期望 `sha256`；缺失或同名文件内容不符时，工作进程放弃该请求（不会用替代内容让它就绪），由其他工作进程接手。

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

---

## 验证内容（`npm run verify`）

| 场景 | 覆盖点 |
| --- | --- |
| 正常交付 | 就绪前组/层均不可读（含写入中的部分组）；就绪后全部层可读且 sha256 通过 |
| 容量竞争 | 同层共享只占一槽；全有全无准入；部分占槽请求不被饿死；撤回就绪请求释放独占槽位、保留共享层 |
| 清单一致交付 | 夹具缺失/同名文件内容不符时不就绪、不发布替代内容；旧错误暂存同 key 不复用、不可直接发布；容量充足时健康 worker 自动接手原请求（无须重提）；同 key 同内容继续共享且已有使用者仍可读；纯 key 请求照常；最终字节与队列清单逐字节一致 |
| 超时接手 | 领取后失联，其他进程在租约到期后接手；旧领取者交付被 `409 stale_claim` 拒绝 |
| 重启恢复 | 缓存不可达时撤回仍被接受并显示 `cancelling`；队列与缓存分别重启；已就绪保持可读；未完成准备与撤回自动继续；撤回后失去读取资格、释放槽位 |

验证器在临时目录 `.verify-data/` 下运行，日志保留在 `run-*/logs/`，状态目录默认在退出时清理（`VERIFY_KEEP=1` 可保留）。

---

## 源码结构

```
src/
  queue-server.ts       队列服务（HTTP + 持久化 + 调度 + 对账）
  cache-server.ts       缓存服务（固定槽位 + 整组可见性 + 撤回）
  worker.ts             工作进程（领取 → 准备 → 交付）
  build.ts              构建侧 CLI
  make-fixtures.ts      夹具生成
  verify.ts             端到端验证器
  lib/
    store.ts            队列持久化快照（单写者、原子 fsync）
    types.ts            共享类型
    content.ts          配置清单期望值 / 确定性合成内容
    build-reader.ts     构建读取（组清单 + 校验）
    http-client.ts      带超时的远端调用
    mutex.ts            串行化锁
    util.ts             HTTP/文件/参数工具
```
