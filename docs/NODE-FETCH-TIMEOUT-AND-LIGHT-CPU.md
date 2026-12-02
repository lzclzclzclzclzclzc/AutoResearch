# Node 端 fetch 300 秒超时导致 `run_light_cpu` 结果丢失

记录日期：2026-12-02。事件原始时间戳为 UTC，正文标注的本地时间为北京时间（Asia/Shanghai，UTC+8）。核查代码版本：main 提交 `fa7304a`。

本文正文保留问题发生时的证据与代码片段。为了让阅读者无需访问任何本机运行数据即可理解，文中内联了关键代码片段，并在附录给出可直接复核的位置与命令。

修复进展（2026-12-02）：模型调用的 `run_light_cpu` 已改由现有 DSH subprocess 服务执行 Python；HTTP 仅用于资源准入、状态、启动许可、取消及结果登记，证据准备和产物发布在后台完成。保留科研证据、Windows 512 MiB/单核 CPU 限额与持久回执。真实 `0.2.1-rc.2` runtime 对本地模型 fixture 的 311 秒计算已通过，确认只执行一次并返回产物。实现范围与协议见 [DSH light CPU 实施记录](superpowers/plans/2026-12-02-dsh-light-cpu.md)。原有 Runner 直接执行接口仍供旧的直接调用者兼容使用；下文的长请求调用链描述的是修复前的模型入口。

## 摘要

| 项目 | 事实 |
| --- | --- |
| 现象 | agent 工具 `run_light_cpu` 返回工具结果文本 `Error: fetch failed` |
| 次数 | 一次运行中连续 12 次；历史运行另有同类失败 37/35/23 次 |
| 每次耗时 | 304.438–305.060 秒（实测区间，异常稳定） |
| 直接原因 | Node 原生 `fetch`（undici）默认 `headersTimeout = 300e3` 到期，undici 销毁 socket 并以 `TypeError('fetch failed')` 拒绝该 Promise |
| 结构性原因 | `run_light_cpu` 被实现为「一个 HTTP 请求同步阻塞到子进程结束」，服务端在作业完成前不写任何响应头；因此任何超过约 300 秒的计算，其响应必然被调用方自己的传输层期限掐断 |
| 后果 | 作业在服务端继续跑完并登记产物，但 agent 只得到 `fetch failed`；重试携带新 `call_id`，等于重跑同一计算 |
| 实际损失 | 12 次失败中仅 1 次是计算真的失败；4 次算出了结果但结果未送达；7 次在被连带取消前累计空耗约 4.1 CPU 小时 |

## 1. 现象与观测数据

运行环境：`Disaster-Tweets12`，`research_id = research-eb32a294b8574822af8e4ae386de3784`，mode `live`，项目 deadline `2026-12-05T15:26:19Z`。

2026-12-01 11:32–13:20Z（本地 19:32–21:20）出现 12 次工具失败，工具结果全部为同一文本：

```text
Error: fetch failed
```

- 全部为工具 `run_light_cpu`。分布：`line-02/critic/member-02` 8 次、`line-02/exploration/member-03` 3 次、`line-01/exploration/member-01` 1 次。
- 每次 `tool.started → tool.failed` 间隔 304.438–305.060 秒，方差极小，是定时器特征而非网络抖动。
- 同一运行中成功调用的耗时上限为 304.082 秒（另有 300.252 秒成功样本）；失败全部落在 304.44 秒之后。成功与失败的边界极窄。
- 该文本是**工具结果**，不是页面级错误；前端没有 "fail to fetch" 字样。它来自事件流中 `tool.failed` 事件的工具返回内容。

## 2. 调用链与各环节期限

| 环节 | 代码位置 | 超时设置 |
| --- | --- | --- |
| agent 插件发起 `fetch` | `packages/dsh-plugin-research/index.js:104-107` | 未声明任何超时 → 采用 undici 默认 `headersTimeout=300e3` |
| 工具网关 `ToolGateway`（worker 进程内的 `ThreadingHTTPServer`） | `backend/adapters/gateway.py:89` 先执行 `gateway.call(...)`，`:100` 才 `send_response(...)` | 服务端 socket `timeout=None` |
| 网关 → Runner 服务（HTTP `127.0.0.1:8767`） | `backend/adapters/worker.py:254`、`backend/runtime/runner.py:1105-1107` | `urllib ... timeout=3600` |
| Runner 路由到轻量计算服务 | `backend/runtime/runner.py:1178-1180`（同步 `def` → Starlette 线程池） | uvicorn 未设请求超时 |
| 忙等子进程 | `backend/runtime/light_cpu.py:174-178` | 只受项目 `deadline_at` 约束 |

关键代码（客户端，无超时声明、无重试）：

```js
// packages/dsh-plugin-research/index.js:103-111
async execute(args, exec) {
  const response = await fetch(endpoint, {
    method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
    body: JSON.stringify({ name, arguments: args, call_id: exec.callId }), signal: exec.signal,
  })
  const value = await response.json()
  if (!response.ok) throw new Error(value.message || 'Research tool request rejected')
  return value
},
```

关键代码（服务端：响应头在作业结束之后才写）：

```python
# backend/adapters/gateway.py:88-108（节选）
result = gateway.call(capability, payload)      # 作业在这里同步跑完
...
self.send_response(status)                      # 响应头此时才写出
...
except (BrokenPipeError, ConnectionResetError):
    pass                                        # 客户端放弃时的写失败被静默吞掉
```

服务端忙等（作业期间不产出任何响应数据）：

```python
# backend/runtime/light_cpu.py:174-178
while process.poll() is None:
    if self.closed.wait(.1) or rid in self.stopped or parent in self.cancelled_parents or not self.admission_check(rid) or not self._parent_alive(job) or time.time()>=job["deadline_at"]:
        raise ControlUnavailable("研究停止或总时间到期")
    if not self.control.allows_progress(rid,generation,job["control_epoch"]):
        raise ControlUnavailable("控制服务失联或执行许可失效")
```

结论：**后端不存在任何 300/305 秒常量**（全仓只有 120/600/3600 这类取值），轻量作业只受小时级的项目 deadline 约束；整条链路上唯一的约 300 秒期限位于 Node 客户端。

## 3. 根因：undici 的 `headersTimeout` 默认值

Node 原生 `fetch` 由 undici 实现，其 `Client` 默认（`undici/lib/dispatcher/client.js`，npm `undici@8.11.2`；Node 24 内置的 undici v7 为同一设计，官方 `Client.md` 亦写明默认 `300e3`）：

```js
this[kBodyTimeout] = bodyTimeout != null ? bodyTimeout : 300e3
this[kHeadersTimeout] = headersTimeout != null ? headersTimeout : 300e3
```

在收到响应头之前，若该期限到期，undici 销毁 socket 并抛出 `HeadersTimeoutError`，`fetch` 将其包装为：

```js
// undici/lib/web/fetch/index.js
p.reject(new TypeError('fetch failed', { cause: response.error }))
```

DSH 随后把工具异常渲染成只有 message 的文本（`dsh-tools/lib/index.js` 的 `toolErrorResult` → `text: \`Error: ${message}\``），因此**原因对象被丢弃**：模型与操作者只看到 `Error: fetch failed`，看不到 `cause.name = HeadersTimeoutError` / `cause.code = UND_ERR_HEADERS_TIMEOUT`。

需要区别的两条路径：主动 `AbortSignal` 中止会携带真实 reason，而超时走的是上面的 `TypeError`。因此该文本基本可以排除「被 `exec.signal` 主动取消」。

### 3.1 为什么实测是 304–305 秒，而不是 300.0 秒

用作业台账反向定标（`runtime_light_jobs` 的 `started_at` 与事件时间交叉）：

- HTTP 请求到达服务端，只比插件所在执行的 `tool.started` 事件晚 **0.04–0.43 秒**（即不存在「派发前有数秒同步开销」）。
- 失败样本的 `fetch` 实际存活（失败时刻 − 作业开始时刻）为 **304.2–304.9 秒**；同批次以 304.0 秒完成并成功的样本则存活 304.0 秒。
- 因此有效死线约为 **304 秒 = undici 名义 300 秒 + 约 4 秒迟滞**。迟滞可来自两部分：undici 对大于 1000 ms 的期限使用约 500 ms 分辨率的 fast timer；以及高负载下事件循环回调的延迟。
- 不同批次边界会漂移（历史观测 303.0–308.3 秒），与「固定 300 秒 + 变动迟滞」一致。

## 4. 独立复核方法

### 4.1 代码侧（不依赖任何本机数据）

```powershell
# 客户端是否存在显式超时或重试
Select-String -Path packages\dsh-plugin-research\index.js -Pattern "fetch|timeout|AbortSignal"

# 后端是否存在 300/305 秒常量
Select-String -Path backend\*.py,backend\**\*.py,packages\**\*.js -Pattern "\b(300|305)\b"

# 响应头写出位置与异常处理
Select-String -Path backend\adapters\gateway.py -Pattern "send_response|BrokenPipe|ConnectionReset"
```

预期结果：客户端只有 `signal: exec.signal`，没有任何期限设置；后端没有 300/305 常量；`gateway.py` 的响应头写出发生在作业调用返回之后，且异常处理未覆盖 `ConnectionAbortedError`。

### 4.2 行为侧（约 5 分钟，本地复现客户端超时）

用本地慢 HTTP 服务延迟写响应头，观察 Node `fetch` 的行为。实测结果（Windows、Node v24.21.0）：

```text
延迟 295s → 200 OK
延迟 302s → 200 OK
延迟 310s → 303.0 秒时失败
           TypeError message = "fetch failed"
           cause = HeadersTimeoutError: Headers Timeout Error
           code  = UND_ERR_HEADERS_TIMEOUT
```

最小复现骨架：

```js
// 服务端：收到请求后先不写任何响应头，等待 delay 毫秒再返回 200
// 客户端：测量 fetch 从发起到 reject 的实际存活时间，并打印 error.cause
const started = Date.now()
try {
  const response = await fetch('http://127.0.0.1:' + port + '/tool', { method: 'POST', body: '{}' })
  console.log('ok', await response.text(), Date.now() - started)
} catch (error) {
  console.log('failed after', Date.now() - started, 'ms; cause =', error.cause)
}
```

判定标准：当服务端延迟不足 300 秒时请求成功；超过约 300 秒（本机实测 303.0 秒）时请求以 `fetch failed` 失败，`cause.name === 'HeadersTimeoutError'`。

## 5. 为什么该故障必然发生、且重试无法自愈

1. **同步阻塞**：`gateway.py` 必须先 `gateway.call(...)` 跑完整个作业，随后才 `send_response(...)`。作业若不在约 300 秒内结束，响应头就永远写不出去，客户端必然超时。
2. **服务端不知道客户端已放弃**：写响应时的 `BrokenPipeError` / `ConnectionResetError` 被静默吞掉（`backend/adapters/gateway.py:107-108`），忙等循环也不检查客户端连接，子进程会继续运行到结束。
3. **作业仍会完成并登记产物**：`backend/runtime/light_cpu.py:196-237` 的 `finally` → `_reconcile_job` → `_artifacts` 会照常注册 `light_cpu_log` / `light_cpu_result`。也就是说计算并未因中断而失败，而是**完成了却没人取回**。
4. **重试等于重跑，且取不回旧结果**：`execution_id` 由 `call_id` 派生（`backend/adapters/gateway.py:273`）：

```python
return self.runner.run_light_cpu({... "execution_id": context["execution_id"] + ":light:" + str(payload.get("call_id","unknown"))})
```

而作业去重只在同一 `execution_id` 内生效（`backend/runtime/light_cpu.py:104-110`）：

```python
with self.lock:
    old=self.jobs.get(execution_id)
    if old:
        if old["content_hash"]!=content_hash:raise ValueError("执行 ID 不能用于不同内容")
        if old.get("state") == "completed":
            self._artifacts(store, old, payload.get("line_id"))
            self.resources.update_light(old, terminal_proof=True)
        return old
```

模型每次重试都是一个新 `call_id` ⇒ 新 `execution_id` ⇒ 新作业。于是同一个重活被反复重跑，而先前那次（可能已成功）的结果永远无法通过工具取回。这正是 12 次连续失败的行为模式。

## 6. 影响与损失（实测）

把 12 次失败与 `runtime_light_jobs` 及产物目录对照，真实结局是：

| 结局 | 次数 | 说明 |
| --- | --- | --- |
| 作业成功、结果丢失 | 4 | 例如产物目录 `data/light_cpu/e25de8362e86c4146e024a60/` 的日志自报 `ELAPSED 410.5` 并已落盘；其产物登记时间比客户端放弃时间晚 99–459 秒 |
| 真实失败被掩盖 | 1 | 目录 `data/light_cpu/977376ec961238e57595a010/` 的 stdout 尾部为 `numpy._core._exceptions._ArrayMemoryError: Unable to allocate 442. MiB for shape (7613,7613)`；该作业实际运行 551.9 秒后失败，而 agent 只看到 `fetch failed`，真实原因从未传达 |
| 客户端断开后继续运行、最终被连带取消 | 7 | 各自又运行 1150–3101 秒，合计约 4.1 CPU 小时，零产出 |

要点：**12 次中只有 1 次是计算真的失败**，其余 11 次要么本可成功、要么是被掩盖的其它故障。同类失败跨运行长期存在（历史运行另有 37/35/23 次），不是某次改动引入的回归。

## 7. 两个次生问题

1. **日志污染**：`data/worker.log` 中存在 103 条 `ConnectionAbortedError: [WinError 10053]` 堆栈，栈顶为网关写响应处。原因是 `backend/adapters/gateway.py:107` 只捕获 `BrokenPipeError` / `ConnectionResetError`，未覆盖 `ConnectionAbortedError`，导致每次客户端断开都落一条堆栈。该日志无时间戳，因此只能证明机制存在，不能逐条绑定到具体调用。
2. **错误文案掩盖真实分支**：13:34:31 有 7 个作业被同时取消，原因字段写作「研究停止或总时间到期」，但当时项目 `status=running`、`stop_reason` 为空、deadline 为 12-05。真实触发是 `backend/runtime/light_cpu.py:175` 中的 `not self._parent_alive(job)`：父 Agent 执行于 `13:34:31.495` 结束，与这 7 个作业的 `ended_at` 相差约 35 毫秒。通用文案使「人工停止 / 项目到期 / 父执行结束」三种情况无法区分。

## 8. 当前状态

- **源码未做任何修改**（`git status` 为空）。
- 本机存在一个不进入版本控制的运行时观察层（位于 `data/hotfix/`，而 `data/` 已被 `.gitignore` 忽略）。它只在运行时把被切断的观察重新接上、使长作业结果不再丢失，**不修改任何源码，也不改变本文描述的代码缺陷**：客户端仍无显式期限、响应头仍在作业结束后才写、重试仍等于重跑。
- 截至本文记录时，尚无任何 `run_light_cpu` 调用在该观察层生效后超过 300 秒，因此其恢复路径的线上行为尚未被触发。

## 9. 证据边界

已实测：

- 12 次失败的耗时区间、文本、agent 分布与工具名（事件记录）。
- 请求到达时间与 `tool.started` 的差值、`fetch` 实际存活时长（事件记录与作业台账交叉）。
- 12 次作业的最终状态、运行时长与产物（作业台账与产物目录）。
- 本机复现得到 `HeadersTimeoutError` / `UND_ERR_HEADERS_TIMEOUT`。

代码推断（未逐行比对二进制）：

- 生产运行时使用的是 Node 24 内置 undici v7，本文逐行引用的是 npm `undici@8.11.2`。两者的 `headersTimeout` 默认值与 fast timer 设计一致，并已由官方文档交叉验证，但内置副本未逐行比对。
- 4.2 的复现环境为系统 Node v24.21.0，与运行时内置版本可能不同。

未证实项：

- 304–305 秒中「fast timer 迟滞」与「事件循环延迟」各自占比，未能分离。
- `worker.log` 的 103 条断连堆栈无时间戳，无法绑定到具体调用。

运行环境：Windows、22 逻辑核（Intel Core Ultra 9 185H）、31.4 GB 内存、Python 3.13（`.venv`）、Node v24.21.0。

## 附录 A：关键位置清单

| 内容 | 位置 |
| --- | --- |
| 客户端 `fetch`（无显式超时、无重试） | `packages/dsh-plugin-research/index.js:103-111` |
| 插件工具注册（未声明 `timeoutMs`，DSH 的超时策略插件因此不介入） | `packages/dsh-plugin-research/index.js:99-112` |
| 网关：先执行作业、后写响应头 | `backend/adapters/gateway.py:89`、`:100` |
| 网关：响应写出异常处理不完整 | `backend/adapters/gateway.py:107-108` |
| 网关：`run_light_cpu` 分支与 `execution_id` 派生 | `backend/adapters/gateway.py:269-273` |
| 网关 → Runner 的 HTTP 调用（`timeout=3600`） | `backend/runtime/runner.py:1105-1107` |
| Runner 的 `/light-cpu` 同步路由 | `backend/runtime/runner.py:1178-1180` |
| 轻量计算忙等子进程 | `backend/runtime/light_cpu.py:174-178` |
| 作业去重 / 同 `execution_id` 复用 | `backend/runtime/light_cpu.py:104-110` |
| 台账预留（命中已有行则直接复用） | `backend/runtime/runner.py:436-451` |
| 产物登记（作业结束后仍会执行） | `backend/runtime/light_cpu.py:196-237` |
| 父执行存活检查（连带取消的真实原因） | `backend/runtime/light_cpu.py:175` |
| undici 默认期限 | `undici/lib/dispatcher/client.js`（`headersTimeout` / `bodyTimeout` 默认 `300e3`） |
| undici 超时触发与销毁 socket | `undici/lib/dispatcher/client-h1.js`（`HeadersTimeoutError`） |
| undici `fetch` 错误包装 | `undici/lib/web/fetch/index.js`（`TypeError('fetch failed', { cause })`） |
| DSH 工具错误渲染（只保留 message） | `dsh-tools/lib/index.js` `toolErrorResult` |

## 附录 B：可复核的数据形态

若需在其它环境自查同类现象，可用以下判定式（只读查询即可）：

- 工具失败文本为 `Error: fetch failed`，且同一调用的 `tool.started → tool.failed` 间隔落在 303–309 秒区间；
- 该调用的作业台账行（键为 `<父执行>:light:<call_id>`）状态为 `completed` 或仍在运行，其 `started_at` 晚于 `tool.started` 不足 1 秒，而 `ended_at` 远晚于 `tool.failed`；
- 该作业目录下存在已落盘的产物，但同一运行中不存在任何读取该产物的记录。

三条同时成立，即说明「计算完成、响应被客户端传输期限切断、结果无人取回」。
