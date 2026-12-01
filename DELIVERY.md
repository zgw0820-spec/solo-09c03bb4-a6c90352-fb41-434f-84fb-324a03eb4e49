# 交付说明：网页自动领租「等待选项」

本次改动为 DHCP 冲突隔离演练台增加**池满时排队等待**能力，对应需求逐条落地。
所有代码在 `/workspace` 工作区，未做 git 提交（任务未要求）。

## 1. 需求 → 实现对照

| 需求 | 实现 |
| --- | --- |
| 网页自动领租增加等待选项 | `app/templates/index.html` 领租表单新增勾选框「池满时排队等待（最多 5 秒）」；`app/static/app.js` 提交 `wait:true, wait_ms:5000`，等待期间按钮禁用并显示「排队等待回池…（最多 5 秒）」 |
| 池满时一次提交最多等 5 秒 | 服务端硬上限 `store.MAX_WAIT_MS = 5000`；`LeaseIn.wait_ms / wait_seconds / timeout_ms` 全部钳制到 `[0,5000]`，勾选等待但不传时长时默认 5000 |
| 复查确认地址回池后，仍在等的请求按登记顺序领取池中最小可用 IPv4 | `Store._waiters` 为按 `seq` 插入有序的 FIFO 字典；复查两次探测均 clean、地址置回 `available` 后，在**同一把 `store.lock`、同一事务**内调用 `_drain_waiters_locked()`：按登记顺序逐笔取 `_smallest_available_locked()`（按 IPv4 数值排序的最小地址）并写入租约 |
| 新来的自动领租须让等待者先领 | 所有自动分配（`ip` 为空）先走 `allocate_lease()`，其第一步就是 `_drain_waiters_locked()`；勾选等待的新请求则先入队尾再 drain。指定地址（`ip` 非空）走 `_allocate_explicit_locked()`，**不经过队列**，照常即时发放 |
| 租约入库后才返回成功；超时请求不得留下租约 | drain 只写租约/地址，由调用方 `commit()` 后才 `call_soon_threadsafe`  resolve 等待 future；超时定时器回调 `expire_waiter()` 在同一把锁内把 ticket 从 `waiting` 转为 `timeout` 并移出队列，与 drain 的状态迁移互斥；超时响应 `409 {"error":"wait_timeout","lease_created":false}`，路径上从未插入该请求的租约 |
| 每笔等待请求不独占工作线程；查池、复查、指定地址领租照常响应 | `POST /api/leases` 改为 `async def`，等待时挂在 `asyncio.Future` 上（事件循环任务，不占用 anyio 线程池 worker）；唤醒经 `loop.call_soon_threadsafe` 跨线程回事件循环；所有 Store 临界区只做短 SQLite 操作，等待期间不持锁 |
| Docker Compose 启动演练页，页面显示新租约或超时 | `docker-compose.yml` / `Dockerfile` 无需改动（无新依赖、无新必需环境变量）；页面新增「排队等待中」实时队列（序号/设备/剩余秒）与「最近等待结果」面板（`→ IP 新租约已入库` / `→ 等待超时，未留下租约`），成功/超时同时有 toast；`/api/state` 新增 `waiters`、`wait_events`、`max_wait_ms` |
| 交付前核对、自测回池争用与超时、写清结果 | 见下文「已验证」；新增 `tests/test_wait_queue.py` 9 个用例；本文件即核对报告 |

## 2. 改动文件

- `app/store.py`
  - 新增 `Waiter` 票据（seq、设备、deadline、所属事件循环、`asyncio.Future`、生命周期状态）与常量 `MAX_WAIT_MS=5000`、`WAITER_*`、`WAIT_LOG_LIMIT`。
  - `Store` 新增 FIFO 队列 `_waiters`、序号 `_waiter_seq`、内存等待日志 `_wait_log`。
  - 新增 `_smallest_available_locked()`、`_insert_lease_locked()`（从原 `allocate_lease` 抽取）、`_allocate_explicit_locked()`、`_allocate_auto_locked()`。
  - 重写 `allocate_lease()`：指定地址即时发放；自动分配先 drain 队列再给自己分配（自身失败也会提交已授予等待者的租约并通知）。
  - 新增 `register_waiter()`、`_drain_waiters_locked()`、`expire_waiter()`、`cancel_waiter()`、`_notify_served()`、`wait_queue_snapshot()`。
  - `_finish_run()` 干净回池分支在提交前 drain 队列，提交后才通知成功。
  - `snapshot()` 输出 `max_wait_ms`、`waiters`（含 `remaining_ms`）、`wait_events`（最新在前）。
  - 删除了重构过程中遗留的、会遮蔽新方法的旧版 `allocate_lease` 重复定义（已由测试捕获并修复）。
- `app/main.py`
  - `LeaseIn` 增加 `wait`、`wait_ms`、`wait_seconds`、`timeout_ms`。
  - `create_lease` 改为 `async`：非等待/指定地址走原同步路径；等待路径创建 future、注册票据、用 `loop.call_at` 安排 5 秒（或指定值）deadline，await 结果；客户端断开时 `cancel_waiter()` 清理在队票据。
  - 超时返回 409 `wait_timeout` JSON（含 `wait_ms`、`waiter_seq`、`lease_created`）。
- `app/templates/index.html`：等待勾选框、说明文案、`#wait-queue` 容器。
- `app/static/app.js`：`api()` 错误附带 `code/status/body`；`lease()` 带等待参数与按钮忙态；新增 `renderWaitQueue()` 并接入每秒刷新；计数栏显示等待上限。
- `app/static/style.css`：勾选框、队列行（served 绿 / timeout 琥珀）、`.toast.timeout` 样式。
- `tests/test_wait_queue.py`：**新增 9 个用例**（见下）。
- `README.md`：规则、页面、测试、接口表同步更新；新增本报告 `DELIVERY.md`。
- `.dockerignore`：补充排除 `__pycache__/`、`*.pyc`、`*.pyo`、`.pytest_cache/`，避免本地测试缓存进入构建上下文。
- `docker-compose.yml`、`Dockerfile`、`requirements*.txt`：**未改动**（纯标准库 + 既有 FastAPI 栈实现，镜像构建与 Compose 启动方式不变）。

## 3. 已验证（本沙箱内实际执行）

环境：Python 3.11.2 + 项目锁定依赖（FastAPI 0.165.0 / uvicorn 0.55.0 / pytest 9.2.0 / httpx 0.29.0），
在独立 venv `/tmp/drill-env/venv` 中安装；测试均从 `/workspace` 以 `python -m pytest` 运行。

1. **全量测试**：`python -m pytest tests -q` → **37 passed**（原 28 个全部保持通过 + 新增 9 个），
   连续运行 3 轮结果稳定（约 4.6–5.1s/轮）。
   新增用例：
   - `test_wait_timeout_returns_error_and_no_lease`：150ms 超时 → 409 `wait_timeout`，<2s 返回，无该设备租约，计数不变，产生 timeout 事件；
   - `test_wait_ms_above_cap_is_clamped`：100000ms 被钳到 5000；
   - `test_wait_zero_times_out_immediately_without_lease`；
   - `test_fifo_waiters_claim_smallest_returned_ip_in_order`：3 个线程并发提交，动态捕获真实登记顺序，
     先后让 `.12/.10/.13` 回池，断言第 k 个登记请求拿到对应地址、HTTP 200、租约在库 active；
   - `test_new_auto_request_yields_to_registered_waiter`：构造「等待者在队 + 地址回池」共存态，
     新自动请求触发 drain-first，等待者拿 `.10`，新请求得到 `pool_exhausted` 且无租约；
   - `test_drain_with_multiple_free_addresses_gives_smallest_in_order`：3 个空闲地址 + 3 个等待者，
     一次 drain 按序拿到 `.10/.11/.12`，新请求无地址可领；
   - `test_waiting_requests_do_not_block_other_api_calls`：8 笔 1500ms 等待并发期间，
     20 次 `/api/state`、指定地址 POST、冲突 + 5s 延迟复查受理均快速返回，最后 8 笔全部超时且无租约，被取消复查的地址仍隔离；
   - `test_waiter_served_response_comes_after_commit`：200 响应里的 `lease_id` 在 `leases` 表为 active、地址状态 leased；
   - `test_index_page_offers_wait_option`：首页含勾选框与「最多 5 秒」文案。
2. **真实 uvicorn + 真实 HTTP 压测**（脚本 `/tmp/drill-scripts/live_stress.py`，
   启动命令与 Dockerfile CMD 一致：`uvicorn app.main:app --host 127.0.0.1 --port 8123`，
   用 `DRILL_DB`/`DRILL_POOL` 指向临时库与 8 地址池，httpx + 线程并发）：**24 项检查全部 PASS**，要点：
   - 6 笔等待并发登记（seq 1–6），随后以乱序让 6 个地址逐个回池；本轮线程登记顺序被调度打乱为
     `争用-0,争用-2,争用-1,...`，服务端仍按**实际登记顺序**发放，FIFO 断言通过；
   - 300ms 超时实测 0.302s 返回 409 `wait_timeout`，租约数前后均为 8，超时设备无租约；
   - **20 笔等待并发**期间：30 次 `/api/state` 延迟 max 4–5ms / avg ~3.3–3.6ms；
     指定地址接口 max 2ms；冲突+复查受理 11–16ms；20 笔最终全部超时且无任何 `高压-*` 租约；
   - 非等待自动领租在池满时仍即时返回 409 `pool_exhausted`（向后兼容）；
   - 首页、`/static/app.js`、`/static/style.css` 均实际 HTTP 200 且包含新功能代码。
3. **接口兼容性抽查**：`wait_seconds:0.2` → 0.204s 超时且回显 `wait_ms=200`；
   `timeout_ms:120` → 0.123s；`wait_ms:999999` → 响应回显钳制后的 `wait_ms=5000`。
4. **真实前端代码 DOM 级验证（jsdom + 真实 uvicorn）**：用 jsdom 加载实际的
   `app/templates/index.html` 并执行未改动逻辑的 `app/static/app.js`（仅测试夹具补了 jsdom 缺失的
   `form.name` 传统命名访问 getter，浏览器原生支持），对 3 地址池真实驱动表单，**12 项检查全部 PASS**：
   初始计数渲染；勾选等待提交后按钮变为禁用的「排队等待回池…（最多 5 秒）」；
   队列面板出现「排队等待中 1 笔 · 页面排队成功」；触发 `.31` 冲突+清零复查后，
   toast 显示 `192.168.77.31 已发给 页面排队成功（排队领到回池地址）`，
   队列面板记录「→ 192.168.77.31 新租约已入库」，按钮恢复，且该租约在 SQLite 中为 active；
   再用真实表单提交一笔（前端固定 5000ms），约 5 秒后出现琥珀色超时 toast
   「等待超时：…本次未创建租约」，API 确认无 `页面排队超时` 租约，队列面板记录
   「→ 等待超时，未留下租约」。
5. **静态核对**：`node --check app/static/app.js` 通过；Python AST 解析通过；
   模板中 JS 引用的 12 个 DOM id 与 4 个表单字段名全部存在；
   `docker-compose.yml` 经 YAML 解析并断言端口/环境变量/卷/池地址，Dockerfile 的 `COPY`/`CMD` 引用与上下文文件均存在；
   顺手给 `.dockerignore` 补充了 `__pycache__/`、`*.pyc`、`.pytest_cache/` 等排除项。
6. 原有 28 个测试（冲突、复查竞态、取消/重开、重启恢复、探测不阻塞发放等）在改动后全部持续通过，
   既有 API 行为与快照字段保持兼容（仅新增字段）。

## 4. 未完成项 / 环境限制（如实说明）

- **未能在本沙箱实际执行 `docker compose up --build`**：该环境没有 `docker`/`docker-compose` CLI、
  没有 `/var/run/docker.sock`，当前用户 uid=1000 且无 sudo、`CapEff=0`，无法安装或启动容器运行时
  （也无法嵌套 dockerd）。因此 Compose 路径只做了配置/上下文静态校验，运行时验证改由
  **与镜像完全相同的 uvicorn 启动命令 + 相同环境变量**在干净 venv 中完成（见上）。
  在具备 Docker 的交付机器上，按 README 执行 `docker compose up --build` 即可，
  预期 <http://localhost:8000>；Compose 文件与 Dockerfile 本次未修改，镜像构建不引入新依赖。
- **未做真实浏览器截图/点击**：沙箱无 Chromium/Chrome。已用 jsdom 执行真实 `app.js` + 模板完成端到端表单驱动验证（见已验证第 4 条），
  但 jsdom 不等同于真实浏览器渲染与样式呈现；建议交付后在浏览器按第 5 节手工走查一遍视觉与交互。
- **等待队列是进程内瞬态**：服务重启后在队票据消失（对应 HTTP 请求断开/失败），不会产生租约；
  所有已授予租约仍在 SQLite（Compose 卷 `drill-data`）持久化。这与本演练台「复查状态落库、
  探测/等待为运行时协调」的设计一致。若后续要求跨重启保留排队请求，需要新增队列表与恢复逻辑（本次未做）。
- 工作区保留了平台归档解压后的 git 状态（HEAD 中文件在索引里为 staged deletion、工作区为未跟踪文件），
  本次未整理 git 索引、未提交；如需提交请另行指示。

## 5. 建议的交付后手工验收（Docker）

```bash
docker compose up --build      # 等待镜像构建与 healthcheck
# 浏览器打开 http://localhost:8000
# 1) 连续领取直到 10 个地址全部租出（或用 API 快速填满）
# 2) 勾选「池满时排队等待（最多 5 秒）」，设备名填 装机-排队01，点领取（请求挂起，按钮变忙）
# 3) 在「报冲突」对任一租约报冲突，再在隔离卡片点「开始复查」（结果默认两次正常、延迟可设 0）
# 4) 地址回池瞬间，排队请求按序领到最小可用 IP，toast 与「最近等待结果」显示新租约
# 5) 不触发回池再提交一笔等待：约 5 秒后出现琥珀色超时提示，租约记录无该设备
```
