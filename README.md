# 印厂拼版工位 · NFSv4 风格字节区间锁演练

模拟印厂拼版工位通过**独占字节区间锁**共享一个作业索引样例文件的场景。
FastAPI 提供演练网页与 REST API，SQLite 持久化全部锁状态（服务重启不丢）。

## 规则实现

| 规则 | 实现 |
| --- | --- |
| 工位在单个样例文件上申请 / 释放 / 重领区间锁 | `POST /api/locks`、`.../release`、`.../reclaim`，锁按 `[start, start+length)` 字节区间登记 |
| 只有有效锁覆盖待写区间才能试写 | `POST /api/write` 校验本工位存在 `held` 锁且完全覆盖区间，否则 403 拒绝并留审计记录 |
| 服务重启后原工位可在宽限期重领旧锁 | 启动时所有 `held` 锁转为 `reclaimable`，仅原 `station_id` 可重领 |
| 宽限期拒绝新锁申请 | 宽限激活期间 `POST /api/locks` 一律 409 |
| 宽限内再次重启，待领锁仍可领、已释放不恢复 | 启动只转换 `held → reclaimable`；`released` / `expired` 为终态，永不恢复 |
| 旧锁全部领回或释放则提前开放 | 待领计数归零时立即清除 `grace_deadline`，新申请即刻恢复 |
| 宽限到期未领区间可另行分配 | 惰性扫描把 `reclaimable → expired`，区间重新可申请；迟到重领返回 410 |
| 巡检按块比对样例文件与基准并报失配字节范围 | `POST /api/inspect` 后台逐块比对，`GET /api/inspect/{id}` 返回每块的绝对失配区间 |
| 首次启用保存样例文件现有字节为基准，重启沿用 | 启动时仅当 `/data/baseline.bin` 不存在才复制；已存在的基准永不重建 |
| 成功试写只更新基准中本次写入的字节 | 校验通过后同时写样例文件与基准的同区间，响应给出 `baseline_updated` |
| 失败试写基准保持原样 | 未获覆盖锁的试写在两文件上都不做任何写入 |
| 同块未写处的旧损坏仍被报出 | 因基准仅更新写入区间，块内其余字节继续与基准不符 |
| 工位不必等巡检扫完即可试写 | 文件锁按块持有：巡检每块只在两次读取期间持读锁，块间与落库均在锁外 |
| 比对使用同一时刻的样例与基准字节 | 同一读锁临界区内先后读取样例块与基准块，写方持写锁跨越两次落盘 |

锁状态机：

```
held ──重启──▶ reclaimable ──原工位 reclaim──▶ held
                 │  ├─ 原工位 release ─▶ released（终态）
                 │  └─ 宽限到期 sweep ─▶ expired（终态，区间可再分配）
held ──release──▶ released（终态）
```

## 快速开始（Docker Compose）

```bash
docker compose up -d --build      # 启动，网页在 http://localhost:8000
docker compose restart lockdrill  # 模拟服务重启 → 进入 60s 宽限期
docker compose down               # 停止（加 -v 同时清空数据卷）
```

SQLite 数据库、样例文件与基准文件位于命名卷 `lockdata`（容器内 `/data`），重启保留。
宽限时长由环境变量 `GRACE_PERIOD_SECONDS` 控制（默认 60 秒，演练可调小，如 5）。
巡检块大小由 `INSPECTION_BLOCK_SIZE` 控制（默认 4096，即 4 KiB）；
`INSPECTION_BLOCK_DELAY` 为每块读取结束后、落库之前的可选停顿（秒），用于让并发试写更容易插进扫描中间。

## 页面与 API

- `GET /` 演练网页：宽限倒计时、锁归属表、试写审计、巡检列表与失配块范围，2 秒自动刷新
- `GET /api/state` 全量状态（宽限信息、锁清单、最近 20 条试写、最近 20 次巡检、基准信息）
- `POST /api/locks` body `{"station_id","start","length"}` → 201 / 409 冲突 / 422 越界
- `POST /api/locks/{id}/reclaim` body `{"station_id"}` → 403 非原工位 / 410 迟到 / 409 已持有
- `POST /api/locks/{id}/release` body `{"station_id"}` → 403 非属主
- `POST /api/write` body `{"station_id","start","length","pattern"?}` → 200 落盘 / 403 无覆盖锁
  - 200 响应含 `baseline_updated: [start, end)`，即基准被同步的字节区间
- `POST /api/inspect` → 202，创建并后台启动一次巡检；已有巡检在跑时 409，基准与样例大小不符时 409
- `GET /api/inspect/{id}` → 巡检进度与逐块失配记录（`findings[].start/end` 为块区间，`diff_ranges` 为块内连续失配字节的绝对范围）
- `GET /api/inspect` → 最近巡检摘要列表

## 手动演练流程

```bash
# 1) 工位 A 拿锁并试写
curl -s localhost:8000/api/locks -H 'content-type: application/json' \
  -d '{"station_id":"A","start":0,"length":128}'
curl -s localhost:8000/api/write -H 'content-type: application/json' \
  -d '{"station_id":"A","start":0,"length":64,"pattern":"A"}'
# 2) 重启服务 → 旧锁变 reclaimable，新申请被 409 拒绝
docker compose restart lockdrill
# 3) 原工位重领（别的工位返回 403）
curl -s localhost:8000/api/locks/1/reclaim -H 'content-type: application/json' -d '{"station_id":"A"}'
# 4) 不重领而等宽限到期 → 锁 expired，区间可被他人申请，迟到重领 410
```

## 巡检演练：用样例文件模拟单字节损坏

样例文件首次启用时会被复制为基准 `/data/baseline.bin`（只在文件不存在时复制）。
下面的步骤在容器内直接改一个字节（模拟介质损坏），绕过 API，因此基准不会同步。

```bash
docker compose up -d --build
curl -s -X POST localhost:8000/api/inspect | python3 -m json.tool   # 干净基线：失配块 0
# 等巡检跑完（每块 4 KiB，1 MiB 约 256 块）
curl -s localhost:8000/api/state | python3 -m json.tool | grep -A3 inspection_running

# 模拟单字节损坏：文件偏移 3*4096+17 = 12288+17 = 12305 处写 0xFF
docker compose exec lockdrill python3 -c \
  "f=open('/data/sample.bin','r+b'); f.seek(12305); f.write(b'\xff'); f.close()"
curl -s -X POST localhost:8000/api/inspect | python3 -m json.tool
# 结果：mismatch_blocks=1，findings[0] = {"start":12288,"end":16384,...}
#       diff_ranges = [{"start":12305,"end":12306,"length":1}]

# 同一块内局部试写覆盖其他字节：先拿整块锁，再写不包含损坏字节的区间
curl -s localhost:8000/api/locks -H 'content-type: application/json' \
  -d '{"station_id":"D","start":12288,"length":4096}'
curl -s localhost:8000/api/write -H 'content-type: application/json' \
  -d '{"station_id":"D","start":12400,"length":50,"pattern":"Q"}'
# 再巡检：块 3 仍然失配，且只剩 12305 这一个字节
curl -s -X POST localhost:8000/api/inspect | python3 -m json.tool

# 重启后基准仍沿用保存版本，损坏不会被“吸收”为新的基准
docker compose restart lockdrill
curl -s -X POST localhost:8000/api/inspect | python3 -m json.tool
```

恢复干净样例：`docker compose down -v` 后重新 `up -d --build`（会重建样例文件与基准）。

## 自测

`tests/selftest.py` 含三套用例（共 91 项断言）：

- 进程内 TestClient：越界校验、重叠/相邻区间、写覆盖判定、属主校验、模拟重启、错站重领、提前开放
- 进程内巡检套件：差分范围计算、首次启用建基准、干净扫描、单字节损坏定位、同块局部试写后旧损坏仍在、
  失败试写基准不变且审计不丢、重启沿用基准、巡检进行中试写可完成且无假失配、基准大小不符拒绝巡检
- 真实 uvicorn 子进程 ×4 次重启：重启持久化、宽限内二次重启（待领保留/已释放不恢复）、
  到期扫描、迟到重领 410、区间再分配、样例文件字节跨重启持久化、10 并发同区间仅 1 个成功

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt httpx
PYTHONPATH=. python tests/selftest.py
```

## 设计说明与边界

- 单 uvicorn worker + 进程内写互斥锁，所有写事务用 `BEGIN IMMEDIATE` + SQLite WAL，
  重叠判定与插入在同一事务内原子完成；多 worker 部署时数据库层的立即事务仍可保证正确性。
- 样例文件默认 1 MiB（`SAMPLE_FILE_SIZE` 可调），试写把工位标记字节真实落盘。
- 宽限到期采用惰性扫描（任何请求触发），无需后台定时任务；页面轮询同样会驱动扫描。
- `restart: "no"`：重启是演练动作，需手动 `docker compose restart` 触发。
- 巡检与试写共用一把**读者-写者锁**（进程内线程锁 + 协调文件上的 `flock`，兼顾多进程共享卷）。
  写者优先，故扫描期间试写不会被读方饿死。巡检每块只在读取样例块与基准块时持读锁，
  比对、落库、块间停顿都在锁外，因此试写最多等当前这一块的两次读取。
  加锁顺序全局统一为「先文件锁、后数据库事务」，避免与巡检落库路径形成环形等待。
- 试写成功时样例文件先落盘、基准随后更新；若进程在两者之间崩溃，巡检会把样例字节报为损坏，
  这是审计意义上安全的方向（不会把未同步的字节当成基准）。失败路径不写任何文件。
- 基准大小与样例文件不一致时拒绝启动巡检（409），不会静默重建或截断基准。
- 巡检发现的失配块存于 SQLite（`inspection_findings`），服务重启时把遗留 `running` 巡检标为
  `interrupted`，已得结果保留；页面轮询展示最近一次巡检的失配范围。
