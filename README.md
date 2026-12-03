# 单进程缓冲池 API（FastAPI）

一个单进程、多线程的固定大小页缓冲池服务。写入先留在内存，显式刷盘才落盘；
读页同时返回**当前修订号**与**已落盘修订号**；缓存满时按 LRU 换页，换页所需
刷盘失败会保留原页修改并返回换页失败；重启后从磁盘读回各页最后一次落盘的版本。

存储层在原有“整页原子替换”之上增加了**增量日志（delta journal）**：刷盘/换页
写回时把新页与当前已落盘镜像逐字节 diff，只把变化的字节段（外加修订号）追加到
`<page>.dlog` 辅助文件；`<page>.page` 仍是与旧版完全相同的 `BP01` 整页基线，
日志积累到约一个页大小后做一次整页检查点并清空日志。因此“同一处 16 字节反复
修改”的场景下，每次刷盘的磁盘写入从整页文件 4122 字节（26 字节 `BP01` 头 +
4096 载荷）降到一条约 48 字节的增量记录（24 字节帧头/CRC + 8 字节段头 + 16
字节数据；随机内容偶发相同字节导致拆段时略大），实测 32 次累计仅写 1543 字节、
为逐次整页写入（131904 字节）的 1.17%；而刷盘成功后该页全部文件的总大小最多为
“原整页文件 + 一个页大小”（实测峰值 5665 ≤ 8218）。旧的 `BP01` 数据卷无需
迁移即可继续使用。

## 目录结构

```
app/
  config.py     环境变量配置（页大小、缓存页数、数据目录、初始故障参数、增量检查点阈值）
  faults.py      磁盘写故障注入（可运行时调慢/调失败）
  storage.py     磁盘页存储：BP01 整页基线 + DLG1 增量日志 + CRC/崩溃恢复/检查点压缩 + 写入计数
  pool.py        缓冲池核心：逐页锁、刷盘锁、LRU 淘汰与失败保留
  schemas.py     请求/响应模型
  main.py        FastAPI 应用（create_app 工厂 + uvicorn 入口 app）
  tests/        pytest：语义、并发、故障、重启恢复、增量写入量/崩溃、随机压力
tools/
  verify_delta.py   交付自检：写入量/尺寸上界/故障重试/撕裂日志/真实 SIGKILL 循环（纯标准库）
  crash_worker.py   被 verify_delta.py 与测试 SIGKILL 的刷盘工作进程
Dockerfile      python:3.11-slim，单进程 uvicorn
docker-compose.yml
demo.sh         curl+jq 端到端演示（含慢盘、失败盘、换页失败）
demo_advanced.py  带真实后台线程的演示（可直接看到同页再写不被阻塞，需 httpx）
demo_delta.py    增量写入量 API 演示（纯标准库，直接 python3 运行，无需装依赖）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000，交互式文档在 /docs
```

停止并保留数据卷：`docker compose down`；连数据一起清掉：`docker compose down -v`。

### 可配置环境变量（docker-compose.yml）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `BP_PAGE_SIZE` | 4096 | 固定页大小（字节），短写零填充，超长写入被拒绝 |
| `BP_MAX_CACHED_PAGES` | 3 | 内存中最多缓存多少个**不同的页** |
| `BP_DATA_DIR` | /data | 页文件目录（compose 中为命名卷） |
| `BP_WRITE_DELAY_SECONDS` | 0 | 每次磁盘写注入的延迟（秒），模拟慢盘 |
| `BP_WRITE_FAIL` | false | 为 true 时每次磁盘写直接失败，模拟坏盘 |
| `BP_DELTA_CHECKPOINT_BYTES` | 0（= `BP_PAGE_SIZE`） | 增量日志达到该字节数后做整页检查点并清空日志；设为 0 表示一个页大小，保证页相关文件总量不超过“原整页 + 一页”。调大可减少检查点写、但辅助文件会更大 |

故障参数也可以在**运行时**通过管理接口修改，无需重启：

```bash
# 让磁盘写入变慢（每次写 2 秒）
curl -s -X POST localhost:8000/admin/faults \
  -H 'Content-Type: application/json' -d '{"delay_seconds": 2}'
# 让磁盘写入失败
curl -s -X POST localhost:8000/admin/faults \
  -H 'Content-Type: application/json' -d '{"fail": true}'
# 恢复
curl -s -X POST localhost:8000/admin/faults \
  -H 'Content-Type: application/json' -d '{"delay_seconds": 0, "fail": false}'
```

## HTTP 接口

| 方法/路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /pages/{page_id}` | 读页：返回 `revision`（当前修订）、`flushed_revision`（已落盘修订）、`dirty`、数据 |
| `PUT /pages/{page_id}` | 写页（内存），body 为 `{"text": "..."}` 或 `{"data_b64": "..."}`，修订号 +1 |
| `POST /pages/{page_id}/flush` | 刷盘；只确认本次实际写入的修订（`newly_flushed_revision`，无新修订时为 null） |
| `GET /pages/{page_id}/disk` | 该页的磁盘文件信息：`.page`/`.dlog` 大小、总大小、格式、日志条目数、尺寸上界 |
| `GET /stats` | 缓存页数、脏页数、缓存页 id 列表、故障状态、`write_accounting`（累计写给页文件/辅助文件的字节与次数） |
| `GET /admin/write-accounting` | 查看写入计数（`page_file_bytes` / `aux_file_bytes` / `total_bytes` / 检查点次数等） |
| `POST /admin/write-accounting/reset` | 写入计数清零（增量写入量演示在基线落盘后调用） |
| `GET/POST /admin/faults` | 查看/修改磁盘故障注入 |

页 id 限制为安全的文件名（不含路径分隔符、不以 `.` 开头、长度 ≤128）。

### 演示请求

```bash
# 1) 写 -> 读（revision=1, flushed_revision=0, dirty=true）
curl -s -X PUT localhost:8000/pages/p1 -H 'Content-Type: application/json' -d '{"text":"hello"}'
curl -s localhost:8000/pages/p1

# 2) 刷盘：newly_flushed_revision=1；再刷一次为 null（没有实际写入）
curl -s -X POST localhost:8000/pages/p1/flush
curl -s -X POST localhost:8000/pages/p1/flush

# 3) 第二次写后：revision=2, flushed_revision=1
curl -s -X PUT localhost:8000/pages/p1 -H 'Content-Type: application/json' -d '{"text":"world"}'

# 4) 慢盘下后台刷盘，同时同页再写（立即返回，不被磁盘 I/O 阻塞）
curl -s -X POST localhost:8000/admin/faults -H 'Content-Type: application/json' -d '{"delay_seconds": 3}'
curl -s -X POST localhost:8000/pages/p1/flush &      # 约 3 秒
sleep 1
curl -s -X PUT localhost:8000/pages/p1 -H 'Content-Type: application/json' -d '{"text":"v3"}'
wait

# 5) 坏盘：刷盘返回 507；缓存满后换页所需刷盘失败返回 503，原页修改保留
curl -s -X POST localhost:8000/admin/faults -H 'Content-Type: application/json' -d '{"fail": true}'
curl -s -X POST localhost:8000/pages/p1/flush        # 507
curl -s -X PUT localhost:8000/pages/pX -H 'Content-Type: application/json' -d '{"text":"x"}'  # 503（缓存满时）

# 6) 重启恢复：只有最后落盘的修订能被读回
docker compose restart bufferpool
curl -s localhost:8000/pages/p1
```

完整脚本演示：

```bash
bash demo.sh                         # 需要本机 curl、jq
python demo_advanced.py               # 需要 httpx（requirements 已含）
python3 demo_delta.py                # 增量写入量演示，纯标准库，系统 python3 即可
python3 tools/verify_delta.py        # 交付自检：写入量/上界/故障/崩溃恢复（16 项检查）
```

### 增量写入量演示（本次改造的验收场景）

`demo_delta.py` 完整复现题目场景：先生成一段**随机 4096 字节**页并 PUT + flush
成为已落盘基线，然后把**同一处 16 字节（偏移 1024）**每次改成不同随机内容、经
公开 API 整页 PUT 后 flush，共 N=32 次。脚本通过新增的计数接口读取累计写字节，
并逐次核对文件尺寸上界，最后还用现有故障开关演示 507 失败与重试。

```bash
docker compose up --build
python3 demo_delta.py --base-url http://localhost:8000 --iterations 32
```

本机等价运行（无 Docker 守护进程时，用项目虚拟环境起 uvicorn，环境变量与
compose 一致）实测输出摘要：

```
[setup] random 4096-byte page ... flush -> newly_flushed_revision=1
GET /pages/delta-demo-*/disk -> page_file_size=4122 (original full page = 26 + 4096)
POST /admin/write-accounting/reset -> counters zeroed
  iter  32/32: rev=33 aux=1543B total=5665B
[result] 32 patch-flushes
  CUMULATIVE page+aux bytes : 1543          # 只写给 .dlog 的增量记录
  naive N x full page file  : 131904       # 旧实现逐次写整页（32 x 4122）
  reduction                 : 1.17% of naive (98.8% fewer bytes)
  max related file size     : 5665 <= bound 8218 (4122 + 4096)
  CHECK cumulative < per-full-page writes : PASS
  CHECK size bound after every flush      : PASS
[fault] {"fail": true} -> flush HTTP 507; page stays rev=34 flushed=33 dirty
        clear fault; retry -> 200 newly_flushed_revision=34
DEMO RESULT: ALL CHECKS PASSED
```

对应的核心 curl 请求（16 字节随机片段由 `demo_delta.py` 在客户端拼接进整页
`data_b64`；服务端仍只接收/缓存整页，API 形态不变）：

```bash
# 基线：随机整页落盘（.page = BP01 整页，4122 字节）
curl -s -X PUT localhost:8000/pages/d1 -H 'Content-Type: application/json' \
  -d "{\"data_b64\":\"$(head -c 4096 /dev/urandom | base64 -w0)\"}"
curl -s -X POST localhost:8000/pages/d1/flush
curl -s -X POST localhost:8000/admin/write-accounting/reset

# 之后每次：读回整页 -> 替换偏移 1024 的 16 字节 -> PUT -> flush
# （demo_delta.py 自动完成拼接与计数；手工可用 python3 -c 生成 data_b64）
curl -s -X PUT localhost:8000/pages/d1 -H 'Content-Type: application/json' \
  -d '{"data_b64":"<拼接16字节后的4096字节base64>"}'
curl -s -X POST localhost:8000/pages/d1/flush
curl -s localhost:8000/pages/d1/disk          # .page/.dlog 大小与上界
curl -s localhost:8000/admin/write-accounting # 累计 page_file_bytes/aux_file_bytes
```

独立自检（不依赖 HTTP，直接驱动 `app` 存储/缓冲池，含真实 SIGKILL 循环）：

```bash
python3 tools/verify_delta.py            # 16/16 checks passed
python3 -m pytest app/tests/test_delta.py -q
```

## 关键语义与实现说明

- **修订号**：每次 `PUT` 让该页 `revision += 1`，仅修改内存；`flushed_revision`
  只在刷盘成功后推进。读接口同时返回两者与 `dirty`。
- **刷盘只确认实际写入的修订**：响应里的 `newly_flushed_revision` 是本次真正写盘
  的修订；没有脏修订时不产生磁盘写，返回 null。
- **增量写（减少刷盘/换页写回的写入量）**：每个页有两个文件——
  - `<id>.page`：BP01 整页基线（26 字节头 + `page_size` 载荷），与旧版本格式
    完全一致；首次落盘和检查点时用“同目录临时文件 → flush/fsync → `os.replace`
    原子替换 → 目录 fsync”重写；
  - `<id>.dlog`：`DLG1` 增量日志，每条记录自描述（magic、修订号、段数、体长度、
    CRC32），体为若干 `(偏移, 长度, 新字节)` 的最大连续变化段。每次刷盘把新整页
    与“基线 + 有效日志”重建出的已落盘镜像做字节 diff，只追加变化段；即使字节
    完全相同（修订号也前进了）也会追加一条零段记录，保证该修订被持久记录。
  - 日志大小达到 `BP_DELTA_CHECKPOINT_BYTES`（默认一页）或单条编码不小于整页
    镜像时，把当前整页检查点进 `.page` 并把日志截断为 0；检查点同样原子替换。
    因此刷盘成功后 `size(.page)+size(.dlog) ≤ (26+page_size)+page_size`。
  - 写入字节由 `PageStorage.accounting` 计数（页文件字节 / 辅助文件字节 /
    检查点次数），经 `/stats` 与 `/admin/write-accounting` 暴露，演示据此对比
    逐次整页写入。
- **崩溃中途退出的恢复**：增量记录追加后才 fsync、而刷盘确认发生在 `write()`
  返回之后，所以被确认的修订一定在日志的完整前缀里。重启读取时从 BP01 基线开始
  顺序重放 CRC 校验通过的完整记录；写盘中途被杀只会留下一条撕裂/CRC 错误的
  尾部记录，恢复时丢弃（下次追加前还会把尾部截断到最后一个完整边界）。检查点
  “先原子 rename 新基线、后清空日志”之间崩溃也安全：旧日志按偏移绝对值+后像
  字节顺序重放，收敛到新基线同一版本。于是重启只能读回完整旧版或完整新版，且
  修订号不会早于最近一次成功确认的修订（`tools/verify_delta.py` 用真实 SIGKILL
  循环验证）。存储初始化还会清扫上次崩溃遗留的 `*.tmp`。
- **刷盘期间不阻塞其他页，也不阻塞同页再写**：
  - 注册表锁只保护页字典；每个页有独立 `RLock`，磁盘 I/O 不持页锁进行；
  - 每页另有一把 `flush_lock` 串行化该页的刷盘，保证修订按序落盘，慢刷盘不会
    被更快的新刷盘反超；
  - 慢刷盘进行中，同页新写入只走内存，立即返回（实测 1~3ms，刷盘本身约 3s）。
- **换页（淘汰）规则**：只有当前修订已经落盘的页才能离开缓存。缓存满时选 LRU
  受害者；若它是脏页，先在淘汰流程里刷盘，刷成功才移出缓存。刷盘失败时：
  受害者的数据、修订号、已落盘修订号全部不变，继续留在缓存，接口返回
  `503 replacement failed ... modifications were preserved`。
- **锁顺序**：全局统一为 `注册表锁 → 页锁`、`flush_lock → 页锁`、
  `flush_lock → 注册表锁`，不存在反向嵌套（压力测试曾暴露一处反向嵌套，已修复）。
- **重启恢复**：进程不持久化内存状态；重启后首次读页从 `<id>.page` 基线载入并
  重放 `<id>.dlog` 的完整有效前缀，得到最后一次成功落盘（或检查点）的版本，
  未刷盘的内存修改不会出现；旧版只有 `.page` 的数据卷按原 BP01 格式直接读取。
- **单进程**：Dockerfile/Compose 只起一个 uvicorn 进程；阻塞型端点在线程池中
  并发执行，逐页锁模型即建立在这一前提下。不要用 `--workers >1` 水平扩容。

## 本地运行（无 Docker 时）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
BP_DATA_DIR=./data BP_PAGE_SIZE=4096 BP_MAX_CACHED_PAGES=3 \
  uvicorn app.main:app --port 8000
```

`demo_advanced.py` 与测试需要额外的开发依赖：`pip install -r requirements-dev.txt`。

## 测试

```bash
pip install -r requirements.txt pytest httpx
python -m pytest app/tests -q
```

覆盖：读写与修订号语义、刷盘确认范围、超长页拒绝、LRU 淘汰、脏页先刷后淘汰、
换页失败保留修改、刷盘失败保持脏页、重启恢复、非法页 id、慢盘下同页再写与
他页并发、刷盘修订有序、并发写修订连续、以及 6 线程混合读写刷盘/故障的随机
压力测试（检测死锁与状态一致性）。

新增 `app/tests/test_delta.py`（13 项）覆盖：随机页同一 16 字节 32 次刷盘的
写入量对比与逐次尺寸上界、300 次小页补丁跨上百次检查点的上界/正确性、旧
BP01 无日志卷的直读与经 HTTP 升级、故障开关在“尚无日志/已有日志”两种情况下
保留刷盘前版本与重试、撕裂日志与 CRC 损坏尾部的恢复和修复、检查点 rename 与
日志清空之间崩溃窗口的收敛、检查点临时文件残留清扫、脏页换页走增量写回、新增
计量/磁盘接口的 HTTP 行为，以及真实 SIGKILL 子进程循环恢复。

```bash
python -m pytest app/tests -q          # 33 passed
python3 tools/verify_delta.py          # 16/16 checks passed
```

## 已知限制 / 未完成事项

- 仅单进程；多进程/多机部署需要外部锁或重做存储层，当前不支持。
- 页 id 为受限字符串文件名，没有命名空间或目录分桶；超大页数量下目录与线性
  LRU 扫描会成为瓶颈。
- 故障注入是进程级开关（所有页统一延迟/失败），不能按页或按概率注入。
- 没有后台异步刷盘线程：落盘只由显式 `flush` 或换页触发；进程被 SIGKILL 时
  尚未触发刷盘的纯内存修订按预期丢失（已确认刷盘的修订由增量日志/基线保证
  可恢复，见上“崩溃中途退出的恢复”）。
- 增量编码是“字节变化段”的无损 diff，不做压缩；若一次刷盘改动了整页绝大部分
  字节，编码可能不比整页小，此时存储层自动改为整页检查点（计数上仍不劣于旧
  实现的单次整页写）。检查点阈值 `BP_DELTA_CHECKPOINT_BYTES` 调得大于页大小时，
  “辅助文件 ≤ 一个页大小”的上界会相应放宽（默认值保证该上界）。
- 增量日志的重放/解析目前在每次读页载入和每次刷盘 diff 前各做一次；日志在检查点
  后清空，且阈值默认一页，单页日志规模有界，但超高刷盘频率下解析开销仍可优化
  （例如维护内存中的日志游标/脏段索引）。
- 未做鉴权，管理接口（含故障开关、写入计数重置、磁盘信息）可直接改变运行行为，
  只适合本地/受信网络演示。
- 交付环境中没有 `docker` 二进制也没有 Docker 守护进程（无 root/sudo），因此
  未能实际 `docker compose up --build` 构建镜像；已做 compose YAML 解析校验、
  全部 Python 文件编译检查、33 项 pytest 与 16 项 `tools/verify_delta.py` 自检，
  并以与 compose 相同的环境变量（`BP_PAGE_SIZE=4096`、`BP_MAX_CACHED_PAGES=3`、
  独立数据目录）用项目虚拟环境启动 uvicorn，实际跑通 `demo_delta.py`、
  `demo.sh`、`demo_advanced.py` 以及杀进程后同卷重启的 HTTP 恢复验证。在有
  Docker 的环境中按“用 Docker Compose 启动”一节即可直接运行。
