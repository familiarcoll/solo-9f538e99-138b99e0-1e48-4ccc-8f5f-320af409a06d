# 本地块存储演练：只读模板盘 + COW 克隆盘 + 扇区级去重 + 模板退役

一个用 FastAPI 实现的本地块存储演练网页。预置一个**只读模板盘**和两个
**写时复制（COW）克隆盘**（`clone-a`、`clone-b`），块大小固定 4 KiB，
块内容以**内容寻址**方式存放在本地数据卷的文件里。新写入的块再按
**512 字节扇区**内容寻址去重，相同扇区跨盘、跨块号共用一个载荷文件。
支持按块号读取、覆盖、丢弃，以及模板盘的后台退役，全程可在崩溃后恢复。

## 快速开始（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

数据保存在命名卷 `blockstore-data`（容器内 `/data`），容器重启后数据不丢。
停止并清空数据卷：

```bash
docker compose down -v
```

不使用 Docker 时的本地运行方式：

```bash
pip install -r requirements.txt
DATA_DIR=./data BLOCK_COUNT=32 uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 数据卷布局

```
/data
├── template/index.json      # 模板索引：块号 -> 内容 sha256（退役前只读）
├── store/<sha256>           # 内容寻址载荷文件（整块 4 KiB 或单扇区 512 B）
├── clones/clone-a.json      # clone-a 元数据：覆盖/丢弃的块号 -> 映射
├── clones/clone-b.json      # clone-b 元数据
├── retirement.json          # 退役状态机（含游标，支持中断续跑）
└── volume.json              # 卷提交版本序列（辅助文件）
```

`store/` 里同时允许两种载荷文件，可按任意比例混放：

- **整块载荷**：4096 字节，文件名是整块内容的 SHA-256。模板盘、以及旧版本
  写入的块都是这种形态；旧卷无需任何转换。
- **扇区载荷**：512 字节，文件名是该扇区内容的 SHA-256。新写入的块一律
  拆成 8 个扇区文件，相同扇区只存一份。

## 核心语义

### 读 / 覆盖 / 丢弃（4 KiB 块）

- **读取**：克隆盘自有块优先；未改动的块通过**模板索引**读取；丢弃块和
  无映射块读全零。无论底层是整块还是扇区载荷，读回的都是完整 4 KiB，
  `sha256` 始终是**整块**内容的 SHA-256。
  响应里的 `source` 标明来源：`clone` / `template` / `zero_discard` / `zero_unmapped`。
- **覆盖**：把内容拆成 8 个 512 字节扇区，按扇区 sha256 存入 `store/`，
  只在所选克隆盘的元数据里建立引用，**另一块盘完全不受影响**。
- **丢弃**：把该块标记为 `zero`，之后读取返回 4 KiB 全零；模板与另一盘不受影响。
- 覆盖/丢弃都采用「临时文件 + fsync + 原子 rename + 目录 fsync」落盘，
  **元数据持久化后接口才返回成功**，因此进程崩溃不会丢失已确认的改动。
- **失败回滚**：扇区写入失败或映射提交失败时，内存映射回退并重新落盘，
  本次新建且无人引用的扇区文件被删除，该块仍读回覆盖前的原内容。

### 去重

`store/` 是内容寻址存储：相同内容只有一个物理文件。

- 整块载荷：整块内容相同的块共用一个 4 KiB 文件。
- 扇区载荷：8 个扇区各自寻址，因此两个只在个别扇区不同的块会共享其余
  扇区文件——即使它们位于**不同克隆盘、不同块号**。例如两块只差一个扇区
  时，各写一块只需新增 9 个扇区文件 = 4608 字节。
- 覆盖、丢弃、模板退役只回收**失去最后一个引用**的载荷；仍被其他块、
  其他盘或模板引用的文件保留单份。

### 载荷字节统计与版本

- 卷总量按 `store/` 中载荷文件的**实际长度**累加；索引、克隆映射、
  退役状态等元数据文件不计入。
- 每个提交成功的覆盖 / 丢弃 / 退役步骤都会推进一个**单调版本号**。
  覆盖和丢弃的回包包含：
  - `payload_delta_bytes`（当次载荷净增减，其他等价字段名也一并返回）；
  - `total_payload_bytes` / `volume_total_bytes`（提交后的卷总量）；
  - `version`（本次提交的版本）。
- `GET /api/retirement` 与 `POST /api/retirement/start` 返回同一序列的
  `version` 和卷总量，可与写回包直接比较。
- 首页按「盘 + 块号」列出每次增减；卷总量只取已收到的**最高版本**。
  较新回包先到时，迟到的另一盘回包仍记录自己的增减，旧写回包和旧轮询
  回包都不能把卷总量改回去。

### 模板盘退役（后台执行）

点击网页「开始 / 继续退役」或 `POST /api/retirement/start`，后台线程依次执行：

1. `materializing`：逐块把模板引用物化进两个克隆盘（每批 `RETIRE_BATCH_SIZE` 块，
   分批提交，期间两盘正常读写；克隆盘自己的覆盖/丢弃始终优先，不会被物化覆盖）。
   物化沿用整块载荷，与既有的整块引用共用同一文件。
2. `index_removed`：校验两盘已覆盖全部原模板块后，**删除模板索引文件**。
   此后两盘只靠各自元数据独立读写，保留各自最新内容。
3. `gc_sweep`：在全局锁内扫描引用集合，**删除所有无引用的 store 文件**，
   仍被引用的模板块（现由克隆盘引用）保留单份；随后返回该步提交后的
   卷总量与版本。
4. `completed`：仅当索引已移除且无引用块清理完毕，网页才显示「退役完成」。

- 退役期间两盘始终可读写、丢弃。
- 任一步骤失败：状态置 `failed` 并记录 `error` 原因，网页展示失败原因，**两盘照常使用**；
  可再次点击开始，从持久化的阶段/游标继续。
- 进程中断后重启：启动时自动加载 `retirement.json` 并**续跑未完成的退役**；
  已确认的覆盖和丢弃因元数据已落盘而继续有效。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 演练网页 |
| GET | `/api/status` | 卷、模板、两盘、去重、退役总览 |
| GET | `/api/clones` | 克隆盘列表与容量 |
| GET | `/api/clones/{name}/blocks/{no}` | 读块（含来源、整块 sha256、hex/base64） |
| PUT | `/api/clones/{name}/blocks/{no}` | 覆盖块（body: `data_hex` / `data_base64` / `pattern`） |
| DELETE | `/api/clones/{name}/blocks/{no}` | 丢弃块（之后读零） |
| GET | `/api/template/blocks/{no}` | 直接读模板块（索引移除后 404） |
| GET | `/api/retirement` | 退役状态机详情（含卷总量与版本） |
| POST | `/api/retirement/start` | 开始 / 继续退役 |
| GET | `/static/ledger.js` | 首页的载荷增减/版本合并脚本 |
| GET | `/healthz` | 健康检查 |

`name` 取 `clone-a` 或 `clone-b`；`no` 取 `[0, BLOCK_COUNT-1]`。

覆盖 / 丢弃的响应在原有 `block_no`、`hash`、`kind` 之外新增：

| 字段 | 含义 |
| --- | --- |
| `payload_delta_bytes` | 当次提交造成的载荷净增减（另提供 `payload_delta`、`delta_bytes` 等价名） |
| `total_payload_bytes` / `volume_total_bytes` | 提交后的卷载荷总量（按文件实长） |
| `version` | 本次提交的单调版本号 |

读响应保持原字段不变：`length` 恒为 4096，`sha256` 恒为整块内容的 SHA-256。

## 配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 数据卷目录 |
| `BLOCK_COUNT` | `32` | 每盘块数（模板与克隆容量一致） |
| `TEMPLATE_SEED` | `template-disk-v1` | 模板内容种子（决定初始块内容） |
| `RETIRE_BATCH_SIZE` | `8` | 物化阶段每批块数 |
| `RETIRE_STEP_DELAY` | `0` | 退役每步延迟秒数，调大可慢速观察后台进度 |
| `FAILPOINT` | 空 | 故障演练：`before_index_remove`、`before_gc_delete`、`before_sector_write`、`sector_write_partial`、`map_commit` |

### 故障演练示例

```bash
# 模拟 GC 阶段失败：网页会显示失败原因，两盘照常使用；去掉该变量重启后重试即完成
FAILPOINT=before_gc_delete docker compose up

# 模拟扇区写入/映射提交失败：写入返回错误，该块仍读回覆盖前的原内容
FAILPOINT=sector_write_partial docker compose up
FAILPOINT=map_commit docker compose up
```

## 测试

```bash
pip install pytest httpx
python -m pytest -q
node tests/ledger.test.js   # 首页乱序回包的版本合并逻辑
```

覆盖：模板索引读取、COW 隔离、丢弃读零、整块与扇区去重、4608 字节增量、
失败回滚、旧整块与新扇区块混读及重启、载荷实长统计、版本单调与乱序合并、
退役全流程、退役期间并发读写、两类注入失败与重试、SIGKILL 式中断后的重启续跑、
重启后已完成状态的稳定性。
