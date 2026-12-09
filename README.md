# 测量盘块存储 API 与演练样例覆盖层

为台架联调提供的块存储服务：把“测量盘”实现为一个按 **4 KiB 块**寻址的原卷文件，
采集端通过 HTTP 块接口照常写真实数据；台架提交一段**连续样例块**即可临时替换
指定区间的读值，用于验证分析程序。演练期间采集端写入覆盖区的真实数据始终落
原卷并保留；结束演练后立即读到最新已确认的真实数据。服务对“开启 / 结束演练
途中强停”做了原子提交与启动恢复保证，重启后只呈现完整的前态或后态；并可查询
演练额外占用的数据文件字节数。

- 纯 Python 标准库实现，**零第三方依赖**；`docker compose up --build` 即可启动。
- 默认监听 `8080`，数据保存在 Docker 命名卷 `blockstore-data`（容器内 `/data`）。
- 自带 105 项验收自测，其中包含 4 个提交点的 SIGKILL 强停恢复测试。

---

## 1. 需求与实现对照

| 任务要求 | 实现位置 / 行为 |
| --- | --- |
| 块存储 API，按 4 KiB 块读写测量盘 | `GET/PUT /api/v1/blocks`、`/api/v1/blocks/{start}`；固定 `BLOCK_SIZE=4096`，块号从 0 开始 |
| 提交一段连续样例块，临时替换该区间读值 | `POST /api/v1/drills?start_block=N`（原始字节体或 JSON `data_b64`）；样例存独立数据文件 `drills/<id>/sample.bin`，活动期间区间读由样例影子替换 |
| 采集端照常写盘，覆盖区内写入也作为真实数据保留 | 所有块写始终 `pwrite` 到原卷 `volume.img` 并 `fsync`，**不经过、不修改**样例覆盖层；自测直接读原卷文件验证覆盖区内是真实写入 |
| 一次区间读取用同一时点的盘面 | 区间读在全局读写锁内一次性完成原卷+样例拼装；块写与演练切换持同一把锁，整段读要么全部是切换前、要么全部是切换后 |
| 结束演练后立即读到最新已确认真实数据 | `DELETE /api/v1/drills/active` 原子提交结束态后，读路径不再挂覆盖层，立刻返回原卷最新数据（含演练期间的写入） |
| 开启/结束途中强停，挂原卷重启只呈现完整前态或后态 | `state.json` 临时文件+fsync+原子 `rename` 作为唯一提交点；样例/清单先于状态提交完整 fsync；启动恢复校验并清理孤儿暂存；`scripts/selftest.py` 在 4 个提交点注入 SIGKILL 验证 |
| 可查演练额外占用的数据文件字节数 | `GET /api/v1/drill/usage` 返回 `extra_bytes`（样例载荷字节）、`drill_data_bytes`、文件数、目录/元数据字节与原卷占用 |
| 服务可通过 Docker Compose 启动 | 仓库根 `Dockerfile` + `docker-compose.yml`（命名卷、健康检查、端口 8080） |

---

## 2. 快速开始（Docker Compose）

```bash
# 在 /workspace（本仓库根目录）执行
docker compose up --build -d

# 查看健康状态与日志
curl -s http://127.0.0.1:8080/healthz
docker compose logs -f measurement-disk

# 停止 / 启动（命名卷 blockstore-data 保留，原卷与演练状态都在）
docker compose stop
docker compose up -d

# 重建并重启（不删卷，数据仍在）
docker compose up --build -d

# 彻底清理（会删除数据卷，仅在不需要数据时使用）
docker compose down -v
```

健康检查：`GET /healthz` 返回 200 `{"status":"ok", ...}`；Compose 已配置
`healthcheck`，可用 `docker ps` 看到 `healthy`。

如需改宿主端口或原卷初始大小：

```bash
BLOCKSTORE_PUBLISH_PORT=9090 BLOCKSTORE_DISK_SIZE_MIB=256 docker compose up -d
```

> 端口默认发布 `8080:8080`。API 同时挂在 `/api/v1`、`/api` 与根前缀下
> （例如 `/api/blocks`、`/blocks` 也可用），方便不同对接方式。

### 不使用 Docker 本地运行

```bash
python3 -m blockstore            # 默认数据目录 ./data，监听 0.0.0.0:8080
# 或自定义：
BLOCKSTORE_DATA_DIR=/tmp/bs-data BLOCKSTORE_PORT=18080 \
  BLOCKSTORE_DISK_SIZE_MIB=64 python3 -m blockstore
```

---

## 3. API 参考

基础地址：`http://<host>:8080`。所有响应为 UTF-8；错误体统一为
`{"error":{"code":"...","message":"..."}}`。

### 3.1 发现与健康

```bash
curl -s http://127.0.0.1:8080/healthz          # 健康检查
curl -s http://127.0.0.1:8080/api/v1           # API 目录（含全部端点说明）
curl -s http://127.0.0.1:8080/api/v1/disk      # 盘面信息
```

`GET /api/v1/disk` 示例：

```json
{
  "service": "measurement-block-store",
  "version": "1.0.0",
  "block_size": 4096,
  "disk_size_bytes": 67108864,
  "total_blocks": 16384,
  "volume_file": "/data/volume.img",
  "data_dir": "/data",
  "active_drill": null
}
```

### 3.2 块读取（4 KiB）

```bash
# 读块 0 起 16 块：默认返回 application/octet-stream 原始字节（16*4096）
curl -s 'http://127.0.0.1:8080/api/v1/blocks?start=0&count=16' -o range.bin

# 路径形式 + JSON(base64)
curl -s 'http://127.0.0.1:8080/api/v1/blocks/0?count=16' \
     -H 'Accept: application/json'

# 或显式指定 format=json
curl -s 'http://127.0.0.1:8080/api/v1/blocks?start=0&count=16&format=json'
```

原始响应带便于校验的头：`X-Block-Size: 4096`、`X-Start-Block`、`X-Count`、
`X-Bytes`、`X-Content-SHA256`。JSON 响应字段：
`{block_size, start_block, count, bytes, sha256, encoding:"base64", data_b64}`。

参数别名：起点 `start_block` 或 `start`；块数 `count` / `blocks` / `n`（默认 1）。

### 3.3 块写入（采集端真实数据）

请求体长度必须是 4096 的整数倍，区间不得越界；写入在响应前 `fsync`。

```bash
# 方式 A：原始块体（推荐，采集端直接写定长块）
# sample.bin 由若干个 4096 字节块拼接而成
curl -s -X PUT 'http://127.0.0.1:8080/api/v1/blocks?start=64' \
     --data-binary @real-blocks.bin -H 'Content-Type: application/octet-stream'

# 路径形式
curl -s -X PUT 'http://127.0.0.1:8080/api/v1/blocks/64' \
     --data-binary @one-4k-block.bin

# 方式 B：JSON + base64
python3 - <<'PY'
import base64, json, urllib.request
data = b'\x01' * 4096
req = urllib.request.Request(
    'http://127.0.0.1:8080/api/v1/blocks?start=64',
    data=json.dumps({'start_block': 64, 'data_b64': base64.b64encode(data).decode()}).encode(),
    headers={'Content-Type': 'application/json'}, method='PUT')
print(urllib.request.urlopen(req).read().decode())
PY
```

成功响应：`{"ok":true,"operation":"write_blocks","start_block":64,
"written_blocks":1,"bytes":4096,"block_size":4096,"durable":true}`。
`POST /api/v1/blocks` 与 `PUT` 等价（方便只允许 POST 的采集端）。

### 3.4 提交样例块并开启演练

样例是一段**连续**块，长度 = `block_count * 4096`，区间必须在原卷范围内。
同一时刻最多一个活动演练；重复开启返回 `409 drill_already_active`。

```bash
# 原始字节：把 3 个样例块写到块 128..130，开启演练
curl -s -X POST 'http://127.0.0.1:8080/api/v1/drills?start_block=128' \
     --data-binary @sample-3-blocks.bin \
     -H 'Content-Type: application/octet-stream'

# JSON 方式（可带自定义 id）
curl -s -X POST 'http://127.0.0.1:8080/api/v1/drills' \
     -H 'Content-Type: application/json' \
     -d '{"id":"bench-drill-01","start_block":128,
          "data_b64":"<base64(sample-3-blocks.bin)>"}'
```

成功返回 `201` 与演练描述：

```json
{"ok": true, "drill": {
  "id": "d-20261209075408-2f25574e", "state": "active",
  "block_size": 4096, "start_block": 128, "end_block": 131,
  "block_count": 3, "length_bytes": 12288,
  "sha256": "...", "started_at": "2026-12-09T07:54:08.123Z",
  "sample_file": "/data/drills/d-.../sample.bin"}}
```

开启后：对 `[128,131)` 的读返回样例；跨边界区间（如读 `127..132`）中
仅覆盖段被替换，其余块仍是原卷盘面。

### 3.5 查询 / 结束演练

```bash
curl -s http://127.0.0.1:8080/api/v1/drills/active     # 活动演练；无则 404
curl -s http://127.0.0.1:8080/api/v1/drills            # 列表

# 结束（三种等价写法）；结束是幂等的，无活动演练时 ended=null
curl -s -X DELETE http://127.0.0.1:8080/api/v1/drills/active
curl -s -X POST   http://127.0.0.1:8080/api/v1/drills/active/end
curl -s -X POST   http://127.0.0.1:8080/api/v1/drills/<drill-id>/end
```

结束成功后立即读取该区间，得到原卷上**最新已确认的真实数据**（包括演练期间
采集端写入覆盖区的内容）。

### 3.6 演练额外占用字节数

```bash
curl -s http://127.0.0.1:8080/api/v1/drill/usage
# 别名：/api/v1/drills/usage、/api/v1/storage/usage、/api/v1/usage、/api/v1/metrics
```

```json
{
  "ok": true,
  "usage": {
    "block_size": 4096,
    "active": true,
    "extra_bytes": 12288,
    "drill_data_bytes": 12288,
    "drill_data_file_count": 1,
    "drill_directory_bytes": 12556,
    "drill_metadata_bytes": 268,
    "state_bytes": 184,
    "drills": [{"id": "d-...", "start_block": 128, "block_count": 3,
                "data_file": "sample.bin", "data_bytes": 12288,
                "directory_total_bytes": 12556}],
    "volume": {"path": "/data/volume.img", "logical_bytes": 67108864,
               "allocated_bytes": 0, "total_blocks": 16384},
    "data_dir": "/data"
  }
}
```

- **`extra_bytes` / `drill_data_bytes`**：演练样例数据文件 `sample.bin` 的
  字节数合计，即“演练额外占用的数据文件字节数”，开启 N 块时恰为 `N*4096`。
- `drill_directory_bytes` 还包含 `manifest.json`；`drill_metadata_bytes` 为清单
  等元数据；`state_bytes` 是提交指针文件大小。
- 结束演练后样例目录被清理，`extra_bytes` 归 0（崩溃残留目录会在重启时回收）。

### 3.7 状态码

| 状态码 | 含义 |
| --- | --- |
| 200 / 201 | 成功（201 用于创建并开启演练） |
| 400 | 参数缺失/非法、长度非 4096 整数倍、区间越界、JSON/base64 非法等 |
| 404 | 路径未知、无活动演练、演练 id 不存在 |
| 405 | 方法不允许（响应带 `Allow`） |
| 409 | 已有活动演练、演练 id 冲突、结束 id 与活动演练不符 |
| 413 | 请求体超过 `BLOCKSTORE_DISK_SIZE_BYTES + 1 MiB` |
| 500 | 服务端内部错误（详见容器日志） |

---

## 4. 关键语义与崩溃一致性设计

### 4.1 数据布局（容器内 `/data`，即命名卷 `blockstore-data`）

```
/data/
├── volume.img                 # 测量原卷（真实盘面），默认 64 MiB = 16384 块
├── state.json                  # 演练开关的已提交指针（原子 rename 切换）
├── server.log                  # （仅自测重定向时产生，容器内默认输出到 stdout）
└── drills/
    └── d-<UTC时间>-<随机>/      # 一次演练的额外数据
        ├── sample.bin          # 连续样例块载荷，大小 = block_count*4096
        └── manifest.json       # {id, start_block, block_count, length_bytes, sha256,...}
```

### 4.2 读语义

- 读路径先在锁内从 `volume.img` 读整段，再对与活动演练相交的块用
  `sample.bin` 对应偏移覆盖。演练区间与读区间都按块对齐，覆盖是整段块替换。
- 全局 `threading.RLock` 覆盖“区间读 / 块写 / 演练开启 / 演练结束”。
  一次区间读持锁完成全部 IO；一个多块写请求也持锁一次性写完。因此并发采集
  写入时，区间读不会出现“前半段旧盘面、后半段新盘面”，也不会跨演练切换点。
  `scripts/selftest.py` 用 4 读线程 × 80 次读与 1 写线程交替写两个世代验证
  整段一致性。

### 4.3 真实写入与演练覆盖的关系

演练是**只读影子层**：块写 API 没有任何“写覆盖层”的分支，采集端写入永远进入
`volume.img` 并 `fsync`。因此：

- 演练期间读覆盖区间 → 看到提交的样例（联调需要的假读数）；
- 采集端在覆盖区内的写入 → 真实保存在原卷，API 读在演练期间被影子遮蔽，
  但文件系统层面可直接核查 `/data/volume.img` 对应偏移；
- 结束提交后遮蔽解除 → 立即读到包含演练期间全部确认写入的最新真实盘面。

### 4.4 强停原子协议

开启演练的落盘顺序：

1. 创建 `drills/<id>/` 并 fsync 父目录；
2. 样例写 `sample.bin.<rand>.tmp` → `flush + fsync` → `rename` 为
   `sample.bin` → fsync 演练目录；
3. `manifest.json` 经“临时文件 + fsync + 原子 rename + 目录 fsync”落盘；
4. **提交点**：`state.json` 经同样的原子替换写入 `active_drill_id=<id>`，
   并 fsync `/data` 目录；
5. 打开样例 fd、置为活动状态、返回 201。

结束演练：

1. **提交点**：`state.json` 原子替换为 `active_drill_id=null`；
2. 关闭样例 fd、删除演练目录（尽力清理）、返回 200。

`rename` 在文件系统层面原子，且所有被引用的数据都在提交前 fsync，所以
`kill -9` / 容器强停发生在任意时刻，重启恢复（`BlockStore._recover`）只会得到：

- **提交点之前**：`state.json` 仍是旧指针（无演练或旧演练）；已暂存但未提交
  的演练目录不被引用，启动时作为孤儿删除 → 完整前态；
- **提交点之后**：新指针已生效，且其引用的样例/清单完整 → 完整后态。

恢复时还会校验活动演练的目录、清单与 `sample.bin` 大小；不一致则把状态修复
为“无演练”前态。每个块写在响应前 `fsync(volume_fd)`，所以**已确认的真实
写入**在强停与容器重建后仍然有效（命名卷持久化）。

> 自测通过环境变量 `BLOCKSTORE_FAULT_POINT` 在
> `start_before_commit / start_after_commit / end_before_commit /
> end_after_commit` 四个点调用 `SIGKILL` 自毁（模拟无 finally 的强停），
> 然后用同一数据目录重启并逐项校验，见 `scripts/selftest.py` 的 C1–C4。
> 该钩子仅在显式设置环境变量时生效，Compose 正常启动不会设置。

---

## 5. 测试与演示

### 5.1 全量验收自测（本地拉起服务 + 崩溃注入，105 项断言）

```bash
python3 scripts/selftest.py
# 末尾输出：结果: 105 通过, 0 失败 / 全部验收场景通过 ✅
```

覆盖：健康与目录、块读写两种编码、参数/越界校验、并发时点一致性、演练影子
读、跨边界区间、覆盖区真实写落原卷（直接读文件核查）、计量字段与文件大小、
结束后立即读到最新真实数据、幂等结束、JSON 开演练/按 id 结束/409 冲突、
进程重启持久化，以及 C1–C4 四组强停恢复。

### 5.2 对 Compose 中运行的服务跑语义套件

```bash
docker compose up --build -d
python3 scripts/selftest.py --base-url http://127.0.0.1:8080
```

### 5.3 台架联调端到端演示（带叙述输出）

```bash
python3 scripts/demo.py --base-url http://127.0.0.1:8080
```

演示会真实完成“基线写入 → 提交 3 块样例 → 区间读样例 → 采集端写最新真实
记录 → 查 `extra_bytes=12288` → 结束 → 读回最新真实数据”的完整闭环。

### 5.4 手工 curl 联调片段

```bash
# 准备 3 个样例块（每块 4096 字节，内容自定）
python3 - <<'PY'
from pathlib import Path
Path('/tmp/sample.bin').write_bytes(
    b'SAMPLE-BLOCK-0'.ljust(4096, b'\x00') +
    b'SAMPLE-BLOCK-1'.ljust(4096, b'\x00') +
    b'SAMPLE-BLOCK-2'.ljust(4096, b'\x00'))
PY

curl -s -X PUT 'http://127.0.0.1:8080/api/v1/blocks?start=128' \
     --data-binary @/tmp/real.bin >/dev/null          # 采集端真实写
curl -s -X POST 'http://127.0.0.1:8080/api/v1/drills?start_block=128' \
     --data-binary @/tmp/sample.bin                  # 开启演练
curl -s 'http://127.0.0.1:8080/api/v1/blocks?start=128&count=3' \
     -o /tmp/analysis-view.bin                       # 分析程序区间读
curl -s http://127.0.0.1:8080/api/v1/drill/usage    # 额外字节数
curl -s -X DELETE http://127.0.0.1:8080/api/v1/drills/active   # 结束演练
curl -s 'http://127.0.0.1:8080/api/v1/blocks?start=128&count=3' -o /tmp/real-view.bin
```

---

## 6. 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `BLOCKSTORE_DATA_DIR` | 本地 `./data`；镜像/Compose 为 `/data` | 数据目录（原卷、状态、演练文件） |
| `BLOCKSTORE_HOST` | `0.0.0.0` | 监听地址 |
| `BLOCKSTORE_PORT` | `8080` | 监听端口 |
| `BLOCKSTORE_DISK_SIZE_MIB` | `64` | 原卷**首次创建**大小（MiB）；已有 `volume.img` 以文件实际大小为准 |
| `BLOCKSTORE_DISK_SIZE_BYTES` | 未设置 | 直接指定字节数（优先级高于 MiB，向下对齐 4096） |
| `BLOCKSTORE_FAULT_POINT` | 未设置 | 测试钩子：`start_before_commit` / `start_after_commit` / `end_before_commit` / `end_after_commit` |
| `BLOCKSTORE_PUBLISH_PORT` | `8080` | 仅 Compose：宿主发布端口 |

---

## 7. 目录结构

```
.
├── Dockerfile                  # python:3.12-slim，纯标准库，HEALTHCHECK
├── docker-compose.yml          # 服务 + 命名卷 blockstore-data + 健康检查
├── .dockerignore
├── README.md
├── blockstore/                 # 服务包
│   ├── __init__.py             # BLOCK_SIZE=4096、版本
│   ├── __main__.py             # python -m blockstore
│   ├── config.py               # 环境变量配置
│   ├── errors.py               # APIError
│   ├── fsutil.py               # fsync/原子写/定长 IO/故障注入
│   ├── store.py                # BlockStore：原卷、覆盖层、提交恢复、计量
│   └── server.py               # HTTP 路由、内容协商、API 处理器、入口
└── scripts/
    ├── selftest.py             # 105 项验收自测（含崩溃注入 C1–C4）
    └── demo.py                 # 台架联调端到端演示
```

## 8. 已执行的验证

- `python3 -m py_compile blockstore/*.py scripts/selftest.py scripts/demo.py` 通过。
- `python3 scripts/selftest.py`：**105 通过 / 0 失败**，含 C1–C4 四个 SIGKILL
  提交点恢复场景与多线程时点一致性场景（日志见开发机 `/tmp/selftest2.log`）。
- 以 `BLOCKSTORE_PORT=18080` 真实启动并运行 `scripts/demo.py`：全流程通过，
  `extra_bytes=12288`，结束后读回最新真实记录。
- `docker-compose.yml` 经 YAML 解析校验，服务/端口/卷/健康检查结构正确
  （本开发容器内无 Docker 守护进程，未在此处执行 `docker compose build`；
  镜像无依赖，构建仅需拉取 `python:3.12-slim` 并复制 `blockstore/`）。
