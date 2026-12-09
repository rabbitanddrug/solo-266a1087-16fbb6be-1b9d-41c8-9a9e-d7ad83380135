"""BlockStore：测量原卷 + 演练样例覆盖层。

语义约定（与任务描述逐条对应）：

1. 原卷 ``volume.img`` 是“测量盘”的唯一真实数据文件，按 4 KiB 块寻址。
   采集端通过块写 API 写入的数据始终落原卷，并在响应前 fsync —— 已确认的
   真实写入在强停 / 重启后仍然有效。

2. 一次演练 = 一段连续的样例块 ``[start_block, start_block+block_count)``。
   提交后该区间的**读值**由独立的数据文件 ``drills/<id>/sample.bin`` 影子
   替换；样例文件与清单先完整落盘，再用 ``state.json`` 的原子改名提交“开启”。

3. 演练期间采集端照常写盘：写入永远进原卷（覆盖区内也一样），绝不改写样例
   覆盖层，因此覆盖区内的真实数据被完整保留；结束演练（state.json 原子切回
   无活动演练）后，立即读到原卷上最新已确认的真实数据。

4. 区间读取在同一把全局锁内完成全部原卷 / 样例读取，且演练开关的状态切换也
   持同一把锁 —— 一次区间读取看到的是同一时点的完整盘面，不会跨写入或跨
   演练切换出现混合盘面。

5. 开启 / 结束的提交点只有 ``state.json`` 的原子 rename。途中强停后重启：
   - 提交点之前：state.json 仍指向前态（或无活动演练），暂存目录在恢复时
     作为孤儿清理 → 完整前态；
   - 提交点之后：state.json 已指向后态，而样例 / 清单在提交前已 fsync →
     完整后态。
   不存在“状态已切换但样例残缺”的中间态。

6. ``drill_usage()`` 统计演练额外占用的数据文件字节数（样例载荷文件为主，
   并附演练目录全部文件与元数据字节）。
"""
from __future__ import annotations

import hashlib
import os
import shutil
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import BLOCK_SIZE, __version__
from .config import Config
from .errors import APIError
from .fsutil import (
    atomic_write_json,
    fsync_dir,
    maybe_fault,
    pread_all,
    pwrite_all,
    read_json,
)

STATE_FILENAME = "state.json"
VOLUME_FILENAME = "volume.img"
DRILLS_DIRNAME = "drills"
SAMPLE_FILENAME = "sample.bin"
MANIFEST_FILENAME = "manifest.json"
STATE_VERSION = 1


def utc_now_iso() -> str:
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


def new_drill_id() -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    return f"d-{stamp}-{uuid.uuid4().hex[:8]}"


def valid_drill_id(drill_id: str) -> bool:
    if not drill_id or not drill_id.strip():
        return False
    if any(ch in drill_id for ch in ("/", "\\", "\x00", "..")):
        return False
    # 只允许常见安全字符，避免路径逃逸。
    return all(ch.isalnum() or ch in "-_." for ch in drill_id)


@dataclass
class Drill:
    id: str
    start_block: int
    block_count: int
    length_bytes: int
    started_at: str
    sample_path: Path
    manifest_path: Path
    sha256: str
    fd: int | None = field(default=None, repr=False)

    @property
    def end_block(self) -> int:
        """区间为半开 ``[start_block, end_block)``。"""
        return self.start_block + self.block_count

    def public(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "state": "active",
            "block_size": BLOCK_SIZE,
            "start_block": self.start_block,
            "end_block": self.end_block,
            "block_count": self.block_count,
            "length_bytes": self.length_bytes,
            "sha256": self.sha256,
            "started_at": self.started_at,
            "sample_file": str(self.sample_path),
        }


class BlockStore:
    def __init__(self, config: Config):
        self.cfg = config
        self.data_dir = Path(config.data_dir)
        self.volume_path = self.data_dir / VOLUME_FILENAME
        self.drills_dir = self.data_dir / DRILLS_DIRNAME
        self.state_path = self.data_dir / STATE_FILENAME

        # 全局串行化：块读写、区间读、演练状态切换共用同一把锁，
        # 从而保证区间读的时点一致性与切换原子性。
        self._lock = threading.RLock()

        self._volume_fd: int | None = None
        self.disk_size_bytes: int = 0
        self.total_blocks: int = 0
        self.active: Drill | None = None

    # ------------------------------------------------------------------ open
    def open(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.drills_dir.mkdir(parents=True, exist_ok=True)
        fsync_dir(self.data_dir)

        self._ensure_volume()

        assert self._volume_fd is not None
        st = os.fstat(self._volume_fd)
        # 原卷大小以既有文件为准；按 4 KiB 向下对齐。
        self.disk_size_bytes = st.st_size - (st.st_size % BLOCK_SIZE)
        self.total_blocks = self.disk_size_bytes // BLOCK_SIZE

        self._recover()

        # 首次启动（或 state.json 缺失）时写入显式的“无演练前态”提交指针，
        # 让恢复协议在任何目录下都有统一的提交起点。
        if not self.state_path.exists():
            self._commit_state({"active_drill_id": None, "event": "initialized"})

    def close(self) -> None:
        with self._lock:
            if self.active is not None and self.active.fd is not None:
                try:
                    os.close(self.active.fd)
                except OSError:
                    pass
                self.active.fd = None
            if self._volume_fd is not None:
                try:
                    os.close(self._volume_fd)
                except OSError:
                    pass
                self._volume_fd = None

    def _ensure_volume(self) -> None:
        if not self.volume_path.exists():
            fd = os.open(str(self.volume_path), os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o644)
            try:
                os.ftruncate(fd, self.cfg.disk_size_bytes)
                # 尽力预分配，让原卷像真实磁盘一样占用空间；不支持的文件系统
                # （或某些容器挂载）上忽略即可，稀疏文件同样可用。
                try:
                    os.posix_fallocate(fd, 0, self.cfg.disk_size_bytes)
                except (OSError, AttributeError):
                    pass
                os.fsync(fd)
            finally:
                os.close(fd)
            fsync_dir(self.data_dir)

        self._volume_fd = os.open(str(self.volume_path), os.O_RDWR)
        st = os.fstat(self._volume_fd)
        if st.st_size < self.cfg.disk_size_bytes:
            os.ftruncate(self._volume_fd, self.cfg.disk_size_bytes)
            os.fsync(self._volume_fd)

    # ------------------------------------------------------------- recovery
    def _commit_state(self, state: dict[str, Any]) -> None:
        state.setdefault("version", STATE_VERSION)
        state["committed_at"] = utc_now_iso()
        atomic_write_json(self.state_path, state)

    def _recover(self) -> None:
        """启动恢复：按已提交 state.json 呈现完整前态或后态，并清理孤儿暂存。"""
        state: dict[str, Any] | None = None
        if self.state_path.exists():
            try:
                loaded = read_json(self.state_path)
                if isinstance(loaded, dict):
                    state = loaded
            except (OSError, ValueError):
                # state.json 由原子 rename 产生，正常不会撕裂；若真损坏，
                # 没有可信任的提交指针，按“无演练前态”处理。
                state = None

        active_id = state.get("active_drill_id") if state else None

        if active_id:
            drill = self._load_drill(str(active_id))
            if drill is not None:
                drill.fd = os.open(str(drill.sample_path), os.O_RDONLY)
                self.active = drill
            else:
                # 已提交指针却找不到完整样例 —— 提交协议保证不会发生；
                # 防御性地把状态修复为完整的“无演练”前态。
                self._commit_state(
                    {
                        "active_drill_id": None,
                        "recovery": f"discarded_incomplete_drill:{active_id}",
                    }
                )

        self._gc_orphans()

    def _load_drill(self, drill_id: str) -> Drill | None:
        ddir = self.drills_dir / drill_id
        manifest_path = ddir / MANIFEST_FILENAME
        sample_path = ddir / SAMPLE_FILENAME
        if not ddir.is_dir() or not manifest_path.is_file() or not sample_path.is_file():
            return None
        try:
            manifest = read_json(manifest_path)
            start = int(manifest["start_block"])
            count = int(manifest["block_count"])
            length = int(manifest["length_bytes"])
            sha = str(manifest.get("sha256", ""))
            started_at = str(manifest.get("started_at", ""))
        except (OSError, ValueError, KeyError, TypeError):
            return None
        if count <= 0 or length != count * BLOCK_SIZE:
            return None
        try:
            actual = sample_path.stat().st_size
        except OSError:
            return None
        if actual != length:
            return None
        if start < 0 or start + count > self.total_blocks:
            return None
        return Drill(
            id=drill_id,
            start_block=start,
            block_count=count,
            length_bytes=length,
            started_at=started_at or utc_now_iso(),
            sample_path=sample_path,
            manifest_path=manifest_path,
            sha256=sha,
        )

    def _gc_orphans(self) -> None:
        """删除未被已提交状态引用的演练目录与残留临时文件。"""
        active_id = self.active.id if self.active is not None else None
        if self.drills_dir.is_dir():
            for child in self.drills_dir.iterdir():
                if child.is_dir() and child.name != active_id:
                    shutil.rmtree(child, ignore_errors=True)
                elif child.is_file() and (child.name.startswith(".") or child.suffix == ".tmp"):
                    try:
                        child.unlink()
                    except OSError:
                        pass
        if self.data_dir.is_dir():
            for child in self.data_dir.iterdir():
                if child.is_file() and child.name.startswith(f".{STATE_FILENAME}."):
                    try:
                        child.unlink()
                    except OSError:
                        pass

    def _remove_drill_dir(self, drill: Drill) -> None:
        try:
            shutil.rmtree(drill.sample_path.parent, ignore_errors=True)
            fsync_dir(self.drills_dir)
        except OSError:
            pass

    # -------------------------------------------------------------- info
    def disk_info(self) -> dict[str, Any]:
        with self._lock:
            return {
                "service": "measurement-block-store",
                "version": __version__,
                "block_size": BLOCK_SIZE,
                "disk_size_bytes": self.disk_size_bytes,
                "total_blocks": self.total_blocks,
                "volume_file": str(self.volume_path),
                "data_dir": str(self.data_dir),
                "active_drill": self.active.public() if self.active is not None else None,
            }

    # ----------------------------------------------------------- block IO
    def _check_range(self, start_block: int, count: int) -> None:
        if not isinstance(start_block, int) or isinstance(start_block, bool) or start_block < 0:
            raise APIError(400, "invalid_start_block", "start_block 必须是非负整数")
        if not isinstance(count, int) or isinstance(count, bool) or count <= 0:
            raise APIError(400, "invalid_count", "count 必须是正整数")
        if start_block + count > self.total_blocks:
            raise APIError(
                400,
                "range_out_of_bounds",
                f"区间 [{start_block}, {start_block + count}) 超出原卷 "
                f"[0, {self.total_blocks})",
                details={
                    "start_block": start_block,
                    "count": count,
                    "total_blocks": self.total_blocks,
                },
            )

    def read_blocks(self, start_block: int, count: int) -> bytes:
        self._check_range(start_block, count)
        with self._lock:
            assert self._volume_fd is not None
            total_bytes = count * BLOCK_SIZE
            buf = bytearray(pread_all(self._volume_fd, total_bytes, start_block * BLOCK_SIZE))
            if len(buf) < total_bytes:
                # 原卷被外部截断等异常：补零而不是返回短读。
                buf.extend(b"\x00" * (total_bytes - len(buf)))

            drill = self.active
            if drill is not None and drill.fd is not None:
                lo = max(start_block, drill.start_block)
                hi = min(start_block + count, drill.end_block)
                if lo < hi:
                    overlap_blocks = hi - lo
                    sample_offset = (lo - drill.start_block) * BLOCK_SIZE
                    sample = pread_all(
                        drill.fd, overlap_blocks * BLOCK_SIZE, sample_offset
                    )
                    dst_off = (lo - start_block) * BLOCK_SIZE
                    buf[dst_off : dst_off + len(sample)] = sample
            return bytes(buf)

    def write_blocks(self, start_block: int, data: bytes) -> int:
        if len(data) == 0 or len(data) % BLOCK_SIZE != 0:
            raise APIError(
                400,
                "invalid_block_length",
                f"写入长度 {len(data)} 不是 {BLOCK_SIZE} 的整数倍",
            )
        count = len(data) // BLOCK_SIZE
        self._check_range(start_block, count)
        with self._lock:
            assert self._volume_fd is not None
            pwrite_all(self._volume_fd, data, start_block * BLOCK_SIZE)
            # 响应前落盘：确认的真实写入在强停 / 容器重启后依然有效。
            os.fsync(self._volume_fd)
        return count

    # ------------------------------------------------------------- drills
    def start_drill(self, start_block: int, sample: bytes, drill_id: str | None = None) -> Drill:
        if len(sample) == 0 or len(sample) % BLOCK_SIZE != 0:
            raise APIError(
                400,
                "invalid_sample_length",
                f"样例长度 {len(sample)} 必须是 {BLOCK_SIZE} 的整数倍且非空",
            )
        count = len(sample) // BLOCK_SIZE
        self._check_range(start_block, count)

        with self._lock:
            if self.active is not None:
                raise APIError(
                    409,
                    "drill_already_active",
                    f"演练 {self.active.id} 仍在进行，请先结束后再开启新演练",
                    details={"active_drill_id": self.active.id},
                )

            drill_id = drill_id or new_drill_id()
            if not valid_drill_id(drill_id):
                raise APIError(400, "invalid_drill_id", f"drill id 含非法字符：{drill_id!r}")
            ddir = self.drills_dir / drill_id
            if ddir.exists():
                raise APIError(409, "drill_id_exists", f"演练 id 已存在：{drill_id}")

            started_at = utc_now_iso()
            sha = hashlib.sha256(sample).hexdigest()

            # 1) 建立演练目录并持久化目录项。
            ddir.mkdir(parents=True)
            fsync_dir(self.drills_dir)

            # 2) 样例载荷写到同目录临时文件，fsync 后原子改名为 sample.bin。
            sample_path = ddir / SAMPLE_FILENAME
            tmp_sample = ddir / f".{SAMPLE_FILENAME}.{uuid.uuid4().hex[:8]}.tmp"
            try:
                fd = os.open(str(tmp_sample), os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o644)
                try:
                    pwrite_all(fd, sample, 0)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                os.replace(tmp_sample, sample_path)
                fsync_dir(ddir)
            except BaseException:
                # 暂存失败：清理目录，保持“无演练”前态。
                shutil.rmtree(ddir, ignore_errors=True)
                raise

            # 3) 清单原子落盘（含长度 / 区间 / 摘要），随后才提交状态指针。
            manifest = {
                "version": STATE_VERSION,
                "id": drill_id,
                "start_block": start_block,
                "block_count": count,
                "length_bytes": len(sample),
                "block_size": BLOCK_SIZE,
                "sha256": sha,
                "started_at": started_at,
            }
            atomic_write_json(ddir / MANIFEST_FILENAME, manifest)

            drill = Drill(
                id=drill_id,
                start_block=start_block,
                block_count=count,
                length_bytes=len(sample),
                started_at=started_at,
                sample_path=sample_path,
                manifest_path=ddir / MANIFEST_FILENAME,
                sha256=sha,
            )

            # 4) 故障注入点：状态提交之前强停 -> 重启呈现完整前态（无演练）。
            maybe_fault("start_before_commit", self.cfg.fault_point)

            # 5) 开启提交点：state.json 原子替换并 fsync 数据目录。
            self._commit_state(
                {
                    "active_drill_id": drill_id,
                    "event": "drill_started",
                    "start_block": start_block,
                    "block_count": count,
                }
            )

            # 6) 故障注入点：提交之后、响应之前强停 -> 重启呈现完整后态（演练有效）。
            maybe_fault("start_after_commit", self.cfg.fault_point)

            drill.fd = os.open(str(sample_path), os.O_RDONLY)
            self.active = drill
            return drill

    def end_drill(self, drill_id: str | None = None) -> Drill | None:
        """结束当前演练。无活动演练时返回 None（调用方决定 404 或幂等成功）。"""
        with self._lock:
            drill = self.active
            if drill is None:
                return None
            if drill_id is not None and drill_id != drill.id:
                raise APIError(
                    409,
                    "drill_id_mismatch",
                    f"当前活动演练为 {drill.id}，不能结束 {drill_id}",
                    details={"active_drill_id": drill.id},
                )

            # 故障注入点：结束提交之前强停 -> 重启仍是完整的活动后态（对结束而言是前态）。
            maybe_fault("end_before_commit", self.cfg.fault_point)

            # 结束提交点：state.json 原子切回无活动演练。
            self._commit_state(
                {
                    "active_drill_id": None,
                    "event": "drill_ended",
                    "last_ended_drill_id": drill.id,
                    "last_start_block": drill.start_block,
                    "last_block_count": drill.block_count,
                }
            )

            # 故障注入点：提交之后、清理 / 响应之前强停 -> 重启呈现完整结束态；
            # 残留演练目录由启动 GC 回收。
            maybe_fault("end_after_commit", self.cfg.fault_point)

            self.active = None
            if drill.fd is not None:
                try:
                    os.close(drill.fd)
                except OSError:
                    pass
                drill.fd = None
            self._remove_drill_dir(drill)
            return drill

    def get_active(self) -> Drill | None:
        with self._lock:
            return self.active

    # ------------------------------------------------------------- usage
    def drill_usage(self) -> dict[str, Any]:
        """演练额外占用的数据文件字节数核算。

        主指标 ``extra_bytes`` = 当前活动演练 sample.bin 载荷字节数之和
        （即“演练额外占用的数据文件字节数”）。同时给出演练目录全部字节、
        元数据字节与原卷占用，便于核查。
        """
        with self._lock:
            items: list[dict[str, Any]] = []
            extra_bytes = 0
            data_file_count = 0
            dir_total_bytes = 0
            metadata_bytes = 0

            drill = self.active
            if drill is not None:
                data_bytes = 0
                try:
                    data_bytes = drill.sample_path.stat().st_size
                except OSError:
                    data_bytes = drill.length_bytes
                extra_bytes += data_bytes
                data_file_count += 1

                ddir = drill.sample_path.parent
                for child in sorted(ddir.iterdir()):
                    if child.is_file():
                        size = child.stat().st_size
                        dir_total_bytes += size
                        if child.name == SAMPLE_FILENAME:
                            pass
                        else:
                            metadata_bytes += size

                items.append(
                    {
                        "id": drill.id,
                        "start_block": drill.start_block,
                        "block_count": drill.block_count,
                        "data_file": SAMPLE_FILENAME,
                        "data_bytes": data_bytes,
                        "directory_total_bytes": dir_total_bytes,
                    }
                )

            volume_allocated = 0
            if self._volume_fd is not None:
                try:
                    volume_allocated = os.fstat(self._volume_fd).st_blocks * 512
                except OSError:
                    volume_allocated = 0

            state_bytes = 0
            try:
                state_bytes = self.state_path.stat().st_size
            except OSError:
                state_bytes = 0

            return {
                "block_size": BLOCK_SIZE,
                "active": drill is not None,
                "extra_bytes": extra_bytes,
                "drill_data_bytes": extra_bytes,
                "drill_data_file_count": data_file_count,
                "drill_directory_bytes": dir_total_bytes,
                "drill_metadata_bytes": metadata_bytes,
                "state_bytes": state_bytes,
                "drills": items,
                "volume": {
                    "path": str(self.volume_path),
                    "logical_bytes": self.disk_size_bytes,
                    "allocated_bytes": volume_allocated,
                    "total_blocks": self.total_blocks,
                },
                "data_dir": str(self.data_dir),
            }
