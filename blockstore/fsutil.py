"""崩溃安全的文件系统原语。

提交协议依赖三件事：
1. 数据文件先写临时文件、flush + fsync，再原子 rename 到正式名字；
2. rename 之后 fsync 所在目录，保证目录项落盘；
3. 状态文件（state.json）用同样的原子替换作为演练开关的线性化提交点。

进程被 SIGKILL / 强停不会产生“半个 rename”：rename 在文件系统层面是原子的，
因此重启后只会看到提交前或提交后的完整状态。
"""
from __future__ import annotations

import json
import os
import signal
import tempfile
from pathlib import Path
from typing import Any


def fsync_dir(path: str | os.PathLike[str]) -> None:
    """fsync 目录，持久化其中的 rename / mkdir / unlink 元数据。"""
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(str(path), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(path: str | os.PathLike[str], data: bytes, mode: int = 0o644) -> None:
    """同目录临时文件 + fsync + 原子替换 + 目录 fsync。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent)
    )
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, target)
        fsync_dir(target.parent)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def atomic_write_json(path: str | os.PathLike[str], obj: Any) -> None:
    payload = json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    atomic_write_bytes(path, payload)


def read_json(path: str | os.PathLike[str]) -> Any:
    with open(path, "rb") as f:
        return json.loads(f.read().decode("utf-8"))


def pwrite_all(fd: int, data: bytes | bytearray | memoryview, offset: int) -> int:
    """循环 pwrite 直到全部写入，返回字节数。"""
    view = memoryview(data)
    written = 0
    while written < len(view):
        n = os.pwrite(fd, view[written:], offset + written)
        if n is None or n <= 0:  # pwrite 正常返回正整数
            raise OSError(f"pwrite 短写：已写 {written}/{len(view)}")
        written += n
    return written


def pread_all(fd: int, size: int, offset: int) -> bytes:
    """循环 pread 读满 size 字节；到达 EOF 时返回已读到的内容。"""
    chunks: list[bytes] = []
    remaining = size
    pos = offset
    while remaining > 0:
        chunk = os.pread(fd, remaining, pos)
        if not chunk:
            break
        chunks.append(chunk)
        got = len(chunk)
        remaining -= got
        pos += got
    return b"".join(chunks)


def maybe_fault(point: str, configured: str | None) -> None:
    """测试故障注入：命中指定提交点时立即以 SIGKILL 自毁。

    仅由环境变量 BLOCKSTORE_FAULT_POINT 显式开启，生产路径不会触发。
    用 SIGKILL 而不是 sys.exit，以模拟“途中强停”（无 finally、无优雅退出）。
    """
    if configured and configured == point:
        os.kill(os.getpid(), signal.SIGKILL)
        # 若信号被屏蔽等极端情况，再兜底硬退出。
        os._exit(137)
