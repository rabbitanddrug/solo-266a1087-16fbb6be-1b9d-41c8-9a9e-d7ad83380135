"""服务配置：全部来自环境变量，容器与本地运行均适用。"""
from __future__ import annotations

import os
from dataclasses import dataclass

from . import BLOCK_SIZE


def _env_str(name: str, default: str) -> str:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default
    return value.strip()


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise RuntimeError(f"环境变量 {name} 必须是整数，当前为 {raw!r}") from exc


def _align_down(value: int, unit: int = BLOCK_SIZE) -> int:
    return value - (value % unit)


@dataclass(frozen=True)
class Config:
    data_dir: str
    host: str
    port: int
    # 仅在首次创建原卷时使用；已有 volume.img 的实际大小才是真相。
    disk_size_bytes: int
    # 测试用故障注入点（见 store.maybe_fault），生产环境不要设置。
    fault_point: str | None
    max_body_bytes: int

    @classmethod
    def from_env(cls) -> "Config":
        mib = _env_int("BLOCKSTORE_DISK_SIZE_MIB", 64)
        disk_size = _align_down(max(mib * 1024 * 1024, BLOCK_SIZE))
        bytes_override = os.environ.get("BLOCKSTORE_DISK_SIZE_BYTES")
        if bytes_override and bytes_override.strip():
            disk_size = _align_down(max(int(bytes_override.strip()), BLOCK_SIZE))

        data_dir = _env_str("BLOCKSTORE_DATA_DIR", os.path.abspath("data"))
        return cls(
            data_dir=data_dir,
            host=_env_str("BLOCKSTORE_HOST", "0.0.0.0"),
            port=_env_int("BLOCKSTORE_PORT", 8080),
            disk_size_bytes=disk_size,
            fault_point=(os.environ.get("BLOCKSTORE_FAULT_POINT", "").strip() or None),
            # 单个请求体最大不超过一整盘 + 少量余量，防止异常请求吃光内存。
            max_body_bytes=disk_size + 1024 * 1024,
        )
