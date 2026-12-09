#!/usr/bin/env python3
"""台架联调端到端演示：对已启动的 blockstore 服务走完整演练流程。

用法：
  python3 scripts/demo.py                         # 默认 http://127.0.0.1:8080
  python3 scripts/demo.py --base-url http://localhost:8080

流程对应任务场景：
  1. 采集端把真实测量读数写入测量盘（4 KiB 块）；
  2. 台架提交一段连续样例块，开启演练，临时替换该区间读值；
  3. 分析程序做一次区间读取，拿到同一时点的样例盘面；
  4. 采集端照常写盘，覆盖区内的新真实数据落原卷并保留；
  5. 查询演练额外占用的数据文件字节数；
  6. 结束演练，立即读到最新已确认的真实数据。
"""
from __future__ import annotations

import argparse
import json
import os
import struct
import sys
import time
import urllib.error
import urllib.request

BLOCK = 4096
MAGIC = b"MEASR1\x00"  # 8 字节魔数


class Api:
    def __init__(self, base_url: str):
        self.base = base_url.rstrip("/")

    def _call(self, method: str, path: str, body: bytes | None = None,
              content_type: str | None = None, accept: str | None = None) -> tuple[int, dict, bytes]:
        headers = {}
        if content_type:
            headers["Content-Type"] = content_type
        if accept:
            headers["Accept"] = accept
        req = urllib.request.Request(self.base + path, data=body, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, dict(exc.headers or {}), exc.read() or b""

    def health(self) -> dict:
        status, _, body = self._call("GET", "/healthz")
        assert status == 200, f"服务未就绪: {status} {body[:200]}"
        return json.loads(body)

    def disk(self) -> dict:
        status, _, body = self._call("GET", "/api/v1/disk")
        assert status == 200, body[:200]
        return json.loads(body)

    def write_blocks(self, start: int, data: bytes) -> dict:
        status, _, body = self._call(
            "PUT", f"/api/v1/blocks?start={start}", data, "application/octet-stream"
        )
        assert status == 200, f"块写失败 {status}: {body[:300]}"
        return json.loads(body)

    def read_blocks(self, start: int, count: int) -> bytes:
        status, headers, body = self._call("GET", f"/api/v1/blocks?start={start}&count={count}")
        assert status == 200, f"块读失败 {status}: {body[:300]}"
        assert len(body) == count * BLOCK, f"读长异常 {len(body)} != {count * BLOCK}"
        return body

    def start_drill(self, start: int, sample: bytes, drill_id: str | None = None) -> dict:
        path = f"/api/v1/drills?start_block={start}"
        if drill_id:
            path += f"&id={drill_id}"
        status, _, body = self._call("POST", path, sample, "application/octet-stream")
        assert status == 201, f"开启演练失败 {status}: {body[:400]}"
        return json.loads(body)["drill"]

    def end_drill(self) -> dict | None:
        status, _, body = self._call("DELETE", "/api/v1/drills/active")
        assert status == 200, f"结束演练失败 {status}: {body[:400]}"
        return json.loads(body).get("ended")

    def usage(self) -> dict:
        status, _, body = self._call("GET", "/api/v1/drill/usage")
        assert status == 200, body[:200]
        return json.loads(body)["usage"]


def make_record_block(seq: int, tick: int, tag: bytes = b"REAL") -> bytes:
    """生成一个 4 KiB 测量记录块：魔数 + 序号 + 时间戳 + 256 个读数。"""
    header = MAGIC + struct.pack("<QQQ", seq, int(time.time() * 1000), tick)
    header = header.ljust(64, b"\x00") + tag.ljust(16, b"\x00")
    readings = b"".join(
        struct.pack("<f", 20.0 + ((seq * 7 + i * 3 + tick) % 100) / 10.0)
        for i in range((BLOCK - len(header)) // 4)
    )
    block = header + readings
    return block[:BLOCK]


def make_sample_block(kind: int) -> bytes:
    """样例读数块：带 SAMPLE 标记与波形特征，供分析程序识别。"""
    head = f"SAMPLE-DRILL block-kind={kind} ".encode().ljust(128, b"-")
    # 样例波形：正弦-like 确定性序列，与真实读数明显不同。
    import math
    payload = b"".join(struct.pack("<f", 100.0 * math.sin(i / 8.0 + kind))
                       for i in range((BLOCK - 128) // 4))
    return (head + payload)[:BLOCK]


def main() -> int:
    parser = argparse.ArgumentParser(description="blockstore 台架联调端到端演示")
    parser.add_argument("--base-url", default=None,
                        help="服务地址（默认取 BLOCKSTORE_BASE_URL 或 http://127.0.0.1:8080）")
    args = parser.parse_args()
    base = args.base_url or os.environ.get("BLOCKSTORE_BASE_URL", "http://127.0.0.1:8080")
    api = Api(base)

    print(f"[demo] 目标服务: {base}")
    health = api.health()
    disk = api.disk()
    print(f"[demo] 健康检查 OK；块大小 {disk['block_size']} B，总块数 {disk['total_blocks']}，"
          f"原卷 {disk['disk_size_bytes']} B")

    START, COUNT = 128, 3  # 演练区间：块 [128, 131)

    print("\n[1/6] 采集端写真实基线读数（块 128..130）…")
    baseline = b"".join(make_record_block(seq=1000 + i, tick=0, tag=b"BASE") for i in range(COUNT))
    api.write_blocks(START, baseline)
    got = api.read_blocks(START, COUNT)
    assert got == baseline
    print("[1/6] 基线已落原卷并可读回（3 块）")

    print("\n[2/6] 台架提交连续样例块，开启演练替换区间读值…")
    sample = b"".join(make_sample_block(i) for i in range(COUNT))
    drill = api.start_drill(START, sample, drill_id=f"demo-{int(time.time())}")
    print(f"[2/6] 演练已开启 id={drill['id']} 区间=[{drill['start_block']},{drill['end_block']}) "
          f"样例 {drill['length_bytes']} B sha256={drill['sha256'][:16]}…")

    print("\n[3/6] 分析程序一次区间读取（同一时点盘面）…")
    view = api.read_blocks(START, COUNT)
    assert view == sample, "演练期间应读到样例"
    print(f"[3/6] 区间读返回样例波形（首块头: {view[:48]!r}）")

    print("\n[4/6] 采集端照常写盘：覆盖区内写入最新真实数据（seq=2001..2003）…")
    latest = b"".join(make_record_block(seq=2001 + i, tick=1, tag=b"LIVE") for i in range(COUNT))
    api.write_blocks(START, latest)
    during = api.read_blocks(START, COUNT)
    assert during == sample, "演练进行中读值仍应为样例"
    print("[4/6] 真实写入已落原卷；演练期间区间读仍为样例（覆盖区真实数据被保留）")

    print("\n[5/6] 查询演练额外占用的数据文件字节数…")
    usage = api.usage()
    print(f"[5/6] extra_bytes={usage['extra_bytes']} "
          f"(drill_data_files={usage['drill_data_file_count']}, "
          f"目录合计={usage['drill_directory_bytes']} B)")
    assert usage["extra_bytes"] == COUNT * BLOCK

    print("\n[6/6] 结束演练…")
    ended = api.end_drill()
    assert ended is not None
    after = api.read_blocks(START, COUNT)
    assert after == latest, "结束后应立即读到最新真实数据"
    print(f"[6/6] 演练 {ended['id']} 已结束；区间读立即返回最新真实记录（seq=2001..2003）")
    usage2 = api.usage()
    print(f"[6/6] 结束后 extra_bytes={usage2['extra_bytes']}（演练数据文件已清理）")

    print("\n[demo] 全流程通过 ✅  台架可用样例读数验证分析程序，采集端真实数据无丢失。")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except AssertionError as exc:
        print(f"[demo] 断言失败: {exc}", file=sys.stderr)
        raise SystemExit(1)
    except (urllib.error.URLError, OSError) as exc:
        print(f"[demo] 无法连接服务: {exc}", file=sys.stderr)
        raise SystemExit(2)
