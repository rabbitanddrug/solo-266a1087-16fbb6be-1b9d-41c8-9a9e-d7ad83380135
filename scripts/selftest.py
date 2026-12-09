#!/usr/bin/env python3
"""blockstore 验收自测（仅依赖 Python 标准库）。

两种模式：
  python3 scripts/selftest.py                # 本地拉起服务 + 崩溃注入全量测试
  python3 scripts/selftest.py --base-url http://127.0.0.1:8080
                                             # 对已启动的服务（如 docker compose）跑语义套件

本地模式会：
  1. 验证 4 KiB 块读写、JSON/二进制两种编码、参数校验；
  2. 验证演练样例影子读、覆盖区内真实写落原卷、结束后立即读到最新真实数据；
  3. 多线程并发读写验证“一次区间读取同一时点盘面”（整段世代一致，无混合块）；
  4. 验证 extra_bytes 计量与数据文件；
  5. 重启持久化；
  6. 通过 BLOCKSTORE_FAULT_POINT 在“开启前/开启后/结束前/结束后”四个提交点
     以 SIGKILL 强停，重启后校验只呈现完整前态或后态，已确认写入仍有效。
"""
from __future__ import annotations

import argparse
import base64
import http.client
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BLOCK = 4096


# ----------------------------------------------------------------- helpers
class Response:
    def __init__(self, status: int, headers: dict[str, str], body: bytes, error: str = ""):
        self.status = status
        self.headers = {k.lower(): v for k, v in headers.items()}
        self.body = body
        self.error = error

    def json(self) -> dict:
        return json.loads(self.body.decode("utf-8"))


class Client:
    def __init__(self, base_url: str, timeout: float = 30.0):
        self.base = base_url.rstrip("/")
        self.timeout = timeout

    def request(self, method: str, path: str, body: bytes | None = None,
                headers: dict[str, str] | None = None, timeout: float | None = None) -> Response:
        req_headers = dict(headers or {})
        data = body
        req = urllib.request.Request(
            self.base + path, data=data, method=method, headers=req_headers
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                return Response(resp.status, dict(resp.headers), resp.read())
        except urllib.error.HTTPError as exc:
            return Response(exc.code, dict(exc.headers or {}), exc.read() or b"")
        except (urllib.error.URLError, ConnectionError, http.client.HTTPException, OSError) as exc:
            return Response(0, {}, b"", error=f"{type(exc).__name__}: {exc}")

    def get(self, path: str, **kw) -> Response:
        return self.request("GET", path, **kw)

    def put_raw(self, path: str, data: bytes, timeout: float | None = None) -> Response:
        return self.request("PUT", path, data, {"Content-Type": "application/octet-stream"}, timeout=timeout)

    def post_raw(self, path: str, data: bytes, timeout: float | None = None) -> Response:
        return self.request("POST", path, data, {"Content-Type": "application/octet-stream"}, timeout=timeout)

    def post_json(self, path: str, obj: dict) -> Response:
        return self.request(
            "POST", path, json.dumps(obj).encode("utf-8"),
            {"Content-Type": "application/json"},
        )

    def put_json(self, path: str, obj: dict) -> Response:
        return self.request(
            "PUT", path, json.dumps(obj).encode("utf-8"),
            {"Content-Type": "application/json"},
        )


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_health(client: Client, deadline_s: float = 25.0) -> bool:
    end = time.time() + deadline_s
    while time.time() < end:
        resp = client.get("/healthz", timeout=3)
        if resp.status == 200:
            try:
                if resp.json().get("status") == "ok":
                    return True
            except Exception:
                pass
        time.sleep(0.2)
    return False


def range_pattern(tag: bytes, start_block: int, count: int) -> bytes:
    """构造 count 个 4KiB 块；每块都带世代标签与自身块号，便于识别混合。"""
    out = bytearray()
    for blk in range(start_block, start_block + count):
        head = tag + f"|block={blk}|".encode("ascii")
        head = head.ljust(96, b"-")
        block = head + bytes([0x41 + (blk % 26)]) * (BLOCK - len(head))
        assert len(block) == BLOCK
        out.extend(block)
    return bytes(out)


def slice_blocks(data: bytes, start_block: int, first_block: int, count: int) -> bytes:
    """从一段从 start_block 开始的缓冲中取出 first_block 起 count 块。"""
    off = (first_block - start_block) * BLOCK
    return data[off:off + count * BLOCK]


class ServerProc:
    def __init__(self, data_dir: Path, port: int, fault: str | None = None, disk_mib: int = 4):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.port = port
        self.log_path = self.data_dir / "server.log"
        env = os.environ.copy()
        env.update({
            "BLOCKSTORE_DATA_DIR": str(self.data_dir),
            "BLOCKSTORE_HOST": "127.0.0.1",
            "BLOCKSTORE_PORT": str(port),
            "BLOCKSTORE_DISK_SIZE_MIB": str(disk_mib),
            "PYTHONPATH": str(ROOT),
            "PYTHONUNBUFFERED": "1",
        })
        if fault:
            env["BLOCKSTORE_FAULT_POINT"] = fault
        self.log_fh = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "blockstore"],
            cwd=str(ROOT), env=env, stdout=self.log_fh, stderr=subprocess.STDOUT,
        )

    def client(self) -> Client:
        return Client(f"http://127.0.0.1:{self.port}")

    def wait_health(self) -> bool:
        return wait_health(self.client())

    def wait_exit(self, timeout: float = 20.0) -> int | None:
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            return self.proc.wait()

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.log_fh.close()

    def log_tail(self, n: int = 4000) -> str:
        try:
            return self.log_path.read_bytes()[-n:].decode("utf-8", "replace")
        except OSError:
            return ""


# ----------------------------------------------------------------- runner
class Report:
    def __init__(self):
        self.passed = 0
        self.failed = 0
        self.failures: list[tuple[str, str]] = []

    def check(self, name: str, cond: bool, detail: str = "") -> None:
        if cond:
            self.passed += 1
            print(f"  \033[32mPASS\033[0m  {name}")
        else:
            self.failed += 1
            self.failures.append((name, detail))
            print(f"  \033[31mFAIL\033[0m  {name} :: {detail}")

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")


# ------------------------------------------------------- semantic suite
def run_api_suite(client: Client, rep: Report, fs_root: Path | None = None) -> None:
    """对一个已就绪的服务跑全部语义场景。fs_root 给出时额外做文件系统核查。"""
    rep.section("基础信息与健康检查")
    r = client.get("/healthz")
    rep.check("GET /healthz 200", r.status == 200, f"status={r.status} err={r.error}")
    if r.status == 200:
        h = r.json()
        rep.check("health 报告 block_size=4096", h.get("block_size") == BLOCK, str(h))

    r = client.get("/api/v1/disk")
    rep.check("GET /api/v1/disk 200", r.status == 200, f"status={r.status} body={r.body[:200]}")
    info = r.json() if r.status == 200 else {}
    rep.check("disk.block_size=4096", info.get("block_size") == BLOCK, str(info)[:300])
    total_blocks = int(info.get("total_blocks", 0))
    rep.check("disk.total_blocks>0", total_blocks > 0, str(info)[:300])
    rep.check("初始无活动演练", info.get("active_drill") is None, str(info.get("active_drill")))

    r = client.get("/api/v1")
    rep.check("API 目录 /api/v1 可发现", r.status == 200 and "endpoints" in r.json(), f"status={r.status}")
    r = client.get("/api/health")
    rep.check("别名 /api/health 可用", r.status == 200, f"status={r.status}")

    rep.section("4 KiB 块读写（二进制 + JSON）")
    base_start = 64
    base_count = 4
    real0 = range_pattern(b"REAL0", base_start, base_count)
    r = client.put_raw(f"/api/v1/blocks?start={base_start}", real0)
    rep.check("原始块写 4 块返回 200", r.status == 200, f"{r.status} {r.body[:200]} {r.error}")
    if r.status == 200:
        j = r.json()
        rep.check("写入响应 written_blocks=4/durable", j.get("written_blocks") == 4 and j.get("durable") is True, str(j))

    r = client.get(f"/api/v1/blocks?start={base_start}&count={base_count}")
    rep.check("原始区间读 200 且字节一致", r.status == 200 and r.body == real0,
              f"status={r.status} len={len(r.body)} err={r.error}")
    rep.check("读响应头 X-Block-Size/X-Count",
              r.headers.get("x-block-size") == "4096" and r.headers.get("x-count") == "4",
              str(dict(r.headers)))

    r = client.get(f"/api/v1/blocks/{base_start}?count={base_count}",
                    headers={"Accept": "application/json"})
    rep.check("路径形式 + JSON 协商返回 base64", r.status == 200, f"{r.status} {r.body[:200]}")
    if r.status == 200:
        j = r.json()
        rep.check("JSON base64 解码与写入一致",
                  base64.b64decode(j.get("data_b64", "")) == real0, "base64 mismatch")
        rep.check("JSON sha256 字段正确",
                  j.get("sha256") == __import__("hashlib").sha256(real0).hexdigest(), "sha mismatch")

    json_payload = range_pattern(b"JSONW", 80, 2)
    r = client.put_json("/api/v1/blocks?start=80", {
        "start_block": 80, "data_b64": base64.b64encode(json_payload).decode()})
    rep.check("JSON data_b64 块写", r.status == 200 and r.json().get("written_blocks") == 2,
              f"{r.status} {r.body[:200]}")
    r = client.get("/api/v1/blocks?start=80&count=2&format=json")
    rep.check("format=json 读回一致",
              r.status == 200 and base64.b64decode(r.json()["data_b64"]) == json_payload, "")

    r = client.put_raw("/api/v1/blocks?start=64", b"x" * 100)
    rep.check("非 4096 整数倍写入被拒 400", r.status == 400 and r.json()["error"]["code"] == "invalid_block_length",
              f"{r.status} {r.body[:160]}")
    r = client.get(f"/api/v1/blocks?start={total_blocks - 2}&count=10")
    rep.check("越界区间读被拒 400", r.status == 400 and r.json()["error"]["code"] == "range_out_of_bounds",
              f"{r.status} {r.body[:160]}")
    r = client.get("/api/v1/blocks?start=abc")
    rep.check("非法块号被拒 400", r.status == 400, f"{r.status}")
    r = client.get("/api/v1/nope")
    rep.check("未知路径 404", r.status == 404, f"{r.status}")

    rep.section("并发区间读：同一时点盘面（整段世代一致）")
    cstart, ccount = 32, 8
    gen_a = range_pattern(b"GEN-A", cstart, ccount)
    gen_b = range_pattern(b"GEN-B", cstart, ccount)
    # 先同步写入初始世代，保证读者启动后区间只可能是 A 或 B（每次写都整段覆盖）。
    r = client.put_raw(f"/api/v1/blocks?start={cstart}", gen_a)
    rep.check("并发测试初始世代写入", r.status == 200, f"{r.status} {r.body[:160]}")
    stop = {"v": False}
    writer_errors: list[str] = []

    def writer() -> None:
        wc = Client(client.base)
        i = 0
        while not stop["v"]:
            data = gen_a if (i % 2 == 0) else gen_b
            rr = wc.put_raw(f"/api/v1/blocks?start={cstart}", data)
            if rr.status != 200:
                writer_errors.append(f"write {rr.status}: {rr.body[:120]} {rr.error}")
                return
            i += 1

    reader_errors: list[str] = []

    def reader() -> None:
        rc = Client(client.base)
        for _ in range(80):
            rr = rc.get(f"/api/v1/blocks?start={cstart}&count={ccount}")
            if rr.status != 200 or len(rr.body) != ccount * BLOCK:
                reader_errors.append(f"read status={rr.status} len={len(rr.body)}")
                return
            kinds = set()
            bad_detail = ""
            for blk in range(cstart, cstart + ccount):
                block = rr.body[(blk - cstart) * BLOCK:(blk - cstart + 1) * BLOCK]
                idx_marker = f"block={blk}|".encode()
                if block.startswith(b"GEN-A|") and idx_marker in block[:96]:
                    kinds.add("A")
                elif block.startswith(b"GEN-B|") and idx_marker in block[:96]:
                    kinds.add("B")
                elif block == b"\x00" * BLOCK:
                    kinds.add("Z")  # 初始全零前态，同样是完整一致盘面
                else:
                    kinds.add("BAD")
                    bad_detail = block[:32].hex()
            # 一次区间读必须整段属于同一世代（A / B / 全零），绝不允许混合。
            if kinds not in ({"A"}, {"B"}, {"Z"}):
                reader_errors.append(f"混合/不一致盘面: {kinds} head={bad_detail}")
                return

    threads = [__import__("threading").Thread(target=reader) for _ in range(4)]
    wthread = __import__("threading").Thread(target=writer)
    for t in threads:
        t.start()
    wthread.start()
    for t in threads:
        t.join(timeout=30)
    stop["v"] = True
    wthread.join(timeout=30)
    rep.check("并发写无错误", not writer_errors, "; ".join(writer_errors[:3]))
    rep.check("80 次/线程区间读均为同一时点完整盘面", not reader_errors, "; ".join(reader_errors[:3]))
    # 恢复一个确定状态，便于后续流程。
    client.put_raw(f"/api/v1/blocks?start={cstart}", gen_a)

    rep.section("开启演练：样例连续块临时替换区间读值")
    dstart, dcount = 128, 3
    sample = range_pattern(b"SAMPLE", dstart, dcount)
    r = client.post_raw(f"/api/v1/drills?start_block={dstart}", sample)
    rep.check("POST /drills 原始样例 -> 201", r.status == 201, f"{r.status} {r.body[:240]} {r.error}")
    drill = r.json().get("drill", {}) if r.status == 201 else {}
    did = drill.get("id", "")
    rep.check("演练描述字段正确",
              drill.get("start_block") == dstart and drill.get("block_count") == dcount
              and drill.get("length_bytes") == dcount * BLOCK and bool(did),
              str(drill))

    r = client.get("/api/v1/drills/active")
    rep.check("GET active 返回同一演练", r.status == 200 and r.json()["drill"]["id"] == did,
              f"{r.status} {r.body[:200]}")

    r = client.get(f"/api/v1/blocks?start={dstart}&count={dcount}")
    rep.check("演练区间读值 == 提交样例", r.status == 200 and r.body == sample,
              f"status={r.status} equal={r.body == sample} len={len(r.body)}")

    # 跨边界区间：覆盖段返回样例，覆盖外仍是原卷。
    # 取 127..131 共 5 块：左邻块 127（零）+ 样例 128..130 + 右邻块 131（零）。
    wide_start, wide_count = dstart - 1, dcount + 2
    r = client.get(f"/api/v1/blocks?start={wide_start}&count={wide_count}")
    expected_wide = b"\x00" * BLOCK + sample + b"\x00" * BLOCK
    rep.check("跨边界区间：样例段替换、其余段为原卷", r.status == 200 and r.body == expected_wide,
              f"status={r.status} len={len(r.body)} equal={r.body == expected_wide}")

    rep.section("演练期间采集端照常写真实数据（覆盖区内也保留）")
    live = range_pattern(b"REAL-LIVE", dstart, dcount)
    r = client.put_raw(f"/api/v1/blocks?start={dstart}", live)
    rep.check("覆盖区内真实块写 200（照常写盘）", r.status == 200, f"{r.status} {r.body[:200]}")

    r = client.get(f"/api/v1/blocks?start={dstart}&count={dcount}")
    rep.check("演练期间区间读仍返回样例（替换读值）", r.body == sample,
              f"equal_sample={r.body == sample} equal_live={r.body == live}")

    r = client.get("/api/v1/blocks?start=200&count=1")
    outside = range_pattern(b"OUTSIDE", 200, 1)
    client.put_raw("/api/v1/blocks?start=200", outside)
    r = client.get("/api/v1/blocks?start=200&count=1")
    rep.check("覆盖区外的实时真实写在演练期间立即可读", r.body == outside,
              f"equal={r.body == outside}")

    if fs_root is not None:
        vol = Path(fs_root) / "volume.img"
        with open(vol, "rb") as f:
            f.seek(dstart * BLOCK)
            on_disk = f.read(dcount * BLOCK)
        rep.check("原卷 volume.img 覆盖区内保存的是真实写入而非样例", on_disk == live,
                  f"on_disk==live: {on_disk == live}; on_disk==sample: {on_disk == sample}")
        sp = Path(fs_root) / "drills" / did / "sample.bin"
        rep.check("演练数据文件存在且大小=样例字节数",
                  sp.is_file() and sp.stat().st_size == dcount * BLOCK,
                  f"path={sp} exists={sp.is_file()} size={sp.stat().st_size if sp.exists() else '-'}")
        rep.check("演练清单 manifest.json 存在", (sp.parent / "manifest.json").is_file(), "")
        state = json.loads((Path(fs_root) / "state.json").read_text())
        rep.check("state.json 提交指针指向活动演练", state.get("active_drill_id") == did, str(state)[:200])

    rep.section("演练额外占用字节计量")
    r = client.get("/api/v1/drill/usage")
    rep.check("GET /api/v1/drill/usage 200", r.status == 200, f"{r.status} {r.body[:200]}")
    usage = r.json().get("usage", {}) if r.status == 200 else {}
    rep.check("extra_bytes == 样例块字节数", usage.get("extra_bytes") == dcount * BLOCK, str(usage)[:400])
    rep.check("drill_data_bytes 同义字段一致", usage.get("drill_data_bytes") == dcount * BLOCK, str(usage)[:400])
    rep.check("drill_data_file_count == 1", usage.get("drill_data_file_count") == 1, str(usage)[:400])
    rep.check("usage.drills[0].data_bytes 正确",
              (usage.get("drills") or [{}])[0].get("data_bytes") == dcount * BLOCK, str(usage)[:400])

    rep.section("结束演练：立即读到最新已确认真实数据")
    r = client.request("DELETE", "/api/v1/drills/active")
    rep.check("DELETE active 结束演练 200", r.status == 200 and r.json().get("ended", {}).get("id") == did,
              f"{r.status} {r.body[:240]}")
    r = client.get(f"/api/v1/blocks?start={dstart}&count={dcount}")
    rep.check("结束后立即读到覆盖区内最新真实写入 REAL-LIVE", r.status == 200 and r.body == live,
              f"equal_live={r.body == live} equal_sample={r.body == sample}")
    r = client.get(f"/api/v1/blocks?start={dstart}&count=1")
    rep.check("结束后单块读为最新真实块", r.body == live[:BLOCK], "single block mismatch")
    r = client.get("/api/v1/drills/active")
    rep.check("结束后 GET active -> 404", r.status == 404 and r.json()["error"]["code"] == "no_active_drill",
              f"{r.status} {r.body[:160]}")
    r = client.get("/api/v1/drill/usage")
    usage2 = r.json().get("usage", {})
    rep.check("结束后 extra_bytes 归零", usage2.get("extra_bytes") == 0, str(usage2)[:300])
    r = client.request("DELETE", "/api/v1/drills/active")
    rep.check("重复结束幂等返回 ended=null", r.status == 200 and r.json().get("ended") is None,
              f"{r.status} {r.body[:200]}")
    if fs_root is not None:
        ddir = Path(fs_root) / "drills"
        leftover = [p.name for p in ddir.iterdir()] if ddir.is_dir() else []
        rep.check("结束后演练数据目录已清理", leftover == [], f"leftover={leftover}")

    rep.section("JSON 提交 / 按 id 结束 / 冲突")
    j_sample = range_pattern(b"JSONDRL", 256, 2)
    r = client.post_json("/api/v1/drills", {
        "start_block": 256, "data_b64": base64.b64encode(j_sample).decode(), "id": "demo-json-drill"})
    rep.check("JSON 开启演练（含自定义 id）201", r.status == 201 and r.json()["drill"]["id"] == "demo-json-drill",
              f"{r.status} {r.body[:240]}")
    r = client.get("/api/v1/blocks?start=256&count=2")
    rep.check("JSON 样例读回一致", r.body == j_sample, "")
    r = client.post_raw("/api/v1/drills?start_block=300", range_pattern(b"DUP", 300, 1))
    rep.check("活动演练期间再次开启 -> 409", r.status == 409 and r.json()["error"]["code"] == "drill_already_active",
              f"{r.status} {r.body[:200]}")
    r = client.request("POST", "/api/v1/drills/demo-json-drill/end", b"",
                       {"Content-Length": "0"})
    rep.check("POST /drills/{id}/end 按 id 结束", r.status == 200 and r.json().get("ended", {}).get("id") == "demo-json-drill",
              f"{r.status} {r.body[:240]} {r.error}")
    r = client.post_raw("/api/v1/drills?start_block=999999", b"x" * BLOCK)
    rep.check("演练区间越界 400", r.status == 400 and r.json()["error"]["code"] == "range_out_of_bounds",
              f"{r.status} {r.body[:160]}")
    r = client.post_raw("/api/v1/drills?start_block=10", b"short")
    rep.check("演练样例长度非块整数倍 400", r.status == 400, f"{r.status} {r.body[:160]}")


def run_persistence_and_crash(rep: Report) -> None:
    tmp_root = Path(tempfile.mkdtemp(prefix="blockstore-selftest-"))
    print(f"\n[selftest] 崩溃测试临时目录: {tmp_root}")
    try:
        # ------------------------------------------------------- 重启持久化
        rep.section("进程重启后状态与真实数据持久")
        d = tmp_root / "persist"
        port = free_port()
        srv = ServerProc(d, port)
        try:
            rep.check("持久化场景服务健康", srv.wait_health(), srv.log_tail()[-800:])
            c = srv.client()
            sample = range_pattern(b"PERSIST-S", 512, 2)
            r = c.post_raw("/api/v1/drills?start_block=512", sample)
            pid = r.json()["drill"]["id"] if r.status == 201 else ""
            rep.check("持久化场景开启演练", r.status == 201, f"{r.status} {r.body[:200]}")
            keep = range_pattern(b"KEEP-REAL", 700, 1)
            r = c.put_raw("/api/v1/blocks?start=700", keep)
            rep.check("持久化场景写入确认真实块", r.status == 200, f"{r.status} {r.body[:160]}")
        finally:
            srv.stop()

        srv2 = ServerProc(d, port)
        try:
            rep.check("重启后服务健康", srv2.wait_health(), srv2.log_tail()[-800:])
            c2 = srv2.client()
            r = c2.get("/api/v1/drills/active")
            rep.check("重启后活动演练完整恢复（同 id/区间）",
                      r.status == 200 and r.json()["drill"]["id"] == pid
                      and r.json()["drill"]["start_block"] == 512
                      and r.json()["drill"]["block_count"] == 2,
                      f"{r.status} {r.body[:240]}")
            r = c2.get("/api/v1/blocks?start=512&count=2")
            rep.check("重启后样例读值一致", r.body == sample, f"equal={r.body == sample}")
            r = c2.get("/api/v1/blocks?start=700&count=1")
            rep.check("重启后已确认真实写入有效", r.body == keep, f"equal={r.body == keep}")
            r = c2.get("/api/v1/drill/usage")
            rep.check("重启后计量仍为 2 块", r.json()["usage"]["extra_bytes"] == 2 * BLOCK, r.body[:200])
            c2.request("DELETE", "/api/v1/drills/active")
        finally:
            srv2.stop()

        # --------------------------------------------- C1 开启前强停 -> 前态
        rep.section("崩溃 C1：开启演练提交点之前 SIGKILL -> 完整前态")
        d1 = tmp_root / "c1-start-before"
        port1 = free_port()
        s = ServerProc(d1, port1)
        try:
            rep.check("C1 初始服务健康", s.wait_health(), s.log_tail()[-800:])
            c = s.client()
            confirmed = range_pattern(b"CONFIRMED", 64, 1)
            r = c.put_raw("/api/v1/blocks?start=64", confirmed)
            rep.check("C1 预置已确认真实写入", r.status == 200, f"{r.status} {r.body[:160]}")
        finally:
            s.stop()

        s1f = ServerProc(d1, port1, fault="start_before_commit")
        try:
            rep.check("C1 故障服务健康", s1f.wait_health(), s1f.log_tail()[-800:])
            c = s1f.client()
            sample1 = range_pattern(b"C1-SAMPLE", 128, 2)
            r = c.post_raw("/api/v1/drills?start_block=128", sample1, timeout=10)
            rep.check("C1 强停时请求连接中断(status=0)", r.status == 0, f"status={r.status} err={r.error}")
            code = s1f.wait_exit(20)
            rep.check("C1 进程确被 SIGKILL(-9)", code == -9, f"exit={code}")
        finally:
            if s1f.proc.poll() is None:
                s1f.stop()

        s1n = ServerProc(d1, port1)
        try:
            rep.check("C1 重启服务健康", s1n.wait_health(), s1n.log_tail()[-1200:])
            c = s1n.client()
            r = c.get("/api/v1/disk")
            rep.check("C1 重启后无活动演练（完整前态）",
                      r.status == 200 and r.json()["active_drill"] is None, r.body[:240])
            r = c.get("/api/v1/blocks?start=128&count=2")
            rep.check("C1 区间读为原卷前态（零块，无样例残留）", r.body == b"\x00" * (2 * BLOCK),
                      f"len={len(r.body)} nonzerox={sum(1 for x in r.body if x)}")
            r = c.get("/api/v1/blocks?start=64&count=1")
            rep.check("C1 崩溃前已确认真实写入仍有效", r.body == confirmed, f"equal={r.body == confirmed}")
            r = c.get("/api/v1/drill/usage")
            rep.check("C1 演练额外字节为 0", r.json()["usage"]["extra_bytes"] == 0, r.body[:200])
            dirs = [p.name for p in (d1 / "drills").iterdir()] if (d1 / "drills").is_dir() else []
            rep.check("C1 孤儿暂存目录已清理", dirs == [], f"dirs={dirs}")
            state = json.loads((d1 / "state.json").read_text())
            rep.check("C1 state.json 无活动指针", state.get("active_drill_id") is None, str(state)[:200])
        finally:
            s1n.stop()

        # -------------------------------------------- C2 开启后强停 -> 后态
        rep.section("崩溃 C2：开启演练提交点之后 SIGKILL -> 完整后态")
        d2 = tmp_root / "c2-start-after"
        port2 = free_port()
        s2f = ServerProc(d2, port2, fault="start_after_commit")
        try:
            rep.check("C2 故障服务健康", s2f.wait_health(), s2f.log_tail()[-800:])
            c = s2f.client()
            sample2 = range_pattern(b"C2-SAMPLE", 128, 3)
            r = c.post_raw("/api/v1/drills?start_block=128", sample2, timeout=10)
            rep.check("C2 强停时请求连接中断(status=0)", r.status == 0, f"status={r.status} err={r.error}")
            code = s2f.wait_exit(20)
            rep.check("C2 进程确被 SIGKILL(-9)", code == -9, f"exit={code}")
        finally:
            if s2f.proc.poll() is None:
                s2f.stop()

        s2n = ServerProc(d2, port2)
        try:
            rep.check("C2 重启服务健康", s2n.wait_health(), s2n.log_tail()[-1200:])
            c = s2n.client()
            r = c.get("/api/v1/drills/active")
            rep.check("C2 重启后演练完整呈现（后态）",
                      r.status == 200 and r.json()["drill"]["start_block"] == 128
                      and r.json()["drill"]["block_count"] == 3, r.body[:240])
            did2 = r.json()["drill"]["id"] if r.status == 200 else ""
            r = c.get("/api/v1/blocks?start=128&count=3")
            rep.check("C2 重启后样例读值逐字节一致（无残缺）", r.body == sample2,
                      f"equal={r.body == sample2} len={len(r.body)}")
            r = c.get("/api/v1/drill/usage")
            rep.check("C2 计量 extra_bytes=3*4096", r.json()["usage"]["extra_bytes"] == 3 * BLOCK, r.body[:200])
            sp = d2 / "drills" / did2 / "sample.bin"
            rep.check("C2 样例文件完整在盘", sp.is_file() and sp.stat().st_size == 3 * BLOCK,
                      f"exists={sp.is_file()}")
            r = c.put_raw("/api/v1/blocks?start=64", range_pattern(b"AFTER-C2", 64, 1))
            rep.check("C2 重启后服务可正常写", r.status == 200, f"{r.status} {r.body[:160]}")
            c.request("DELETE", "/api/v1/drills/active")
        finally:
            s2n.stop()

        # ------------------------------------------- C3 结束前强停 -> 仍活动
        rep.section("崩溃 C3：结束演练提交点之前 SIGKILL -> 完整活动态")
        d3 = tmp_root / "c3-end-before"
        port3 = free_port()
        s3 = ServerProc(d3, port3)
        try:
            rep.check("C3 初始服务健康", s3.wait_health(), s3.log_tail()[-800:])
            c = s3.client()
            sample3 = range_pattern(b"C3-SAMPLE", 256, 2)
            r = c.post_raw("/api/v1/drills?start_block=256", sample3)
            did3 = r.json()["drill"]["id"] if r.status == 201 else ""
            rep.check("C3 开启演练", r.status == 201, f"{r.status} {r.body[:200]}")
            live3 = range_pattern(b"C3-REAL", 256, 2)
            r = c.put_raw("/api/v1/blocks?start=256", live3)
            rep.check("C3 演练中覆盖区真实写入", r.status == 200, f"{r.status} {r.body[:160]}")
        finally:
            s3.stop()

        s3f = ServerProc(d3, port3, fault="end_before_commit")
        try:
            rep.check("C3 故障服务健康（恢复活动演练）", s3f.wait_health(), s3f.log_tail()[-800:])
            c = s3f.client()
            r = c.get("/api/v1/drills/active")
            rep.check("C3 故障实例已恢复活动演练", r.status == 200 and r.json()["drill"]["id"] == did3,
                      f"{r.status} {r.body[:200]}")
            r = c.request("DELETE", "/api/v1/drills/active", timeout=10)
            rep.check("C3 结束途中强停请求中断", r.status == 0, f"status={r.status} err={r.error}")
            code = s3f.wait_exit(20)
            rep.check("C3 进程确被 SIGKILL(-9)", code == -9, f"exit={code}")
        finally:
            if s3f.proc.poll() is None:
                s3f.stop()

        s3n = ServerProc(d3, port3)
        try:
            rep.check("C3 重启服务健康", s3n.wait_health(), s3n.log_tail()[-1200:])
            c = s3n.client()
            r = c.get("/api/v1/drills/active")
            rep.check("C3 重启后仍是完整活动演练（结束前态）",
                      r.status == 200 and r.json()["drill"]["id"] == did3, r.body[:240])
            r = c.get("/api/v1/blocks?start=256&count=2")
            rep.check("C3 区间读仍为完整样例", r.body == sample3, f"equal={r.body == sample3}")
            with open(d3 / "volume.img", "rb") as f:
                f.seek(256 * BLOCK)
                on_disk = f.read(2 * BLOCK)
            rep.check("C3 覆盖区真实写入仍在原卷", on_disk == live3, "")
        finally:
            s3n.stop()

        # -------------------------------------------- C4 结束后强停 -> 已结束
        rep.section("崩溃 C4：结束演练提交点之后 SIGKILL -> 完整结束态")
        d4 = tmp_root / "c4-end-after"
        port4 = free_port()
        s4 = ServerProc(d4, port4)
        try:
            rep.check("C4 初始服务健康", s4.wait_health(), s4.log_tail()[-800:])
            c = s4.client()
            sample4 = range_pattern(b"C4-SAMPLE", 256, 2)
            r = c.post_raw("/api/v1/drills?start_block=256", sample4)
            rep.check("C4 开启演练", r.status == 201, f"{r.status} {r.body[:200]}")
            live4 = range_pattern(b"C4-REAL-LATEST", 256, 2)
            r = c.put_raw("/api/v1/blocks?start=256", live4)
            rep.check("C4 演练中覆盖区最新真实写入", r.status == 200, f"{r.status} {r.body[:160]}")
        finally:
            s4.stop()

        s4f = ServerProc(d4, port4, fault="end_after_commit")
        try:
            rep.check("C4 故障服务健康", s4f.wait_health(), s4f.log_tail()[-800:])
            c = s4f.client()
            r = c.request("DELETE", "/api/v1/drills/active", timeout=10)
            rep.check("C4 结束提交后强停请求中断", r.status == 0, f"status={r.status} err={r.error}")
            code = s4f.wait_exit(20)
            rep.check("C4 进程确被 SIGKILL(-9)", code == -9, f"exit={code}")
        finally:
            if s4f.proc.poll() is None:
                s4f.stop()

        s4n = ServerProc(d4, port4)
        try:
            rep.check("C4 重启服务健康", s4n.wait_health(), s4n.log_tail()[-1200:])
            c = s4n.client()
            r = c.get("/api/v1/disk")
            rep.check("C4 重启后为完整结束态（无活动演练）",
                      r.status == 200 and r.json()["active_drill"] is None, r.body[:240])
            r = c.get("/api/v1/blocks?start=256&count=2")
            rep.check("C4 重启后立即读到最新已确认真实数据", r.body == live4,
                      f"equal_live={r.body == live4} equal_sample={r.body == sample4}")
            r = c.get("/api/v1/drill/usage")
            rep.check("C4 演练额外字节归零", r.json()["usage"]["extra_bytes"] == 0, r.body[:200])
            dirs = [p.name for p in (d4 / "drills").iterdir()] if (d4 / "drills").is_dir() else []
            rep.check("C4 残留演练目录已回收", dirs == [], f"dirs={dirs}")
        finally:
            s4n.stop()

    finally:
        print(f"\n[selftest] 保留临时目录供排查: {tmp_root}")


def main() -> int:
    parser = argparse.ArgumentParser(description="blockstore 验收自测")
    parser.add_argument("--base-url", help="对已运行的服务跑语义套件（不做崩溃注入）")
    args = parser.parse_args()

    rep = Report()
    if args.base_url:
        client = Client(args.base_url)
        if not wait_health(client):
            print(f"服务未就绪: {args.base_url}")
            return 2
        run_api_suite(client, rep, fs_root=None)
    else:
        tmp = Path(tempfile.mkdtemp(prefix="blockstore-selftest-main-"))
        print(f"[selftest] 主语义套件数据目录: {tmp}")
        port = free_port()
        srv = ServerProc(tmp / "main", port, disk_mib=8)
        try:
            if not srv.wait_health():
                print("主服务启动失败，日志尾部：")
                print(srv.log_tail())
                return 2
            run_api_suite(srv.client(), rep, fs_root=tmp / "main")
        finally:
            srv.stop()
        run_persistence_and_crash(rep)

    print("\n" + "=" * 60)
    print(f"结果: {rep.passed} 通过, {rep.failed} 失败")
    if rep.failures:
        print("\n失败项:")
        for name, detail in rep.failures:
            print(f" - {name}: {detail[:300]}")
        return 1
    print("全部验收场景通过 ✅")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
