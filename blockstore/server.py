"""纯标准库 HTTP API：4 KiB 块读写 + 演练管理 + 字节计量。

设计要点：
- 块读写同时支持原始二进制（curl --data-binary / requests content）与
  JSON+base64（``{"start_block":0,"data_b64":...}``，或 ``?format=json``、
  ``Accept: application/json``）。
- 路径同时挂载在 ``/api/v1``、``/api`` 与根前缀下，降低对接成本。
- 所有响应带 Content-Length，HTTP/1.1 下可安全 keep-alive。
"""
from __future__ import annotations

import base64
import binascii
import json
import re
import sys
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from . import BLOCK_SIZE, __version__
from .config import Config
from .errors import APIError
from .store import BlockStore


# ---------------------------------------------------------------- payloads
def decode_payload(obj: dict) -> bytes:
    """从 JSON 请求体中提取块数据，支持 data_b64 / data_base64 / data_hex。"""
    if "data_b64" in obj or "data_base64" in obj:
        raw = obj.get("data_b64", obj.get("data_base64"))
        if not isinstance(raw, str):
            raise APIError(400, "invalid_payload", "data_b64 必须是字符串")
        try:
            return base64.b64decode(raw, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise APIError(400, "invalid_base64", f"data_b64 不是合法 base64：{exc}") from exc
    if "data_hex" in obj:
        raw = obj["data_hex"]
        if not isinstance(raw, str):
            raise APIError(400, "invalid_payload", "data_hex 必须是字符串")
        try:
            return bytes.fromhex(raw)
        except ValueError as exc:
            raise APIError(400, "invalid_hex", f"data_hex 不是合法十六进制：{exc}") from exc
    if "blocks_b64" in obj:
        parts = obj["blocks_b64"]
        if not isinstance(parts, list) or not all(isinstance(x, str) for x in parts):
            raise APIError(400, "invalid_payload", "blocks_b64 必须是 base64 字符串数组")
        try:
            return b"".join(base64.b64decode(x, validate=True) for x in parts)
        except (binascii.Error, ValueError) as exc:
            raise APIError(400, "invalid_base64", f"blocks_b64 含非法 base64：{exc}") from exc
    raise APIError(
        400,
        "missing_payload",
        "JSON 请求需要 data_b64 / data_base64 / data_hex / blocks_b64 之一；"
        "或直接使用 application/octet-stream 原始块体并在查询参数给 start_block",
    )


_UNSET = object()


def qint(q: dict[str, str], name: str, default: object = _UNSET, required: bool = False) -> int:
    raw = q.get(name)
    if raw is None or raw == "":
        if required or default is _UNSET:
            raise APIError(400, "missing_parameter", f"缺少查询参数 {name}")
        return int(default)  # type: ignore[arg-type]
    try:
        return int(raw)
    except ValueError as exc:
        raise APIError(400, "invalid_parameter", f"参数 {name} 必须是整数，收到 {raw!r}") from exc


def qint_any(q: dict[str, str], names: tuple[str, ...], default: int) -> int:
    """按优先级取第一个出现的整数查询参数。"""
    for name in names:
        if q.get(name) not in (None, ""):
            return qint(q, name)
    return default


# ---------------------------------------------------------------- routing
def _expand(suffix: str) -> list[str]:
    """同一组路由同时挂在 /api/v1、/api 与根前缀。"""
    return [prefix + suffix for prefix in ("/api/v1", "/api", "")]


# (methods, compiled regex, handler name)；顺序即优先级。
ROUTE_TABLE: list[tuple[frozenset[str], re.Pattern[str], str]] = []


def add_route(methods: set[str] | frozenset[str], suffix: str, handler: str) -> None:
    for pattern in _expand(suffix):
        ROUTE_TABLE.append((frozenset(methods), re.compile("^" + pattern + r"$"), handler))


add_route({"GET"}, "/", "h_catalog")
add_route({"GET"}, "/api", "h_catalog")
add_route({"GET"}, "/api/v1", "h_catalog")

for _health_suffix in ("/healthz", "/health"):
    add_route({"GET"}, _health_suffix, "h_health")

add_route({"GET"}, "/disk", "h_disk")

# 块读写（集合与单块路径两种形式）。
add_route({"GET"}, "/blocks", "h_read_blocks")
add_route({"PUT", "POST"}, "/blocks", "h_write_blocks")
add_route({"GET"}, r"/blocks/(?P<start>\d+)", "h_read_blocks")
add_route({"PUT", "POST"}, r"/blocks/(?P<start>\d+)", "h_write_blocks")

# 演练（具体路径必须先于 /drills/<id> 注册）。
add_route({"POST"}, "/drills", "h_create_drill")
add_route({"GET"}, "/drills", "h_list_drills")
add_route({"GET"}, "/drills/active", "h_active_drill")
add_route({"DELETE", "POST"}, "/drills/active", "h_end_active")
add_route({"DELETE", "POST"}, "/drills/active/end", "h_end_active")
add_route({"GET"}, "/drills/usage", "h_usage")
add_route({"GET"}, "/drill/usage", "h_usage")
add_route({"GET"}, "/storage/usage", "h_usage")
add_route({"GET"}, "/usage", "h_usage")
add_route({"GET"}, "/metrics", "h_usage")
add_route({"POST"}, r"/drills/(?P<drill_id>[A-Za-z0-9._-]+)/end", "h_end_drill_by_id")
add_route({"GET"}, r"/drills/(?P<drill_id>[A-Za-z0-9._-]+)", "h_get_drill")


CATALOG = {
    "service": "measurement-block-store",
    "version": __version__,
    "block_size": BLOCK_SIZE,
    "description": (
        "按 4 KiB 块读写测量盘；提交连续样例块开启演练以临时替换区间读值，"
        "真实写入始终落原卷；支持崩溃原子切换与演练额外字节计量。"
    ),
    "endpoints": [
        {"method": "GET", "path": "/api/v1/disk", "desc": "盘面信息：块大小、总块数、活动演练"},
        {"method": "GET", "path": "/api/v1/blocks?start=0&count=16", "desc": "区间读（同一时点盘面）；默认返回原始字节，?format=json 或 Accept: application/json 返回 base64"},
        {"method": "PUT", "path": "/api/v1/blocks?start=0", "desc": "块写真实数据；请求体为 count*4096 原始字节，或 JSON {start_block,data_b64}"},
        {"method": "GET", "path": "/api/v1/blocks/{start}?count=N", "desc": "从指定块开始读 N 块"},
        {"method": "PUT", "path": "/api/v1/blocks/{start}", "desc": "从指定块开始写（体长度为块整数倍）"},
        {"method": "POST", "path": "/api/v1/drills?start_block=64", "desc": "提交连续样例块并开启演练；体为样例原始字节，或 JSON {start_block,data_b64,id?}"},
        {"method": "GET", "path": "/api/v1/drills/active", "desc": "查询当前活动演练（无则 404）"},
        {"method": "GET", "path": "/api/v1/drills", "desc": "演练列表"},
        {"method": "DELETE", "path": "/api/v1/drills/active", "desc": "结束演练，之后立即读到原卷最新真实数据（POST .../active/end 同义）"},
        {"method": "POST", "path": "/api/v1/drills/{id}/end", "desc": "按 id 结束演练"},
        {"method": "GET", "path": "/api/v1/drill/usage", "desc": "演练额外占用的数据文件字节数（extra_bytes 等）"},
        {"method": "GET", "path": "/healthz", "desc": "健康检查"},
    ],
    "notes": [
        "块号从 0 开始；区间为半开 [start_block, start_block+count)。",
        "演练期间覆盖区间的读值为提交的样例；采集端写入仍写入原卷并保留。",
        "所有确认的写操作在响应前 fsync；演练开/关通过 state.json 原子提交，强停重启只呈现完整前态或后态。",
    ],
}


class ApiHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: "BlockstoreHTTPServer"  # type: ignore[assignment]

    # 静默默认访问日志之外，保留标准日志格式（覆盖以立即 flush）。
    def log_message(self, fmt: str, *args: object) -> None:
        try:
            sys.stderr.write(
                f"[{self.log_date_time_string()}] {self.address_string()} {fmt % args}\n"
            )
            sys.stderr.flush()
        except Exception:
            pass

    # ------------------------------------------------------------ helpers
    def _common_headers(self) -> dict[str, str]:
        return {
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET,PUT,POST,DELETE,OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type,Accept,Idempotency-Key",
            "X-Content-Type-Options": "nosniff",
        }

    def _send(
        self,
        status: int,
        body: bytes,
        content_type: str,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for key, value in self._common_headers().items():
            self.send_header(key, value)
        if extra_headers:
            for key, value in extra_headers.items():
                self.send_header(key, str(value))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def send_json(self, status: int, obj: dict | list, extra_headers: dict[str, str] | None = None) -> None:
        body = json.dumps(obj, ensure_ascii=False, allow_nan=False).encode("utf-8")
        self._send(status, body, "application/json; charset=utf-8", extra_headers)

    def send_binary(
        self, status: int, data: bytes, extra_headers: dict[str, str] | None = None
    ) -> None:
        self._send(status, data, "application/octet-stream", extra_headers)

    def _read_body(self) -> bytes:
        config: Config = self.server.config
        te = self.headers.get("Transfer-Encoding", "") or ""
        if "chunked" in te.lower():
            return self._read_chunked(config.max_body_bytes)
        length_raw = self.headers.get("Content-Length")
        if length_raw is None:
            return b""
        try:
            length = int(length_raw)
        except ValueError as exc:
            raise APIError(400, "invalid_content_length", f"Content-Length 非法：{length_raw!r}") from exc
        if length < 0:
            raise APIError(400, "invalid_content_length", "Content-Length 不能为负")
        if length > config.max_body_bytes:
            raise APIError(
                413,
                "body_too_large",
                f"请求体 {length} 字节超过上限 {config.max_body_bytes}",
            )
        data = self.rfile.read(length)
        if len(data) != length:
            raise APIError(400, "truncated_body", "请求体读取不完整")
        return data

    def _read_chunked(self, max_bytes: int) -> bytes:
        chunks: list[bytes] = []
        total = 0
        while True:
            size_line = self.rfile.readline(65536)
            if not size_line:
                break
            size_text = size_line.split(b";", 1)[0].strip()
            try:
                size = int(size_text, 16)
            except ValueError as exc:
                raise APIError(400, "invalid_chunked", "chunked 编码的块长度非法") from exc
            if size == 0:
                # 读完尾部（trailer）直到空行。
                while self.rfile.readline(65536) not in (b"\r\n", b"\n", b""):
                    pass
                break
            if total + size > max_bytes:
                raise APIError(413, "body_too_large", "chunked 请求体超过上限")
            chunk = self.rfile.read(size)
            if len(chunk) != size:
                raise APIError(400, "truncated_chunk", "chunk 数据不完整")
            chunks.append(chunk)
            total += size
            self.rfile.read(2)  # 块尾 CRLF
        return b"".join(chunks)

    def _is_json_content(self, body: bytes) -> bool:
        ctype = (self.headers.get("Content-Type", "") or "").split(";", 1)[0].strip().lower()
        if ctype == "application/json":
            return True
        stripped = body.lstrip()
        return stripped[:1] in (b"{", b"[")

    # ------------------------------------------------------------ dispatch
    def do_OPTIONS(self) -> None:  # noqa: N802 (http.server 命名)
        self._send(204, b"", "text/plain; charset=utf-8")

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_PUT(self) -> None:  # noqa: N802
        self._dispatch("PUT")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    def _dispatch(self, method: str) -> None:
        try:
            parsed = urlsplit(self.path)
            path = parsed.path
            if len(path) > 1 and path.endswith("/"):
                path = path[:-1]
            query = {k: v[-1] for k, v in parse_qs(parsed.query, keep_blank_values=True).items()}

            pattern_match: re.Pattern[str] | None = None
            allowed: set[str] = set()
            chosen: tuple[str, dict[str, str]] | None = None
            for methods, rx, handler_name in ROUTE_TABLE:
                match = rx.match(path)
                if not match:
                    continue
                pattern_match = rx
                allowed.update(methods)
                if method in methods and chosen is None:
                    chosen = (handler_name, match.groupdict())

            if chosen is None:
                if pattern_match is not None:
                    self.send_json(
                        405,
                        {"error": {"code": "method_not_allowed",
                                   "message": f"路径 {path} 不支持 {method}",
                                   "allowed_methods": sorted(allowed)}},
                        extra_headers={"Allow": ", ".join(sorted(allowed))},
                    )
                else:
                    self.send_json(
                        404,
                        {"error": {"code": "not_found",
                                   "message": f"未知路径 {method} {path}",
                                   "catalog": "/api/v1"}},
                    )
                return

            handler_name, groups = chosen
            handler = getattr(self, handler_name)
            handler(q=query, **groups)
        except APIError as exc:
            try:
                self.send_json(exc.status, exc.to_dict())
            except (BrokenPipeError, ConnectionResetError):
                pass
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception:  # noqa: BLE001 - 顶层兜底，保证连接可诊断
            traceback.print_exc()
            try:
                self.send_json(
                    500,
                    {"error": {"code": "internal_error", "message": "服务器内部错误，详见服务日志"}},
                )
            except Exception:
                pass

    # ------------------------------------------------------------ handlers
    def h_catalog(self, q: dict[str, str]) -> None:
        info = self.server.store.disk_info()
        self.send_json(200, {**CATALOG, "disk": {
            "block_size": info["block_size"],
            "total_blocks": info["total_blocks"],
            "disk_size_bytes": info["disk_size_bytes"],
            "active_drill_id": info["active_drill"]["id"] if info["active_drill"] else None,
        }})

    def h_health(self, q: dict[str, str]) -> None:
        info = self.server.store.disk_info()
        self.send_json(200, {
            "status": "ok",
            "service": "measurement-block-store",
            "version": __version__,
            "block_size": BLOCK_SIZE,
            "total_blocks": info["total_blocks"],
            "active_drill_id": info["active_drill"]["id"] if info["active_drill"] else None,
        })

    def h_disk(self, q: dict[str, str]) -> None:
        self.send_json(200, self.server.store.disk_info())

    def h_read_blocks(self, q: dict[str, str], start: str | None = None) -> None:
        if start is not None:
            start_block = int(start)
        else:
            start_block = qint_any(q, ("start_block", "start"), 0)
        count = qint_any(q, ("count", "blocks", "n"), 1)

        data = self.server.store.read_blocks(start_block, count)
        digest = __import__("hashlib").sha256(data).hexdigest()
        fmt = (q.get("format") or q.get("encoding") or "").strip().lower()
        accept = (self.headers.get("Accept") or "").strip().lower()
        want_json = (
            fmt in ("json", "b64", "base64")
            or q.get("json") in ("1", "true", "yes")
            or (
                fmt not in ("raw", "binary")
                and "application/json" in accept
                and "application/octet-stream" not in accept
            )
        )
        base_headers = {
            "X-Block-Size": str(BLOCK_SIZE),
            "X-Start-Block": str(start_block),
            "X-Count": str(count),
            "X-Bytes": str(len(data)),
            "X-Content-SHA256": digest,
            "Cache-Control": "no-store",
        }
        if want_json:
            self.send_json(200, {
                "block_size": BLOCK_SIZE,
                "start_block": start_block,
                "count": count,
                "bytes": len(data),
                "sha256": digest,
                "encoding": "base64",
                "data_b64": base64.b64encode(data).decode("ascii"),
            }, extra_headers=base_headers)
        else:
            self.send_binary(200, data, extra_headers=base_headers)

    def h_write_blocks(self, q: dict[str, str], start: str | None = None) -> None:
        body = self._read_body()
        store: BlockStore = self.server.store
        if self._is_json_content(body):
            try:
                obj = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise APIError(400, "invalid_json", f"请求体不是合法 JSON：{exc}") from exc
            if not isinstance(obj, dict):
                raise APIError(400, "invalid_json", "JSON 请求体必须是对象")
            if start is not None:
                start_block = int(start)
            elif obj.get("start_block") is not None:
                start_block = int(obj["start_block"])
            elif obj.get("start") is not None:
                start_block = int(obj["start"])
            else:
                start_block = qint_any(q, ("start_block", "start"), 0)
            data = decode_payload(obj)
        else:
            if start is not None:
                start_block = int(start)
            else:
                start_block = qint_any(q, ("start_block", "start"), 0)
            data = body

        written = store.write_blocks(start_block, data)
        self.send_json(200, {
            "ok": True,
            "operation": "write_blocks",
            "start_block": start_block,
            "written_blocks": written,
            "bytes": len(data),
            "block_size": BLOCK_SIZE,
            "durable": True,
        })

    def h_create_drill(self, q: dict[str, str]) -> None:
        body = self._read_body()
        store = self.server.store
        drill_id: str | None = q.get("id") or q.get("drill_id")

        if self._is_json_content(body):
            try:
                obj = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise APIError(400, "invalid_json", f"请求体不是合法 JSON：{exc}") from exc
            if not isinstance(obj, dict):
                raise APIError(400, "invalid_json", "JSON 请求体必须是对象")
            if obj.get("start_block") is not None:
                start_block = int(obj["start_block"])
            elif obj.get("start") is not None:
                start_block = int(obj["start"])
            else:
                start_block = qint_any(q, ("start_block", "start"), 0)
            sample = decode_payload(obj)
            drill_id = str(obj.get("id") or obj.get("drill_id") or drill_id or "") or None
        else:
            # 未显式给起点时默认从块 0 开始；空体由 store 校验为 400。
            start_block = qint_any(q, ("start_block", "start"), 0)
            sample = body

        if drill_id is not None and not drill_id:
            drill_id = None
        drill = store.start_drill(start_block, sample, drill_id=drill_id)
        self.send_json(201, {
            "ok": True,
            "operation": "start_drill",
            "drill": drill.public(),
            "message": "演练已开启：该区间读值临时替换为样例；采集端真实写入仍落原卷并保留。",
        })

    def h_list_drills(self, q: dict[str, str]) -> None:
        active = self.server.store.get_active()
        self.send_json(200, {
            "active": active.public() if active is not None else None,
            "drills": [active.public()] if active is not None else [],
        })

    def h_active_drill(self, q: dict[str, str]) -> None:
        active = self.server.store.get_active()
        if active is None:
            raise APIError(404, "no_active_drill", "当前没有进行中的演练")
        self.send_json(200, {"ok": True, "drill": active.public()})

    def h_end_active(self, q: dict[str, str]) -> None:
        drill = self.server.store.end_drill()
        self.send_json(200, {
            "ok": True,
            "operation": "end_drill",
            "ended": drill.public() if drill is not None else None,
            "message": "演练已结束：区间读取立即恢复原卷最新已确认真实数据。"
            if drill is not None else "当前没有活动演练（幂等返回）。",
            "disk": self.server.store.disk_info(),
        })

    def h_end_drill_by_id(self, q: dict[str, str], drill_id: str) -> None:
        drill = self.server.store.end_drill(drill_id=drill_id)
        self.send_json(200, {
            "ok": True,
            "operation": "end_drill",
            "ended": drill.public() if drill is not None else None,
        })

    def h_get_drill(self, q: dict[str, str], drill_id: str) -> None:
        active = self.server.store.get_active()
        if active is not None and active.id == drill_id:
            self.send_json(200, {"ok": True, "drill": active.public()})
            return
        raise APIError(404, "drill_not_found", f"未找到演练 {drill_id}（已结束的演练数据已清理）")

    def h_usage(self, q: dict[str, str]) -> None:
        self.send_json(200, {"ok": True, "usage": self.server.store.drill_usage()})


class BlockstoreHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_class: type[ApiHandler],
        store: BlockStore,
        config: Config,
    ):
        super().__init__(server_address, handler_class)
        self.store = store
        self.config = config


def build_server(config: Config) -> tuple[BlockstoreHTTPServer, BlockStore]:
    store = BlockStore(config)
    store.open()
    httpd = BlockstoreHTTPServer((config.host, config.port), ApiHandler, store, config)
    return httpd, store


def main() -> int:
    config = Config.from_env()
    httpd, store = build_server(config)
    host, port = httpd.server_address[:2]
    print(
        f"[blockstore] 测量盘块存储已启动: http://{host}:{port} "
        f"(data_dir={config.data_dir}, block_size={BLOCK_SIZE}, "
        f"total_blocks={store.total_blocks}, disk_bytes={store.disk_size_bytes})",
        flush=True,
    )
    print(f"[blockstore] API 目录: http://{host}:{port}/api/v1  健康检查: /healthz", flush=True)
    if config.fault_point:
        print(f"[blockstore] 警告: 故障注入点已启用 BLOCKSTORE_FAULT_POINT={config.fault_point}", flush=True)
    try:
        httpd.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        print("\n[blockstore] 收到中断，正在关闭…", flush=True)
    finally:
        httpd.server_close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
