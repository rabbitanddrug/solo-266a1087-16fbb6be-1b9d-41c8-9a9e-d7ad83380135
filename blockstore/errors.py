"""API 层与存储层共用的错误类型。"""
from __future__ import annotations


class APIError(Exception):
    """可直接映射为 HTTP 响应的业务错误。"""

    def __init__(self, status: int, code: str, message: str, details: object | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details

    def to_dict(self) -> dict:
        body = {"error": {"code": self.code, "message": self.message}}
        if self.details is not None:
            body["error"]["details"] = self.details
        return body
