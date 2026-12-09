"""测量盘块存储服务（4 KiB 块）与演练样例覆盖层。

模块组成：
- config:  环境变量配置
- fsutil:  fsync / 原子替换 / 定长读写等崩溃安全工具
- store:   BlockStore —— 原卷、演练覆盖层、原子状态提交与恢复、字节计量
- server:  纯标准库 HTTP API 与入口
"""

__version__ = "1.0.0"
BLOCK_SIZE = 4096
