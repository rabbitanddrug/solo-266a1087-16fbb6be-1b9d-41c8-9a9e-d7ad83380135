FROM python:3.12-slim

# 纯标准库实现，无需 pip 安装任何依赖，构建快、攻击面小。
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    BLOCKSTORE_DATA_DIR=/data \
    BLOCKSTORE_HOST=0.0.0.0 \
    BLOCKSTORE_PORT=8080

WORKDIR /srv
COPY blockstore /srv/blockstore
COPY scripts /srv/scripts

EXPOSE 8080

# 容器级健康检查（compose 中也会声明）；python 镜像自带解释器。
HEALTHCHECK --interval=5s --timeout=5s --start-period=4s --retries=20 \
    CMD python -c "import urllib.request; r=urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=4); raise SystemExit(0 if r.status==200 else 1)"

CMD ["python", "-m", "blockstore"]
