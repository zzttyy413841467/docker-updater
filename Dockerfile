FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UPDATER_DATA_DIR=/data \
    UPDATER_HOST=0.0.0.0 \
    UPDATER_PORT=8099 \
    TZ=Asia/Shanghai

WORKDIR /app

COPY app ./app
COPY docker-updater ./docker-updater
RUN chmod +x /app/docker-updater && mkdir -p /data

VOLUME ["/data"]
EXPOSE 8099

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8099/api/health', timeout=3)" || exit 1

CMD ["python3", "/app/docker-updater", "serve"]
