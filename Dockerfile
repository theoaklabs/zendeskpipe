FROM python:3.12-slim

LABEL org.opencontainers.image.source="https://github.com/theoaklabs/zendeskpipe" \
      org.opencontainers.image.url="https://www.theoaklabs.com/zendeskpipe" \
      org.opencontainers.image.vendor="Oak Labs LLC" \
      org.opencontainers.image.description="Zero-egress Customer-VPC Docker runner syncing Zendesk Support & SLA data into Postgres, Parquet, S3/R2, BigQuery, and Snowflake." \
      org.opencontainers.image.licenses="LicenseRef-OakLabs-Source-Available"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY sql ./sql

RUN pip install --no-cache-dir ".[bigquery,snowflake]" \
    && rm -rf /app/build /app/src/*.egg-info \
    && groupadd --system zendeskpipe \
    && useradd --system --gid zendeskpipe --create-home --shell /bin/sh zendeskpipe \
    && mkdir -p /data \
    && chown -R zendeskpipe:zendeskpipe /app /data

USER zendeskpipe
WORKDIR /data

ENTRYPOINT ["zendeskpipe"]
CMD ["--help"]
