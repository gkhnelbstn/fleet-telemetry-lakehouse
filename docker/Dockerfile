# One image for Airflow and for running the pipeline by hand.
# Airflow keeps its own Python environment; the pipeline (PySpark, Delta) lives in a separate
# uv virtualenv at /opt/lakehouse/.venv, and dbt v2 (a Rust binary) is its own uv tool, so
# none of their dependencies collide.
FROM apache/airflow:3.4.0-python3.12

ARG TARGETARCH
USER root
# The hardened base image ships without `which` (the Java install scripts need it) and
# without per-certificate files, so the JVM trust store is built here from the CA bundle.
# Without it every HTTPS download from Maven fails.
RUN printf '#!/bin/sh\nfor c in "$@"; do command -v "$c" || exit 1; done\n' > /usr/bin/which \
 && chmod +x /usr/bin/which \
 && apt-get update \
 && apt-get install -y --no-install-recommends openjdk-21-jre-headless ca-certificates-java procps \
 && cd /tmp \
 && awk '/BEGIN CERT/{n++} {print > ("ca" n ".pem")}' /etc/ssl/certs/ca-certificates.crt \
 && for f in ca*.pem; do \
      /usr/lib/jvm/java-21-openjdk-${TARGETARCH}/bin/keytool \
        -J-Dkeystore.pkcs12.certProtectionAlgorithm=NONE -J-Dkeystore.pkcs12.macAlgorithm=NONE \
        -importcert -noprompt -alias "$f" \
        -file "$f" -keystore /etc/ssl/certs/java/cacerts -storetype pkcs12 -storepass changeit \
        > /dev/null; \
    done \
 && rm -f ca*.pem && chmod 644 /etc/ssl/certs/java/cacerts \
 && test -s /etc/ssl/certs/java/cacerts \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/lakehouse/data && chown -R airflow:root /opt/lakehouse
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-${TARGETARCH}

USER airflow
WORKDIR /opt/lakehouse
ENV UV_NO_CACHE=1 \
    UV_PYTHON=/usr/python/bin/python3.12 \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1

# dbt v2: the Rust-based engine. Pinned; `dbt-oss` is the Apache-2.0 build of the same engine.
ARG DBT_VERSION=2.0.17
RUN uv tool install "dbt==${DBT_VERSION}" && dbt --version

# Dependencies first, so code changes do not reinstall Spark.
COPY --chown=airflow:root pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

COPY --chown=airflow:root src ./src
COPY --chown=airflow:root dbt ./dbt
# The recorded HSL sample (3.7 MB), so `run-all --fixture` works from the image alone.
COPY --chown=airflow:root tests/fixtures ./tests/fixtures
RUN uv sync --frozen --no-dev

# Download the Delta, Kafka and S3A jars once, at build time, into the image's Ivy cache.
RUN LAKEHOUSE_ROOT=s3a://warmup S3_ENDPOINT=http://localhost:1 \
    /opt/lakehouse/.venv/bin/python -m fleet_lakehouse.spark

# Owned by airflow, so a named volume mounted here (compose) is writable.
RUN mkdir -p /opt/lakehouse/metastore

ENV LAKEHOUSE_BIN=/opt/lakehouse/.venv/bin
