FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS base
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
FROM base AS dagster
COPY dagster.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
FROM base AS prefect
COPY prefect.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
FROM base AS rustflow
COPY rustflow-0.6.6-cp311-abi3-manylinux_2_28_x86_64.whl /tmp/
COPY rustflow-v0.6.6-x86_64-unknown-linux-gnu.tar.gz /tmp/
RUN tar -xzf /tmp/rustflow-*.tar.gz -C /usr/local/bin rustflow && rustflow version && pip install --no-deps --no-index /tmp/*.whl
