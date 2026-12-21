# The lab image with DuckDB added, for duckdb_promo_report.py. Building it downloads
# DuckDB once; a run then needs no network. docker-compose.yml passes in the lab image.
ARG LAB_IMAGE=quay.io/jupyter/pyspark-notebook:2026-07-13
FROM ${LAB_IMAGE}

COPY requirements.txt /tmp/baseline-requirements.txt
RUN pip install --no-cache-dir --requirement /tmp/baseline-requirements.txt && \
    fix-permissions "${CONDA_DIR}" && \
    fix-permissions "/home/${NB_USER}"
