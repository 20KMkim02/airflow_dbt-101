FROM apache/airflow:slim-3.2.1-python3.14

# uv — Rust-based installer, faster than pip (experimental per Airflow docs)
COPY --from=ghcr.io/astral-sh/uv:0.11.8 /uv /usr/local/bin/uv

# Make include/ importable from DAGs: "from include.utils.x import y"
ENV PYTHONPATH=/opt/airflow

# Network ช้า/ไม่เสถียร: เพิ่ม timeout + retry ให้ uv, ลดจำนวน download พร้อมกัน
# UV_LINK_MODE=copy เพราะ cache mount อยู่คนละ filesystem กับ site-packages
ENV UV_HTTP_TIMEOUT=300 \
    UV_HTTP_RETRIES=10 \
    UV_CONCURRENT_DOWNLOADS=4 \
    UV_LINK_MODE=copy

COPY --chown=airflow:root pyproject.toml /opt/airflow/pyproject.toml

# Install into the system Python as root.
# uv reads [project].dependencies from pyproject.toml directly.
# Exact version pins in pyproject.toml are the source of truth;
# no constraints file is used so that 2026-stack packages (e.g. pandas 3.x)
# are not blocked by older Airflow constraint files.
# USER root
# RUN uv pip install \
#         --system \
#         --no-cache \
#         -r /opt/airflow/pyproject.toml

# USER airflow

# cache mount: ไฟล์ที่โหลดสำเร็จแล้วถูกเก็บไว้ build รอบหน้าไม่ต้องโหลดใหม่ (ไม่ติดไปใน image)
RUN --mount=type=cache,target=/home/airflow/.cache/uv,uid=50000 \
    uv pip install \
        --python /home/airflow/.local/bin/python \
        -r /opt/airflow/pyproject.toml

# dbt อยู่ใน venv แยก: dependency ไม่ชนกับ Airflow
RUN --mount=type=cache,target=/home/airflow/.cache/uv,uid=50000 \
    uv venv /home/airflow/dbt_venv --python 3.14 \
 && uv pip install --python /home/airflow/dbt_venv/bin/python \
      "dbt-core==1.12.6" "dbt-postgres==1.11.0" \
 && ln -s /home/airflow/dbt_venv/bin/dbt /home/airflow/.local/bin/dbt
