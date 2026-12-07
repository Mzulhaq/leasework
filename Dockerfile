FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements-runtime.lock ./
RUN python -m pip install --no-cache-dir -r requirements-runtime.lock
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY scripts ./scripts
RUN python -m pip install --no-cache-dir --no-deps . && \
    mkdir /data && chown 10001:10001 /data
ENV LEASEWORK_DATABASE=/data/leasework.db
USER 10001:10001
CMD ["python", "scripts/demo.py"]
