FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY inventory/ ./inventory/
RUN pip install --no-cache-dir .
USER 10001:10001
ENV PYTHONDONTWRITEBYTECODE=1 METRICS_HOST=0.0.0.0
CMD ["python","-m","inventory.consumer","--batch-size","32","--metrics-port","9108","--quiet"]
