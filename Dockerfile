FROM python:3.12-slim
WORKDIR /opt/polymarketq
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/opt/polymarketq DATA_DIR=/app/data
RUN apt-get update \
    && apt-get install -y --no-install-recommends fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m -u 10001 app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
RUN mkdir -p /app/data && chown app:app /app/data
WORKDIR /app
USER app
# Bothost mounts /app/data. For standalone Docker, mount it explicitly.
CMD ["python", "-m", "app.main"]
