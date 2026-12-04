FROM python:3.12-slim
WORKDIR /opt/polymarketq
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/opt/polymarketq DATA_DIR=/app/data
RUN apt-get update \
    && apt-get install -y --no-install-recommends fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 10001 app \
    && useradd -m -u 10001 -g app app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY docker_boot.py ./docker_boot.py
RUN mkdir -p /app/data && chown app:app /app/data
WORKDIR /app
# Bothost mounts /app/data. For standalone Docker, mount it explicitly.
# The wrapper hands over the process to the bot with UID/GID 10001.
CMD ["python", "-I", "-B", "/opt/polymarketq/docker_boot.py"]
