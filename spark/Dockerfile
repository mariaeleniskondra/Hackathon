FROM python:3.10-slim-bookworm

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    procps && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY spark/requirements.txt ./requirements.txt

RUN pip install --no-cache-dir -r requirements.txt

COPY spark/*.py ./spark/
COPY connectors/ ./connectors/
COPY tests/fixtures/ ./tests/fixtures/
COPY datasets/taxonomy.json ./datasets/taxonomy.json

CMD ["python", "spark/spark_config.py"]