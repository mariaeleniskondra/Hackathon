# ---- Stage 1: backend npm dependencies (production only) ----
FROM node:22-bookworm-slim AS node-deps

WORKDIR /app/backend
COPY backend/package.json backend/package-lock.json ./
RUN npm ci --omit=dev

# ---- Stage 2: runtime with Node.js 22 + Python 3.10 + Java 17 ----
FROM python:3.10-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk \
    NODE_ENV=production \
    PORT=5000 \
    PYTHON_BIN=python3 \
    ML_PYTHON=python3

# Java 17 for Spark; procps because Spark's scripts call `ps`.
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && \
    ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" "$JAVA_HOME" && \
    rm -rf /var/lib/apt/lists/*

# Node.js 22
COPY --from=node-deps /usr/local/bin/node /usr/local/bin/node
COPY --from=node-deps /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm

WORKDIR /app

COPY spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

COPY --from=node-deps /app/backend/node_modules ./backend/node_modules
COPY backend/ ./backend/
COPY connectors/ ./connectors/
COPY spark/ ./spark/
COPY datasets/ ./datasets/
COPY mock_sources/ ./mock_sources/
COPY database/ ./database/

RUN mkdir -p /app/datasets/export /app/logs/ml

WORKDIR /app/backend
EXPOSE 5000

CMD ["node", "server.js"]
