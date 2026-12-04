# Dockerfile — Pipeline ONS, Carga de Energia Verificada
# Imagem com Java 17 + Python 3.12, para rodar o motor PySpark.
# Uso: docker build -t pipeline-ons . && docker compose up
FROM eclipse-temurin:17-jre

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    JAVA_HOME=/opt/java/openjdk

RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-pip python3-venv curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip3 install --break-system-packages -r requirements.txt

COPY src/ ./src/
COPY data/sample/ ./data/sample/
COPY Makefile .

# O lakehouse (data_lake/) e o estado (state/) são volumes — não vão para a imagem.
VOLUME ["/app/data_lake", "/app/state"]

CMD ["python3", "-m", "src.run_pipeline", "--engine", "pandas", "--sample"]
