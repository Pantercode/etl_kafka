# =============================================================================
# Imagem única para todos os produtores Kafka.
# O produtor executado é escolhido pelo argumento do comando:
#   python -m etl_producers <referencias|macro|cambio|cripto_rest|cripto_ws>
# =============================================================================
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app/src \
    CONFIG_DIR=/app/config

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ src/
COPY tests/ tests/
COPY config/ config/

RUN useradd --uid 10001 --create-home produtor
USER produtor

ENTRYPOINT ["python", "-m", "etl_producers"]
