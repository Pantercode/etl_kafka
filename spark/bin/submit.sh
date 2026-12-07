#!/usr/bin/env bash
# =============================================================================
# Wrapper do spark-submit usado por todas as aplicações PySpark do projeto.
#
# Modo client: o driver roda neste container e os executores no spark-worker.
# Por isso o driver precisa anunciar um hostname resolvível na rede Docker
# (o hostname do container = nome do serviço no docker-compose).
#
# Variáveis opcionais:
#   SPARK_APP_CORES        núcleos máximos da aplicação no cluster (padrão 1)
#   SPARK_EXECUTOR_MEMORY  memória do executor (padrão 768m)
#   SPARK_DRIVER_MEMORY    memória do driver (padrão 768m)
# =============================================================================
set -euo pipefail

APP="$1"; shift
NOME="$(basename "$APP" .py)"

echo "[submit] iniciando ${NOME} em ${SPARK_MASTER_URL:-spark://spark-master:7077}"

exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --name "${NOME}" \
  --conf "spark.driver.host=$(hostname)" \
  --conf "spark.driver.bindAddress=0.0.0.0" \
  --conf "spark.cores.max=${SPARK_APP_CORES:-1}" \
  --conf "spark.executor.cores=${SPARK_APP_CORES:-1}" \
  --conf "spark.executor.memory=${SPARK_EXECUTOR_MEMORY:-768m}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-768m}" \
  "$APP" "$@"
