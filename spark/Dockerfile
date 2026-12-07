# =============================================================================
# Imagem Spark 3.5.3 (oficial Apache) + conectores pré-instalados:
#   - Kafka (spark-sql-kafka-0-10)  -> leitura de tópicos no Structured Streaming
#   - Delta Lake 3.2.1              -> tabelas ACID, MERGE (SCD2), time travel
#   - PostgreSQL JDBC               -> publicação da camada gold para BI
# Os JARs são baixados na construção da imagem para que a execução não dependa
# do Ivy/Maven em tempo de execução (inicialização mais rápida e reprodutível).
# =============================================================================
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

ARG SCALA_BINARY=2.12
ARG SPARK_VERSION=3.5.3
ARG DELTA_VERSION=3.2.1
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG POSTGRES_JDBC_VERSION=42.7.4
ARG MAVEN=https://repo1.maven.org/maven2

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl python3-pip tzdata \
 && rm -rf /var/lib/apt/lists/*

RUN set -eux; cd /opt/spark/jars; \
    for url in \
      "${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "${MAVEN}/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
      "${MAVEN}/io/delta/delta-spark_${SCALA_BINARY}/${DELTA_VERSION}/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar" \
      "${MAVEN}/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
      "${MAVEN}/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
    ; do curl -fsSLO "$url"; done

# API Python do Delta (sem dependências: o PySpark já vem com a imagem)
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir --no-deps delta-spark==${DELTA_VERSION} \
 && pip3 install --no-cache-dir -r /tmp/requirements.txt

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY conf/log4j2.properties   /opt/spark/conf/log4j2.properties
COPY bin/ /opt/etl/bin/

# Normaliza finais de linha (proteção para clones no Windows) e permissões.
# /opt/lakehouse é criado com dono spark(185) para que o volume nomeado herde
# essas permissões na primeira montagem.
RUN sed -i 's/\r$//' /opt/etl/bin/*.sh \
 && chmod +x /opt/etl/bin/*.sh \
 && mkdir -p /opt/lakehouse \
 && chown -R 185:185 /opt/lakehouse

ENV PYSPARK_PYTHON=python3 \
    TZ=UTC

USER 185
WORKDIR /opt/spark
