"""Job 1 — Kafka -> Bronze (Delta Lake).

Lê TODOS os tópicos do projeto (``subscribePattern``) com Spark Structured
Streaming e grava os eventos brutos, sem transformação de negócio, em uma
única tabela Delta particionada por tópico e data de ingestão.

Por que um bronze "cru"?
* reprocessamento: qualquer camada acima pode ser reconstruída a partir dele,
  mesmo após o fim da retenção do Kafka;
* auditoria: guarda partição/offset/timestamp originais de cada mensagem;
* desacoplamento: o parsing (que pode falhar com mudanças de contrato) fica
  nos jobs silver/gold.

Garantia: exactly-once na escrita (checkpoint de offsets + commit atômico Delta).

Uma segunda query (``silver_quarentena``) lê o próprio bronze em streaming e
valida cada mensagem contra o contrato do tópico; as inválidas vão para
``silver/_quarentena`` com o motivo (ver ``common/quarentena.py``).
"""

from __future__ import annotations

import logging

from pyspark.sql import functions as F

from common.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_MAX_OFFSETS_POR_TRIGGER,
    KAFKA_TOPIC_PATTERN,
    TRIGGER_BRONZE,
    Tabelas,
    checkpoint,
)
from common.io_delta import aguardar_queries, aguardar_tabela, iniciar_foreach_batch, ler_stream_bronze
from common.quarentena import identificar_invalidos
from common.sessao import criar_spark

log = logging.getLogger("stream_bronze")


def main() -> None:
    spark = criar_spark("stream-bronze")

    eventos_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribePattern", KAFKA_TOPIC_PATTERN)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", KAFKA_MAX_OFFSETS_POR_TRIGGER)
        # Tópicos com retenção curta podem ter offsets expirados após paradas
        # longas; nesse caso seguimos a partir do offset disponível.
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze = eventos_kafka.select(
        F.col("topic").alias("topico"),
        F.col("partition").alias("kafka_particao"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("chave"),
        F.col("value").cast("string").alias("valor"),
        F.current_timestamp().alias("dt_ingestao"),
    ).withColumn("data_ingestao", F.to_date("dt_ingestao"))

    (
        bronze.writeStream.format("delta")
        .queryName("bronze_eventos_kafka")
        .outputMode("append")
        .partitionBy("topico", "data_ingestao")
        .option("checkpointLocation", checkpoint("bronze_eventos_kafka"))
        .trigger(processingTime=TRIGGER_BRONZE)
        .start(Tabelas.BRONZE_EVENTOS)
    )
    log.info("streaming Kafka(%s) -> %s iniciado", KAFKA_TOPIC_PATTERN, Tabelas.BRONZE_EVENTOS)

    # Validação de contrato: mensagens inválidas vão para a quarentena (silver/_quarentena)
    aguardar_tabela(spark, Tabelas.BRONZE_EVENTOS)

    def quarentenar(lote, _batch_id):
        invalidos = identificar_invalidos(lote)
        if not invalidos.isEmpty():
            invalidos.write.format("delta").mode("append").partitionBy("topico").save(Tabelas.SILVER_QUARENTENA)
            log.warning("%s mensagens enviadas para a quarentena", invalidos.count())

    iniciar_foreach_batch(ler_stream_bronze(spark), "silver_quarentena", quarentenar, TRIGGER_BRONZE)
    aguardar_queries(spark)


if __name__ == "__main__":
    main()
