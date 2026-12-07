"""Operações de leitura/escrita Delta Lake reutilizadas pelos jobs.

Principais padrões implementados:

* ``parse_topico``     — bronze (JSON string) -> colunas tipadas;
* ``ultimo_por_chave`` — deduplicação "último evento vence" via Window;
* ``upsert``           — MERGE idempotente (insert + update condicional);
* ``inserir_novos``    — MERGE insert-only com *partition pruning* (fatos de
  alto volume, garante idempotência sem reescrever arquivos);
* ``ler_stream_bronze``/``iniciar_foreach_batch`` — fábrica de queries.
"""

from __future__ import annotations

import logging
import time
from typing import Callable, Iterable, Sequence

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StructType

from common.config import Tabelas, checkpoint

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Existência / espera de tabelas
# ---------------------------------------------------------------------------
def tabela_existe(spark: SparkSession, caminho: str) -> bool:
    """Verifica se há um commit Delta no caminho consultando o ``_delta_log``.

    ``DeltaTable.isDeltaTable`` não serve para processos de longa duração: o
    Delta mantém em cache o ``DeltaLog`` de um caminho ainda vazio e continua
    respondendo ``False`` depois que outro processo cria a tabela. A consulta
    direta ao sistema de arquivos (Hadoop FS: local, S3, ADLS...) não tem cache.
    """
    jvm = spark.sparkContext._jvm
    log_dir = jvm.org.apache.hadoop.fs.Path(f"{caminho}/_delta_log")
    fs = log_dir.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(log_dir):
        return False
    commits = fs.globStatus(jvm.org.apache.hadoop.fs.Path(f"{caminho}/_delta_log/*.json"))
    return commits is not None and len(commits) > 0


def ler_tabela(spark: SparkSession, caminho: str) -> DataFrame:
    return spark.read.format("delta").load(caminho)


def aguardar_tabela(spark: SparkSession, caminho: str, intervalo: int = 10) -> None:
    """Bloqueia até a tabela existir (ex.: gold aguardando a primeira carga bronze)."""
    while not tabela_existe(spark, caminho):
        log.info("aguardando a tabela %s ser criada...", caminho)
        time.sleep(intervalo)


# ---------------------------------------------------------------------------
# Parsing e deduplicação
# ---------------------------------------------------------------------------
def parse_topico(
    df: DataFrame,
    topico: str,
    esquema: StructType,
    colunas_timestamp: Iterable[str] = ("evento_ts",),
    colunas_data: Iterable[str] = (),
) -> DataFrame:
    """Filtra um tópico do bronze e converte o JSON em colunas tipadas.

    Funciona tanto em DataFrames estáticos quanto em streaming. Mensagens que
    não respeitam o contrato resultam em linhas com campos nulos, que são
    descartadas aqui (e contabilizadas pelas checagens de qualidade).
    """
    parsed = (
        df.filter(F.col("topico") == topico)
        .select(F.from_json(F.col("valor"), esquema).alias("d"),
                F.col("kafka_timestamp"))
        .select("d.*", "kafka_timestamp")
    )
    for coluna in colunas_timestamp:
        parsed = parsed.withColumn(coluna, F.col(coluna).cast("timestamp"))
    for coluna in colunas_data:
        parsed = parsed.withColumn(coluna, F.col(coluna).cast("date"))
    primeira = esquema.fieldNames()[0]
    return parsed.filter(F.col(primeira).isNotNull())


def ultimo_por_chave(df: DataFrame, chaves: Sequence[str], ordem: str = "evento_ts") -> DataFrame:
    """Mantém apenas o registro mais recente de cada chave (``row_number`` sobre Window)."""
    janela = Window.partitionBy(*chaves).orderBy(F.col(ordem).desc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(janela))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def sk_data(coluna: str | Column) -> Column:
    """Chave substituta da dim_tempo: data no formato inteiro yyyyMMdd."""
    col = F.col(coluna) if isinstance(coluna, str) else coluna
    return F.date_format(col, "yyyyMMdd").cast("int")


# ---------------------------------------------------------------------------
# Escrita
# ---------------------------------------------------------------------------
def _criar(df: DataFrame, caminho: str, particoes: Sequence[str] | None) -> None:
    escritor = df.write.format("delta").mode("append")
    if particoes:
        escritor = escritor.partitionBy(*particoes)
    escritor.save(caminho)


def upsert(
    spark: SparkSession,
    df: DataFrame,
    caminho: str,
    chaves: Sequence[str],
    condicao_update: str | None = None,
    particoes: Sequence[str] | None = None,
) -> None:
    """MERGE: atualiza registros existentes (se ``condicao_update``) e insere novos."""
    if not tabela_existe(spark, caminho):
        _criar(df, caminho, particoes)
        return
    condicao = " AND ".join(f"t.{c} <=> s.{c}" for c in chaves)
    (
        DeltaTable.forPath(spark, caminho).alias("t")
        .merge(df.alias("s"), condicao)
        .whenMatchedUpdateAll(condition=condicao_update)
        .whenNotMatchedInsertAll()
        .execute()
    )


def inserir_novos(
    spark: SparkSession,
    df: DataFrame,
    caminho: str,
    chaves: Sequence[str],
    coluna_particao: str | None = None,
) -> None:
    """MERGE insert-only (idempotente). Limita a varredura às partições do lote."""
    if not tabela_existe(spark, caminho):
        _criar(df, caminho, [coluna_particao] if coluna_particao else None)
        return
    condicao = " AND ".join(f"t.{c} = s.{c}" for c in chaves)
    if coluna_particao:
        valores = [r[0] for r in df.select(coluna_particao).distinct().collect() if r[0] is not None]
        if valores:
            lista = ", ".join(f"'{v}'" for v in valores)
            condicao = f"t.{coluna_particao} IN ({lista}) AND {condicao}"
    (
        DeltaTable.forPath(spark, caminho).alias("t")
        .merge(df.alias("s"), condicao)
        .whenNotMatchedInsertAll()
        .execute()
    )


def anexar_idempotente(
    df: DataFrame,
    caminho: str,
    id_aplicacao: str,
    batch_id: int,
    particoes: Sequence[str] | None = None,
) -> None:
    """Append exactly-once dentro de ``foreachBatch`` (sem custo de MERGE).

    O Delta grava ``(txnAppId, txnVersion)`` no log da transação. Se o mesmo
    micro-batch for reexecutado após uma falha, a escrita é ignorada. Ideal
    para fatos de alto volume, já deduplicados no stream com
    ``dropDuplicatesWithinWatermark``.
    """
    escritor = (
        df.write.format("delta").mode("append")
        .option("txnAppId", id_aplicacao)
        .option("txnVersion", batch_id)
    )
    if particoes:
        escritor = escritor.partitionBy(*particoes)
    escritor.save(caminho)


def sobrescrever(df: DataFrame, caminho: str, particoes: Sequence[str] | None = None) -> None:
    """Reescrita completa (marts batch). Delta mantém versões anteriores (time travel)."""
    escritor = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if particoes:
        escritor = escritor.partitionBy(*particoes)
    escritor.save(caminho)


# ---------------------------------------------------------------------------
# Streaming
# ---------------------------------------------------------------------------
def ler_stream_bronze(spark: SparkSession, max_arquivos: int = 500) -> DataFrame:
    """Lê o bronze (Delta) como *stream*: cada novo commit vira um micro-batch."""
    return (
        spark.readStream.format("delta")
        .option("maxFilesPerTrigger", max_arquivos)
        .load(Tabelas.BRONZE_EVENTOS)
    )


def iniciar_foreach_batch(
    df_stream: DataFrame,
    nome: str,
    processar: Callable[[DataFrame, int], None],
    trigger: str,
) -> StreamingQuery:
    """Inicia uma query ``foreachBatch`` com checkpoint próprio e nome padronizado."""

    def _com_log(lote: DataFrame, batch_id: int) -> None:
        inicio = time.time()
        processar(lote, batch_id)
        log.info("[%s] batch %s processado em %.1fs", nome, batch_id, time.time() - inicio)

    return (
        df_stream.writeStream.queryName(nome)
        .foreachBatch(_com_log)
        .option("checkpointLocation", checkpoint(nome))
        .trigger(processingTime=trigger)
        .start()
    )


def aguardar_queries(spark: SparkSession) -> None:
    """Mantém o driver vivo; se qualquer query falhar, encerra com erro (o
    container reinicia e as queries retomam do checkpoint)."""
    for query in spark.streams.active:
        log.info("query ativa: %s (id=%s)", query.name, query.id)
    spark.streams.awaitAnyTermination()
    for query in spark.streams.active:
        if query.exception():
            raise query.exception()
    raise RuntimeError("uma query de streaming terminou inesperadamente")
