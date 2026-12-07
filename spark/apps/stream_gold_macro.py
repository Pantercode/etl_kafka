"""Job 2 — Bronze -> Silver -> Gold (domínio MACRO e CÂMBIO).

Uma única query de streaming (``gold_macro``) lê os 4 tópicos do domínio no
bronze e orquestra, dentro de cada micro-batch, a ordem correta de carga::

    1. ref.indicadores  -> silver/ref_indicadores  -> dim_indicador (SCD2)
    2. ref.moedas       -> silver/ref_moedas       -> dim_moeda     (SCD2)
    3. macro.observacoes-> silver/observacoes_macro-> fato_indicador_economico
    4. cambio.ptax      -> silver/cotacoes_ptax    -> fato_cotacao_cambio
    5. se alguma dimensão mudou: reparo de fatos com membro desconhecido (-1)

Dimensões antes dos fatos, no mesmo batch, garantem que o lookup encontra o
membro correto; um único escritor por tabela elimina conflitos de concorrência
no Delta. Todas as escritas são MERGE (idempotentes).
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import esquemas
from common.config import FUSO_BRASIL, TRIGGER_MACRO, Tabelas, Topicos
from common.dimensoes import DIM_INDICADOR, DIM_MOEDA, descricao_tipo_moeda, garantir_dim_tempo
from common.fatos import DefinicaoFato, carregar_fato_com_reparo, reparar_membros_desconhecidos
from common.io_delta import (
    aguardar_queries,
    aguardar_tabela,
    iniciar_foreach_batch,
    ler_stream_bronze,
    ler_tabela,
    parse_topico,
    sk_data,
    ultimo_por_chave,
    upsert,
)
from common.scd2 import aplicar_scd2, buscar_sk, garantir_dimensao
from common.sessao import criar_spark

log = logging.getLogger("stream_gold_macro")

TOPICOS_DOMINIO = [Topicos.REF_INDICADORES, Topicos.REF_MOEDAS, Topicos.MACRO_OBSERVACOES, Topicos.CAMBIO_PTAX]
CHAVES_OBSERVACAO = ["fonte", "codigo_serie", "data_referencia"]
CHAVES_PTAX = ["simbolo", "data_hora_cotacao", "tipo_boletim"]


# ---------------------------------------------------------------------------
# Construção dos fatos (silver -> gold)
# ---------------------------------------------------------------------------
def construir_fato_indicador(spark: SparkSession, observacoes: DataFrame) -> DataFrame:
    """Grão: indicador x data de referência."""
    dim = ler_tabela(spark, Tabelas.DIM_INDICADOR)
    com_ts = observacoes.withColumn("_ts_referencia", F.col("data_referencia").cast("timestamp"))
    return (
        buscar_sk(com_ts, dim, "sk_indicador",
                  {"fonte": "fonte", "codigo_serie": "codigo_serie"}, "_ts_referencia")
        .select(
            sk_data("data_referencia").alias("sk_data"),
            "sk_indicador", "fonte", "codigo_serie", "data_referencia",
            F.col("valor").cast("double").alias("valor"),
            "origem", "evento_ts",
            F.current_timestamp().alias("dt_carga"),
        )
    )


def construir_fato_cotacao(spark: SparkSession, cotacoes: DataFrame) -> DataFrame:
    """Grão: moeda x boletim PTAX. A data do fato é a data LOCAL (Brasília)."""
    dim = ler_tabela(spark, Tabelas.DIM_MOEDA)
    data_local = F.to_date(F.from_utc_timestamp("data_hora_cotacao", FUSO_BRASIL))
    return (
        buscar_sk(cotacoes, dim, "sk_moeda", {"simbolo": "simbolo"}, "data_hora_cotacao")
        .withColumn("data_cotacao", data_local)
        .select(
            sk_data("data_cotacao").alias("sk_data"),
            "sk_moeda", "simbolo", "data_cotacao", "data_hora_cotacao", "tipo_boletim",
            "cotacao_compra", "cotacao_venda", "paridade_compra", "paridade_venda",
            F.round(F.col("cotacao_venda") - F.col("cotacao_compra"), 6).alias("spread"),
            F.round((F.col("cotacao_venda") / F.col("cotacao_compra") - 1) * 10_000, 4).alias("spread_bps"),
            "origem", "evento_ts",
            F.current_timestamp().alias("dt_carga"),
        )
    )


FATO_INDICADOR = DefinicaoFato(
    nome="fato_indicador_economico",
    caminho_silver=Tabelas.SILVER_OBSERVACOES_MACRO,
    caminho_fato=Tabelas.FATO_INDICADOR,
    chaves=CHAVES_OBSERVACAO,
    colunas_sk=["sk_indicador"],
    construir=construir_fato_indicador,
    condicao_update="t.valor <> s.valor OR t.sk_indicador <> s.sk_indicador",
    particoes=["fonte"],
)

FATO_COTACAO = DefinicaoFato(
    nome="fato_cotacao_cambio",
    caminho_silver=Tabelas.SILVER_COTACOES_PTAX,
    caminho_fato=Tabelas.FATO_COTACAO_CAMBIO,
    chaves=CHAVES_PTAX,
    colunas_sk=["sk_moeda"],
    construir=construir_fato_cotacao,
    condicao_update="t.cotacao_venda <> s.cotacao_venda OR t.cotacao_compra <> s.cotacao_compra "
                    "OR t.sk_moeda <> s.sk_moeda",
)


# ---------------------------------------------------------------------------
# Etapas do micro-batch
# ---------------------------------------------------------------------------
def processar_ref_indicadores(spark: SparkSession, lote: DataFrame) -> int:
    df = parse_topico(lote, Topicos.REF_INDICADORES, esquemas.REF_INDICADORES)
    if df.isEmpty():
        return 0
    df = ultimo_por_chave(df, list(DIM_INDICADOR.chaves_naturais)).drop("kafka_timestamp")
    upsert(spark, df, Tabelas.SILVER_REF_INDICADORES, DIM_INDICADOR.chaves_naturais,
           condicao_update="s.evento_ts >= t.evento_ts")
    resultado = aplicar_scd2(spark, df, DIM_INDICADOR)
    return resultado["novos"] + resultado["alterados"]


def processar_ref_moedas(spark: SparkSession, lote: DataFrame) -> int:
    df = parse_topico(lote, Topicos.REF_MOEDAS, esquemas.REF_MOEDAS)
    if df.isEmpty():
        return 0
    df = (ultimo_por_chave(df, ["simbolo"]).drop("kafka_timestamp")
          .withColumn("descricao_tipo", descricao_tipo_moeda()))
    upsert(spark, df, Tabelas.SILVER_REF_MOEDAS, ["simbolo"], condicao_update="s.evento_ts >= t.evento_ts")
    resultado = aplicar_scd2(spark, df, DIM_MOEDA)
    return resultado["novos"] + resultado["alterados"]


def processar_observacoes(spark: SparkSession, lote: DataFrame) -> None:
    df = parse_topico(lote, Topicos.MACRO_OBSERVACOES, esquemas.MACRO_OBSERVACOES,
                      colunas_data=["data_referencia"])
    if df.isEmpty():
        return
    df = ultimo_por_chave(df.filter(F.col("valor").isNotNull()), CHAVES_OBSERVACAO).drop("kafka_timestamp")
    upsert(spark, df, Tabelas.SILVER_OBSERVACOES_MACRO, CHAVES_OBSERVACAO,
           condicao_update="s.evento_ts >= t.evento_ts", particoes=["fonte"])
    carregar_fato_com_reparo(spark, FATO_INDICADOR, df)


def processar_ptax(spark: SparkSession, lote: DataFrame) -> None:
    df = parse_topico(lote, Topicos.CAMBIO_PTAX, esquemas.CAMBIO_PTAX,
                      colunas_timestamp=["evento_ts", "data_hora_cotacao"])
    if df.isEmpty():
        return
    df = ultimo_por_chave(df, CHAVES_PTAX).drop("kafka_timestamp")
    upsert(spark, df, Tabelas.SILVER_COTACOES_PTAX, CHAVES_PTAX, condicao_update="s.evento_ts >= t.evento_ts")
    carregar_fato_com_reparo(spark, FATO_COTACAO, df)


def processar_lote(lote: DataFrame, _batch_id: int) -> None:
    """Orquestra o micro-batch: dimensões -> fatos -> reparo."""
    spark = lote.sparkSession
    lote = lote.persist()
    try:
        mudancas_dimensoes = processar_ref_indicadores(spark, lote) + processar_ref_moedas(spark, lote)
        processar_observacoes(spark, lote)
        processar_ptax(spark, lote)
        if mudancas_dimensoes:
            reparar_membros_desconhecidos(spark, [FATO_INDICADOR, FATO_COTACAO])
    finally:
        lote.unpersist()


# ---------------------------------------------------------------------------
def main() -> None:
    spark = criar_spark("stream-gold-macro")

    garantir_dim_tempo(spark)
    garantir_dimensao(spark, DIM_INDICADOR)
    garantir_dimensao(spark, DIM_MOEDA)
    # Recupera órfãos que possam ter ficado de execuções anteriores
    reparar_membros_desconhecidos(spark, [FATO_INDICADOR, FATO_COTACAO])
    aguardar_tabela(spark, Tabelas.BRONZE_EVENTOS)

    # filtro na partição "topico" do bronze => a query lê só os arquivos do domínio
    bronze = ler_stream_bronze(spark).filter(F.col("topico").isin(TOPICOS_DOMINIO))
    iniciar_foreach_batch(bronze, "gold_macro", processar_lote, TRIGGER_MACRO)
    aguardar_queries(spark)


if __name__ == "__main__":
    main()
