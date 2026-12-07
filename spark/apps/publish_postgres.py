"""Job 5 — Publica a camada gold (Delta) no PostgreSQL (schema ``dw``) para BI/SQL.

Estratégias por tabela:

* ``completa``     — TRUNCATE + INSERT (dimensões, fatos de baixo volume, marts).
                     ``truncate=true`` preserva a DDL e as views do Postgres.
* ``incremental``  — INSERT apenas das linhas com ``dt_carga`` maior que o
                     máximo já publicado. Somente para tabelas estritamente
                     append-only (linhas nunca são atualizadas).
* ``uma_vez``      — publica somente se a tabela de destino estiver vazia
                     (dim_tempo).

Tabelas de altíssimo volume (fato_negociacao_cripto e fato_transacao_btc)
permanecem apenas no lakehouse; o Postgres recebe os agregados por minuto.
"""

from __future__ import annotations

import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import POSTGRES_PASSWORD, POSTGRES_URL, POSTGRES_USER, Tabelas
from common.io_delta import ler_tabela, tabela_existe
from common.sessao import criar_spark

log = logging.getLogger("publish_postgres")

PUBLICACOES = [
    # (tabela destino, caminho delta, estratégia)
    ("dw.dim_tempo", Tabelas.DIM_TEMPO, "uma_vez"),
    ("dw.dim_indicador", Tabelas.DIM_INDICADOR, "completa"),
    ("dw.dim_moeda", Tabelas.DIM_MOEDA, "completa"),
    ("dw.dim_criptoativo", Tabelas.DIM_CRIPTOATIVO, "completa"),
    ("dw.dim_exchange", Tabelas.DIM_EXCHANGE, "completa"),
    ("dw.fato_indicador_economico", Tabelas.FATO_INDICADOR, "completa"),
    ("dw.fato_cotacao_cambio", Tabelas.FATO_COTACAO_CAMBIO, "completa"),
    # completa: o reparo de membro desconhecido atualiza linhas (e o dt_carga)
    ("dw.fato_preco_cripto", Tabelas.FATO_PRECO_CRIPTO, "completa"),
    ("dw.fato_mempool_btc", Tabelas.FATO_MEMPOOL_BTC, "incremental"),
    ("dw.agg_ohlcv_cripto_1min", Tabelas.AGG_OHLCV_1MIN, "incremental"),
    ("dw.agg_transacoes_btc_1min", Tabelas.AGG_TRANSACOES_BTC_1MIN, "incremental"),
    ("dw.mart_indicadores_variacao", Tabelas.MART_INDICADORES_VARIACAO, "completa"),
    ("dw.mart_juro_real", Tabelas.MART_JURO_REAL, "completa"),
    ("dw.mart_cambio_volatilidade", Tabelas.MART_CAMBIO_VOLATILIDADE, "completa"),
    ("dw.mart_cripto_arbitragem", Tabelas.MART_CRIPTO_ARBITRAGEM, "completa"),
    ("dw.mart_cripto_resumo_diario", Tabelas.MART_CRIPTO_RESUMO_DIARIO, "completa"),
    ("dw.qualidade_dados", Tabelas.QUALIDADE_DADOS, "incremental"),
]

JDBC = {
    "url": POSTGRES_URL,
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
}


def _consultar(spark: SparkSession, sql: str) -> DataFrame:
    return spark.read.format("jdbc").options(**JDBC).option("query", sql).load()


def _escrever(df: DataFrame, tabela: str, modo: str) -> None:
    (
        df.write.format("jdbc").options(**JDBC)
        .option("dbtable", tabela)
        .option("truncate", "true")
        .option("batchsize", 5000)
        .mode(modo)
        .save()
    )


def publicar_tabela(spark: SparkSession, destino: str, caminho: str, estrategia: str) -> None:
    if not tabela_existe(spark, caminho):
        return
    df = ler_tabela(spark, caminho)

    if estrategia == "uma_vez":
        if _consultar(spark, f"SELECT count(*) AS n FROM {destino}").first()["n"] > 0:
            return
        _escrever(df, destino, "append")
    elif estrategia == "incremental":
        ultimo = _consultar(spark, f"SELECT max(dt_carga) AS m FROM {destino}").first()["m"]
        if ultimo is not None:
            df = df.filter(F.col("dt_carga") > F.lit(ultimo))
        _escrever(df, destino, "append")
    else:
        _escrever(df, destino, "overwrite")
    log.info("publicado %-32s (%s)", destino, estrategia)


def main() -> None:
    spark = criar_spark("publish-postgres")
    intervalo = int(os.getenv("PUBLICACAO_INTERVALO_SEGUNDOS", "60"))
    while True:
        inicio = time.time()
        for destino, caminho, estrategia in PUBLICACOES:
            try:
                publicar_tabela(spark, destino, caminho, estrategia)
            except Exception:  # noqa: BLE001 — uma tabela com erro não bloqueia as demais
                log.exception("falha ao publicar %s", destino)
        log.info("ciclo de publicação concluído em %.1fs", time.time() - inicio)
        time.sleep(intervalo)


if __name__ == "__main__":
    main()
