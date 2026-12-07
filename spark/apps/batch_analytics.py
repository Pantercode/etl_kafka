"""Job 4 — Marts analíticos (batch PySpark) + Qualidade de Dados.

Lê o modelo estrela (gold) e produz tabelas prontas para análise, usando
intensivamente window functions, pivot e agregações do PySpark:

======================================  =====================================================
mart                                    técnicas
======================================  =====================================================
mart_indicadores_variacao               lag, médias móveis (rowsBetween), máx/mín 12m
                                        (rangeBetween), z-score, acumulado 12m (exp(sum(log)))
mart_juro_real                          pivot por indicador, juro real ex-post (Fisher)
mart_cambio_volatilidade                max_by, retorno log, volatilidade anualizada,
                                        drawdown (max acumulado), retorno YTD
mart_cripto_arbitragem                  pivot por exchange, spread entre exchanges
mart_cripto_resumo_diario               OHLC diário, retorno, volatilidade 7d, dominância,
                                        dense_rank por market cap
qualidade_dados                         regras de DQ (common/qualidade.py)
======================================  =====================================================

Execução: ``batch_analytics.py`` (uma vez) ou ``batch_analytics.py --loop``.
"""

from __future__ import annotations

import logging
import math
import os
import sys
import time

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common.config import Tabelas
from common.io_delta import ler_tabela, sobrescrever, tabela_existe
from common.qualidade import executar_regras
from common.sessao import criar_spark

log = logging.getLogger("batch_analytics")

DIA_SEG = 86_400


def _dim_corrente(spark: SparkSession, caminho: str, sk: str) -> DataFrame:
    return ler_tabela(spark, caminho).filter(F.col("is_current") & (F.col(sk) != -1))


# ---------------------------------------------------------------------------
# 1) Variações e estatísticas móveis de todos os indicadores
# ---------------------------------------------------------------------------
def mart_indicadores_variacao(spark: SparkSession) -> DataFrame:
    fato = ler_tabela(spark, Tabelas.FATO_INDICADOR)
    dim = _dim_corrente(spark, Tabelas.DIM_INDICADOR, "sk_indicador").select(
        "fonte", "codigo_serie", "nome", "unidade", "periodicidade", "categoria", "pais")

    serie = Window.partitionBy("fonte", "codigo_serie").orderBy("data_referencia")
    ultimas_7 = serie.rowsBetween(-6, Window.currentRow)
    ultimas_30 = serie.rowsBetween(-29, Window.currentRow)
    ultimas_12 = serie.rowsBetween(-11, Window.currentRow)
    # rangeBetween exige ordenação numérica: segundos desde a época
    ultimos_365_dias = (
        Window.partitionBy("fonte", "codigo_serie")
        .orderBy(F.col("data_referencia").cast("timestamp").cast("long"))
        .rangeBetween(-365 * DIA_SEG, 0)
    )

    df = fato.join(dim, ["fonte", "codigo_serie"], "left")
    df = (
        df.withColumn("valor_anterior", F.lag("valor").over(serie))
        .withColumn("variacao_absoluta", F.col("valor") - F.col("valor_anterior"))
        .withColumn("variacao_pct",
                    F.when(F.col("valor_anterior") != 0,
                           (F.col("valor") / F.col("valor_anterior") - 1) * 100))
        .withColumn("media_movel_7", F.avg("valor").over(ultimas_7))
        .withColumn("media_movel_30", F.avg("valor").over(ultimas_30))
        .withColumn("desvio_padrao_30", F.stddev("valor").over(ultimas_30))
        .withColumn("zscore_30",
                    F.when(F.col("desvio_padrao_30") > 0,
                           (F.col("valor") - F.col("media_movel_30")) / F.col("desvio_padrao_30")))
        .withColumn("maximo_12m", F.max("valor").over(ultimos_365_dias))
        .withColumn("minimo_12m", F.min("valor").over(ultimos_365_dias))
        .withColumn("distancia_maximo_12m_pct", (F.col("valor") / F.col("maximo_12m") - 1) * 100)
        # Acumulado de 12 meses para séries mensais em %: prod(1 + v/100) - 1
        .withColumn(
            "acumulado_12m_pct",
            F.when(
                (F.col("periodicidade") == "mensal") & (F.col("unidade") == "%"),
                (F.exp(F.sum(F.log1p(F.col("valor") / 100)).over(ultimas_12)) - 1) * 100,
            ),
        )
        .withColumn("percentil_historico", F.percent_rank().over(
            Window.partitionBy("fonte", "codigo_serie").orderBy("valor")))
        .withColumn("eh_ultimo_valor",
                    F.row_number().over(Window.partitionBy("fonte", "codigo_serie")
                                        .orderBy(F.col("data_referencia").desc())) == 1)
    )
    return df.select(
        "sk_data", "fonte", "codigo_serie", "nome", "categoria", "unidade", "periodicidade", "pais",
        "data_referencia", "valor", "valor_anterior", "variacao_absoluta", "variacao_pct",
        "media_movel_7", "media_movel_30", "desvio_padrao_30", "zscore_30", "maximo_12m",
        "minimo_12m", "distancia_maximo_12m_pct", "acumulado_12m_pct", "percentil_historico",
        "eh_ultimo_valor", F.current_timestamp().alias("dt_carga"),
    )


# ---------------------------------------------------------------------------
# 2) Juro real ex-post: Selic x IPCA acumulado 12 meses (equação de Fisher)
# ---------------------------------------------------------------------------
def mart_juro_real(variacoes: DataFrame) -> DataFrame:
    base = variacoes.filter(
        (F.col("fonte") == "BCB-SGS") & F.col("codigo_serie").isin("432", "4389", "433")
    ).withColumn("ano_mes", F.date_format("data_referencia", "yyyy-MM"))

    # valor representativo do mês: média das taxas diárias; acumulado 12m p/ IPCA
    mensal = (
        base.withColumn("metrica",
                        F.when(F.col("codigo_serie") == "433", F.col("acumulado_12m_pct"))
                        .otherwise(F.col("valor")))
        .groupBy("ano_mes")
        .pivot("codigo_serie", ["432", "4389", "433"])
        .agg(F.avg("metrica"))
        .withColumnRenamed("432", "selic_meta_media_aa")
        .withColumnRenamed("4389", "cdi_medio_aa")
        .withColumnRenamed("433", "ipca_12m_pct")
    )
    janela = Window.orderBy("ano_mes")
    return (
        mensal.filter(F.col("ipca_12m_pct").isNotNull())
        .withColumn("juro_real_selic_pct",
                    ((1 + F.col("selic_meta_media_aa") / 100) / (1 + F.col("ipca_12m_pct") / 100) - 1) * 100)
        .withColumn("juro_real_cdi_pct",
                    ((1 + F.col("cdi_medio_aa") / 100) / (1 + F.col("ipca_12m_pct") / 100) - 1) * 100)
        .withColumn("variacao_juro_real_pp",
                    F.col("juro_real_selic_pct") - F.lag("juro_real_selic_pct").over(janela))
        .withColumn("regime_monetario",
                    F.when(F.col("juro_real_selic_pct") >= 6, "fortemente contracionista")
                    .when(F.col("juro_real_selic_pct") >= 4, "contracionista")
                    .when(F.col("juro_real_selic_pct") >= 2, "neutro")
                    .otherwise("estimulativo"))
        .withColumn("dt_carga", F.current_timestamp())
        .orderBy("ano_mes")
    )


# ---------------------------------------------------------------------------
# 3) Volatilidade do câmbio PTAX
# ---------------------------------------------------------------------------
def mart_cambio_volatilidade(spark: SparkSession) -> DataFrame:
    fato = ler_tabela(spark, Tabelas.FATO_COTACAO_CAMBIO)
    # Último boletim do dia (Fechamento quando disponível) via max_by
    diario = fato.groupBy("simbolo", "data_cotacao", "sk_data").agg(
        F.max_by("cotacao_venda", "data_hora_cotacao").alias("ptax_venda"),
        F.max_by("cotacao_compra", "data_hora_cotacao").alias("ptax_compra"),
        F.max("cotacao_venda").alias("maxima_intradia"),
        F.min("cotacao_venda").alias("minima_intradia"),
        F.count(F.lit(1)).alias("qtd_boletins"),
    )
    serie = Window.partitionBy("simbolo").orderBy("data_cotacao")
    janela_21 = serie.rowsBetween(-20, Window.currentRow)
    janela_63 = serie.rowsBetween(-62, Window.currentRow)
    acumulado = serie.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    ano = Window.partitionBy("simbolo", F.year("data_cotacao")).orderBy("data_cotacao")

    return (
        diario.withColumn("retorno_log", F.log(F.col("ptax_venda") / F.lag("ptax_venda").over(serie)))
        .withColumn("retorno_pct", (F.exp("retorno_log") - 1) * 100)
        .withColumn("volatilidade_21d_aa_pct", F.stddev("retorno_log").over(janela_21) * math.sqrt(252) * 100)
        .withColumn("volatilidade_63d_aa_pct", F.stddev("retorno_log").over(janela_63) * math.sqrt(252) * 100)
        .withColumn("media_movel_21", F.avg("ptax_venda").over(janela_21))
        .withColumn("maximo_historico", F.max("ptax_venda").over(acumulado))
        .withColumn("drawdown_pct", (F.col("ptax_venda") / F.col("maximo_historico") - 1) * 100)
        .withColumn("retorno_ano_pct", (F.col("ptax_venda") / F.first("ptax_venda").over(ano) - 1) * 100)
        .withColumn("amplitude_intradia_pct",
                    (F.col("maxima_intradia") / F.col("minima_intradia") - 1) * 100)
        .withColumn("tendencia",
                    F.when(F.col("ptax_venda") > F.col("media_movel_21") * 1.01, "alta")
                    .when(F.col("ptax_venda") < F.col("media_movel_21") * 0.99, "baixa")
                    .otherwise("lateral"))
        .withColumn("dt_carga", F.current_timestamp())
    )


# ---------------------------------------------------------------------------
# 4) Arbitragem entre exchanges (spread do mesmo ativo no mesmo minuto)
# ---------------------------------------------------------------------------
EXCHANGES = ["COINBASE", "BINANCE", "KRAKEN"]


def mart_cripto_arbitragem(spark: SparkSession, dias: int = 7) -> DataFrame:
    ohlcv = ler_tabela(spark, Tabelas.AGG_OHLCV_1MIN).filter(
        F.col("data_janela") >= F.date_sub(F.current_date(), dias))
    precos = (
        ohlcv.groupBy("inicio_janela", "ativo_base")
        .pivot("exchange", EXCHANGES)
        .agg(F.first("fechamento"))
    )
    colunas = [F.col(e) for e in EXCHANGES]
    maior, menor = F.greatest(*colunas), F.least(*colunas)

    def exchange_com(valor):
        expr = F.lit(None).cast("string")
        for e in reversed(EXCHANGES):
            expr = F.when(F.col(e) == valor, F.lit(e)).otherwise(expr)
        return expr

    return (
        precos.withColumn("qtd_exchanges", sum(F.col(e).isNotNull().cast("int") for e in EXCHANGES))
        .filter(F.col("qtd_exchanges") >= 2)
        .withColumn("preco_maximo", maior)
        .withColumn("preco_minimo", menor)
        .withColumn("spread_pct", (maior / menor - 1) * 100)
        .withColumn("exchange_mais_cara", exchange_com(maior))
        .withColumn("exchange_mais_barata", exchange_com(menor))
        .withColumn("oportunidade_arbitragem", F.col("spread_pct") > 0.1)  # > 10 bps
        .withColumnRenamed("COINBASE", "preco_coinbase")
        .withColumnRenamed("BINANCE", "preco_binance")
        .withColumnRenamed("KRAKEN", "preco_kraken")
        .withColumn("data_janela", F.to_date("inicio_janela"))
        .withColumn("dt_carga", F.current_timestamp())
    )


# ---------------------------------------------------------------------------
# 5) Resumo diário dos criptoativos (CoinGecko, USD)
# ---------------------------------------------------------------------------
def mart_cripto_resumo_diario(spark: SparkSession) -> DataFrame:
    precos = ler_tabela(spark, Tabelas.FATO_PRECO_CRIPTO).filter(F.col("moeda_cotacao") == "USD")
    dim = _dim_corrente(spark, Tabelas.DIM_CRIPTOATIVO, "sk_criptoativo").select(
        "id_coingecko", F.col("nome").alias("nome_ativo"), "faixa_ranking")

    diario = precos.groupBy("id_coingecko", "simbolo", "data_snapshot", "sk_data").agg(
        F.min_by("preco", "ultima_atualizacao").alias("abertura"),
        F.max("preco").alias("maxima"),
        F.min("preco").alias("minima"),
        F.max_by("preco", "ultima_atualizacao").alias("fechamento"),
        F.max_by("market_cap", "ultima_atualizacao").alias("market_cap"),
        F.max_by("volume_24h", "ultima_atualizacao").alias("volume_24h"),
        F.count(F.lit(1)).alias("qtd_snapshots"),
    )
    serie = Window.partitionBy("id_coingecko").orderBy("data_snapshot")
    dia = Window.partitionBy("data_snapshot")
    return (
        diario.join(dim, "id_coingecko", "left")
        .withColumn("retorno_diario_pct", (F.col("fechamento") / F.lag("fechamento").over(serie) - 1) * 100)
        .withColumn("volatilidade_7d_pct",
                    F.stddev("retorno_diario_pct").over(serie.rowsBetween(-6, Window.currentRow)))
        .withColumn("amplitude_pct", (F.col("maxima") / F.col("minima") - 1) * 100)
        .withColumn("dominancia_pct", F.col("market_cap") / F.sum("market_cap").over(dia) * 100)
        .withColumn("ranking_dia", F.dense_rank().over(dia.orderBy(F.col("market_cap").desc())))
        .withColumn("dt_carga", F.current_timestamp())
    )


# ---------------------------------------------------------------------------
def _executar(nome: str, construir, destino: str, *dependencias: str, particoes=None) -> DataFrame | None:
    spark = SparkSession.getActiveSession()
    faltando = [d for d in dependencias if not tabela_existe(spark, d)]
    if faltando:
        log.info("%s: aguardando tabelas %s", nome, faltando)
        return None
    inicio = time.time()
    df = construir().persist()
    sobrescrever(df, destino, particoes)
    log.info("%s: %s linhas em %.1fs", nome, df.count(), time.time() - inicio)
    return df


def executar_ciclo(spark: SparkSession) -> None:
    variacoes = _executar("mart_indicadores_variacao", lambda: mart_indicadores_variacao(spark),
                          Tabelas.MART_INDICADORES_VARIACAO, Tabelas.FATO_INDICADOR, Tabelas.DIM_INDICADOR)
    if variacoes is not None:
        _executar("mart_juro_real", lambda: mart_juro_real(variacoes), Tabelas.MART_JURO_REAL)
        variacoes.unpersist()

    for nome, funcao, destino, deps in [
        ("mart_cambio_volatilidade", mart_cambio_volatilidade, Tabelas.MART_CAMBIO_VOLATILIDADE,
         [Tabelas.FATO_COTACAO_CAMBIO]),
        ("mart_cripto_arbitragem", mart_cripto_arbitragem, Tabelas.MART_CRIPTO_ARBITRAGEM,
         [Tabelas.AGG_OHLCV_1MIN]),
        ("mart_cripto_resumo_diario", mart_cripto_resumo_diario, Tabelas.MART_CRIPTO_RESUMO_DIARIO,
         [Tabelas.FATO_PRECO_CRIPTO, Tabelas.DIM_CRIPTOATIVO]),
    ]:
        df = _executar(nome, lambda f=funcao: f(spark), destino, *deps)
        if df is not None:
            df.unpersist()

    qualidade = executar_regras(spark)
    qualidade.write.format("delta").mode("append").save(Tabelas.QUALIDADE_DADOS)
    falhas = qualidade.filter(F.col("status") == "FALHA").collect()
    for falha in falhas:
        log.warning("DQ FALHA: %s / %s -> %s violações", falha.tabela, falha.regra, falha.qtd_violacoes)
    log.info("qualidade de dados: %s regras avaliadas, %s falhas", qualidade.count(), len(falhas))


def main() -> None:
    spark = criar_spark("batch-analytics")
    em_loop = "--loop" in sys.argv
    intervalo = int(os.getenv("ANALYTICS_INTERVALO_SEGUNDOS", "300"))
    while True:
        try:
            executar_ciclo(spark)
        except Exception:  # noqa: BLE001
            if not em_loop:
                raise
            log.exception("falha no ciclo de analytics; nova tentativa no próximo ciclo")
        if not em_loop:
            break
        time.sleep(intervalo)


if __name__ == "__main__":
    main()
