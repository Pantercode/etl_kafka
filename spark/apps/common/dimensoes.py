"""Definição das dimensões do modelo estrela.

* SCD2: dim_indicador, dim_moeda, dim_criptoativo
* Estáticas (tipo 0/1): dim_tempo (gerada), dim_exchange (catálogo fixo)
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import Tabelas
from common.io_delta import sk_data, tabela_existe
from common.scd2 import DimensaoSCD2

DIM_INDICADOR = DimensaoSCD2(
    nome="dim_indicador",
    caminho=Tabelas.DIM_INDICADOR,
    coluna_sk="sk_indicador",
    chaves_naturais=("fonte", "codigo_serie"),
    atributos_rastreados=("nome", "descricao", "unidade", "periodicidade", "categoria", "pais"),
    valores_desconhecido={"nome": "Indicador desconhecido"},
)

DIM_MOEDA = DimensaoSCD2(
    nome="dim_moeda",
    caminho=Tabelas.DIM_MOEDA,
    coluna_sk="sk_moeda",
    chaves_naturais=("simbolo",),
    atributos_rastreados=("nome", "tipo_moeda", "descricao_tipo"),
    valores_desconhecido={"nome": "Moeda desconhecida"},
)

DIM_CRIPTOATIVO = DimensaoSCD2(
    nome="dim_criptoativo",
    caminho=Tabelas.DIM_CRIPTOATIVO,
    coluna_sk="sk_criptoativo",
    chaves_naturais=("id_coingecko",),
    atributos_rastreados=("simbolo", "nome", "faixa_ranking"),
    valores_desconhecido={"nome": "Criptoativo desconhecido"},
)

MESES = ["Janeiro", "Fevereiro", "Marco", "Abril", "Maio", "Junho", "Julho", "Agosto",
         "Setembro", "Outubro", "Novembro", "Dezembro"]
# dayofweek(): 1 = domingo ... 7 = sábado
DIAS_SEMANA = ["Domingo", "Segunda", "Terca", "Quarta", "Quinta", "Sexta", "Sabado"]


def descricao_tipo_moeda(coluna: str = "tipo_moeda"):
    """Regra PTAX: tipo A cotado em moeda/USD; tipo B cotado em USD/moeda."""
    return (
        F.when(F.col(coluna) == "A", F.lit("Tipo A - paridade em unidades da moeda por USD"))
        .when(F.col(coluna) == "B", F.lit("Tipo B - paridade em USD por unidade da moeda"))
        .otherwise(F.lit("Nao informado"))
    )


def faixa_ranking(coluna: str = "market_cap_rank"):
    """Atributo derivado e rastreado no SCD2 (mudança de faixa => nova versão)."""
    rank = F.col(coluna)
    return (
        F.when(rank.isNull(), "Sem ranking")
        .when(rank <= 10, "Top 10")
        .when(rank <= 25, "Top 11-25")
        .when(rank <= 50, "Top 26-50")
        .when(rank <= 100, "Top 51-100")
        .otherwise("Acima de 100")
    )


def construir_dim_tempo(spark: SparkSession, inicio: str = "2000-01-01", fim: str = "2035-12-31") -> DataFrame:
    """Gera a dimensão de datas inteiramente com funções nativas do Spark."""
    meses = F.array(*[F.lit(m) for m in MESES])
    dias = F.array(*[F.lit(d) for d in DIAS_SEMANA])
    base = spark.range(1).select(
        F.explode(F.sequence(F.to_date(F.lit(inicio)), F.to_date(F.lit(fim)), F.expr("INTERVAL 1 DAY"))).alias("data")
    )
    return base.select(
        sk_data("data").alias("sk_data"),
        F.col("data"),
        F.year("data").alias("ano"),
        F.when(F.month("data") <= 6, 1).otherwise(2).alias("semestre"),
        F.quarter("data").alias("trimestre"),
        F.month("data").alias("mes"),
        F.element_at(meses, F.month("data")).alias("nome_mes"),
        F.date_format("data", "yyyy-MM").alias("ano_mes"),
        F.dayofmonth("data").alias("dia"),
        F.dayofweek("data").alias("dia_semana"),
        F.element_at(dias, F.dayofweek("data")).alias("nome_dia_semana"),
        F.weekofyear("data").alias("semana_ano"),
        F.dayofyear("data").alias("dia_ano"),
        F.dayofweek("data").isin(1, 7).alias("fim_de_semana"),
        (~F.dayofweek("data").isin(1, 7)).alias("dia_util"),
        (F.col("data") == F.last_day("data")).alias("ultimo_dia_mes"),
    )


def garantir_dim_tempo(spark: SparkSession) -> None:
    if not tabela_existe(spark, Tabelas.DIM_TEMPO):
        construir_dim_tempo(spark).coalesce(1).write.format("delta").save(Tabelas.DIM_TEMPO)


EXCHANGES = [
    (-1, "N/A", "Exchange desconhecida", "N/A", "N/A", "N/A"),
    (1, "COINBASE", "Coinbase Exchange", "EUA", "WebSocket", "wss://ws-feed.exchange.coinbase.com"),
    (2, "BINANCE", "Binance", "Global", "WebSocket", "wss://stream.binance.com:9443/stream"),
    (3, "KRAKEN", "Kraken", "EUA", "WebSocket", "wss://ws.kraken.com/v2"),
]


def publicar_dim_exchange(spark: SparkSession) -> None:
    """Dimensão pequena e estável: reescrita a cada inicialização (SCD tipo 1)."""
    (
        spark.createDataFrame(
            EXCHANGES, "sk_exchange INT, codigo_exchange STRING, nome STRING, pais_sede STRING, "
                       "tipo_conexao STRING, endpoint STRING")
        .withColumn("dt_carga", F.current_timestamp())
        .coalesce(1)
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(Tabelas.DIM_EXCHANGE)
    )
