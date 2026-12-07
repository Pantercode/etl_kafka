"""Checagens de qualidade de dados (Data Quality) escritas em PySpark puro.

Cada regra retorna uma linha com: tabela, regra, dimensão de qualidade,
total de registros avaliados, violações e status (OK / FALHA / SEM_DADOS).
O resultado é gravado em ``gold/qualidade_dados`` (histórico append-only) e
publicado no PostgreSQL para acompanhamento.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import Tabelas
from common.io_delta import ler_tabela, tabela_existe


@dataclass(frozen=True)
class Regra:
    tabela: str
    caminho: str
    nome: str
    dimensao: str  # completude | unicidade | validade | integridade | atualidade
    violacoes: Callable[[DataFrame], DataFrame]
    tolerancia: float = 0.0  # fração de violações aceitável


def _duplicados(chaves: list[str]) -> Callable[[DataFrame], DataFrame]:
    def regra(df: DataFrame) -> DataFrame:
        return df.groupBy(*chaves).count().filter(F.col("count") > 1)
    return regra


def _scd2_mais_de_uma_corrente(sk: str, chaves: list[str]) -> Callable[[DataFrame], DataFrame]:
    def regra(df: DataFrame) -> DataFrame:
        return (
            df.filter(F.col("is_current") & (F.col(sk) != -1))
            .groupBy(*chaves).count().filter(F.col("count") > 1)
        )
    return regra


def _scd2_vigencia_invalida(df: DataFrame) -> DataFrame:
    return df.filter(F.col("valid_from") >= F.col("valid_to"))


def _sk_desconhecida(coluna: str) -> Callable[[DataFrame], DataFrame]:
    return lambda df: df.filter(F.col(coluna) == -1)


def _desatualizada(coluna_ts: str, horas: int) -> Callable[[DataFrame], DataFrame]:
    """Retorna 1 linha (violação) se o dado mais recente for mais velho que ``horas``."""
    def regra(df: DataFrame) -> DataFrame:
        return (
            df.agg(F.max(coluna_ts).alias("ultimo"))
            .filter(F.col("ultimo") < F.current_timestamp() - F.expr(f"INTERVAL {horas} HOURS"))
        )
    return regra


REGRAS: list[Regra] = [
    # --- Dimensões SCD2 ---
    Regra("dim_indicador", Tabelas.DIM_INDICADOR, "uma versao corrente por chave", "integridade",
          _scd2_mais_de_uma_corrente("sk_indicador", ["fonte", "codigo_serie"])),
    Regra("dim_indicador", Tabelas.DIM_INDICADOR, "valid_from < valid_to", "validade",
          _scd2_vigencia_invalida),
    Regra("dim_indicador", Tabelas.DIM_INDICADOR, "surrogate key unica", "unicidade",
          _duplicados(["sk_indicador"])),
    Regra("dim_moeda", Tabelas.DIM_MOEDA, "uma versao corrente por chave", "integridade",
          _scd2_mais_de_uma_corrente("sk_moeda", ["simbolo"])),
    Regra("dim_criptoativo", Tabelas.DIM_CRIPTOATIVO, "uma versao corrente por chave", "integridade",
          _scd2_mais_de_uma_corrente("sk_criptoativo", ["id_coingecko"])),
    # --- Fatos ---
    Regra("fato_indicador_economico", Tabelas.FATO_INDICADOR, "chave natural unica", "unicidade",
          _duplicados(["fonte", "codigo_serie", "data_referencia"])),
    Regra("fato_indicador_economico", Tabelas.FATO_INDICADOR, "valor nao nulo", "completude",
          lambda df: df.filter(F.col("valor").isNull())),
    Regra("fato_indicador_economico", Tabelas.FATO_INDICADOR, "indicador conhecido", "integridade",
          _sk_desconhecida("sk_indicador")),
    Regra("fato_cotacao_cambio", Tabelas.FATO_COTACAO_CAMBIO, "venda >= compra", "validade",
          lambda df: df.filter(F.col("cotacao_venda") < F.col("cotacao_compra"))),
    Regra("fato_cotacao_cambio", Tabelas.FATO_COTACAO_CAMBIO, "moeda conhecida", "integridade",
          _sk_desconhecida("sk_moeda")),
    Regra("fato_negociacao_cripto", Tabelas.FATO_NEGOCIACAO_CRIPTO, "preco e quantidade positivos",
          "validade", lambda df: df.filter((F.col("preco") <= 0) | (F.col("quantidade") <= 0))),
    Regra("fato_negociacao_cripto", Tabelas.FATO_NEGOCIACAO_CRIPTO, "criptoativo conhecido",
          "integridade", _sk_desconhecida("sk_criptoativo"), tolerancia=0.01),
    Regra("fato_negociacao_cripto", Tabelas.FATO_NEGOCIACAO_CRIPTO, "dados com menos de 1h",
          "atualidade", _desatualizada("trade_ts", 1)),
    Regra("agg_ohlcv_cripto_1min", Tabelas.AGG_OHLCV_1MIN, "minima <= abertura,fechamento <= maxima",
          "validade", lambda df: df.filter(
              (F.col("minima") > F.least("abertura", "fechamento"))
              | (F.col("maxima") < F.greatest("abertura", "fechamento")))),
    Regra("fato_preco_cripto", Tabelas.FATO_PRECO_CRIPTO, "dados com menos de 1h", "atualidade",
          _desatualizada("ultima_atualizacao", 1)),
    # --- Quarentena: qualquer mensagem rejeitada nas últimas 24h gera alerta ---
    Regra("silver/_quarentena", Tabelas.SILVER_QUARENTENA, "sem rejeicoes nas ultimas 24h", "validade",
          lambda df: df.filter(F.col("dt_quarentena") >= F.current_timestamp() - F.expr("INTERVAL 24 HOURS"))),
]


def executar_regras(spark: SparkSession, regras: list[Regra] = REGRAS) -> DataFrame:
    resultados = []
    for regra in regras:
        if not tabela_existe(spark, regra.caminho):
            resultados.append((regra.tabela, regra.nome, regra.dimensao, 0, 0, "SEM_DADOS"))
            continue
        df = ler_tabela(spark, regra.caminho)
        total = df.count()
        violacoes = regra.violacoes(df).count() if total else 0
        if total == 0:
            status = "SEM_DADOS"
        elif violacoes <= regra.tolerancia * total:
            status = "OK"
        else:
            status = "FALHA"
        resultados.append((regra.tabela, regra.nome, regra.dimensao, total, violacoes, status))

    return (
        spark.createDataFrame(
            resultados,
            "tabela STRING, regra STRING, dimensao STRING, total_registros LONG, "
            "qtd_violacoes LONG, status STRING",
        )
        .withColumn("percentual_violacao",
                    F.when(F.col("total_registros") > 0,
                           F.round(F.col("qtd_violacoes") / F.col("total_registros") * 100, 4)))
        .withColumn("dt_carga", F.current_timestamp())  # momento da execução
    )
