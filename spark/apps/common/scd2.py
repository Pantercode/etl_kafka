"""Slowly Changing Dimension tipo 2 com Delta Lake MERGE (PySpark).

Cada dimensão SCD2 possui, além das colunas de negócio:

============  ===============================================================
sk_<nome>     chave substituta (surrogate key) — BIGINT sequencial
hash_diff     SHA-256 dos atributos rastreados (detecção barata de mudança)
valid_from    início da vigência da versão (inclusive)
valid_to      fim da vigência (exclusivo); 9999-12-31 na versão corrente
is_current    TRUE somente na versão vigente
versao        1, 2, 3... por chave natural
dt_carga      momento em que a versão foi gravada
============  ===============================================================

Algoritmo (um único MERGE atômico por micro-batch) — detalhes em
docs/05-scd-tipo-2.md:

1. deduplica o lote: último evento por chave natural;
2. calcula ``hash_diff`` e compara com a versão corrente;
3. classifica: NOVO (chave inexistente), ALTERADO (hash diferente e evento
   mais novo que a vigência atual) ou INALTERADO (descartado);
4. gera surrogate keys (``max(sk) + row_number``) e materializa o resultado
   (evita reavaliação do plano após o commit);
5. monta o *staged updates*: cada ALTERADO aparece duas vezes — com
   ``_merge_key`` = chave natural (para EXPIRAR a versão corrente) e com
   ``_merge_key`` nulo (para INSERIR a nova versão);
6. MERGE: matched -> expira; not matched -> insere.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Sequence

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common.io_delta import tabela_existe

log = logging.getLogger(__name__)

INICIO_VIGENCIA = "1900-01-01 00:00:00"
FIM_VIGENCIA = "9999-12-31 23:59:59"
SK_DESCONHECIDO = -1


@dataclass(frozen=True)
class DimensaoSCD2:
    """Metadados de uma dimensão SCD2."""

    nome: str
    caminho: str
    coluna_sk: str
    chaves_naturais: Sequence[str]
    atributos_rastreados: Sequence[str]
    valores_desconhecido: dict = field(default_factory=dict)

    @property
    def colunas_negocio(self) -> list[str]:
        return [*self.chaves_naturais, *self.atributos_rastreados]

    def esquema(self) -> StructType:
        return StructType(
            [StructField(self.coluna_sk, LongType(), False)]
            + [StructField(c, StringType()) for c in self.colunas_negocio]
            + [
                StructField("hash_diff", StringType()),
                StructField("valid_from", TimestampType()),
                StructField("valid_to", TimestampType()),
                StructField("is_current", BooleanType()),
                StructField("versao", IntegerType()),
                StructField("dt_carga", TimestampType()),
            ]
        )


def hash_atributos(colunas: Sequence[str]) -> Column:
    """SHA-256 dos atributos; nulos viram um marcador para não colidirem com ''."""
    return F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<nulo>")) for c in colunas]),
        256,
    )


def _chave_concatenada(colunas: Sequence[str], prefixo: str = "") -> Column:
    return F.concat_ws("§", *[F.col(f"{prefixo}{c}").cast("string") for c in colunas])


def garantir_dimensao(spark: SparkSession, dim: DimensaoSCD2) -> None:
    """Cria a tabela (se não existir) com o *membro desconhecido* (sk = -1).

    Fatos cujo membro da dimensão ainda não chegou recebem sk = -1 e são
    corrigidos depois (ver ``fatos.carregar_fato_com_reparo``).
    """
    if tabela_existe(spark, dim.caminho):
        return
    desconhecido = {c: dim.valores_desconhecido.get(c, "N/A") for c in dim.colunas_negocio}
    linha = (
        spark.createDataFrame([desconhecido], StructType(
            [StructField(c, StringType()) for c in dim.colunas_negocio]))
        .withColumn(dim.coluna_sk, F.lit(SK_DESCONHECIDO).cast("long"))
        .withColumn("hash_diff", F.lit("N/A"))
        .withColumn("valid_from", F.to_timestamp(F.lit(INICIO_VIGENCIA)))
        .withColumn("valid_to", F.to_timestamp(F.lit(FIM_VIGENCIA)))
        .withColumn("is_current", F.lit(True))
        .withColumn("versao", F.lit(0))
        .withColumn("dt_carga", F.current_timestamp())
        .select(*dim.esquema().fieldNames())
    )
    spark.createDataFrame(linha.rdd, dim.esquema()).write.format("delta").mode("append").save(dim.caminho)
    log.info("dimensão %s criada em %s", dim.nome, dim.caminho)


def aplicar_scd2(
    spark: SparkSession,
    origem: DataFrame,
    dim: DimensaoSCD2,
    coluna_evento: str = "evento_ts",
) -> dict:
    """Aplica as mudanças de ``origem`` na dimensão. Retorna contadores."""
    garantir_dimensao(spark, dim)
    nk = list(dim.chaves_naturais)

    # 1-2) último evento por chave + hash dos atributos rastreados
    janela = Window.partitionBy(*nk).orderBy(F.col(coluna_evento).desc())
    lote = (
        origem.withColumn("_rn", F.row_number().over(janela))
        .filter("_rn = 1")
        .select(
            *[F.col(c).cast("string").alias(c) for c in dim.colunas_negocio],
            F.col(coluna_evento).alias("_evento_ts"),
        )
        .withColumn("hash_diff", hash_atributos(dim.atributos_rastreados))
    )

    alvo = DeltaTable.forPath(spark, dim.caminho)
    alvo_df = alvo.toDF()
    correntes = alvo_df.filter(
        F.col("is_current") & (F.col(dim.coluna_sk) != SK_DESCONHECIDO)
    ).select(
        *nk,
        F.col("hash_diff").alias("_hash_atual"),
        F.col("valid_from").alias("_vigencia_atual"),
        F.col("versao").alias("_versao_atual"),
    )

    # 3) classificação
    comparado = lote.join(correntes, on=nk, how="left")
    novos = (
        comparado.filter(F.col("_hash_atual").isNull())
        .withColumn("valid_from", F.to_timestamp(F.lit(INICIO_VIGENCIA)))
        .withColumn("versao", F.lit(1))
    )
    alterados = (
        comparado.filter(
            F.col("_hash_atual").isNotNull()
            & (F.col("_hash_atual") != F.col("hash_diff"))
            & (F.col("_evento_ts") > F.col("_vigencia_atual"))  # ignora eventos atrasados
        )
        .withColumn("valid_from", F.col("_evento_ts"))
        .withColumn("versao", F.col("_versao_atual") + 1)
    )

    # 4) surrogate keys
    max_sk = alvo_df.agg(F.max(dim.coluna_sk)).first()[0] or 0
    max_sk = max(int(max_sk), 0)
    calculado = (
        novos.unionByName(alterados)
        .withColumn(dim.coluna_sk, (F.row_number().over(Window.orderBy(*nk)) + F.lit(max_sk)).cast("long"))
        .withColumn("valid_to", F.to_timestamp(F.lit(FIM_VIGENCIA)))
        .withColumn("is_current", F.lit(True))
        .withColumn("dt_carga", F.current_timestamp())
        .withColumn("versao", F.col("versao").cast("int"))
        .select(*dim.esquema().fieldNames())
    )
    # Materializa o resultado ANTES do MERGE. Ele foi derivado da própria
    # tabela-alvo; sem isso o Delta poderia reavaliar o plano após o commit
    # (recache por caminho) e obter outra classificação. Dimensões são
    # pequenas, então coletar no driver é barato e torna o MERGE determinístico.
    linhas = calculado.collect()
    if not linhas:
        return {"novos": 0, "alterados": 0}
    inserir = spark.createDataFrame(linhas, dim.esquema())
    qtd_alterados = sum(1 for linha in linhas if linha["versao"] > 1)

    # 5) staged updates
    expiracoes = inserir.filter(F.col("versao") > 1).withColumn("_merge_key", _chave_concatenada(nk))
    insercoes = inserir.withColumn("_merge_key", F.lit(None).cast("string"))
    staged = insercoes.unionByName(expiracoes)

    # 6) MERGE atômico
    (
        alvo.alias("t")
        .merge(
            staged.alias("s"),
            f"{_concat_sql(nk, 't.')} = s._merge_key AND t.is_current = true "
            f"AND t.{dim.coluna_sk} <> {SK_DESCONHECIDO}",
        )
        .whenMatchedUpdate(set={"is_current": "false", "valid_to": "s.valid_from"})
        .whenNotMatchedInsert(values={c: f"s.{c}" for c in dim.esquema().fieldNames()})
        .execute()
    )
    resultado = {"novos": len(linhas) - qtd_alterados, "alterados": qtd_alterados}
    log.info("SCD2 %s: %s", dim.nome, resultado)
    return resultado


def _concat_sql(colunas: Sequence[str], prefixo: str) -> str:
    partes = ", ".join(f"CAST({prefixo}{c} AS STRING)" for c in colunas)
    return f"concat_ws('§', {partes})"


def buscar_sk(
    fato: DataFrame,
    dimensao: DataFrame,
    coluna_sk: str,
    mapa_chaves: dict[str, str],
    coluna_ts_fato: str,
) -> DataFrame:
    """Lookup *point-in-time* da surrogate key.

    Associa cada linha do fato à versão da dimensão vigente no instante do
    fato (``valid_from <= ts < valid_to``). Sem correspondência -> sk = -1.

    ``mapa_chaves``: {coluna_no_fato: coluna_na_dimensao}
    """
    d = dimensao.filter(F.col(coluna_sk) != SK_DESCONHECIDO).select(
        F.col(coluna_sk).alias("_sk"),
        F.col("valid_from").alias("_vf"),
        F.col("valid_to").alias("_vt"),
        *[F.col(col_dim).alias(f"_d_{col_dim}") for col_dim in mapa_chaves.values()],
    )
    condicao = [F.col(f"f.{cf}") == F.col(f"d._d_{cd}") for cf, cd in mapa_chaves.items()]
    condicao += [F.col(f"f.{coluna_ts_fato}") >= F.col("d._vf"),
                 F.col(f"f.{coluna_ts_fato}") < F.col("d._vt")]
    return (
        fato.alias("f")
        .join(F.broadcast(d.alias("d")), condicao, "left")
        .select("f.*", F.coalesce(F.col("d._sk"), F.lit(SK_DESCONHECIDO)).cast("long").alias(coluna_sk))
    )
