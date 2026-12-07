"""Quarentena (dead-letter) da camada silver.

Toda mensagem do bronze é validada contra o contrato do seu tópico. Mensagens
inválidas NÃO são descartadas silenciosamente: vão para ``silver/_quarentena``
com o motivo da rejeição, permitindo auditoria e reprocessamento.

Motivos detectados:

* ``json_invalido``           — o payload não é um JSON parseável;
* ``campo_obrigatorio_nulo``  — falta algum campo obrigatório do contrato;
* ``topico_sem_contrato``     — tópico sem esquema registrado.
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import esquemas
from common.config import Topicos

# Contrato de cada tópico: (esquema, campos obrigatórios)
CONTRATOS = {
    Topicos.REF_INDICADORES: (esquemas.REF_INDICADORES, ["fonte", "codigo_serie", "nome", "evento_ts"]),
    Topicos.REF_MOEDAS: (esquemas.REF_MOEDAS, ["simbolo", "nome", "evento_ts"]),
    Topicos.REF_CRIPTOATIVOS: (esquemas.REF_CRIPTOATIVOS, ["id_coingecko", "simbolo", "evento_ts"]),
    Topicos.MACRO_OBSERVACOES: (esquemas.MACRO_OBSERVACOES,
                                ["fonte", "codigo_serie", "data_referencia", "valor", "evento_ts"]),
    Topicos.CAMBIO_PTAX: (esquemas.CAMBIO_PTAX,
                          ["simbolo", "data_hora_cotacao", "tipo_boletim", "cotacao_venda", "evento_ts"]),
    Topicos.CRIPTO_TRADES: (esquemas.CRIPTO_TRADES,
                            ["exchange", "trade_id", "preco", "quantidade", "trade_ts", "evento_ts"]),
    Topicos.CRIPTO_PRECOS: (esquemas.CRIPTO_PRECOS,
                            ["id_coingecko", "moeda_cotacao", "preco", "ultima_atualizacao"]),
    Topicos.CRIPTO_BTC_TRANSACOES: (esquemas.CRIPTO_BTC_TRANSACOES, ["hash", "tx_ts"]),
    Topicos.CRIPTO_BTC_MEMPOOL: (esquemas.CRIPTO_BTC_MEMPOOL, ["snapshot_ts"]),
}


def identificar_invalidos(bronze: DataFrame) -> DataFrame:
    """Retorna as mensagens do lote que violam o contrato do seu tópico."""
    partes = []
    for topico, (esquema, obrigatorios) in CONTRATOS.items():
        df = bronze.filter(F.col("topico") == topico).withColumn(
            "_d", F.from_json("valor", esquema, {"mode": "PERMISSIVE"}))
        algum_nulo = reduce(lambda a, b: a | b, [F.col(f"_d.{c}").isNull() for c in obrigatorios])
        # Spark 3.x devolve uma struct com todos os campos nulos para JSON malformado
        json_invalido = F.col("_d").isNull() | (F.to_json("_d") == F.lit("{}"))
        motivo = (
            F.when(json_invalido, F.lit("json_invalido"))
            .when(algum_nulo, F.lit("campo_obrigatorio_nulo"))
        )
        partes.append(df.withColumn("motivo", motivo).filter(F.col("motivo").isNotNull()).drop("_d"))

    sem_contrato = bronze.filter(~F.col("topico").isin(list(CONTRATOS))).withColumn(
        "motivo", F.lit("topico_sem_contrato"))
    partes.append(sem_contrato)

    return reduce(DataFrame.unionByName, partes).select(
        "topico", "kafka_particao", "kafka_offset", "kafka_timestamp", "chave", "valor", "motivo",
        F.current_timestamp().alias("dt_quarentena"),
    )
