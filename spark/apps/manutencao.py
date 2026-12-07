"""Job 6 — Manutenção do lakehouse (execução sob demanda ou agendada).

1. Retenção: remove dados antigos das tabelas de alto volume
   (bronze cripto, fato_negociacao_cripto, fato_transacao_btc);
2. OPTIMIZE: compacta os arquivos pequenos gerados pelo streaming;
3. VACUUM: remove arquivos não referenciados há mais de 7 dias.

Uso:
    docker compose --profile manutencao run --rm spark-manutencao
"""

from __future__ import annotations

import logging
import os

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common.config import Tabelas
from common.io_delta import tabela_existe
from common.sessao import criar_spark

log = logging.getLogger("manutencao")

RETENCAO_DIAS = int(os.getenv("RETENCAO_DIAS_ALTO_VOLUME", "7"))
VACUUM_HORAS = int(os.getenv("VACUUM_RETENCAO_HORAS", "168"))

RETENCAO = [
    (Tabelas.BRONZE_EVENTOS,
     (F.col("topico").isin("cripto.trades", "cripto.btc.transacoes"))
     & (F.col("data_ingestao") < F.date_sub(F.current_date(), RETENCAO_DIAS))),
    (Tabelas.SILVER_TRADES_CRIPTO,
     F.col("data_negociacao") < F.date_sub(F.current_date(), RETENCAO_DIAS)),
    (Tabelas.SILVER_TRANSACOES_BTC,
     F.col("data_transacao") < F.date_sub(F.current_date(), RETENCAO_DIAS)),
    (Tabelas.FATO_NEGOCIACAO_CRIPTO,
     F.col("data_negociacao") < F.date_sub(F.current_date(), RETENCAO_DIAS)),
    (Tabelas.FATO_TRANSACAO_BTC,
     F.col("data_transacao") < F.date_sub(F.current_date(), RETENCAO_DIAS)),
]


def main() -> None:
    spark = criar_spark("manutencao")

    for caminho, condicao in RETENCAO:
        if tabela_existe(spark, caminho):
            DeltaTable.forPath(spark, caminho).delete(condicao)
            log.info("retenção aplicada em %s (%s dias)", caminho, RETENCAO_DIAS)

    todas = [v for k, v in vars(Tabelas).items() if not k.startswith("_") and isinstance(v, str)]
    for caminho in todas:
        if not tabela_existe(spark, caminho):
            continue
        tabela = DeltaTable.forPath(spark, caminho)
        metricas = tabela.optimize().executeCompaction().select("metrics.*").first()
        tabela.vacuum(VACUUM_HORAS)
        log.info("OPTIMIZE+VACUUM %s: %s arquivos removidos / %s adicionados", caminho,
                 metricas["numFilesRemoved"], metricas["numFilesAdded"])


if __name__ == "__main__":
    main()
