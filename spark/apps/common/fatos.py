"""Carga de fatos com tratamento de *late-arriving dimensions*.

Problema: um fato pode chegar antes do membro da dimensão correspondente
(ex.: um indicador recém-adicionado ao catálogo). Nesse caso o lookup devolve
sk = -1 (membro desconhecido).

Solução (sem concorrência de escrita — um único escritor por tabela):

1. Os jobs gold processam, NO MESMO micro-batch, primeiro as dimensões e
   depois os fatos — a ordem é garantida pela orquestração do foreachBatch;
2. ``carregar_fato_com_reparo`` recarrega, além das chaves do lote, as chaves
   que hoje estão com sk = -1, refazendo o lookup a partir da silver;
3. ``reparar_membros_desconhecidos`` é chamado quando uma dimensão muda e na
   inicialização do job, mesmo que não cheguem fatos novos.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import reduce
from typing import Callable, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.io_delta import ler_tabela, tabela_existe, upsert
from common.scd2 import SK_DESCONHECIDO

import logging

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class DefinicaoFato:
    """Como (re)construir um fato a partir da sua tabela silver."""

    nome: str
    caminho_silver: str
    caminho_fato: str
    chaves: Sequence[str]
    colunas_sk: Sequence[str]
    construir: Callable[[SparkSession, DataFrame], DataFrame]
    condicao_update: str
    particoes: Sequence[str] | None = None


def _chaves_pendentes(spark: SparkSession, fato: DefinicaoFato) -> DataFrame | None:
    if not tabela_existe(spark, fato.caminho_fato):
        return None
    sem_membro = reduce(lambda a, b: a | b, [F.col(c) == SK_DESCONHECIDO for c in fato.colunas_sk])
    return ler_tabela(spark, fato.caminho_fato).filter(sem_membro).select(*fato.chaves)


def carregar_fato_com_reparo(spark: SparkSession, fato: DefinicaoFato, lote: DataFrame | None) -> None:
    """MERGE do fato para as chaves do ``lote`` + chaves hoje sem membro (sk = -1)."""
    chaves_alvo = lote.select(*fato.chaves) if lote is not None else None
    pendentes = _chaves_pendentes(spark, fato)
    if pendentes is not None:
        chaves_alvo = pendentes if chaves_alvo is None else chaves_alvo.unionByName(pendentes)
    if chaves_alvo is None or not tabela_existe(spark, fato.caminho_silver):
        return
    chaves_alvo = chaves_alvo.distinct()
    if lote is None and chaves_alvo.isEmpty():
        return
    linhas = ler_tabela(spark, fato.caminho_silver).join(chaves_alvo, list(fato.chaves), "left_semi")
    upsert(spark, fato.construir(spark, linhas), fato.caminho_fato, fato.chaves,
           condicao_update=fato.condicao_update, particoes=fato.particoes)


def reparar_membros_desconhecidos(spark: SparkSession, fatos: Sequence[DefinicaoFato]) -> None:
    """Refaz o lookup das linhas com sk = -1 (sem depender da chegada de fatos novos)."""
    for fato in fatos:
        pendentes = _chaves_pendentes(spark, fato)
        if pendentes is None:
            continue
        qtd = pendentes.count()
        if qtd:
            log.info("%s: reparando %s linhas com membro desconhecido", fato.nome, qtd)
            carregar_fato_com_reparo(spark, fato, None)
