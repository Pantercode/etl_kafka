"""Produtor de indicadores macroeconômicos -> ``macro.observacoes``.

Fontes: BCB/SGS, World Bank, US Treasury e FRED (catálogo em
``config/catalogo_indicadores.json``).

Estratégia de coleta por indicador:
1. primeira execução: carga histórica desde ``BACKFILL_INICIO`` (ou
   ``BACKFILL_INICIO_ANUAL`` para séries anuais);
2. ciclos seguintes (intervalo por fonte): re-consulta uma janela recente
   (lookback) para capturar dados novos E revisões de valores já publicados.

Somente observações novas ou alteradas são enviadas (``CacheEnvio``).
"""

from __future__ import annotations

import logging
import time
from datetime import date, timedelta

from etl_producers import config, topicos
from etl_producers.apps.base import CacheEnvio, coletar
from etl_producers.catalogo import Indicador, carregar_catalogo
from etl_producers.fontes import bcb, global_macro, mock
from etl_producers.http_client import criar_sessao
from etl_producers.kafka_io import ProdutorJson, aguardar_kafka
from etl_producers.util import Encerramento, agora_iso

log = logging.getLogger("macro")

BUSCADORES = {
    "BCB-SGS": bcb.buscar_sgs,
    "WORLDBANK": global_macro.buscar_worldbank,
    "TREASURY": global_macro.buscar_treasury,
    "FRED": global_macro.buscar_fred,
}


def _inicio(indicador: Indicador, primeira_vez: bool) -> date:
    if primeira_vez:
        return config.BACKFILL_INICIO_ANUAL if indicador.periodicidade == "anual" else config.BACKFILL_INICIO
    return date.today() - timedelta(days=config.LOOKBACK_DIAS.get(indicador.periodicidade, 30))


def _habilitado(indicador: Indicador) -> bool:
    if indicador.fonte not in BUSCADORES:
        log.warning("fonte desconhecida no catálogo: %s", indicador.fonte)
        return False
    if indicador.fonte == "FRED" and not config.FRED_API_KEY and config.SOURCE_MODE != "mock":
        return False
    return True


def coletar_indicador(sessao, indicador: Indicador, inicio: date, fim: date):
    buscar = BUSCADORES[indicador.fonte]
    return coletar(
        f"{indicador.fonte}:{indicador.codigo_serie}",
        lambda: buscar(sessao, indicador.codigo_serie, inicio, fim),
        lambda: mock.serie_macro(indicador.chave, float(indicador.mock.get("base", 100)),
                                 float(indicador.mock.get("vol", 0.05)), inicio, fim,
                                 indicador.periodicidade),
    )


def main() -> None:
    aguardar_kafka()
    produtor = ProdutorJson("producer-macro")
    sessao = criar_sessao()
    encerramento = Encerramento()
    cache = CacheEnvio()
    proxima_execucao: dict[str, float] = {}
    ja_carregados: set[str] = set()

    if not config.FRED_API_KEY and config.SOURCE_MODE != "mock":
        log.info("FRED_API_KEY ausente: séries FRED desabilitadas")

    while not encerramento.solicitado:
        for indicador in carregar_catalogo():  # recarregado a cada ciclo
            if encerramento.solicitado:
                break
            if not _habilitado(indicador) or time.time() < proxima_execucao.get(indicador.chave, 0):
                continue

            primeira_vez = indicador.chave not in ja_carregados
            inicio, fim = _inicio(indicador, primeira_vez), date.today()
            try:
                observacoes, origem = coletar_indicador(sessao, indicador, inicio, fim)
            except Exception:  # noqa: BLE001
                log.exception("falha em %s; nova tentativa em 60s", indicador.chave)
                proxima_execucao[indicador.chave] = time.time() + 60
                continue

            evento_ts, enviados = agora_iso(), 0
            for data_ref, valor in observacoes:
                chave = f"{indicador.chave}|{data_ref.isoformat()}"
                if not cache.mudou(chave, valor):
                    continue
                produtor.enviar(topicos.MACRO_OBSERVACOES, chave, {
                    "fonte": indicador.fonte,
                    "codigo_serie": indicador.codigo_serie,
                    "data_referencia": data_ref.isoformat(),
                    "valor": valor,
                    "origem": origem,
                    "evento_ts": evento_ts,
                })
                enviados += 1

            ja_carregados.add(indicador.chave)
            proxima_execucao[indicador.chave] = time.time() + config.INTERVALO_POR_FONTE[indicador.fonte]
            log.info("%s [%s] %s→%s: %s observações, %s enviadas (origem=%s)",
                     indicador.chave, indicador.nome, inicio, fim, len(observacoes), enviados, origem)
        produtor.flush()
        encerramento.aguardar(5)

    produtor.flush()
