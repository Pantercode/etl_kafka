"""Produtor de câmbio oficial PTAX (BCB) -> ``cambio.ptax.cotacoes``.

O BCB publica 4 boletins por dia útil (abertura ~10h, dois intermediários e
o fechamento ~13h, horário de Brasília). O produtor consulta a cada
``INTERVALO_PTAX_SEGUNDOS`` os últimos dias, entregando cada boletim poucos
minutos após sua divulgação.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

from etl_producers import config, topicos
from etl_producers.apps.base import CacheEnvio, coletar
from etl_producers.fontes import bcb, mock
from etl_producers.http_client import criar_sessao
from etl_producers.kafka_io import ProdutorJson, aguardar_kafka
from etl_producers.util import Encerramento, agora_iso, iso_utc

log = logging.getLogger("cambio")


def main() -> None:
    aguardar_kafka()
    produtor = ProdutorJson("producer-cambio")
    sessao = criar_sessao()
    encerramento = Encerramento()
    cache = CacheEnvio()
    primeira_vez = True

    while not encerramento.solicitado:
        inicio = config.BACKFILL_INICIO if primeira_vez else date.today() - timedelta(days=config.LOOKBACK_PTAX_DIAS)
        fim = date.today()
        for moeda in config.PTAX_MOEDAS:
            try:
                cotacoes, origem = coletar(
                    f"PTAX:{moeda}",
                    lambda m=moeda: bcb.buscar_cotacoes_ptax(sessao, m, inicio, fim),
                    lambda m=moeda: mock.cotacoes_ptax(m, inicio, fim),
                )
            except Exception:  # noqa: BLE001
                log.exception("falha ao coletar PTAX %s", moeda)
                continue

            evento_ts, enviados = agora_iso(), 0
            for cot in cotacoes:
                data_hora = iso_utc(cot["data_hora_cotacao"])
                chave = f"{moeda}|{data_hora}|{cot['tipo_boletim']}"
                if not cache.mudou(chave, (cot["cotacao_compra"], cot["cotacao_venda"])):
                    continue
                produtor.enviar(topicos.CAMBIO_PTAX, chave, {
                    **cot, "data_hora_cotacao": data_hora, "origem": origem, "evento_ts": evento_ts,
                })
                enviados += 1
            log.info("PTAX %s %s→%s: %s boletins, %s enviados (origem=%s)",
                     moeda, inicio, fim, len(cotacoes), enviados, origem)
        produtor.flush()
        primeira_vez = False
        encerramento.aguardar(config.INTERVALO_PTAX)

    produtor.flush()
