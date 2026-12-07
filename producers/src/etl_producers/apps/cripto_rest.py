"""Produtor cripto por polling HTTP.

* CoinGecko ``/coins/markets`` (a cada 60s, USD e BRL):
    - ``cripto.precos``     -> snapshot de preço/market cap (fato periódico)
    - ``ref.criptoativos``  -> nome/símbolo/ranking (dimensão SCD2)
* Mempool.space (a cada 30s):
    - ``cripto.btc.mempool`` -> tamanho do mempool e taxas recomendadas
"""

from __future__ import annotations

import logging
import time

from etl_producers import config, topicos
from etl_producers.apps.base import CacheEnvio, coletar
from etl_producers.fontes import cripto_rest
from etl_producers.fontes.mock import MercadoCriptoSintetico
from etl_producers.http_client import criar_sessao
from etl_producers.kafka_io import ProdutorJson, aguardar_kafka
from etl_producers.util import Encerramento, agora_iso, iso_utc

log = logging.getLogger("cripto_rest")


def publicar_coingecko(produtor: ProdutorJson, sessao, sintetico: MercadoCriptoSintetico,
                       cache_ref: CacheEnvio, cache_preco: CacheEnvio) -> None:
    evento_ts = agora_iso()
    for moeda in config.COINGECKO_MOEDAS:
        mercados, origem = coletar(
            f"CoinGecko:{moeda}",
            lambda m=moeda: cripto_rest.buscar_coingecko_markets(sessao, m),
            lambda m=moeda: sintetico.mercados(config.COINGECKO_IDS, m),
        )
        enviados = 0
        for item in mercados:
            ts = iso_utc(item["ultima_atualizacao"]) if item["ultima_atualizacao"] else evento_ts
            chave_preco = f"{item['id_coingecko']}|{item['moeda_cotacao']}"
            if cache_preco.mudou(chave_preco, ts):
                produtor.enviar(topicos.CRIPTO_PRECOS, f"{chave_preco}|{ts}", {
                    **item, "ultima_atualizacao": ts, "origem": origem, "evento_ts": evento_ts,
                })
                enviados += 1
            referencia = {k: item[k] for k in ("id_coingecko", "simbolo", "nome", "market_cap_rank")}
            if cache_ref.mudou(item["id_coingecko"], tuple(referencia.values())):
                produtor.enviar(topicos.REF_CRIPTOATIVOS, item["id_coingecko"],
                                {**referencia, "origem": origem, "evento_ts": evento_ts})
        log.info("CoinGecko %s: %s ativos, %s preços enviados (origem=%s)",
                 moeda, len(mercados), enviados, origem)


def publicar_mempool(produtor: ProdutorJson, sessao, sintetico: MercadoCriptoSintetico) -> None:
    snapshot, origem = coletar("Mempool.space", lambda: cripto_rest.buscar_mempool(sessao),
                               sintetico.mempool)
    agora = agora_iso()
    produtor.enviar(topicos.CRIPTO_BTC_MEMPOOL, "mempool",
                    {**snapshot, "snapshot_ts": agora, "origem": origem, "evento_ts": agora})


def main() -> None:
    aguardar_kafka()
    produtor = ProdutorJson("producer-cripto-rest")
    sessao = criar_sessao()
    encerramento = Encerramento()
    sintetico = MercadoCriptoSintetico()
    cache_ref, cache_preco = CacheEnvio(), CacheEnvio()
    proximo = {"coingecko": 0.0, "mempool": 0.0}

    while not encerramento.solicitado:
        agora = time.time()
        if agora >= proximo["coingecko"]:
            try:
                publicar_coingecko(produtor, sessao, sintetico, cache_ref, cache_preco)
            except Exception:  # noqa: BLE001
                log.exception("falha na coleta CoinGecko")
            proximo["coingecko"] = agora + config.INTERVALO_COINGECKO
        if agora >= proximo["mempool"]:
            try:
                publicar_mempool(produtor, sessao, sintetico)
            except Exception:  # noqa: BLE001
                log.exception("falha na coleta Mempool.space")
            proximo["mempool"] = agora + config.INTERVALO_MEMPOOL
        produtor.flush()
        encerramento.aguardar(1)

    produtor.flush()
