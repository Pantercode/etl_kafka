"""Produtor cripto em STREAMING real (WebSocket) -> Kafka.

* Coinbase, Binance e Kraken -> ``cripto.trades`` (negócios executados)
* Blockchain.com             -> ``cripto.btc.transacoes`` (mempool em tempo real)

Cada conector roda em uma task asyncio independente; a queda de uma exchange
não afeta as demais. Com ``SOURCE_MODE=mock`` um gerador sintético substitui
os WebSockets (útil sem internet).
"""

from __future__ import annotations

import asyncio
import logging
import random
import signal
from collections import Counter

from etl_producers import config, topicos
from etl_producers.fontes.mock import MercadoCriptoSintetico
from etl_producers.kafka_io import ProdutorJson, aguardar_kafka
from etl_producers.streams import conectores
from etl_producers.util import agora_iso, iso_utc

log = logging.getLogger("cripto_ws")


class Publicador:
    def __init__(self) -> None:
        self.produtor = ProdutorJson("producer-cripto-ws")
        self.contadores: Counter[str] = Counter()

    def trade(self, evento: dict) -> None:
        par = f"{evento['ativo_base']}-{evento['moeda_cotacao']}"
        self.produtor.enviar(topicos.CRIPTO_TRADES, f"{evento['exchange']}|{par}",
                             {**evento, "evento_ts": agora_iso()})
        self.contadores[evento["exchange"]] += 1

    def transacao(self, evento: dict) -> None:
        self.produtor.enviar(topicos.CRIPTO_BTC_TRANSACOES, evento["hash"],
                             {**evento, "evento_ts": agora_iso()})
        self.contadores["BLOCKCHAIN"] += 1


async def _encaminhar(fluxo, publicar) -> None:
    async for evento in fluxo:
        publicar(evento)


async def _sintetico_trades(pub: Publicador) -> None:
    mercado = MercadoCriptoSintetico()
    intervalo = 1 / max(config.MOCK_TRADES_POR_SEGUNDO, 0.1)
    while True:
        for exchange in config.CRIPTO_EXCHANGES:
            for par in config.CRIPTO_PARES:
                base, cotacao = par.split("-")
                pub.trade({
                    "exchange": exchange, "simbolo_original": par, "ativo_base": base,
                    "moeda_cotacao": "USDT" if exchange == "BINANCE" and cotacao == "USD" else cotacao,
                    "trade_id": mercado.proximo_trade_id(),
                    "preco": round(mercado.preco_par(base) * random.uniform(0.9995, 1.0005), 2),
                    "quantidade": mercado.quantidade(), "lado": mercado.lado(),
                    "trade_ts": agora_iso(),
                })
        if config.BLOCKCHAIN_TX_HABILITADO:
            tx = mercado.transacao_btc()
            pub.transacao({**tx, "tx_ts": iso_utc(tx["tx_ts"])})
        await asyncio.sleep(intervalo)


async def _relatorio(pub: Publicador) -> None:
    while True:
        await asyncio.sleep(30)
        pub.produtor.poll(0)
        log.info("eventos publicados (acumulado): %s | falhas de entrega: %s",
                 dict(pub.contadores), pub.produtor.falhas)


async def executar() -> None:
    pub = Publicador()
    tarefas = [asyncio.create_task(_relatorio(pub))]

    if config.SOURCE_MODE == "mock":
        log.info("SOURCE_MODE=mock: gerando trades sintéticos")
        tarefas.append(asyncio.create_task(_sintetico_trades(pub)))
    else:
        for exchange in config.CRIPTO_EXCHANGES:
            fabrica = conectores.CONECTORES_EXCHANGE.get(exchange)
            if fabrica is None:
                log.warning("exchange não suportada: %s", exchange)
                continue
            tarefas.append(asyncio.create_task(_encaminhar(fabrica(config.CRIPTO_PARES), pub.trade)))
        if config.BLOCKCHAIN_TX_HABILITADO:
            tarefas.append(asyncio.create_task(_encaminhar(conectores.blockchain(), pub.transacao)))

    parar = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sinal in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sinal, parar.set)
    await parar.wait()

    log.info("encerrando conectores...")
    for tarefa in tarefas:
        tarefa.cancel()
    await asyncio.gather(*tarefas, return_exceptions=True)
    pub.produtor.flush()


def main() -> None:
    aguardar_kafka()
    asyncio.run(executar())
