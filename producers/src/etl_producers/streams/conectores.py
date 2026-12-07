"""Conectores WebSocket assíncronos com reconexão automática (backoff exponencial).

Cada conector é um *async generator* que produz eventos já normalizados.
A reconexão é transparente: quedas de conexão (inclusive o desligamento
programado de 24h da Binance) apenas geram um aviso no log.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable, Iterable

import websockets

from etl_producers import config
from etl_producers.streams import normalizadores as norm

log = logging.getLogger(__name__)


async def _consumir(
    nome: str,
    url: str,
    mensagens_inscricao: list[dict],
    normalizar: Callable[[dict], Iterable[dict] | dict | None],
) -> AsyncIterator[dict]:
    espera = 1.0
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20,
                                          max_size=2**22, open_timeout=20) as ws:
                for inscricao in mensagens_inscricao:
                    await ws.send(json.dumps(inscricao))
                log.info("[%s] conectado em %s", nome, url)
                espera = 1.0
                async for bruto in ws:
                    try:
                        msg = json.loads(bruto)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(msg, dict) and msg.get("type") == "error":
                        log.error("[%s] erro do servidor: %s", nome, msg)
                        continue
                    resultado = normalizar(msg) if isinstance(msg, dict) else None
                    if resultado is None:
                        continue
                    if isinstance(resultado, dict):
                        yield resultado
                    else:
                        for evento in resultado:
                            yield evento
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — qualquer falha => reconectar
            log.warning("[%s] conexão perdida (%s); reconectando em %.0fs", nome, exc, espera)
            await asyncio.sleep(espera)
            espera = min(espera * 2, 60)


def coinbase(pares: list[str]) -> AsyncIterator[dict]:
    inscricao = {
        "type": "subscribe",
        "product_ids": [norm.par_para_coinbase(p) for p in pares],
        "channels": ["matches"],
    }
    return _consumir("COINBASE", config.COINBASE_WS_URL, [inscricao], norm.normalizar_coinbase)


def binance(pares: list[str]) -> AsyncIterator[dict]:
    streams = "/".join(f"{norm.par_para_binance(p)}@trade" for p in pares)
    url = f"{config.BINANCE_WS_URL}?streams={streams}"
    return _consumir("BINANCE", url, [], norm.normalizar_binance)


def kraken(pares: list[str]) -> AsyncIterator[dict]:
    inscricao = {
        "method": "subscribe",
        "params": {"channel": "trade", "symbol": [norm.par_para_kraken(p) for p in pares]},
    }
    return _consumir("KRAKEN", config.KRAKEN_WS_URL, [inscricao], norm.normalizar_kraken)


def blockchain() -> AsyncIterator[dict]:
    return _consumir("BLOCKCHAIN", config.BLOCKCHAIN_WS_URL, [{"op": "unconfirmed_sub"}],
                     norm.normalizar_blockchain)


CONECTORES_EXCHANGE = {"COINBASE": coinbase, "BINANCE": binance, "KRAKEN": kraken}
