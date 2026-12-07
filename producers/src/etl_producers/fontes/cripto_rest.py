"""Fontes cripto via polling HTTP: CoinGecko (preços) e Mempool.space (Bitcoin)."""

from __future__ import annotations

from datetime import datetime

import requests

from etl_producers import config

COINGECKO_MARKETS = "https://api.coingecko.com/api/v3/coins/markets"
MEMPOOL_BASE = "https://mempool.space/api"


def _parse_iso(texto: str | None) -> datetime | None:
    if not texto:
        return None
    return datetime.fromisoformat(texto.replace("Z", "+00:00"))


def parse_coingecko_markets(payload: list[dict], moeda: str) -> list[dict]:
    return [
        {
            "id_coingecko": item["id"],
            "simbolo": item["symbol"].upper(),
            "nome": item["name"],
            "moeda_cotacao": moeda.upper(),
            "preco": item.get("current_price"),
            "market_cap": item.get("market_cap"),
            "volume_24h": item.get("total_volume"),
            "variacao_24h_pct": item.get("price_change_percentage_24h"),
            "market_cap_rank": item.get("market_cap_rank"),
            "ultima_atualizacao": _parse_iso(item.get("last_updated")),
        }
        for item in payload
        if item.get("current_price") is not None
    ]


def buscar_coingecko_markets(sessao: requests.Session, moeda: str) -> list[dict]:
    cabecalhos = {"x-cg-demo-api-key": config.COINGECKO_API_KEY} if config.COINGECKO_API_KEY else {}
    resposta = sessao.get(
        COINGECKO_MARKETS,
        params={"vs_currency": moeda, "ids": ",".join(config.COINGECKO_IDS)},
        headers=cabecalhos,
        timeout=config.HTTP_TIMEOUT,
    )
    resposta.raise_for_status()
    return parse_coingecko_markets(resposta.json(), moeda)


def buscar_mempool(sessao: requests.Session) -> dict:
    """Snapshot do mempool do Bitcoin: tamanho, taxas recomendadas e altura do bloco."""
    mempool = sessao.get(f"{MEMPOOL_BASE}/mempool", timeout=config.HTTP_TIMEOUT)
    mempool.raise_for_status()
    taxas = sessao.get(f"{MEMPOOL_BASE}/v1/fees/recommended", timeout=config.HTTP_TIMEOUT)
    taxas.raise_for_status()
    altura = sessao.get(f"{MEMPOOL_BASE}/blocks/tip/height", timeout=config.HTTP_TIMEOUT)
    altura.raise_for_status()
    return montar_snapshot_mempool(mempool.json(), taxas.json(), int(altura.text))


def montar_snapshot_mempool(mempool: dict, taxas: dict, altura: int) -> dict:
    return {
        "qtd_transacoes": mempool.get("count"),
        "vsize_total": mempool.get("vsize"),
        "taxas_totais_btc": (mempool.get("total_fee") or 0) / 1e8,
        "altura_bloco": altura,
        "taxa_mais_rapida": taxas.get("fastestFee"),
        "taxa_meia_hora": taxas.get("halfHourFee"),
        "taxa_uma_hora": taxas.get("hourFee"),
        "taxa_economica": taxas.get("economyFee"),
        "taxa_minima": taxas.get("minimumFee"),
    }
