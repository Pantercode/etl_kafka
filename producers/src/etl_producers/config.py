"""Configuração dos produtores, lida de variáveis de ambiente.

Todas as variáveis têm valor padrão para permitir execução sem ``.env``.
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path


def _lista(nome: str, padrao: str) -> list[str]:
    return [item.strip() for item in os.getenv(nome, padrao).split(",") if item.strip()]


def _bool(nome: str, padrao: bool) -> bool:
    return os.getenv(nome, str(padrao)).strip().lower() in {"1", "true", "sim", "yes", "on"}


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

# api | mock | auto  (ver docs/02-fontes-de-dados.md)
SOURCE_MODE = os.getenv("SOURCE_MODE", "auto").strip().lower()
if SOURCE_MODE not in {"api", "mock", "auto"}:
    raise ValueError(f"SOURCE_MODE inválido: {SOURCE_MODE!r} (use api, mock ou auto)")

CONFIG_DIR = Path(os.getenv("CONFIG_DIR", "/app/config"))
CATALOGO_INDICADORES = CONFIG_DIR / "catalogo_indicadores.json"
MOEDAS_OVERRIDES = CONFIG_DIR / "moedas_overrides.json"

BACKFILL_INICIO = date.fromisoformat(os.getenv("BACKFILL_INICIO", "2023-01-01"))
BACKFILL_INICIO_ANUAL = date.fromisoformat(os.getenv("BACKFILL_INICIO_ANUAL", "2000-01-01"))

# ---- Intervalos de coleta (segundos) ---------------------------------------
INTERVALO_REFERENCIAS = int(os.getenv("REFERENCIAS_INTERVALO_SEGUNDOS", "3600"))
INTERVALO_VERIFICACAO_CATALOGO = int(os.getenv("CATALOGO_VERIFICACAO_SEGUNDOS", "10"))
INTERVALO_POR_FONTE = {
    "BCB-SGS": int(os.getenv("INTERVALO_BCB_SGS_SEGUNDOS", "600")),
    "WORLDBANK": int(os.getenv("INTERVALO_WORLDBANK_SEGUNDOS", "86400")),
    "TREASURY": int(os.getenv("INTERVALO_TREASURY_SEGUNDOS", "21600")),
    "FRED": int(os.getenv("INTERVALO_FRED_SEGUNDOS", "3600")),
}
INTERVALO_PTAX = int(os.getenv("INTERVALO_PTAX_SEGUNDOS", "300"))
INTERVALO_COINGECKO = int(os.getenv("INTERVALO_COINGECKO_SEGUNDOS", "60"))
INTERVALO_MEMPOOL = int(os.getenv("INTERVALO_MEMPOOL_SEGUNDOS", "30"))

# Janela re-consultada a cada ciclo incremental (captura revisões das fontes)
LOOKBACK_DIAS = {"diaria": 15, "mensal": 120, "anual": 1100}
LOOKBACK_PTAX_DIAS = int(os.getenv("LOOKBACK_PTAX_DIAS", "5"))

# ---- Fontes ------------------------------------------------------------------
PTAX_MOEDAS = _lista("PTAX_MOEDAS", "USD,EUR,GBP,JPY,CHF,CAD,AUD")
FRED_API_KEY = os.getenv("FRED_API_KEY", "").strip()
COINGECKO_API_KEY = os.getenv("COINGECKO_API_KEY", "").strip()
COINGECKO_IDS = _lista(
    "COINGECKO_IDS", "bitcoin,ethereum,solana,ripple,cardano,dogecoin,tether,binancecoin"
)
COINGECKO_MOEDAS = _lista("COINGECKO_MOEDAS", "usd,brl")

CRIPTO_PARES = _lista("CRIPTO_PARES", "BTC-USD,ETH-USD")
CRIPTO_EXCHANGES = [e.upper() for e in _lista("CRIPTO_EXCHANGES", "COINBASE,BINANCE,KRAKEN")]
BLOCKCHAIN_TX_HABILITADO = _bool("BLOCKCHAIN_TX_HABILITADO", True)

COINBASE_WS_URL = os.getenv("COINBASE_WS_URL", "wss://ws-feed.exchange.coinbase.com")
BINANCE_WS_URL = os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443/stream")
KRAKEN_WS_URL = os.getenv("KRAKEN_WS_URL", "wss://ws.kraken.com/v2")
BLOCKCHAIN_WS_URL = os.getenv("BLOCKCHAIN_WS_URL", "wss://ws.blockchain.info/inv")

# Taxa (eventos/segundo por par) do gerador sintético de trades (SOURCE_MODE=mock)
MOCK_TRADES_POR_SEGUNDO = float(os.getenv("MOCK_TRADES_POR_SEGUNDO", "3"))

HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT_SEGUNDOS", "30"))
USER_AGENT = "etl-kafka-financeiro/1.0 (+https://github.com)"
