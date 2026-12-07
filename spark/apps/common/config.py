"""Configuração central: caminhos do lakehouse, tópicos e parâmetros de streaming.

Layout do lakehouse (volume Docker ``lakehouse`` montado em /opt/lakehouse)::

    /opt/lakehouse/
    ├── bronze/eventos_kafka/          # eventos brutos (append-only)
    ├── silver/<entidade>/             # dados tipados, deduplicados (MERGE)
    ├── gold/dim_* | fato_* | agg_*    # modelo dimensional (estrela)
    ├── gold/mart_*                    # marts analíticos (batch_analytics)
    ├── gold/qualidade_dados/          # resultados das checagens de DQ
    └── _checkpoints/<query>/          # estado/offsets do Structured Streaming
"""

from __future__ import annotations

import os

LAKEHOUSE = os.getenv("LAKEHOUSE_PATH", "/opt/lakehouse").rstrip("/")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_PATTERN = os.getenv("KAFKA_TOPIC_PATTERN", r"(ref|macro|cambio|cripto)\..*")
KAFKA_MAX_OFFSETS_POR_TRIGGER = os.getenv("KAFKA_MAX_OFFSETS_POR_TRIGGER", "100000")

TRIGGER_BRONZE = os.getenv("TRIGGER_BRONZE", "10 seconds")
TRIGGER_MACRO = os.getenv("TRIGGER_MACRO", "30 seconds")
TRIGGER_CRIPTO = os.getenv("TRIGGER_CRIPTO", "15 seconds")

FUSO_BRASIL = "America/Sao_Paulo"

POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/dw")
POSTGRES_USER = os.getenv("POSTGRES_USER", "dw")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "dw")


def bronze(nome: str) -> str:
    return f"{LAKEHOUSE}/bronze/{nome}"


def silver(nome: str) -> str:
    return f"{LAKEHOUSE}/silver/{nome}"


def gold(nome: str) -> str:
    return f"{LAKEHOUSE}/gold/{nome}"


def checkpoint(nome: str) -> str:
    return f"{LAKEHOUSE}/_checkpoints/{nome}"


class Topicos:
    REF_INDICADORES = "ref.indicadores"
    REF_MOEDAS = "ref.moedas"
    REF_CRIPTOATIVOS = "ref.criptoativos"
    MACRO_OBSERVACOES = "macro.observacoes"
    CAMBIO_PTAX = "cambio.ptax.cotacoes"
    CRIPTO_TRADES = "cripto.trades"
    CRIPTO_PRECOS = "cripto.precos"
    CRIPTO_BTC_TRANSACOES = "cripto.btc.transacoes"
    CRIPTO_BTC_MEMPOOL = "cripto.btc.mempool"


class Tabelas:
    # Bronze
    BRONZE_EVENTOS = bronze("eventos_kafka")
    # Silver
    SILVER_REF_INDICADORES = silver("ref_indicadores")
    SILVER_REF_MOEDAS = silver("ref_moedas")
    SILVER_REF_CRIPTOATIVOS = silver("ref_criptoativos")
    SILVER_OBSERVACOES_MACRO = silver("observacoes_macro")
    SILVER_COTACOES_PTAX = silver("cotacoes_ptax")
    SILVER_PRECOS_CRIPTO = silver("precos_cripto")
    SILVER_TRADES_CRIPTO = silver("trades_cripto")
    SILVER_TRANSACOES_BTC = silver("transacoes_btc")
    SILVER_MEMPOOL_BTC = silver("mempool_btc")
    SILVER_QUARENTENA = silver("_quarentena")
    # Gold — dimensões
    DIM_TEMPO = gold("dim_tempo")
    DIM_INDICADOR = gold("dim_indicador")
    DIM_MOEDA = gold("dim_moeda")
    DIM_CRIPTOATIVO = gold("dim_criptoativo")
    DIM_EXCHANGE = gold("dim_exchange")
    # Gold — fatos
    FATO_INDICADOR = gold("fato_indicador_economico")
    FATO_COTACAO_CAMBIO = gold("fato_cotacao_cambio")
    FATO_PRECO_CRIPTO = gold("fato_preco_cripto")
    FATO_NEGOCIACAO_CRIPTO = gold("fato_negociacao_cripto")
    FATO_TRANSACAO_BTC = gold("fato_transacao_btc")
    FATO_MEMPOOL_BTC = gold("fato_mempool_btc")
    AGG_OHLCV_1MIN = gold("agg_ohlcv_cripto_1min")
    AGG_TRANSACOES_BTC_1MIN = gold("agg_transacoes_btc_1min")
    # Gold — marts analíticos (batch)
    MART_INDICADORES_VARIACAO = gold("mart_indicadores_variacao")
    MART_JURO_REAL = gold("mart_juro_real")
    MART_CAMBIO_VOLATILIDADE = gold("mart_cambio_volatilidade")
    MART_CRIPTO_ARBITRAGEM = gold("mart_cripto_arbitragem")
    MART_CRIPTO_RESUMO_DIARIO = gold("mart_cripto_resumo_diario")
    QUALIDADE_DADOS = gold("qualidade_dados")
