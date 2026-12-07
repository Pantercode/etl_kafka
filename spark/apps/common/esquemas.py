"""Esquemas (StructType) dos contratos JSON publicados no Kafka.

Campos de data/hora chegam como STRING ISO-8601 e são convertidos com
``cast`` em ``io_delta.parse_topico`` — o cast aceita qualquer quantidade de
dígitos de fração e sufixo ``Z``, ao contrário do parser JSON padrão.
"""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


def _s(nome: str) -> StructField:
    return StructField(nome, StringType())


def _d(nome: str) -> StructField:
    return StructField(nome, DoubleType())


REF_INDICADORES = StructType([
    _s("fonte"), _s("codigo_serie"), _s("nome"), _s("descricao"), _s("unidade"),
    _s("periodicidade"), _s("categoria"), _s("pais"), _s("evento_ts"),
])

REF_MOEDAS = StructType([
    _s("simbolo"), _s("nome"), _s("tipo_moeda"), _s("origem"), _s("evento_ts"),
])

REF_CRIPTOATIVOS = StructType([
    _s("id_coingecko"), _s("simbolo"), _s("nome"),
    StructField("market_cap_rank", IntegerType()), _s("origem"), _s("evento_ts"),
])

MACRO_OBSERVACOES = StructType([
    _s("fonte"), _s("codigo_serie"), _s("data_referencia"), _d("valor"), _s("origem"),
    _s("evento_ts"),
])

CAMBIO_PTAX = StructType([
    _s("simbolo"), _s("data_hora_cotacao"), _s("tipo_boletim"),
    _d("cotacao_compra"), _d("cotacao_venda"), _d("paridade_compra"), _d("paridade_venda"),
    _s("origem"), _s("evento_ts"),
])

CRIPTO_TRADES = StructType([
    _s("exchange"), _s("simbolo_original"), _s("ativo_base"), _s("moeda_cotacao"),
    _s("trade_id"), _d("preco"), _d("quantidade"), _s("lado"), _s("trade_ts"), _s("evento_ts"),
])

CRIPTO_PRECOS = StructType([
    _s("id_coingecko"), _s("simbolo"), _s("nome"), _s("moeda_cotacao"), _d("preco"),
    _d("market_cap"), _d("volume_24h"), _d("variacao_24h_pct"),
    StructField("market_cap_rank", IntegerType()), _s("ultima_atualizacao"), _s("origem"),
    _s("evento_ts"),
])

CRIPTO_BTC_TRANSACOES = StructType([
    _s("hash"), _s("tx_ts"), StructField("tamanho_bytes", IntegerType()),
    StructField("qtd_inputs", IntegerType()), StructField("qtd_outputs", IntegerType()),
    _d("valor_total_saida_btc"), _s("evento_ts"),
])

CRIPTO_BTC_MEMPOOL = StructType([
    StructField("qtd_transacoes", LongType()), StructField("vsize_total", LongType()),
    _d("taxas_totais_btc"), StructField("altura_bloco", LongType()),
    _d("taxa_mais_rapida"), _d("taxa_meia_hora"), _d("taxa_uma_hora"), _d("taxa_economica"),
    _d("taxa_minima"), _s("snapshot_ts"), _s("origem"), _s("evento_ts"),
])
