"""Testes dos normalizadores WebSocket com payloads no formato documentado."""

from etl_producers.streams import normalizadores as norm


def test_coinbase_lado_agressor_e_oposto_ao_maker():
    msg = {"type": "match", "trade_id": 10, "product_id": "BTC-USD", "size": "0.01",
           "price": "95000.10", "side": "buy", "time": "2024-12-06T12:00:00.123456Z"}
    evento = norm.normalizar_coinbase(msg)
    assert evento["lado"] == "venda"
    assert evento["ativo_base"] == "BTC" and evento["moeda_cotacao"] == "USD"
    assert norm.normalizar_coinbase({"type": "subscriptions"}) is None


def test_binance_combinado():
    msg = {"stream": "btcusdt@trade", "data": {
        "e": "trade", "E": 1733486400000, "s": "BTCUSDT", "t": 123, "p": "95000.00",
        "q": "0.002", "T": 1733486400000, "m": True}}
    evento = norm.normalizar_binance(msg)
    assert evento["ativo_base"] == "BTC" and evento["moeda_cotacao"] == "USDT"
    assert evento["lado"] == "venda"
    assert evento["trade_ts"].startswith("2024-12-06T12:00:00")


def test_kraken_v2_snapshot_e_update():
    msg = {"channel": "trade", "type": "update", "data": [
        {"symbol": "BTC/USD", "side": "buy", "price": 95000.0, "qty": 0.5,
         "ord_type": "market", "trade_id": 42, "timestamp": "2024-12-06T12:00:00.000000Z"}]}
    [evento] = norm.normalizar_kraken(msg)
    assert evento["lado"] == "compra" and evento["trade_id"] == "42"
    assert norm.normalizar_kraken({"channel": "heartbeat"}) == []


def test_blockchain_soma_saidas_em_btc():
    msg = {"op": "utx", "x": {"hash": "abc", "time": 1733486400, "size": 250, "vin_sz": 1,
                               "vout_sz": 2, "out": [{"value": 50_000_000}, {"value": 25_000_000}]}}
    evento = norm.normalizar_blockchain(msg)
    assert evento["valor_total_saida_btc"] == 0.75
    assert evento["qtd_outputs"] == 2


def test_conversao_de_pares():
    assert norm.par_para_binance("BTC-USD") == "btcusdt"
    assert norm.par_para_kraken("ETH-USD") == "ETH/USD"
    assert norm.separar_simbolo_binance("ETHUSDT") == ("ETH", "USDT")
