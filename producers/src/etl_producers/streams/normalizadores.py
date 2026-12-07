"""Normalização das mensagens WebSocket para os contratos do projeto.

Funções puras (sem I/O): fáceis de testar com payloads reais documentados.

Contrato ``cripto.trades`` (todas as exchanges)::

    exchange, simbolo_original, ativo_base, moeda_cotacao, trade_id,
    preco, quantidade, lado ("compra" | "venda", lado AGRESSOR), trade_ts

Contrato ``cripto.btc.transacoes``::

    hash, tx_ts, tamanho_bytes, qtd_inputs, qtd_outputs, valor_total_saida_btc
"""

from __future__ import annotations

from etl_producers.util import epoch_ms_para_iso


# ---------------------------------------------------------------------------
# Conversão de pares: o projeto usa BASE-COTACAO (ex.: BTC-USD)
# ---------------------------------------------------------------------------
def par_para_coinbase(par: str) -> str:
    return par.upper()  # BTC-USD


def par_para_binance(par: str) -> str:
    base, cotacao = par.upper().split("-")
    cotacao = "USDT" if cotacao == "USD" else cotacao  # Binance spot cota em USDT
    return f"{base}{cotacao}".lower()  # btcusdt


def par_para_kraken(par: str) -> str:
    base, cotacao = par.upper().split("-")
    return f"{base}/{cotacao}"  # BTC/USD


def separar_simbolo_binance(simbolo: str) -> tuple[str, str]:
    for cotacao in ("USDT", "USDC", "FDUSD", "BRL", "EUR", "BTC", "ETH"):
        if simbolo.endswith(cotacao) and len(simbolo) > len(cotacao):
            return simbolo[: -len(cotacao)], cotacao
    return simbolo, ""


# ---------------------------------------------------------------------------
# Coinbase Exchange — canal "matches"
# https://docs.cdp.coinbase.com/exchange/docs/websocket-channels#match
# O campo "side" é o lado da ordem MAKER; o agressor é o lado oposto.
# ---------------------------------------------------------------------------
def normalizar_coinbase(msg: dict) -> dict | None:
    if msg.get("type") not in {"match", "last_match"}:
        return None
    base, cotacao = msg["product_id"].split("-")
    return {
        "exchange": "COINBASE",
        "simbolo_original": msg["product_id"],
        "ativo_base": base,
        "moeda_cotacao": cotacao,
        "trade_id": str(msg["trade_id"]),
        "preco": float(msg["price"]),
        "quantidade": float(msg["size"]),
        "lado": "venda" if msg["side"] == "buy" else "compra",
        "trade_ts": msg["time"],
    }


# ---------------------------------------------------------------------------
# Binance — stream combinado "<par>@trade"
# https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams
# "m" = comprador é maker  =>  agressor é o vendedor.
# ---------------------------------------------------------------------------
def normalizar_binance(msg: dict) -> dict | None:
    dados = msg.get("data", msg)
    if dados.get("e") != "trade":
        return None
    base, cotacao = separar_simbolo_binance(dados["s"])
    return {
        "exchange": "BINANCE",
        "simbolo_original": dados["s"],
        "ativo_base": base,
        "moeda_cotacao": cotacao,
        "trade_id": str(dados["t"]),
        "preco": float(dados["p"]),
        "quantidade": float(dados["q"]),
        "lado": "venda" if dados["m"] else "compra",
        "trade_ts": epoch_ms_para_iso(dados["T"]),
    }


# ---------------------------------------------------------------------------
# Kraken WebSocket v2 — canal "trade" (side = lado do agressor)
# https://docs.kraken.com/api/docs/websocket-v2/trade
# ---------------------------------------------------------------------------
def normalizar_kraken(msg: dict) -> list[dict]:
    if msg.get("channel") != "trade" or msg.get("type") not in {"snapshot", "update"}:
        return []
    trades = []
    for item in msg.get("data", []):
        base, cotacao = item["symbol"].split("/")
        trades.append({
            "exchange": "KRAKEN",
            "simbolo_original": item["symbol"],
            "ativo_base": base,
            "moeda_cotacao": cotacao,
            "trade_id": str(item["trade_id"]),
            "preco": float(item["price"]),
            "quantidade": float(item["qty"]),
            "lado": "compra" if item["side"] == "buy" else "venda",
            "trade_ts": item["timestamp"],
        })
    return trades


# ---------------------------------------------------------------------------
# Blockchain.com — transações não confirmadas ("utx")
# https://www.blockchain.com/explorer/api/api_websocket
# ---------------------------------------------------------------------------
def normalizar_blockchain(msg: dict) -> dict | None:
    if msg.get("op") != "utx":
        return None
    tx = msg["x"]
    saidas = tx.get("out", [])
    return {
        "hash": tx["hash"],
        "tx_ts": epoch_ms_para_iso(int(tx["time"]) * 1000),
        "tamanho_bytes": tx.get("size"),
        "qtd_inputs": tx.get("vin_sz", len(tx.get("inputs", []))),
        "qtd_outputs": tx.get("vout_sz", len(saidas)),
        "valor_total_saida_btc": sum(int(s.get("value", 0)) for s in saidas) / 1e8,
    }
