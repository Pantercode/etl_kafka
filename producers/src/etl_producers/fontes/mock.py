"""Gerador de dados sintéticos para operação offline (SOURCE_MODE=mock|auto).

Os valores de séries macro e PTAX são **determinísticos** por (série, data):
reenviar a mesma data gera o mesmo valor, preservando a idempotência do
pipeline. Preços cripto e trades seguem um passeio aleatório em memória.
Todo evento sintético é marcado com ``origem = "mock"``.
"""

from __future__ import annotations

import hashlib
import math
import random
import time
from datetime import date, datetime, time as dtime, timedelta, timezone
from zoneinfo import ZoneInfo

FUSO_BRASILIA = ZoneInfo("America/Sao_Paulo")

MOEDAS_PTAX = [
    {"simbolo": "AUD", "nome": "Dolar australiano", "tipo_moeda": "B"},
    {"simbolo": "CAD", "nome": "Dolar canadense", "tipo_moeda": "A"},
    {"simbolo": "CHF", "nome": "Franco suico", "tipo_moeda": "A"},
    {"simbolo": "DKK", "nome": "Coroa dinamarquesa", "tipo_moeda": "A"},
    {"simbolo": "EUR", "nome": "Euro", "tipo_moeda": "B"},
    {"simbolo": "GBP", "nome": "Libra Esterlina", "tipo_moeda": "B"},
    {"simbolo": "JPY", "nome": "Iene", "tipo_moeda": "A"},
    {"simbolo": "NOK", "nome": "Coroa norueguesa", "tipo_moeda": "A"},
    {"simbolo": "SEK", "nome": "Coroa sueca", "tipo_moeda": "A"},
    {"simbolo": "USD", "nome": "Dolar dos Estados Unidos", "tipo_moeda": "A"},
]
BASE_PTAX = {"USD": 5.2, "EUR": 5.7, "GBP": 6.6, "JPY": 0.035, "CHF": 5.9,
             "CAD": 3.8, "AUD": 3.4, "DKK": 0.76, "NOK": 0.49, "SEK": 0.5}
BASE_CRIPTO_USD = {"bitcoin": 95000.0, "ethereum": 3500.0, "solana": 200.0, "ripple": 2.2,
                   "cardano": 0.9, "dogecoin": 0.35, "tether": 1.0, "binancecoin": 650.0}
SIMBOLO_CRIPTO = {"bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL", "ripple": "XRP",
                  "cardano": "ADA", "dogecoin": "DOGE", "tether": "USDT", "binancecoin": "BNB"}
BRL_POR_USD = 5.2


def _rng(*partes: object) -> random.Random:
    semente = int(hashlib.sha256("|".join(map(str, partes)).encode()).hexdigest()[:16], 16)
    return random.Random(semente)


def datas_do_periodo(inicio: date, fim: date, periodicidade: str) -> list[date]:
    if periodicidade == "anual":
        return [date(ano, 1, 1) for ano in range(inicio.year, fim.year + 1) if date(ano, 1, 1) >= inicio]
    if periodicidade == "mensal":
        datas, atual = [], date(inicio.year, inicio.month, 1)
        while atual <= fim:
            if atual >= inicio:
                datas.append(atual)
            atual = date(atual.year + (atual.month // 12), atual.month % 12 + 1, 1)
        return datas
    # diária: somente dias úteis (seg-sex)
    return [inicio + timedelta(days=i) for i in range((fim - inicio).days + 1)
            if (inicio + timedelta(days=i)).weekday() < 5]


def serie_macro(codigo: str, base: float, vol: float, inicio: date, fim: date,
                periodicidade: str) -> list[tuple[date, float]]:
    """Série suave (senoide lenta + ruído) determinística por data."""
    pontos = []
    for dia in datas_do_periodo(inicio, fim, periodicidade):
        ruido = _rng(codigo, dia).gauss(0, 0.3)
        valor = base * (1 + vol * (math.sin(dia.toordinal() / 90) + ruido))
        pontos.append((dia, round(valor, 6)))
    return pontos


def cotacoes_ptax(moeda: str, inicio: date, fim: date) -> list[dict]:
    """Quatro boletins por dia útil (Abertura, 2x Intermediário, Fechamento)."""
    boletins = [(dtime(10, 4), "Abertura"), (dtime(11, 4), "Intermediário"),
                (dtime(12, 4), "Intermediário"), (dtime(13, 4), "Fechamento")]
    base = BASE_PTAX.get(moeda, 1.0)
    cotacoes = []
    for dia in datas_do_periodo(inicio, fim, "diaria"):
        for hora, tipo in boletins:
            rng = _rng("ptax", moeda, dia, hora)
            meio = base * (1 + 0.04 * math.sin(dia.toordinal() / 60) + rng.gauss(0, 0.004))
            momento = datetime.combine(dia, hora, tzinfo=FUSO_BRASILIA).astimezone(timezone.utc)
            if momento > datetime.now(timezone.utc):
                continue
            cotacoes.append({
                "simbolo": moeda,
                "data_hora_cotacao": momento,
                "tipo_boletim": tipo,
                "cotacao_compra": round(meio * 0.9997, 6),
                "cotacao_venda": round(meio * 1.0003, 6),
                "paridade_compra": round(meio / BASE_PTAX["USD"], 6),
                "paridade_venda": round(meio / BASE_PTAX["USD"] * 1.0001, 6),
            })
    return cotacoes


class MercadoCriptoSintetico:
    """Passeio aleatório de preços para CoinGecko e trades de exchanges."""

    def __init__(self) -> None:
        self._precos = dict(BASE_CRIPTO_USD)
        self._rng = random.Random()
        self._trade_id = int(time.time() * 1000)

    def mercados(self, ids: list[str], moeda: str) -> list[dict]:
        agora = datetime.now(timezone.utc)
        fator = BRL_POR_USD if moeda.lower() == "brl" else 1.0
        resultado = []
        for rank, id_ in enumerate(ids, start=1):
            preco_usd = self._avancar(id_)
            resultado.append({
                "id_coingecko": id_,
                "simbolo": SIMBOLO_CRIPTO.get(id_, id_[:4].upper()),
                "nome": id_.capitalize(),
                "moeda_cotacao": moeda.upper(),
                "preco": round(preco_usd * fator, 8),
                "market_cap": round(preco_usd * fator * 1e7 / rank, 2),
                "volume_24h": round(preco_usd * fator * 1e5, 2),
                "variacao_24h_pct": round(self._rng.gauss(0, 2.5), 4),
                "market_cap_rank": rank,
                "ultima_atualizacao": agora,
            })
        return resultado

    def _avancar(self, id_: str) -> float:
        preco = self._precos.get(id_, 10.0) * math.exp(self._rng.gauss(0, 0.0008))
        self._precos[id_] = preco
        return preco

    def preco_par(self, base: str) -> float:
        id_ = next((k for k, v in SIMBOLO_CRIPTO.items() if v == base), base.lower())
        return self._avancar(id_)

    def proximo_trade_id(self) -> str:
        self._trade_id += 1
        return str(self._trade_id)

    def lado(self) -> str:
        return self._rng.choice(["compra", "venda"])

    def quantidade(self) -> float:
        return round(self._rng.expovariate(20), 8)

    def mempool(self) -> dict:
        return {
            "qtd_transacoes": self._rng.randint(3_000, 150_000),
            "vsize_total": self._rng.randint(1_000_000, 300_000_000),
            "taxas_totais_btc": round(self._rng.uniform(0.5, 30), 8),
            "altura_bloco": 870_000 + int(time.time() // 600) % 100_000,
            "taxa_mais_rapida": self._rng.randint(5, 60),
            "taxa_meia_hora": self._rng.randint(4, 40),
            "taxa_uma_hora": self._rng.randint(3, 30),
            "taxa_economica": self._rng.randint(1, 10),
            "taxa_minima": 1,
        }

    def transacao_btc(self) -> dict:
        return {
            "hash": hashlib.sha256(str(self._rng.random()).encode()).hexdigest(),
            "tx_ts": datetime.now(timezone.utc),
            "tamanho_bytes": self._rng.randint(150, 5000),
            "qtd_inputs": self._rng.randint(1, 10),
            "qtd_outputs": self._rng.randint(1, 10),
            "valor_total_saida_btc": round(self._rng.expovariate(2), 8),
        }
