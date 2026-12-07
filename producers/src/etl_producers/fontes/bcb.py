"""Banco Central do Brasil: SGS (séries temporais) e PTAX (câmbio oficial).

* SGS:  https://dadosabertos.bcb.gov.br/dataset/sgs  (API ``api.bcb.gov.br``)
  - Séries diárias aceitam consultas de no máximo 10 anos; consultamos em
    janelas de 5 anos.
* PTAX: https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/aplicacao
  - ``Moedas``: lista de moedas com cotação PTAX (referência -> dim_moeda);
  - ``CotacaoMoedaPeriodo``: boletins (Abertura, Intermediário, Fechamento).
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

import requests

from etl_producers import config
from etl_producers.util import janelas

SGS_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
OLINDA_PTAX = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata"
FUSO_BRASILIA = ZoneInfo("America/Sao_Paulo")


# ---------------------------------------------------------------------------
# SGS
# ---------------------------------------------------------------------------
def parse_sgs(payload: list[dict]) -> list[tuple[date, float]]:
    """Converte ``[{"data": "02/01/2024", "valor": "11.75"}]`` em tuplas tipadas."""
    observacoes = []
    for item in payload:
        valor = item.get("valor")
        if valor in (None, ""):
            continue
        observacoes.append((datetime.strptime(item["data"], "%d/%m/%Y").date(), float(valor)))
    return observacoes


def buscar_sgs(
    sessao: requests.Session, codigo: str, inicio: date, fim: date
) -> list[tuple[date, float]]:
    resultado: list[tuple[date, float]] = []
    for ini, fim_janela in janelas(inicio, fim, dias=365 * 5):
        resposta = sessao.get(
            SGS_URL.format(codigo=codigo),
            params={
                "formato": "json",
                "dataInicial": ini.strftime("%d/%m/%Y"),
                "dataFinal": fim_janela.strftime("%d/%m/%Y"),
            },
            timeout=config.HTTP_TIMEOUT,
        )
        if resposta.status_code == 404:  # janela sem dados
            continue
        resposta.raise_for_status()
        resultado.extend(parse_sgs(resposta.json()))
    return resultado


# ---------------------------------------------------------------------------
# PTAX
# ---------------------------------------------------------------------------
def buscar_moedas(sessao: requests.Session) -> list[dict]:
    """Retorna ``[{"simbolo", "nome", "tipo_moeda"}]``."""
    resposta = sessao.get(
        f"{OLINDA_PTAX}/Moedas?$top=100&$format=json", timeout=config.HTTP_TIMEOUT
    )
    resposta.raise_for_status()
    return [
        {"simbolo": m["simbolo"], "nome": m["nomeFormatado"], "tipo_moeda": m["tipoMoeda"]}
        for m in resposta.json()["value"]
    ]


def ptax_datahora_para_utc(texto: str) -> datetime:
    """Converte ``"2024-01-02 13:09:27.581"`` (horário de Brasília) para UTC.

    A API devolve frações de segundo com quantidade variável de dígitos.
    """
    base, _, fracao = texto.strip().partition(".")
    dt = datetime.strptime(base, "%Y-%m-%d %H:%M:%S")
    micro = int((fracao or "0").ljust(6, "0")[:6])
    return dt.replace(microsecond=micro, tzinfo=FUSO_BRASILIA).astimezone(timezone.utc)


def parse_ptax(moeda: str, payload: dict) -> list[dict]:
    return [
        {
            "simbolo": moeda,
            "data_hora_cotacao": ptax_datahora_para_utc(item["dataHoraCotacao"]),
            "tipo_boletim": item["tipoBoletim"],
            "cotacao_compra": float(item["cotacaoCompra"]),
            "cotacao_venda": float(item["cotacaoVenda"]),
            "paridade_compra": float(item["paridadeCompra"]),
            "paridade_venda": float(item["paridadeVenda"]),
        }
        for item in payload.get("value", [])
    ]


def buscar_cotacoes_ptax(
    sessao: requests.Session, moeda: str, inicio: date, fim: date
) -> list[dict]:
    cotacoes: list[dict] = []
    for ini, fim_janela in janelas(inicio, fim, dias=365):
        url = (
            f"{OLINDA_PTAX}/CotacaoMoedaPeriodo("
            "moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
            f"?@moeda='{moeda}'&@dataInicial='{ini:%m-%d-%Y}'"
            f"&@dataFinalCotacao='{fim_janela:%m-%d-%Y}'&$format=json&$top=10000"
        )
        resposta = sessao.get(url, timeout=config.HTTP_TIMEOUT)
        resposta.raise_for_status()
        cotacoes.extend(parse_ptax(moeda, resposta.json()))
    return cotacoes
