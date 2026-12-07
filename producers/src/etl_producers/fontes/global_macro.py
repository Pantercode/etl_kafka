"""Fontes macroeconômicas globais (listadas em conduktor/public-streaming-api).

* World Bank  — https://api.worldbank.org/v2  (sem autenticação, dados anuais)
* US Treasury — https://api.fiscaldata.treasury.gov (sem autenticação)
* FRED        — https://api.stlouisfed.org/fred (requer API key gratuita)

Todas retornam ``list[tuple[date, float]]`` para manter um contrato único com
o produtor ``macro``.
"""

from __future__ import annotations

from datetime import date

import requests

from etl_producers import config

WORLDBANK_URL = "https://api.worldbank.org/v2/country/{pais}/indicator/{indicador}"
TREASURY_URL = (
    "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/debt_to_penny"
)
FRED_URL = "https://api.stlouisfed.org/fred/series/observations"


# ---------------------------------------------------------------------------
# World Bank — codigo_serie no formato "<INDICADOR>@<PAIS_ISO3>"
# ---------------------------------------------------------------------------
def parse_worldbank(payload: list) -> list[tuple[date, float]]:
    if not isinstance(payload, list) or len(payload) < 2 or payload[1] is None:
        return []
    return [
        (date(int(item["date"]), 1, 1), float(item["value"]))
        for item in payload[1]
        if item.get("value") is not None
    ]


def buscar_worldbank(
    sessao: requests.Session, codigo_serie: str, inicio: date, fim: date
) -> list[tuple[date, float]]:
    indicador, _, pais = codigo_serie.partition("@")
    resposta = sessao.get(
        WORLDBANK_URL.format(pais=pais, indicador=indicador),
        params={"format": "json", "date": f"{inicio.year}:{fim.year}", "per_page": 1000},
        timeout=config.HTTP_TIMEOUT,
    )
    resposta.raise_for_status()
    return parse_worldbank(resposta.json())


# ---------------------------------------------------------------------------
# US Treasury — Debt to the Penny (paginado)
# ---------------------------------------------------------------------------
def parse_treasury(payload: dict) -> list[tuple[date, float]]:
    return [
        (date.fromisoformat(item["record_date"]), float(item["tot_pub_debt_out_amt"]))
        for item in payload.get("data", [])
        if item.get("tot_pub_debt_out_amt") not in (None, "", "null")
    ]


def buscar_treasury(
    sessao: requests.Session, _codigo_serie: str, inicio: date, fim: date
) -> list[tuple[date, float]]:
    resultado: list[tuple[date, float]] = []
    pagina = 1
    while True:
        resposta = sessao.get(
            TREASURY_URL,
            params={
                "fields": "record_date,tot_pub_debt_out_amt",
                "filter": f"record_date:gte:{inicio.isoformat()},record_date:lte:{fim.isoformat()}",
                "sort": "record_date",
                "page[size]": 1000,
                "page[number]": pagina,
            },
            timeout=config.HTTP_TIMEOUT,
        )
        resposta.raise_for_status()
        corpo = resposta.json()
        resultado.extend(parse_treasury(corpo))
        total_paginas = int(corpo.get("meta", {}).get("total-pages", 1) or 1)
        if pagina >= total_paginas:
            return resultado
        pagina += 1


# ---------------------------------------------------------------------------
# FRED
# ---------------------------------------------------------------------------
def parse_fred(payload: dict) -> list[tuple[date, float]]:
    return [
        (date.fromisoformat(obs["date"]), float(obs["value"]))
        for obs in payload.get("observations", [])
        if obs.get("value") not in (None, "", ".")
    ]


def buscar_fred(
    sessao: requests.Session, codigo_serie: str, inicio: date, fim: date
) -> list[tuple[date, float]]:
    if not config.FRED_API_KEY:
        raise RuntimeError("FRED_API_KEY não configurada")
    resposta = sessao.get(
        FRED_URL,
        params={
            "series_id": codigo_serie,
            "api_key": config.FRED_API_KEY,
            "file_type": "json",
            "observation_start": inicio.isoformat(),
            "observation_end": fim.isoformat(),
        },
        timeout=config.HTTP_TIMEOUT,
    )
    resposta.raise_for_status()
    return parse_fred(resposta.json())
