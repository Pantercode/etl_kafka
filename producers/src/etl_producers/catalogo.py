"""Leitura do catálogo de indicadores (``config/catalogo_indicadores.json``)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from etl_producers import config

ATRIBUTOS_PUBLICADOS = (
    "fonte",
    "codigo_serie",
    "nome",
    "descricao",
    "unidade",
    "periodicidade",
    "categoria",
    "pais",
)


@dataclass(frozen=True)
class Indicador:
    fonte: str
    codigo_serie: str
    nome: str
    descricao: str
    unidade: str
    periodicidade: str
    categoria: str
    pais: str
    mock: dict = field(default_factory=dict, compare=False, hash=False)

    @property
    def chave(self) -> str:
        return f"{self.fonte}|{self.codigo_serie}"

    def como_referencia(self) -> dict:
        """Payload publicado em ``ref.indicadores`` (sem o bloco ``mock``)."""
        return {attr: getattr(self, attr) for attr in ATRIBUTOS_PUBLICADOS}


def carregar_catalogo(caminho: Path | None = None) -> list[Indicador]:
    caminho = caminho or config.CATALOGO_INDICADORES
    with open(caminho, encoding="utf-8") as arquivo:
        bruto = json.load(arquivo)
    indicadores = []
    for item in bruto["indicadores"]:
        if not item.get("ativo", True):
            continue
        indicadores.append(
            Indicador(
                **{attr: str(item[attr]) for attr in ATRIBUTOS_PUBLICADOS},
                mock=item.get("mock", {}),
            )
        )
    return indicadores
