"""Comportamento comum às aplicações produtoras."""

from __future__ import annotations

import logging
from typing import Callable, TypeVar

from etl_producers import config

log = logging.getLogger(__name__)
T = TypeVar("T")


def coletar(descricao: str, chamada_api: Callable[[], T], chamada_mock: Callable[[], T]) -> tuple[T, str]:
    """Executa a coleta respeitando ``SOURCE_MODE``.

    Retorna ``(dados, origem)`` onde origem é ``"api"`` ou ``"mock"``.
    Em ``api`` as falhas são propagadas; em ``auto`` caem para o mock.
    """
    if config.SOURCE_MODE == "mock":
        return chamada_mock(), "mock"
    try:
        return chamada_api(), "api"
    except Exception as exc:  # noqa: BLE001
        if config.SOURCE_MODE == "api":
            raise
        log.warning("%s: API indisponível (%s) — usando dados sintéticos", descricao, exc)
        return chamada_mock(), "mock"


class CacheEnvio:
    """Evita reenviar ao Kafka valores idênticos aos já enviados nesta execução.

    Reduz ruído nos tópicos; reinícios do produtor reenviam tudo, o que é
    seguro porque o pipeline Spark é idempotente.
    """

    def __init__(self) -> None:
        self._ultimo: dict[str, object] = {}

    def mudou(self, chave: str, assinatura: object) -> bool:
        if self._ultimo.get(chave) == assinatura:
            return False
        self._ultimo[chave] = assinatura
        return True
