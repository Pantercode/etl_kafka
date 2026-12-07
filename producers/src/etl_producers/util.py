"""Utilitários compartilhados: logging, datas, encerramento gracioso."""

from __future__ import annotations

import logging
import os
import signal
import threading
from datetime import date, datetime, timedelta, timezone
from typing import Iterator


def configurar_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def agora_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(dt: datetime) -> str:
    """Serializa um datetime como ISO-8601 em UTC com sufixo ``Z``.

    Datetimes *naive* são assumidos como UTC.
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def agora_iso() -> str:
    return iso_utc(agora_utc())


def epoch_ms_para_iso(epoch_ms: int | float) -> str:
    return iso_utc(datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc))


def janelas(inicio: date, fim: date, dias: int) -> Iterator[tuple[date, date]]:
    """Quebra o intervalo [inicio, fim] em janelas de no máximo ``dias`` dias."""
    atual = inicio
    while atual <= fim:
        fim_janela = min(atual + timedelta(days=dias - 1), fim)
        yield atual, fim_janela
        atual = fim_janela + timedelta(days=1)


class Encerramento:
    """Captura SIGTERM/SIGINT para permitir flush do produtor antes de sair."""

    def __init__(self) -> None:
        self._evento = threading.Event()
        signal.signal(signal.SIGTERM, self._sinal)
        signal.signal(signal.SIGINT, self._sinal)

    def _sinal(self, signum, _frame) -> None:
        logging.getLogger(__name__).info("sinal %s recebido, encerrando...", signum)
        self._evento.set()

    @property
    def solicitado(self) -> bool:
        return self._evento.is_set()

    def aguardar(self, segundos: float) -> bool:
        """Dorme até ``segundos`` ou até o encerramento. Retorna True se encerrou."""
        return self._evento.wait(segundos)
