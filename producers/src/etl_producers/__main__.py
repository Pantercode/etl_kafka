"""Ponto de entrada: ``python -m etl_producers <aplicacao>``."""

from __future__ import annotations

import importlib
import sys

from etl_producers.util import configurar_logging

APLICACOES = {
    "referencias": "etl_producers.apps.referencias",
    "macro": "etl_producers.apps.macro",
    "cambio": "etl_producers.apps.cambio",
    "cripto_rest": "etl_producers.apps.cripto_rest",
    "cripto_ws": "etl_producers.apps.cripto_ws",
}


def main() -> int:
    if len(sys.argv) < 2 or sys.argv[1] not in APLICACOES:
        print(f"uso: python -m etl_producers <{'|'.join(APLICACOES)}>", file=sys.stderr)
        return 2
    configurar_logging()
    modulo = importlib.import_module(APLICACOES[sys.argv[1]])
    modulo.main()
    return 0


if __name__ == "__main__":
    sys.exit(main())
