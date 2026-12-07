"""Produtor Kafka JSON com entrega confiável.

Configuração adotada:

* ``acks=all`` + ``enable.idempotence=true``: sem duplicatas causadas por
  re-tentativas do próprio produtor e sem perda de mensagens confirmadas;
* ``compression.type=lz4``: menor tráfego, baixo custo de CPU;
* ``linger.ms=50``: agrupa mensagens em lotes (melhor throughput).

Mesmo assim a semântica fim-a-fim é *at-least-once* (um produtor reiniciado
pode reenviar dados); os jobs Spark são idempotentes (MERGE por chave natural).
"""

from __future__ import annotations

import json
import logging
import time

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient

from etl_producers import config

log = logging.getLogger(__name__)


def aguardar_kafka(tentativas: int = 30, intervalo: float = 5.0) -> None:
    """Bloqueia até o broker responder (evita falhas na subida do ambiente)."""
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS})
    for tentativa in range(1, tentativas + 1):
        try:
            admin.list_topics(timeout=5)
            log.info("Kafka disponível em %s", config.KAFKA_BOOTSTRAP_SERVERS)
            return
        except KafkaException as exc:
            log.warning("Kafka indisponível (%s/%s): %s", tentativa, tentativas, exc)
            time.sleep(intervalo)
    raise RuntimeError("Kafka não ficou disponível a tempo")


class ProdutorJson:
    def __init__(self, client_id: str) -> None:
        self._produtor = Producer(
            {
                "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
                "client.id": client_id,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "lz4",
                "linger.ms": 50,
                "message.timeout.ms": 120_000,
            }
        )
        self.enviadas = 0
        self.falhas = 0

    def _callback(self, erro, msg) -> None:
        if erro is not None:
            self.falhas += 1
            log.error("falha ao entregar mensagem em %s: %s", msg.topic(), erro)
        else:
            self.enviadas += 1

    def enviar(self, topico: str, chave: str, valor: dict) -> None:
        payload = json.dumps(valor, ensure_ascii=False, default=str).encode("utf-8")
        while True:
            try:
                self._produtor.produce(
                    topico, key=chave.encode("utf-8"), value=payload, on_delivery=self._callback
                )
                break
            except BufferError:
                # Fila local cheia: libera callbacks e tenta novamente.
                self._produtor.poll(0.5)
        self._produtor.poll(0)

    def poll(self, timeout: float = 0) -> None:
        self._produtor.poll(timeout)

    def flush(self, timeout: float = 30) -> None:
        pendentes = self._produtor.flush(timeout)
        if pendentes:
            log.warning("%s mensagens ainda pendentes após flush", pendentes)
