"""Produtor de dados de REFERÊNCIA (alimentam as dimensões SCD2).

* ``ref.indicadores``: catálogo de indicadores (arquivo JSON versionado);
* ``ref.moedas``: moedas PTAX (API Olinda/BCB + overrides locais).

O catálogo é monitorado: ao salvar alterações no arquivo, as referências são
republicadas em segundos — o job Spark detecta a mudança de atributos e cria
uma nova versão na dimensão (SCD tipo 2). Ver docs/05-scd-tipo-2.md.
"""

from __future__ import annotations

import json
import logging
import time

from etl_producers import config, topicos
from etl_producers.apps.base import coletar
from etl_producers.catalogo import carregar_catalogo
from etl_producers.fontes import bcb, mock
from etl_producers.http_client import criar_sessao
from etl_producers.kafka_io import ProdutorJson, aguardar_kafka
from etl_producers.util import Encerramento, agora_iso

log = logging.getLogger("referencias")


def _carregar_overrides() -> dict:
    try:
        with open(config.MOEDAS_OVERRIDES, encoding="utf-8") as arquivo:
            return json.load(arquivo).get("moedas", {})
    except FileNotFoundError:
        return {}


def _mtime_configs() -> tuple[float, float]:
    def mtime(caminho) -> float:
        try:
            return caminho.stat().st_mtime
        except FileNotFoundError:
            return 0.0

    return mtime(config.CATALOGO_INDICADORES), mtime(config.MOEDAS_OVERRIDES)


def publicar(produtor: ProdutorJson, sessao) -> None:
    evento_ts = agora_iso()

    indicadores = carregar_catalogo()
    for indicador in indicadores:
        produtor.enviar(topicos.REF_INDICADORES, indicador.chave,
                        {**indicador.como_referencia(), "evento_ts": evento_ts})

    moedas, origem = coletar("PTAX/Moedas", lambda: bcb.buscar_moedas(sessao),
                             lambda: list(mock.MOEDAS_PTAX))
    overrides = _carregar_overrides()
    for moeda in moedas:
        moeda = {**moeda, **overrides.get(moeda["simbolo"], {})}
        produtor.enviar(topicos.REF_MOEDAS, moeda["simbolo"],
                        {**moeda, "origem": origem, "evento_ts": evento_ts})

    produtor.flush()
    log.info("referências publicadas: %s indicadores, %s moedas (origem=%s)",
             len(indicadores), len(moedas), origem)


def main() -> None:
    aguardar_kafka()
    produtor = ProdutorJson("producer-referencias")
    sessao = criar_sessao()
    encerramento = Encerramento()

    ultima_publicacao = 0.0
    mtimes = None
    while not encerramento.solicitado:
        mtimes_atuais = _mtime_configs()
        alterou = mtimes is not None and mtimes_atuais != mtimes
        if alterou:
            log.info("alteração detectada nos arquivos de configuração — republicando")
        if alterou or time.time() - ultima_publicacao >= config.INTERVALO_REFERENCIAS:
            try:
                publicar(produtor, sessao)
                ultima_publicacao = time.time()
            except Exception:  # noqa: BLE001
                log.exception("falha ao publicar referências; nova tentativa em 60s")
                ultima_publicacao = time.time() - config.INTERVALO_REFERENCIAS + 60
        mtimes = mtimes_atuais
        encerramento.aguardar(config.INTERVALO_VERIFICACAO_CATALOGO)

    produtor.flush()
