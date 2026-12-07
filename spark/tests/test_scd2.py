"""Testes do SCD tipo 2 (Delta MERGE) e do lookup point-in-time."""

from datetime import datetime

import pytest
from pyspark.sql import functions as F

from common.scd2 import DimensaoSCD2, aplicar_scd2, buscar_sk


@pytest.fixture
def dim(tmp_path):
    return DimensaoSCD2(
        nome="dim_teste",
        caminho=str(tmp_path / "dim_teste"),
        coluna_sk="sk_teste",
        chaves_naturais=("codigo",),
        atributos_rastreados=("nome", "unidade"),
    )


def _eventos(spark, linhas):
    return spark.createDataFrame(linhas, "codigo STRING, nome STRING, unidade STRING, evento_ts TIMESTAMP")


def _ler(spark, dim):
    return spark.read.format("delta").load(dim.caminho).filter("sk_teste <> -1")


def test_carga_inicial_cria_versao_1_vigente_desde_1900(spark, dim):
    r = aplicar_scd2(spark, _eventos(spark, [("A", "Selic", "%", datetime(2026, 1, 1)),
                                              ("B", "IPCA", "%", datetime(2026, 1, 1))]), dim)
    assert r == {"novos": 2, "alterados": 0}
    df = _ler(spark, dim)
    assert df.count() == 2
    linha = df.filter("codigo = 'A'").first()
    assert linha.versao == 1 and linha.is_current
    assert linha.valid_from == datetime(1900, 1, 1)
    assert linha.valid_to.year == 9999
    # membro desconhecido criado automaticamente
    assert spark.read.format("delta").load(dim.caminho).filter("sk_teste = -1").count() == 1


def test_mudanca_expira_versao_anterior_e_cria_nova(spark, dim):
    aplicar_scd2(spark, _eventos(spark, [("A", "Selic", "%", datetime(2026, 1, 1))]), dim)
    r = aplicar_scd2(spark, _eventos(spark, [("A", "Selic Meta", "% a.a.", datetime(2026, 3, 1))]), dim)
    assert r == {"novos": 0, "alterados": 1}

    versoes = _ler(spark, dim).orderBy("versao").collect()
    assert [v.versao for v in versoes] == [1, 2]
    antiga, nova = versoes
    assert not antiga.is_current and antiga.valid_to == datetime(2026, 3, 1)
    assert nova.is_current and nova.valid_from == datetime(2026, 3, 1)
    assert nova.nome == "Selic Meta"
    assert antiga.sk_teste != nova.sk_teste


def test_evento_identico_e_idempotente(spark, dim):
    eventos = _eventos(spark, [("A", "Selic", "%", datetime(2026, 1, 1))])
    aplicar_scd2(spark, eventos, dim)
    assert aplicar_scd2(spark, eventos, dim) == {"novos": 0, "alterados": 0}
    assert _ler(spark, dim).count() == 1


def test_evento_atrasado_nao_sobrescreve_versao_mais_nova(spark, dim):
    aplicar_scd2(spark, _eventos(spark, [("A", "Selic", "%", datetime(2026, 1, 1))]), dim)
    aplicar_scd2(spark, _eventos(spark, [("A", "Selic v2", "%", datetime(2026, 3, 1))]), dim)
    atrasado = _eventos(spark, [("A", "Selic antigo", "%", datetime(2026, 2, 1))])
    assert aplicar_scd2(spark, atrasado, dim)["alterados"] == 0
    assert _ler(spark, dim).filter("is_current").first().nome == "Selic v2"


def test_lote_com_varios_eventos_da_mesma_chave_usa_o_mais_recente(spark, dim):
    aplicar_scd2(spark, _eventos(spark, [("A", "v1", "%", datetime(2026, 1, 1)),
                                          ("A", "v2", "%", datetime(2026, 1, 2))]), dim)
    assert _ler(spark, dim).first().nome == "v2"


def test_buscar_sk_point_in_time(spark, dim):
    aplicar_scd2(spark, _eventos(spark, [("A", "Selic", "%", datetime(2026, 1, 1))]), dim)
    aplicar_scd2(spark, _eventos(spark, [("A", "Selic v2", "%", datetime(2026, 3, 1))]), dim)
    dimensao = spark.read.format("delta").load(dim.caminho)
    skv1 = dimensao.filter("versao = 1").first().sk_teste
    skv2 = dimensao.filter("versao = 2").first().sk_teste

    fatos = spark.createDataFrame(
        [("A", datetime(2025, 6, 1)), ("A", datetime(2026, 4, 1)), ("Z", datetime(2026, 4, 1))],
        "codigo STRING, ts TIMESTAMP")
    resultado = {(r.codigo, r.ts.month): r.sk_teste
                 for r in buscar_sk(fatos, dimensao, "sk_teste", {"codigo": "codigo"}, "ts").collect()}
    assert resultado[("A", 6)] == skv1   # fato antes da mudança -> versão 1
    assert resultado[("A", 4)] == skv2   # fato depois da mudança -> versão 2
    assert resultado[("Z", 4)] == -1     # membro inexistente -> desconhecido
