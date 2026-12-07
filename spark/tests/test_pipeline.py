"""Testes de parsing, quarentena, idempotência de MERGE, dim_tempo e marts."""

import json
from datetime import date, datetime

from pyspark.sql import functions as F

from common import esquemas
from common.config import Topicos
from common.dimensoes import construir_dim_tempo, faixa_ranking
from common.io_delta import inserir_novos, parse_topico, ultimo_por_chave, upsert
from common.quarentena import identificar_invalidos

BRONZE_DDL = ("topico STRING, kafka_particao INT, kafka_offset LONG, kafka_timestamp TIMESTAMP, "
              "chave STRING, valor STRING")


def _bronze(spark, mensagens):
    linhas = [(topico, 0, i, datetime(2026, 1, 1), "k", valor) for i, (topico, valor) in enumerate(mensagens)]
    return spark.createDataFrame(linhas, BRONZE_DDL)


OBS_OK = json.dumps({"fonte": "BCB-SGS", "codigo_serie": "432", "data_referencia": "2026-01-02",
                     "valor": 15.0, "origem": "api", "evento_ts": "2026-01-02T10:00:00.123456Z"})


def test_parse_topico_tipa_datas_e_timestamps(spark):
    df = parse_topico(_bronze(spark, [(Topicos.MACRO_OBSERVACOES, OBS_OK)]), Topicos.MACRO_OBSERVACOES,
                      esquemas.MACRO_OBSERVACOES, colunas_data=["data_referencia"])
    linha = df.first()
    assert linha.data_referencia == date(2026, 1, 2)
    assert linha.evento_ts == datetime(2026, 1, 2, 10, 0, 0, 123456)


def test_quarentena_detecta_json_invalido_e_campo_faltante(spark):
    sem_valor = json.dumps({"fonte": "BCB-SGS", "codigo_serie": "432", "data_referencia": "2026-01-02",
                            "evento_ts": "2026-01-02T10:00:00Z"})
    bronze = _bronze(spark, [
        (Topicos.MACRO_OBSERVACOES, OBS_OK),
        (Topicos.MACRO_OBSERVACOES, "isto nao e json"),
        (Topicos.MACRO_OBSERVACOES, sem_valor),
        ("cripto.desconhecido", "{}"),
    ])
    motivos = sorted(r.motivo for r in identificar_invalidos(bronze).collect())
    assert motivos == ["campo_obrigatorio_nulo", "json_invalido", "topico_sem_contrato"]


def test_upsert_e_idempotente_e_respeita_ordem_dos_eventos(spark, tmp_path):
    caminho = str(tmp_path / "silver")
    ddl = "k STRING, valor DOUBLE, evento_ts TIMESTAMP"
    upsert(spark, spark.createDataFrame([("a", 1.0, datetime(2026, 1, 2))], ddl), caminho, ["k"],
           condicao_update="s.evento_ts >= t.evento_ts")
    # reprocessamento do mesmo lote não duplica
    upsert(spark, spark.createDataFrame([("a", 1.0, datetime(2026, 1, 2))], ddl), caminho, ["k"],
           condicao_update="s.evento_ts >= t.evento_ts")
    # evento mais antigo não sobrescreve
    upsert(spark, spark.createDataFrame([("a", 9.0, datetime(2026, 1, 1))], ddl), caminho, ["k"],
           condicao_update="s.evento_ts >= t.evento_ts")
    df = spark.read.format("delta").load(caminho)
    assert df.count() == 1 and df.first().valor == 1.0


def test_inserir_novos_nao_duplica(spark, tmp_path):
    caminho = str(tmp_path / "fato")
    df = spark.createDataFrame([("x", 1, date(2026, 1, 1)), ("y", 2, date(2026, 1, 1))],
                               "id STRING, v INT, dia DATE")
    inserir_novos(spark, df, caminho, ["id"], coluna_particao="dia")
    inserir_novos(spark, df, caminho, ["id"], coluna_particao="dia")
    assert spark.read.format("delta").load(caminho).count() == 2


def test_ultimo_por_chave(spark):
    df = spark.createDataFrame([("a", 1, datetime(2026, 1, 1)), ("a", 2, datetime(2026, 1, 3)),
                                ("b", 3, datetime(2026, 1, 2))], "k STRING, v INT, evento_ts TIMESTAMP")
    assert {r.k: r.v for r in ultimo_por_chave(df, ["k"]).collect()} == {"a": 2, "b": 3}


def test_dim_tempo(spark):
    df = construir_dim_tempo(spark, "2026-01-01", "2026-12-31")
    assert df.count() == 365
    natal = df.filter(F.col("sk_data") == 20261225).first()
    assert natal.nome_mes == "Dezembro" and natal.nome_dia_semana == "Sexta" and natal.dia_util
    assert df.filter("ultimo_dia_mes").count() == 12


def test_faixa_ranking(spark):
    df = spark.createDataFrame([(1,), (30,), (None,)], "market_cap_rank INT")
    assert [r.f for r in df.select(faixa_ranking().alias("f")).collect()] == [
        "Top 10", "Top 26-50", "Sem ranking"]


def test_mart_juro_real_aplica_equacao_de_fisher(spark):
    from batch_analytics import mart_juro_real

    variacoes = spark.createDataFrame([
        ("BCB-SGS", "432", date(2026, 1, 15), 15.0, None),
        ("BCB-SGS", "4389", date(2026, 1, 15), 14.9, None),
        ("BCB-SGS", "433", date(2026, 1, 1), 0.4, 5.0),
    ], "fonte STRING, codigo_serie STRING, data_referencia DATE, valor DOUBLE, acumulado_12m_pct DOUBLE")
    linha = mart_juro_real(variacoes).first()
    assert linha.ano_mes == "2026-01"
    assert abs(linha.juro_real_selic_pct - ((1.15 / 1.05) - 1) * 100) < 1e-9
    assert linha.regime_monetario == "fortemente contracionista"
