"""Job 3 — Bronze -> Silver -> Gold (domínio CRIPTO, alto volume, quase tempo real).

Cada foreachBatch grava primeiro a silver (dados tipados e deduplicados:
silver/precos_cripto, trades_cripto, transacoes_btc, mempool_btc) e em
seguida o gold. Queries de streaming:

=========================  =================================  ==========================
query                      técnica PySpark                    destino (gold)
=========================  =================================  ==========================
coingecko                  foreachBatch orquestrado:          dim_criptoativo (SCD2) e
                           SCD2 -> fato -> reparo             fato_preco_cripto
trades                     dedup no stream (watermark) +      fato_negociacao_cripto
                           append idempotente (txnVersion)
ohlcv_1min                 watermark + window + dedup         agg_ohlcv_cripto_1min
tx_btc                     dedup no stream (watermark) +      fato_transacao_btc
                           append idempotente (txnVersion)
transacoes_btc_1min        watermark + window (append)        agg_transacoes_btc_1min
mempool_btc                foreachBatch + MERGE insert-only   fato_mempool_btc
=========================  =================================  ==========================
"""

from __future__ import annotations

import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import esquemas
from common.config import TRIGGER_CRIPTO, Tabelas, Topicos, checkpoint
from common.dimensoes import DIM_CRIPTOATIVO, faixa_ranking, publicar_dim_exchange
from common.fatos import DefinicaoFato, carregar_fato_com_reparo, reparar_membros_desconhecidos
from common.io_delta import (
    aguardar_queries,
    aguardar_tabela,
    anexar_idempotente,
    iniciar_foreach_batch,
    inserir_novos,
    ler_stream_bronze,
    ler_tabela,
    parse_topico,
    sk_data,
    ultimo_por_chave,
    upsert,
)
from common.scd2 import SK_DESCONHECIDO, aplicar_scd2, buscar_sk, garantir_dimensao
from common.sessao import criar_spark

log = logging.getLogger("stream_gold_cripto")

WATERMARK_TRADES = "2 minutes"
WATERMARK_TRANSACOES = "5 minutes"


# ---------------------------------------------------------------------------
# CoinGecko: dimensão SCD2 (criptoativos) + fato periódico (preços)
# Processados na MESMA query, dimensão antes do fato (ver common/fatos.py).
# ---------------------------------------------------------------------------
CHAVES_PRECO = ["id_coingecko", "moeda_cotacao", "ultima_atualizacao"]


def construir_fato_preco(spark: SparkSession, precos: DataFrame) -> DataFrame:
    """Grão: ativo x moeda de cotação x atualização da CoinGecko."""
    dim = ler_tabela(spark, Tabelas.DIM_CRIPTOATIVO)
    return (
        buscar_sk(precos, dim, "sk_criptoativo", {"id_coingecko": "id_coingecko"}, "ultima_atualizacao")
        .select(
            sk_data("data_snapshot").alias("sk_data"), "sk_criptoativo", "id_coingecko", "simbolo",
            "moeda_cotacao", "preco", "market_cap", "volume_24h", "variacao_24h_pct",
            "market_cap_rank", "ultima_atualizacao", "data_snapshot", "origem", "evento_ts",
            F.current_timestamp().alias("dt_carga"),
        )
    )


FATO_PRECO = DefinicaoFato(
    nome="fato_preco_cripto",
    caminho_silver=Tabelas.SILVER_PRECOS_CRIPTO,
    caminho_fato=Tabelas.FATO_PRECO_CRIPTO,
    chaves=CHAVES_PRECO,
    colunas_sk=["sk_criptoativo"],
    construir=construir_fato_preco,
    condicao_update="t.sk_criptoativo <> s.sk_criptoativo",
    particoes=["data_snapshot"],
)


def processar_ref_criptoativos(spark: SparkSession, lote: DataFrame) -> int:
    df = parse_topico(lote, Topicos.REF_CRIPTOATIVOS, esquemas.REF_CRIPTOATIVOS)
    if df.isEmpty():
        return 0
    df = (ultimo_por_chave(df, ["id_coingecko"]).drop("kafka_timestamp")
          .withColumn("faixa_ranking", faixa_ranking()))
    upsert(spark, df, Tabelas.SILVER_REF_CRIPTOATIVOS, ["id_coingecko"],
           condicao_update="s.evento_ts >= t.evento_ts")
    resultado = aplicar_scd2(spark, df, DIM_CRIPTOATIVO)
    return resultado["novos"] + resultado["alterados"]


def processar_precos(spark: SparkSession, lote: DataFrame) -> None:
    df = parse_topico(lote, Topicos.CRIPTO_PRECOS, esquemas.CRIPTO_PRECOS,
                      colunas_timestamp=["evento_ts", "ultima_atualizacao"])
    if df.isEmpty():
        return
    df = (ultimo_por_chave(df, CHAVES_PRECO).drop("kafka_timestamp")
          .withColumn("data_snapshot", F.to_date("ultima_atualizacao")))
    inserir_novos(spark, df, Tabelas.SILVER_PRECOS_CRIPTO, CHAVES_PRECO, coluna_particao="data_snapshot")
    carregar_fato_com_reparo(spark, FATO_PRECO, df)


def processar_coingecko(lote: DataFrame, _batch_id: int) -> None:
    """Orquestra: dimensão SCD2 -> fato -> reparo de membros desconhecidos."""
    spark = lote.sparkSession
    lote = lote.persist()
    try:
        mudancas = processar_ref_criptoativos(spark, lote)
        processar_precos(spark, lote)
        if mudancas:
            reparar_membros_desconhecidos(spark, [FATO_PRECO])
    finally:
        lote.unpersist()


# ---------------------------------------------------------------------------
# Fato transacional: negociações (trades) das exchanges
# ---------------------------------------------------------------------------
CHAVES_TRADE = ["exchange", "simbolo_original", "trade_id"]


def stream_trades(bronze: DataFrame) -> DataFrame:
    """Trades tipados e deduplicados NO STREAM (estado limitado pelo watermark)."""
    return (
        parse_topico(bronze, Topicos.CRIPTO_TRADES, esquemas.CRIPTO_TRADES,
                     colunas_timestamp=["evento_ts", "trade_ts"])
        .withWatermark("trade_ts", WATERMARK_TRADES)
        .dropDuplicatesWithinWatermark(CHAVES_TRADE)
    )


def processar_trades(lote: DataFrame, batch_id: int) -> None:
    """Silver + fato via append idempotente (txnAppId/txnVersion), sem MERGE.

    O lote já chega deduplicado (``stream_trades``); o custo por batch é
    proporcional ao tamanho do lote, não ao tamanho da tabela.
    """
    spark = lote.sparkSession
    df = lote.drop("kafka_timestamp").withColumn("data_negociacao", F.to_date("trade_ts")).persist()
    if df.isEmpty():
        df.unpersist()
        return
    anexar_idempotente(df, Tabelas.SILVER_TRADES_CRIPTO, "silver_trades_cripto", batch_id,
                       ["data_negociacao"])

    dim_cripto = ler_tabela(spark, Tabelas.DIM_CRIPTOATIVO)
    dim_exchange = ler_tabela(spark, Tabelas.DIM_EXCHANGE).select(
        F.col("codigo_exchange").alias("exchange"), "sk_exchange")

    fato = (
        buscar_sk(df, dim_cripto, "sk_criptoativo", {"ativo_base": "simbolo"}, "trade_ts")
        .join(F.broadcast(dim_exchange), "exchange", "left")
        .select(
            sk_data("data_negociacao").alias("sk_data"),
            "sk_criptoativo",
            F.coalesce("sk_exchange", F.lit(SK_DESCONHECIDO)).alias("sk_exchange"),
            "exchange",
            F.concat_ws("-", "ativo_base", "moeda_cotacao").alias("par"),
            "ativo_base", "moeda_cotacao", "trade_id", "lado", "preco", "quantidade",
            F.round(F.col("preco") * F.col("quantidade"), 8).alias("valor_nocional"),
            "trade_ts", "data_negociacao",
            ((F.unix_micros("evento_ts") - F.unix_micros("trade_ts")) / 1000).alias("latencia_ingestao_ms"),
            "evento_ts",
            F.current_timestamp().alias("dt_carga"),
        )
    )
    anexar_idempotente(fato, Tabelas.FATO_NEGOCIACAO_CRIPTO, "fato_negociacao_cripto", batch_id,
                       ["data_negociacao"])
    df.unpersist()
    reparar_trades_se_dimensao_mudou(spark)


_versao_dim_cripto_reparada: list[int] = [-1]  # estado do driver entre micro-batches


def reparar_trades_se_dimensao_mudou(spark: SparkSession) -> None:
    """Corrige trades com ``sk_criptoativo = -1`` quando a dimensão ganha uma nova versão.

    Executado pela PRÓPRIA query de trades (único escritor do fato). A versão
    Delta da dimensão (``history(1)``) é o gatilho, então o custo é zero
    enquanto a dimensão não muda. O lookup é refeito a partir do próprio fato
    (``ativo_base`` + ``trade_ts``), sem precisar reler a silver.
    """
    versao = DeltaTable.forPath(spark, Tabelas.DIM_CRIPTOATIVO).history(1).first()["version"]
    if versao == _versao_dim_cripto_reparada[0]:
        return
    chaves = ["exchange", "par", "trade_id", "data_negociacao"]
    orfaos = (ler_tabela(spark, Tabelas.FATO_NEGOCIACAO_CRIPTO)
              .filter(F.col("sk_criptoativo") == SK_DESCONHECIDO)
              .select(*chaves, "ativo_base", "trade_ts"))
    corrigidos = (
        buscar_sk(orfaos, ler_tabela(spark, Tabelas.DIM_CRIPTOATIVO), "sk_criptoativo",
                  {"ativo_base": "simbolo"}, "trade_ts")
        .filter(F.col("sk_criptoativo") != SK_DESCONHECIDO)
        .select(*chaves, "sk_criptoativo")
        .dropDuplicates(chaves)  # MERGE exige no máximo 1 linha de origem por linha-alvo
    ).persist()
    try:
        qtd = corrigidos.count()
        if qtd:
            condicao = " AND ".join(f"t.{c} = s.{c}" for c in chaves)
            (DeltaTable.forPath(spark, Tabelas.FATO_NEGOCIACAO_CRIPTO).alias("t")
             .merge(corrigidos.alias("s"), f"t.sk_criptoativo = {SK_DESCONHECIDO} AND {condicao}")
             .whenMatchedUpdate(set={"sk_criptoativo": "s.sk_criptoativo"})
             .execute())
            log.info("fato_negociacao_cripto: %s trades religados à dim_criptoativo", qtd)
    finally:
        corrigidos.unpersist()
    _versao_dim_cripto_reparada[0] = versao


def iniciar_ohlcv(bronze: DataFrame):
    """Candles OHLCV de 1 minuto calculados *em streaming*.

    * ``withWatermark``: aceita trades com até 2 min de atraso; depois disso a
      janela é finalizada e emitida (modo append) — o estado é descartado.
    * ``dropDuplicatesWithinWatermark`` (Spark 3.5): remove trades repetidos
      (ex.: snapshot da Kraken após reconexão) sem estado infinito.
    * ``min_by``/``max_by``: preço de abertura/fechamento pela ordem temporal.
    """
    trades = stream_trades(bronze)
    candles = (
        trades.groupBy(F.window("trade_ts", "1 minute"), "exchange", "ativo_base", "moeda_cotacao")
        .agg(
            F.min_by("preco", "trade_ts").alias("abertura"),
            F.max("preco").alias("maxima"),
            F.min("preco").alias("minima"),
            F.max_by("preco", "trade_ts").alias("fechamento"),
            F.sum("quantidade").alias("volume"),
            F.sum(F.col("preco") * F.col("quantidade")).alias("volume_nocional"),
            F.count(F.lit(1)).alias("qtd_negocios"),
            F.sum(F.when(F.col("lado") == "compra", F.col("quantidade")).otherwise(0)).alias("volume_compra"),
            F.sum(F.when(F.col("lado") == "venda", F.col("quantidade")).otherwise(0)).alias("volume_venda"),
        )
        .select(
            F.col("window.start").alias("inicio_janela"),
            F.col("window.end").alias("fim_janela"),
            sk_data(F.to_date("window.start")).alias("sk_data"),
            F.to_date("window.start").alias("data_janela"),
            "exchange", "ativo_base", "moeda_cotacao",
            "abertura", "maxima", "minima", "fechamento", "volume", "volume_nocional",
            (F.col("volume_nocional") / F.col("volume")).alias("vwap"),
            "qtd_negocios",
            ((F.col("volume_compra") - F.col("volume_venda")) / F.col("volume")).alias("desequilibrio_fluxo"),
            F.current_timestamp().alias("dt_carga"),
        )
    )
    return (
        candles.writeStream.format("delta").queryName("gold_ohlcv_1min")
        .outputMode("append")
        .partitionBy("data_janela")
        .option("checkpointLocation", checkpoint("gold_ohlcv_1min"))
        .trigger(processingTime=TRIGGER_CRIPTO)
        .start(Tabelas.AGG_OHLCV_1MIN)
    )


# ---------------------------------------------------------------------------
# Bitcoin on-chain: transações não confirmadas + mempool
# ---------------------------------------------------------------------------
def stream_transacoes_btc(bronze: DataFrame) -> DataFrame:
    """Transações tipadas e deduplicadas por ``hash`` no stream.

    O watermark usa ``evento_ts`` (momento da coleta), não ``tx_ts``: o
    timestamp informado pela rede tem resolução de segundos e pode estar
    adiantado/atrasado em relação ao relógio do produtor.
    """
    return (
        parse_topico(bronze, Topicos.CRIPTO_BTC_TRANSACOES, esquemas.CRIPTO_BTC_TRANSACOES,
                     colunas_timestamp=["evento_ts", "tx_ts"])
        .withWatermark("evento_ts", WATERMARK_TRANSACOES)
        .dropDuplicatesWithinWatermark(["hash"])
    )


def processar_transacoes_btc(lote: DataFrame, batch_id: int) -> None:
    """Silver + fato via append idempotente (o lote já chega deduplicado)."""
    df = (lote.drop("kafka_timestamp")
          .withColumn("data_transacao", F.coalesce(F.to_date("tx_ts"), F.to_date("evento_ts")))
          .persist())
    if df.isEmpty():
        df.unpersist()
        return
    anexar_idempotente(df, Tabelas.SILVER_TRANSACOES_BTC, "silver_transacoes_btc", batch_id,
                       ["data_transacao"])
    fato = (
        df
        .select(
            "hash", sk_data("data_transacao").alias("sk_data"), "tx_ts", "data_transacao",
            "tamanho_bytes", "qtd_inputs", "qtd_outputs", "valor_total_saida_btc",
            F.when(F.col("valor_total_saida_btc") >= 10, "baleia (>=10 BTC)")
             .when(F.col("valor_total_saida_btc") >= 1, "grande (1-10 BTC)")
             .when(F.col("valor_total_saida_btc") >= 0.01, "media (0.01-1 BTC)")
             .otherwise("pequena (<0.01 BTC)").alias("faixa_valor"),
            "evento_ts",
            F.current_timestamp().alias("dt_carga"),
        )
    )
    anexar_idempotente(fato, Tabelas.FATO_TRANSACAO_BTC, "fato_transacao_btc", batch_id,
                       ["data_transacao"])
    df.unpersist()


def iniciar_agregado_transacoes(bronze: DataFrame):
    """Throughput da rede Bitcoin por minuto (janelas tumbling + watermark)."""
    transacoes = stream_transacoes_btc(bronze)
    agregado = (
        transacoes.groupBy(F.window("evento_ts", "1 minute"))
        .agg(
            F.count(F.lit(1)).alias("qtd_transacoes"),
            F.sum("valor_total_saida_btc").alias("valor_total_btc"),
            F.avg("valor_total_saida_btc").alias("valor_medio_btc"),
            F.expr("percentile_approx(valor_total_saida_btc, 0.5)").alias("valor_mediano_btc"),
            F.max("valor_total_saida_btc").alias("maior_transacao_btc"),
            F.sum("tamanho_bytes").alias("bytes_total"),
            F.sum(F.when(F.col("valor_total_saida_btc") >= 10, 1).otherwise(0)).alias("qtd_baleias"),
        )
        .select(
            F.col("window.start").alias("inicio_janela"),
            F.col("window.end").alias("fim_janela"),
            sk_data(F.to_date("window.start")).alias("sk_data"),
            F.to_date("window.start").alias("data_janela"),
            "qtd_transacoes", "valor_total_btc", "valor_medio_btc", "valor_mediano_btc",
            "maior_transacao_btc", "bytes_total", "qtd_baleias",
            F.current_timestamp().alias("dt_carga"),
        )
    )
    return (
        agregado.writeStream.format("delta").queryName("gold_transacoes_btc_1min")
        .outputMode("append")
        .option("checkpointLocation", checkpoint("gold_transacoes_btc_1min"))
        .trigger(processingTime=TRIGGER_CRIPTO)
        .start(Tabelas.AGG_TRANSACOES_BTC_1MIN)
    )


def processar_mempool(lote: DataFrame, _batch_id: int) -> None:
    spark = lote.sparkSession
    df = parse_topico(lote, Topicos.CRIPTO_BTC_MEMPOOL, esquemas.CRIPTO_BTC_MEMPOOL,
                      colunas_timestamp=["evento_ts", "snapshot_ts"])
    if df.isEmpty():
        return
    df = df.dropDuplicates(["snapshot_ts"]).drop("kafka_timestamp")
    inserir_novos(spark, df, Tabelas.SILVER_MEMPOOL_BTC, ["snapshot_ts"])
    fato = (
        df.select(
            sk_data(F.to_date("snapshot_ts")).alias("sk_data"), "snapshot_ts",
            "qtd_transacoes", "vsize_total", "taxas_totais_btc", "altura_bloco",
            "taxa_mais_rapida", "taxa_meia_hora", "taxa_uma_hora", "taxa_economica", "taxa_minima",
            (F.col("vsize_total") / 1_000_000).alias("blocos_pendentes_estimados"),
            "origem", "evento_ts",
            F.current_timestamp().alias("dt_carga"),
        )
    )
    inserir_novos(spark, fato, Tabelas.FATO_MEMPOOL_BTC, ["snapshot_ts"])


# ---------------------------------------------------------------------------
def main() -> None:
    spark = criar_spark("stream-gold-cripto")

    garantir_dimensao(spark, DIM_CRIPTOATIVO)
    publicar_dim_exchange(spark)
    reparar_membros_desconhecidos(spark, [FATO_PRECO])
    aguardar_tabela(spark, Tabelas.BRONZE_EVENTOS)

    bronze = ler_stream_bronze(spark)

    def do_topico(topico: str) -> DataFrame:
        return bronze.filter(F.col("topico") == topico)

    iniciar_foreach_batch(
        bronze.filter(F.col("topico").isin(Topicos.REF_CRIPTOATIVOS, Topicos.CRIPTO_PRECOS)),
        "gold_coingecko", processar_coingecko, TRIGGER_CRIPTO)
    # Queries com estado (dedup no stream): checkpoints próprios
    iniciar_foreach_batch(stream_trades(do_topico(Topicos.CRIPTO_TRADES)), "gold_trades",
                          processar_trades, TRIGGER_CRIPTO)
    iniciar_foreach_batch(stream_transacoes_btc(do_topico(Topicos.CRIPTO_BTC_TRANSACOES)), "gold_tx_btc",
                          processar_transacoes_btc, TRIGGER_CRIPTO)
    iniciar_foreach_batch(do_topico(Topicos.CRIPTO_BTC_MEMPOOL), "gold_mempool_btc",
                          processar_mempool, TRIGGER_CRIPTO)
    iniciar_ohlcv(do_topico(Topicos.CRIPTO_TRADES))
    iniciar_agregado_transacoes(do_topico(Topicos.CRIPTO_BTC_TRANSACOES))

    aguardar_queries(spark)


if __name__ == "__main__":
    main()
