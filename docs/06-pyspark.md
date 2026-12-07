# 06 · PySpark: catálogo de técnicas

Este projeto foi construído para exercitar a **DataFrame API do PySpark** em cenários reais. A tabela abaixo
mapeia cada técnica ao arquivo onde ela aparece, e as seções seguintes trazem os trechos comentados.

| # | Técnica | Arquivo |
|---|---|---|
| 1 | Fonte Kafka (`subscribePattern`, `maxOffsetsPerTrigger`, `failOnDataLoss`) | `stream_bronze.py` |
| 2 | Sink Delta em streaming com particionamento | `stream_bronze.py` |
| 3 | Delta como **fonte** de streaming (`maxFilesPerTrigger`) | `common/io_delta.py` |
| 4 | `from_json` + `StructType` + cast seguro de timestamps | `common/io_delta.py` |
| 5 | `foreachBatch` com MERGE idempotente | `common/io_delta.py` |
| 6 | Deduplicação "último vence" com `row_number` | `common/io_delta.py` |
| 7 | SCD2 com `sha2`, staged updates e MERGE | `common/scd2.py` |
| 8 | Join por intervalo + `broadcast` (point-in-time) | `common/scd2.py` |
| 9 | `withWatermark` + `window` + `min_by`/`max_by` | `stream_gold_cripto.py` |
| 10 | `dropDuplicatesWithinWatermark` + append idempotente (`txnAppId`/`txnVersion`) | `stream_gold_cripto.py`, `common/io_delta.py` |
| 11 | Window functions: `lag`, `rowsBetween`, `rangeBetween` | `batch_analytics.py` |
| 12 | `pivot` com valores explícitos | `batch_analytics.py` |
| 13 | Produtório com `exp(sum(log1p))` | `batch_analytics.py` |
| 14 | `percent_rank`, `dense_rank`, `stddev` móvel | `batch_analytics.py` |
| 15 | `sequence` + `explode` + `element_at` (calendário) | `common/dimensoes.py` |
| 16 | Data quality com DataFrames | `common/qualidade.py` |
| 17 | JDBC: leitura com `query` e escrita com `truncate` | `publish_postgres.py` |
| 18 | `OPTIMIZE`, `VACUUM`, `DELETE` em Delta | `manutencao.py` |
| 19 | Testes com SparkSession local + Delta | `spark/tests/` |

---

### 1–2 · Kafka → Delta (bronze)

```python
eventos = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribePattern", r"(ref|macro|cambio|cripto)\..*")   # tópicos novos entram sozinhos
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 100000)                          # back-pressure
    .option("failOnDataLoss", "false")
    .load())

(bronze.writeStream.format("delta")
    .partitionBy("topico", "data_ingestao")
    .option("checkpointLocation", ".../_checkpoints/bronze_eventos_kafka")
    .trigger(processingTime="10 seconds")
    .start(".../bronze/eventos_kafka"))
```

O checkpoint guarda os offsets de cada batch. Junto com o commit atômico do Delta, isso dá **exactly-once**
no bronze.

### 3–5 · Delta como fonte + `foreachBatch`

```python
bronze = spark.readStream.format("delta").option("maxFilesPerTrigger", 500).load(BRONZE)
query = (bronze.filter(F.col("topico") == "macro.observacoes")      # partition pruning
         .writeStream.foreachBatch(processar_observacoes)            # (DataFrame, batch_id)
         .option("checkpointLocation", ...).start())
```

Dentro do `foreachBatch`, o lote é um **DataFrame estático**. Isso libera MERGE, joins com tabelas Delta e
`isEmpty()`, recursos que não existem em sinks de streaming puros.

O parsing converte timestamps com `cast` em vez do parser JSON. Assim são aceitos `Z`, offsets e qualquer
número de casas decimais:

```python
parsed = (df.select(F.from_json("valor", esquema).alias("d")).select("d.*")
            .withColumn("evento_ts", F.col("evento_ts").cast("timestamp")))
```

### 6 · "Último evento vence"

```python
janela = Window.partitionBy(*chaves).orderBy(F.col("evento_ts").desc_nulls_last())
df.withColumn("_rn", F.row_number().over(janela)).filter("_rn = 1").drop("_rn")
```

### 7 · SCD2

Veja [05-scd-tipo-2.md](05-scd-tipo-2.md). Resumo do código:

```python
lote = lote.withColumn("hash_diff", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("<nulo>"))
                                                               for c in atributos]), 256))
comparado = lote.join(correntes, on=nk, how="left")
novos     = comparado.filter(F.col("_hash_atual").isNull())
alterados = comparado.filter((F.col("_hash_atual") != F.col("hash_diff"))
                             & (F.col("_evento_ts") > F.col("_vigencia_atual")))
```

### 8 · Lookup point-in-time com broadcast

```python
fato.alias("f").join(
    F.broadcast(dim.alias("d")),
    [F.col("f.fonte") == F.col("d.fonte"),
     F.col("f.ts") >= F.col("d.valid_from"),
     F.col("f.ts") <  F.col("d.valid_to")],
    "left")
```

A dimensão é pequena, então o `broadcast` evita o shuffle do fato, que é a tabela grande.

### 9–10 · Candles OHLCV em streaming

```python
(trades
   .withWatermark("trade_ts", "2 minutes")                       # tolera 2 min de atraso
   .dropDuplicatesWithinWatermark(["exchange", "simbolo_original", "trade_id"])
   .groupBy(F.window("trade_ts", "1 minute"), "exchange", "ativo_base", "moeda_cotacao")
   .agg(F.min_by("preco", "trade_ts").alias("abertura"),
        F.max("preco").alias("maxima"), F.min("preco").alias("minima"),
        F.max_by("preco", "trade_ts").alias("fechamento"),
        F.sum("quantidade").alias("volume"))
   .writeStream.outputMode("append").format("delta")...)
```

* **Watermark:** define quando uma janela é considerada completa. No modo `append`, cada candle é escrito
  **uma única vez** e seu estado é descartado da memória (RocksDB state store).
* **`dropDuplicatesWithinWatermark`** (Spark ≥ 3.5) deduplica sem manter estado infinito, ao contrário de
  `dropDuplicates` sem watermark.

### 10b · Fatos de alto volume: dedup no stream + append idempotente

Trades e transações BTC chegam aos milhares por minuto. Um `MERGE` insert-only precisaria varrer a partição
do dia inteira a cada micro-batch, e o custo cresceria com a tabela (na prática, batches de mais de 10 min).
O padrão adotado não depende do tamanho da tabela:

```python
trades = (parse_topico(bronze, "cripto.trades", ...)
            .withWatermark("trade_ts", "2 minutes")
            .dropDuplicatesWithinWatermark(["exchange", "simbolo_original", "trade_id"]))   # 1) dedup com estado

def processar_trades(lote, batch_id):
    (lote.write.format("delta").mode("append")
         .option("txnAppId", "fato_negociacao_cripto")   # 2) exactly-once:
         .option("txnVersion", batch_id)                  #    batch reexecutado é ignorado pelo Delta
         .partitionBy("data_negociacao").save(FATO))
```

1. A **deduplicação** acontece no estado do stream (RocksDB), limitado pelo watermark.
2. O **Delta grava `(txnAppId, txnVersion)`** no log. Se o driver cair depois da escrita e antes do commit do
   checkpoint, o batch é reexecutado com o mesmo `batch_id` e a escrita é descartada.

Resultado medido: batches de 25 a 55 s (antes passavam de 10 min), 0 duplicatas em ~490 mil trades.

| Padrão | Quando usar | Custo por batch |
|---|---|---|
| `upsert` (MERGE update+insert) | entidades com revisão (observações, PTAX, silver de referência) | proporcional à tabela-alvo |
| `inserir_novos` (MERGE insert-only + pruning) | eventos de volume moderado (preços CoinGecko, mempool) | proporcional às partições tocadas |
| dedup no stream + `anexar_idempotente` | eventos imutáveis de alto volume (trades, tx BTC) | proporcional ao lote |

### 11 · Window functions (estatística de séries)

```python
serie = Window.partitionBy("fonte", "codigo_serie").orderBy("data_referencia")
df.withColumn("variacao_pct", (F.col("valor") / F.lag("valor").over(serie) - 1) * 100)
  .withColumn("media_movel_30", F.avg("valor").over(serie.rowsBetween(-29, 0)))      # por LINHAS
  .withColumn("maximo_12m", F.max("valor").over(
        Window.partitionBy("fonte", "codigo_serie")
              .orderBy(F.col("data_referencia").cast("timestamp").cast("long"))
              .rangeBetween(-365 * 86400, 0)))                                      # por TEMPO
```

`rowsBetween` considera N observações. `rangeBetween` considera um intervalo de valores da ordenação, ou seja,
365 dias reais, independentemente de quantas observações existem nesse período.

### 12 · Pivot

```python
mensal.groupBy("ano_mes").pivot("codigo_serie", ["432", "4389", "433"]).agg(F.avg("metrica"))
```

Passar a lista de valores evita um job extra para descobrir as colunas e deixa o esquema estável.

### 13 · Produtório (IPCA acumulado 12 meses)

O Spark não tem `product()` como agregação. Pela identidade ∏(1+xᵢ) = exp(Σ ln(1+xᵢ)):

```python
(F.exp(F.sum(F.log1p(F.col("valor") / 100)).over(serie.rowsBetween(-11, 0))) - 1) * 100
```

### 14 · Volatilidade anualizada e drawdown

```python
retorno = F.log(F.col("ptax_venda") / F.lag("ptax_venda").over(serie))
vol_21d = F.stddev(retorno).over(serie.rowsBetween(-20, 0)) * math.sqrt(252) * 100
drawdown = (F.col("ptax_venda") / F.max("ptax_venda").over(
              serie.rowsBetween(Window.unboundedPreceding, 0)) - 1) * 100
```

### 15 · Dimensão calendário sem loops Python

```python
spark.range(1).select(F.explode(F.sequence(F.to_date(F.lit("2000-01-01")),
                                           F.to_date(F.lit("2035-12-31")),
                                           F.expr("INTERVAL 1 DAY"))).alias("data"))
```

### 17 · JDBC incremental

```python
ultimo = (spark.read.format("jdbc").options(**JDBC)
          .option("query", "SELECT max(dt_carga) AS m FROM dw.fato_preco_cripto").load().first()["m"])
df.filter(F.col("dt_carga") > F.lit(ultimo)).write.format("jdbc").mode("append")...
```

### 19 · Testes

```bash
docker compose run --rm --no-deps spark-master python3 -m pytest /opt/spark-tests -v
```

Os testes cobrem SCD2 (carga inicial, mudança, idempotência, evento atrasado), o lookup point-in-time,
a quarentena, MERGE idempotente, `dim_tempo` e o mart de juro real.

---

## Boas práticas aplicadas

* **Sem UDFs Python:** tudo usa funções nativas, que rodam na JVM, aproveitam o Catalyst e o Tungsten e
  evitam a serialização Python↔JVM.
* **`spark.sql.shuffle.partitions=4`:** o padrão de 200 é exagerado para micro-batches pequenos e gera
  milhares de arquivos minúsculos.
* **AQE ligado** (`spark.sql.adaptive.enabled`) para juntar partições pequenas automaticamente.
* **Filtro por partição antes do `foreachBatch`:** cada query lê apenas os arquivos do seu tópico.
* **Um checkpoint por query:** as queries são independentes e reiniciam sem afetar umas às outras.
* **MERGE com pruning:** `inserir_novos` adiciona `t.particao IN (...)` à condição para não varrer a tabela
  inteira.
* **Sem MERGE no caminho quente:** fatos imutáveis de alto volume usam append idempotente (seção 10b).
* **RocksDB state store** para os agregados com estado.
