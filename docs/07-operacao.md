# 07 · Operação (runbook)

## Ciclo de vida

| Ação | Comando |
|---|---|
| Subir tudo | `docker compose up -d --build` |
| Status | `docker compose ps` |
| Logs de um serviço | `docker compose logs -f spark-gold-macro` |
| Parar (mantém dados) | `docker compose down` |
| Apagar tudo (Kafka, lakehouse, Postgres) | `docker compose down -v` |
| Reiniciar um job | `docker compose restart spark-gold-cripto` |
| Reconstruir após mudar dependências | `docker compose build && docker compose up -d` |

> Os arquivos em `spark/apps/` e `producers/config/` são montados como volume. Para alterar código PySpark,
> basta reiniciar o serviço. Para alterar código dos produtores (`producers/src`), é preciso reconstruir a
> imagem.

### Subir somente uma parte (máquinas com pouca memória)

```bash
# Somente Banco Central (macro + câmbio)
docker compose up -d kafka kafka-init postgres spark-master spark-worker \
  producer-referencias producer-macro producer-cambio \
  spark-bronze spark-gold-macro spark-analytics spark-publisher
```

### Modo offline

```bash
SOURCE_MODE=mock docker compose up -d          # PowerShell: $env:SOURCE_MODE="mock"; docker compose up -d
```

## Monitoramento

| O que observar | Onde | Sinal de alerta |
|---|---|---|
| Lag de consumo e mensagens | Kafka UI → *Topics* / *Consumers* | mensagens acumulando |
| Taxa de entrada x processamento | Spark UI do job (`:4040`–`:4042`) → **Structured Streaming** | *Process Rate* < *Input Rate* por muito tempo |
| Duração dos batches | idem, *Batch Duration* | maior que o intervalo do trigger |
| Estado (watermark) | `:4042` → query `gold_ohlcv_1min` → *Aggregated Number Of Total State Rows* | crescimento contínuo |
| Quarentena | `SELECT topico, motivo, count(*) FROM delta.\`/opt/lakehouse/silver/_quarentena\` GROUP BY 1,2` | qualquer linha |
| Qualidade | `SELECT * FROM dw.vw_qualidade_ultima_execucao WHERE status = 'FALHA'` | qualquer linha |
| Latência de ingestão cripto | `avg(latencia_ingestao_ms)` em `fato_negociacao_cripto` | > alguns segundos |

## Consultas ao lakehouse (Spark SQL)

```bash
docker compose exec spark-master /opt/spark/bin/spark-sql
```
```sql
SELECT topico, count(*) FROM delta.`/opt/lakehouse/bronze/eventos_kafka` GROUP BY topico;
SELECT * FROM delta.`/opt/lakehouse/gold/dim_indicador` WHERE codigo_serie = '432';
DESCRIBE HISTORY delta.`/opt/lakehouse/gold/dim_indicador`;
SELECT * FROM delta.`/opt/lakehouse/gold/dim_indicador` VERSION AS OF 0;   -- time travel
```

Ou com PySpark interativo:

```bash
docker compose exec spark-master /opt/spark/bin/pyspark
```
```python
spark.read.format("delta").load("/opt/lakehouse/gold/fato_negociacao_cripto") \
     .groupBy("exchange", "par").agg(F.count("*"), F.avg("latencia_ingestao_ms")).show()
```

## Consultas ao Data Warehouse

```bash
docker compose exec postgres psql -U dw -d dw
```

Ou conecte uma ferramenta de BI (DBeaver, Metabase, Power BI) em `localhost:5432`, banco `dw`,
usuário e senha `dw`/`dw`. Exemplos prontos: [`postgres/consultas_exemplo.sql`](../postgres/consultas_exemplo.sql).

## Reprocessamento

O bronze guarda **tudo** o que chegou, então qualquer camada acima pode ser reconstruída a partir dele.

### Reconstruir silver/gold de um domínio

```bash
docker compose stop spark-gold-macro
docker compose run --rm --no-deps --entrypoint bash spark-gold-macro -c '
  rm -rf /opt/lakehouse/_checkpoints/gold_macro \
         /opt/lakehouse/silver/ref_indicadores /opt/lakehouse/silver/ref_moedas \
         /opt/lakehouse/silver/observacoes_macro /opt/lakehouse/silver/cotacoes_ptax \
         /opt/lakehouse/gold/dim_indicador /opt/lakehouse/gold/dim_moeda \
         /opt/lakehouse/gold/fato_indicador_economico /opt/lakehouse/gold/fato_cotacao_cambio'
docker compose start spark-gold-macro
```

> ⚠️ Ao reconstruir uma dimensão SCD2 a partir do bronze, o histórico é refeito a partir dos eventos
> guardados. Versões geradas por eventos que não estão mais no bronze se perdem.

Checkpoints por query: `bronze_eventos_kafka`, `silver_quarentena`, `gold_macro`, `gold_coingecko`,
`gold_trades`, `gold_ohlcv_1min`, `gold_tx_btc`, `gold_transacoes_btc_1min`, `gold_mempool_btc`.

> ⚠️ `gold_trades` e `gold_tx_btc` gravam por **append**. Ao apagar o checkpoint delas, apague também
> `silver/trades_cripto` + `gold/fato_negociacao_cripto` (ou `silver/transacoes_btc` + `gold/fato_transacao_btc`):
> o reprocessamento do bronze anexaria tudo de novo.

### Recarga histórica (backfill) das fontes

Os produtores fazem backfill desde `BACKFILL_INICIO` sempre que **iniciam**. Para ampliar o período:

```bash
BACKFILL_INICIO=2015-01-01 docker compose up -d --force-recreate producer-macro producer-cambio
```

## Manutenção do lakehouse

```bash
docker compose --profile manutencao run --rm spark-manutencao
```

1. Retenção de 7 dias (`RETENCAO_DIAS_ALTO_VOLUME`) para trades e transações BTC (bronze, silver e gold).
2. `OPTIMIZE` em todas as tabelas, que compacta os arquivos pequenos gerados pelo streaming.
3. `VACUUM` com retenção de 168 h.

Recomenda-se rodar diariamente, via cron, Airflow ou outro agendador.

## Testes

```bash
# produtores
docker compose run --rm --no-deps --entrypoint python producer-macro -m pytest tests -v

# PySpark (SCD2, point-in-time, quarentena, MERGE, marts) — ~2 min
docker compose run --rm --no-deps spark-master python3 -m pytest /opt/spark-tests -v
```

## Configuração

Todas as variáveis estão em [`.env.example`](../.env.example). As principais:

| Variável | Padrão | Efeito |
|---|---|---|
| `SOURCE_MODE` | `auto` | `api`, `mock` ou `auto` |
| `BACKFILL_INICIO` | `2023-01-01` | Início da carga histórica |
| `FRED_API_KEY` | vazio | Habilita as séries FRED |
| `CRIPTO_PARES` | `BTC-USD,ETH-USD` | Pares nas exchanges |
| `CRIPTO_EXCHANGES` | `COINBASE,BINANCE,KRAKEN` | Exchanges ativas |
| `BLOCKCHAIN_TX_HABILITADO` | `true` | Stream de transações BTC |
| `PTAX_MOEDAS` | `USD,EUR,GBP,JPY,CHF,CAD,AUD` | Moedas PTAX |
| `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY` | `6` / `5g` | Capacidade do worker (≥ 5 slots: um por aplicação) |
