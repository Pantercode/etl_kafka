# 01 · Arquitetura

> **Resumo:** produtores Python publicam eventos JSON no Kafka. Um cluster Spark executa cinco
> aplicações PySpark que materializam uma arquitetura medalhão em Delta Lake. A camada gold é
> publicada num PostgreSQL para consumo por SQL e BI.

## 1. Visão de componentes

```mermaid
flowchart TB
    subgraph docker["🐳 docker compose — rede etl-financeiro"]
        direction TB
        subgraph ingest["Ingestão"]
            PR[producer-referencias]
            PM[producer-macro]
            PC[producer-cambio]
            PW[producer-cripto-ws]
            PRR[producer-cripto-rest]
        end
        subgraph msg["Mensageria"]
            K[(kafka · KRaft)]
            KI[kafka-init]
            KU[kafka-ui :8088]
        end
        subgraph proc["Processamento — Spark standalone"]
            SM[spark-master :8080]
            SW[spark-worker :8081]
            SB[spark-bronze]
            SGM[spark-gold-macro]
            SGC[spark-gold-cripto]
            SA[spark-analytics]
            SP[spark-publisher]
        end
        LH[("💾 volume lakehouse<br/>/opt/lakehouse (Delta)")]
        PG[("🐘 postgres :5432")]
    end

    ingest --> K
    KI -. cria tópicos .-> K
    KU -.-> K
    K --> SB
    SB & SGM & SGC & SA & SP --- LH
    SB & SGM & SGC & SA & SP -. executores .-> SW
    SW --- SM
    SP --> PG
```

### Modo de implantação do Spark

* **Cluster standalone** (`spark-master` + `spark-worker`) com 6 slots de core e 5 GB por padrão
  (`SPARK_WORKER_CORES` e `SPARK_WORKER_MEMORY`). No modo standalone, os cores são **slots lógicos**: a CPU
  física é compartilhada pelos containers.
* Cada aplicação roda em **client mode**: o *driver* fica no próprio container (`spark-bronze`,
  `spark-gold-macro`...) e os *executores* rodam no `spark-worker`. Por isso o wrapper
  [`submit.sh`](../spark/bin/submit.sh) anuncia o `hostname` do container como `spark.driver.host`.
* Cada aplicação reserva **1 slot** (`spark.cores.max=1`) e o mantém enquanto estiver viva. Por isso o worker
  precisa de pelo menos 5 slots: com menos, a última aplicação a subir fica sem executor (`Initial job has not
  accepted any resources`).
* Driver e executores compartilham o volume `lakehouse`, que funciona como o "object storage" local.
  Em produção, troque por S3, ADLS ou GCS mudando só `LAKEHOUSE_PATH`.

## 2. Fluxo de dados ponta a ponta

```mermaid
sequenceDiagram
    autonumber
    participant API as API / WebSocket
    participant P as Produtor
    participant K as Kafka
    participant B as spark-bronze
    participant G as spark-gold-*
    participant A as spark-analytics
    participant PUB as spark-publisher
    participant PG as PostgreSQL

    API->>P: dados (polling ou push)
    P->>P: normaliza para o contrato + evento_ts
    P->>K: produce (acks=all, idempotente, lz4)
    loop a cada 10s
        K->>B: micro-batch (offsets no checkpoint)
        B->>B: append em bronze/eventos_kafka
        B->>B: valida contrato → silver/_quarentena
    end
    loop a cada 15–30s
        B-->>G: novos commits Delta (streaming source)
        G->>G: parse → silver (MERGE) → SCD2 → fatos (MERGE) → reparo
    end
    loop a cada 5 min
        A->>A: marts + regras de qualidade
    end
    loop a cada 1 min
        PUB->>PG: dimensões/fatos/marts (JDBC)
    end
```

## 3. Camadas do medalhão

| | 🥉 Bronze | 🥈 Silver | 🥇 Gold |
|---|---|---|---|
| **Pergunta que responde** | "O que exatamente chegou?" | "Qual é o estado confiável de cada entidade?" | "O que o negócio precisa analisar?" |
| **Formato** | 1 tabela, payload JSON como string | 1 tabela por entidade, colunas tipadas | Estrela + agregados + marts |
| **Escrita** | append (exactly-once) | `MERGE` por chave natural; append idempotente (alto volume) | SCD2 `MERGE`, `MERGE` insert-only, append idempotente, append com watermark, overwrite (marts) |
| **Particionamento** | `topico`, `data_ingestao` | por fonte/data, quando há volume | por data nas tabelas de alto volume |
| **Esquema** | fixo e genérico (nunca quebra) | contrato do tópico ([03](03-topicos-kafka.md)) | modelo dimensional ([04](04-modelo-dimensional.md)) |
| **Retenção** | indefinida (cripto: 7 dias via `manutencao.py`) | indefinida (trades e tx BTC: 7 dias) | indefinida (fatos cripto brutos: 7 dias) |

### Quarentena (dead-letter)

A query `silver_quarentena` (no app `spark-bronze`) aplica o contrato de cada tópico a todo
micro-batch do bronze. Mensagens com JSON inválido, campos obrigatórios nulos ou tópico sem
contrato vão para `silver/_quarentena` junto com o motivo. Uma regra de qualidade gera alerta
quando houver rejeições nas últimas 24h. Código: [`quarentena.py`](../spark/apps/common/quarentena.py).

## 4. Garantias de entrega e idempotência

| Trecho | Garantia | Mecanismo |
|---|---|---|
| Produtor → Kafka | *at-least-once*, sem duplicatas por re-tentativa | `acks=all`, `enable.idempotence=true` |
| Kafka → Bronze | **exactly-once** | offsets no checkpoint + commit atômico do Delta (sink idempotente por batch) |
| Bronze → Silver/Gold | **efetivamente exactly-once** | `foreachBatch` + `MERGE` por chave natural. Se um batch for reprocessado, o resultado é o mesmo |
| Bronze → trades / tx BTC | **exactly-once** | `dropDuplicatesWithinWatermark` no stream + append com `txnAppId`/`txnVersion = batch_id` (o Delta descarta a reescrita de um batch já gravado) |
| Agregados em janela | exactly-once | estado em RocksDB + watermark + `dropDuplicatesWithinWatermark` |
| Gold → PostgreSQL | eventual | publicação completa (TRUNCATE+INSERT) ou incremental por `dt_carga` |

Como os produtores podem reenviar dados (reinício, re-consulta da janela de *lookback*), **toda
escrita a partir da silver usa chave natural**:

| Entidade | Chave natural |
|---|---|
| observação macro | `fonte, codigo_serie, data_referencia` |
| cotação PTAX | `simbolo, data_hora_cotacao, tipo_boletim` |
| trade cripto | `exchange, par, trade_id` |
| preço CoinGecko | `id_coingecko, moeda_cotacao, ultima_atualizacao` |
| transação BTC | `hash` |

Revisões de valores (o BCB, por exemplo, revisa séries) são aplicadas com `MERGE ... WHEN MATCHED
AND s.evento_ts >= t.evento_ts`, então um evento mais novo vence e um evento atrasado não sobrescreve
um dado mais recente.

## 5. Tempo e fuso horário

* **Tudo é armazenado em UTC** (`spark.sql.session.timeZone=UTC` e `-Duser.timezone=UTC`).
* A PTAX é publicada pelo BCB em horário de Brasília. O produtor converte para UTC
  ([`bcb.py`](../producers/src/etl_producers/fontes/bcb.py)), e o gold deriva `data_cotacao` no fuso
  `America/Sao_Paulo`, porque a data do boletim é a data local.
* Séries diárias e mensais usam `DATE`, sem fuso.
* `evento_ts` é o momento da coleta pelo produtor. `kafka_timestamp` é o momento da escrita no broker.
  `dt_ingestao` é a chegada ao bronze, e `dt_carga` é a gravação no gold. A diferença entre eles mede a latência
  de cada etapa (`fato_negociacao_cripto.latencia_ingestao_ms`).

## 6. Ordem de carga e late-arriving dimensions

**Dimensões antes dos fatos.** Cada domínio com SCD2 é processado por **uma única query orquestrada**
(`gold_macro` e `gold_coingecko`). Dentro de cada micro-batch, a ordem é fixa:

```text
1. referências → silver → dimensões SCD2
2. eventos     → silver → fatos (lookup point-in-time já enxerga as dimensões do passo 1)
3. se alguma dimensão mudou → reparo dos fatos com membro desconhecido
```

Com queries separadas e paralelas, um batch de fatos poderia rodar antes do SCD2 do mesmo período. A
orquestração também deixa **um único escritor por tabela**, o que evita conflitos de concorrência no Delta.

**Membro desconhecido.** Mesmo assim, um fato pode chegar antes do membro da dimensão, por exemplo quando a
observação de um indicador novo chega antes do evento de referência. Nesse caso:

1. O lookup devolve `sk = -1` (**membro desconhecido**, criado junto com cada dimensão).
2. A cada carga do fato, as chaves que estão com `sk = -1` são recarregadas a partir da silver e o lookup
   é refeito ([`fatos.py`](../spark/apps/common/fatos.py)).
3. O reparo também roda quando uma dimensão muda e na inicialização do job. Assim não depende da chegada de
   fatos novos, que é rara: os produtores só reenviam valores alterados.

Os trades das exchanges (`fato_negociacao_cripto`, alto volume) usam outro gatilho. A própria query de trades
compara a **versão Delta** da `dim_criptoativo` (`history(1)`) com a última versão vista e, quando ela muda,
refaz o lookup só das linhas com `sk_criptoativo = -1`. O custo é zero enquanto a dimensão não muda.

## 7. Escalabilidade (do laptop para produção)

| Aspecto | Local (este projeto) | Produção |
|---|---|---|
| Kafka | 1 broker KRaft, RF=1 | ≥3 brokers, RF=3, `min.insync.replicas=2`, Schema Registry (Avro/Protobuf) |
| Storage | volume Docker | S3, ADLS ou GCS (só muda `LAKEHOUSE_PATH`) |
| Spark | standalone, 1 worker | Kubernetes, EMR ou Databricks; autoscaling; um job por domínio |
| Partições | 1–6 por tópico | dimensionadas pelo throughput (trades por par) |
| Catálogo | caminhos Delta | Unity Catalog, Hive Metastore ou AWS Glue |
| Orquestração | loops nos containers | Airflow ou Dagster para os jobs batch (analytics, manutenção) |
| Observabilidade | Spark UI e logs | métricas `StreamingQueryListener` → Prometheus/Grafana, alertas de DQ |
| Segredos | `.env` | Vault ou Secrets Manager |

## 8. Decisões de arquitetura (ADRs)

* [ADR-001 — Delta Lake como formato do lakehouse](adr/ADR-001-delta-lake.md)
* [ADR-002 — Kafka em modo KRaft](adr/ADR-002-kafka-kraft.md)
* [ADR-003 — SCD2 com MERGE único e staged updates](adr/ADR-003-scd2-merge.md)
* [ADR-004 — Bronze único e genérico + quarentena](adr/ADR-004-bronze-generico.md)
