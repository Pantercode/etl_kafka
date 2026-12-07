<div align="center">

# 📈 ETL Streaming Financeiro

### Kafka · PySpark Structured Streaming · Delta Lake · Arquitetura Medalhão · SCD Tipo 2

Pipeline de dados **em tempo real** que coleta dados do **Banco Central do Brasil**, de
**exchanges de criptomoedas** e de **fontes macroeconômicas globais**, publica tudo no **Apache Kafka**
e processa com **PySpark** até um **modelo dimensional (estrela)** com dimensões **SCD tipo 2**.
Tudo roda em **Docker**.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft%207.7-231F20?logo=apachekafka&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2.1-00ADD4?logo=delta&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

[Arquitetura](#-arquitetura) •
[Fontes](#-fontes-de-dados) •
[Medalhão](#-arquitetura-medalhão) •
[Modelo dimensional](#-modelo-dimensional) •
[Como executar](#-como-executar) •
[Documentação](#-documentação)

</div>

---

## 🎯 Visão geral

| | |
|---|---|
| **Objetivo** | Demonstrar, ponta a ponta e com padrões de produção, um pipeline de streaming financeiro: ingestão → mensageria → lakehouse → data warehouse. |
| **Fontes** | 9 fontes reais: BCB (SGS + PTAX), Coinbase, Binance, Kraken, Blockchain.com, CoinGecko, Mempool.space, World Bank, US Treasury, FRED. |
| **Processamento** | 100% **PySpark**: Structured Streaming, `foreachBatch`, Delta `MERGE`, watermark, janelas, window functions, pivot, broadcast join. |
| **Modelagem** | Medalhão (bronze → silver → gold) + estrela com **3 dimensões SCD2**, 2 dimensões estáticas, 6 fatos, 2 agregados de streaming e 5 marts. |
| **Garantias** | Ingestão *exactly-once* no bronze, processamento idempotente (MERGE por chave natural), quarentena de mensagens inválidas, checagens de qualidade de dados. |
| **Operação** | Um comando: `docker compose up -d`. Funciona offline com `SOURCE_MODE=mock`. |

---

## 🏗 Arquitetura

```mermaid
flowchart LR
    subgraph FONTES["🌐 Fontes de dados"]
        direction TB
        BCB["🏦 Banco Central<br/>SGS · PTAX"]
        MACRO["🌎 World Bank<br/>US Treasury · FRED"]
        WS["⚡ WebSockets<br/>Coinbase · Binance<br/>Kraken · Blockchain.com"]
        REST["🔁 REST polling<br/>CoinGecko · Mempool.space"]
    end

    subgraph PROD["🐍 Produtores Python"]
        direction TB
        P1[producer-referencias]
        P2[producer-macro]
        P3[producer-cambio]
        P4[producer-cripto-ws]
        P5[producer-cripto-rest]
    end

    subgraph KAFKA["📨 Apache Kafka (KRaft)"]
        direction TB
        T1[(ref.*)]
        T2[(macro.observacoes)]
        T3[(cambio.ptax.cotacoes)]
        T4[(cripto.*)]
    end

    subgraph SPARK["🔥 PySpark Structured Streaming + Delta Lake"]
        direction TB
        BR["🥉 BRONZE<br/>eventos brutos"]
        SI["🥈 SILVER<br/>tipado · deduplicado<br/>+ quarentena"]
        GO["🥇 GOLD<br/>dimensões SCD2 · fatos<br/>agregados · marts"]
        BR --> SI --> GO
    end

    PG[("🐘 PostgreSQL<br/>schema dw")]
    BI["📊 BI / SQL<br/>DBeaver · Metabase · Power BI"]

    BCB --> P2 & P3 & P1
    MACRO --> P2
    WS --> P4
    REST --> P5
    P1 --> T1
    P2 --> T2
    P3 --> T3
    P4 & P5 --> T4
    P5 --> T1
    KAFKA --> BR
    GO -->|publish_postgres| PG --> BI
```

### Componentes

| Serviço | Papel | Porta (host) |
|---|---|---|
| `kafka` | Broker Kafka em modo **KRaft** (sem ZooKeeper) | `29092` |
| `kafka-init` | Cria os 9 tópicos (idempotente) e encerra | – |
| `kafka-ui` | Interface web para tópicos e mensagens | [`8088`](http://localhost:8088) |
| `producer-*` (5) | Coletam das fontes e publicam JSON no Kafka | – |
| `spark-master` / `spark-worker` | Cluster Spark standalone | [`8080`](http://localhost:8080) / [`8081`](http://localhost:8081) |
| `spark-bronze` | Kafka → 🥉 bronze + quarentena | [`4040`](http://localhost:4040) |
| `spark-gold-macro` | 🥈 silver + 🥇 gold de macro e câmbio (SCD2) | [`4041`](http://localhost:4041) |
| `spark-gold-cripto` | 🥈 silver + 🥇 gold cripto (OHLCV em streaming) | [`4042`](http://localhost:4042) |
| `spark-analytics` | Marts analíticos + qualidade de dados (a cada 5 min) | [`4043`](http://localhost:4043) |
| `spark-publisher` | Gold (Delta) → PostgreSQL (a cada 1 min) | [`4044`](http://localhost:4044) |
| `postgres` | Data warehouse de consumo (`dw`) | `5432` |
| `spark-manutencao` | OPTIMIZE / VACUUM / retenção (sob demanda) | – |

---

## 🌐 Fontes de dados

| Fonte | Tipo | Dados | Tópico | Frequência |
|---|---|---|---|---|
| 🏦 **BCB – SGS** | REST | Selic, CDI, IPCA, IGP-M, dólar, euro, IBC-Br | `macro.observacoes` | 10 min |
| 🏦 **BCB – PTAX** | REST (OData) | Boletins de câmbio oficiais de 7 moedas + cadastro de moedas | `cambio.ptax.cotacoes` · `ref.moedas` | 5 min |
| 🟦 **Coinbase** | **WebSocket** | Negócios (`matches`) BTC-USD, ETH-USD | `cripto.trades` | tempo real |
| 🟨 **Binance** | **WebSocket** | Negócios (`@trade`) BTCUSDT, ETHUSDT | `cripto.trades` | tempo real |
| 🟪 **Kraken** | **WebSocket** v2 | Negócios (`trade`) BTC/USD, ETH/USD | `cripto.trades` | tempo real |
| ⛓ **Blockchain.com** | **WebSocket** | Transações Bitcoin não confirmadas | `cripto.btc.transacoes` | tempo real |
| 🦎 **CoinGecko** | REST | Preço, market cap e ranking de 8 criptoativos (USD/BRL) | `cripto.precos` · `ref.criptoativos` | 60 s |
| 🧱 **Mempool.space** | REST | Tamanho do mempool e taxas recomendadas | `cripto.btc.mempool` | 30 s |
| 🌎 **World Bank** | REST | PIB e inflação anual (Brasil e EUA) | `macro.observacoes` | 24 h |
| 🇺🇸 **US Treasury** | REST | Dívida pública total (*Debt to the Penny*) | `macro.observacoes` | 6 h |
| 🇺🇸 **FRED** *(chave opcional)* | REST | Fed Funds, Treasury 10a, BRL/USD, CPI | `macro.observacoes` | 1 h |

> As fontes cripto e macro globais vêm da lista [conduktor/public-streaming-api](https://github.com/conduktor/public-streaming-api).
> Detalhes de cada endpoint, limites e mapeamentos estão em [docs/02-fontes-de-dados.md](docs/02-fontes-de-dados.md).

---

## 🏅 Arquitetura medalhão

```mermaid
flowchart LR
    K[["📨 Kafka<br/>9 tópicos"]] -->|readStream kafka<br/>exactly-once| B

    subgraph B["🥉 BRONZE — imutável"]
        B1["eventos_kafka<br/><i>particionado por tópico/data</i><br/>payload JSON original<br/>+ partição/offset/timestamp"]
    end

    subgraph S["🥈 SILVER — confiável"]
        S1["ref_indicadores · ref_moedas<br/>ref_criptoativos"]
        S2["observacoes_macro · cotacoes_ptax"]
        S3["trades_cripto · precos_cripto<br/>transacoes_btc · mempool_btc"]
        Q["⚠️ _quarentena<br/>mensagens fora do contrato"]
    end

    subgraph G["🥇 GOLD — modelo de negócio"]
        D["📐 Dimensões<br/>dim_tempo · dim_exchange<br/>dim_indicador · dim_moeda · dim_criptoativo <b>(SCD2)</b>"]
        F["📊 Fatos<br/>indicador_economico · cotacao_cambio<br/>preco_cripto · negociacao_cripto<br/>transacao_btc · mempool_btc"]
        A["⏱ Agregados streaming<br/>ohlcv_cripto_1min · transacoes_btc_1min"]
        M["🧮 Marts + DQ<br/>indicadores_variacao · juro_real<br/>cambio_volatilidade · cripto_arbitragem<br/>cripto_resumo_diario · qualidade_dados"]
    end

    B1 -->|from_json + validação| Q
    B1 -->|parse · tipagem · MERGE dedup| S1 & S2 & S3
    S1 -->|SCD2 MERGE| D
    S2 & S3 -->|lookup point-in-time| F
    S3 -->|watermark + window| A
    D & F & A -->|batch PySpark| M
```

| Camada | Conteúdo | Regras de escrita | Por quê |
|---|---|---|---|
| 🥉 **Bronze** | Cópia fiel do Kafka (payload como string + metadados de origem) | *Append-only*, nunca alterado | Reprocessamento total, auditoria, independência da retenção do Kafka |
| 🥈 **Silver** | Dados tipados, validados e **deduplicados por chave natural** | `MERGE` idempotente (“último evento vence”) | Fonte confiável para qualquer consumo; reconstrução do gold |
| ⚠️ **Quarentena** | Mensagens inválidas + motivo (`json_invalido`, `campo_obrigatorio_nulo`, ...) | *Append-only* | Nada é descartado em silêncio |
| 🥇 **Gold** | Modelo estrela, agregados e marts | SCD2 `MERGE`, `MERGE` insert-only, *append* idempotente, *append* com watermark | Pronto para BI e análise |

Detalhes: [docs/01-arquitetura.md](docs/01-arquitetura.md).

---

## 📐 Modelo dimensional

```mermaid
erDiagram
    dim_tempo ||--o{ fato_indicador_economico : sk_data
    dim_indicador ||--o{ fato_indicador_economico : sk_indicador
    dim_tempo ||--o{ fato_cotacao_cambio : sk_data
    dim_moeda ||--o{ fato_cotacao_cambio : sk_moeda
    dim_tempo ||--o{ fato_preco_cripto : sk_data
    dim_criptoativo ||--o{ fato_preco_cripto : sk_criptoativo
    dim_tempo ||--o{ fato_negociacao_cripto : sk_data
    dim_criptoativo ||--o{ fato_negociacao_cripto : sk_criptoativo
    dim_exchange ||--o{ fato_negociacao_cripto : sk_exchange
    dim_tempo ||--o{ fato_transacao_btc : sk_data
    dim_tempo ||--o{ fato_mempool_btc : sk_data

    dim_indicador {
        bigint sk_indicador PK
        string fonte NK
        string codigo_serie NK
        string nome "SCD2"
        string unidade "SCD2"
        string categoria "SCD2"
        timestamp valid_from
        timestamp valid_to
        boolean is_current
        int versao
    }
    dim_moeda {
        bigint sk_moeda PK
        string simbolo NK
        string nome "SCD2"
        string tipo_moeda "SCD2"
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    dim_criptoativo {
        bigint sk_criptoativo PK
        string id_coingecko NK
        string simbolo "SCD2"
        string faixa_ranking "SCD2"
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    dim_tempo {
        int sk_data PK
        date data
        int ano
        int mes
        boolean dia_util
    }
    dim_exchange {
        int sk_exchange PK
        string codigo_exchange
        string pais_sede
    }
    fato_indicador_economico {
        int sk_data FK
        bigint sk_indicador FK
        date data_referencia
        double valor
    }
    fato_cotacao_cambio {
        int sk_data FK
        bigint sk_moeda FK
        timestamp data_hora_cotacao
        string tipo_boletim
        double cotacao_compra
        double cotacao_venda
        double spread_bps
    }
    fato_preco_cripto {
        int sk_data FK
        bigint sk_criptoativo FK
        string moeda_cotacao
        double preco
        double market_cap
    }
    fato_negociacao_cripto {
        int sk_data FK
        bigint sk_criptoativo FK
        int sk_exchange FK
        string trade_id
        double preco
        double quantidade
        double latencia_ingestao_ms
    }
    fato_transacao_btc {
        int sk_data FK
        string hash
        double valor_total_saida_btc
        string faixa_valor
    }
    fato_mempool_btc {
        int sk_data FK
        timestamp snapshot_ts
        bigint qtd_transacoes
        double taxa_mais_rapida
    }
```

| Tabela | Tipo | Grão |
|---|---|---|
| `dim_indicador` | **SCD2** | 1 versão de um indicador (fonte + código) |
| `dim_moeda` | **SCD2** | 1 versão de uma moeda PTAX |
| `dim_criptoativo` | **SCD2** | 1 versão de um criptoativo (muda ao trocar de faixa de ranking) |
| `dim_tempo` | Estática | 1 dia (2000–2035) |
| `dim_exchange` | Tipo 1 | 1 exchange |
| `fato_indicador_economico` | Transacional | indicador × data de referência |
| `fato_cotacao_cambio` | Transacional | moeda × boletim PTAX |
| `fato_preco_cripto` | Snapshot periódico | ativo × moeda × atualização |
| `fato_negociacao_cripto` | Transacional | 1 negócio executado numa exchange |
| `fato_transacao_btc` | Transacional | 1 transação Bitcoin |
| `fato_mempool_btc` | Snapshot periódico | 1 leitura do mempool |

Dicionário de dados completo: [docs/04-modelo-dimensional.md](docs/04-modelo-dimensional.md) · SCD2: [docs/05-scd-tipo-2.md](docs/05-scd-tipo-2.md)

---

## 🔄 SCD tipo 2 em ação

```mermaid
sequenceDiagram
    autonumber
    participant U as 👤 Você
    participant P as producer-referencias
    participant K as Kafka (ref.indicadores)
    participant S as spark-gold-macro
    participant D as dim_indicador (Delta)

    U->>P: edita catalogo_indicadores.json<br/>("Meta Selic" → "Taxa Selic Meta")
    P->>K: republica referência (detecta mtime em ≤10s)
    K->>S: micro-batch (bronze → silver)
    S->>S: hash_diff novo ≠ hash_diff corrente
    S->>D: MERGE atômico
    Note over D: versão 1: is_current=false, valid_to=agora<br/>versão 2: is_current=true, valid_to=9999-12-31
    Note over D: fatos antigos continuam ligados à versão 1<br/>fatos novos usam a versão 2 (lookup point-in-time)
```

---

## 🔥 PySpark no projeto

| Técnica | Onde |
|---|---|
| `readStream.format("kafka")` + `subscribePattern` | [stream_bronze.py](spark/apps/stream_bronze.py) |
| `readStream.format("delta")` (Delta como fonte de streaming) | [io_delta.py](spark/apps/common/io_delta.py) |
| `foreachBatch` + `DeltaTable.merge` (upsert idempotente) | [io_delta.py](spark/apps/common/io_delta.py) |
| SCD2 com *staged updates* e um único MERGE | [scd2.py](spark/apps/common/scd2.py) |
| Lookup *point-in-time* com `broadcast` join por intervalo | [scd2.py](spark/apps/common/scd2.py) |
| `withWatermark` + `window` + `min_by`/`max_by` (candles OHLCV) | [stream_gold_cripto.py](spark/apps/stream_gold_cripto.py) |
| `dropDuplicatesWithinWatermark` (Spark 3.5) | [stream_gold_cripto.py](spark/apps/stream_gold_cripto.py) |
| `percentile_approx` em streaming | [stream_gold_cripto.py](spark/apps/stream_gold_cripto.py) |
| Window functions: `lag`, `rowsBetween`, `rangeBetween`, `percent_rank`, `dense_rank` | [batch_analytics.py](spark/apps/batch_analytics.py) |
| `pivot` (juro real, arbitragem entre exchanges) | [batch_analytics.py](spark/apps/batch_analytics.py) |
| Produtório via `exp(sum(log1p(x)))` (IPCA acumulado 12m) | [batch_analytics.py](spark/apps/batch_analytics.py) |
| `sequence` + `explode` (dimensão calendário) | [dimensoes.py](spark/apps/common/dimensoes.py) |
| Regras de qualidade de dados | [qualidade.py](spark/apps/common/qualidade.py) |
| Quarentena por contrato (`from_json` + validação) | [quarentena.py](spark/apps/common/quarentena.py) |
| JDBC incremental para PostgreSQL | [publish_postgres.py](spark/apps/publish_postgres.py) |
| `OPTIMIZE` / `VACUUM` / retenção | [manutencao.py](spark/apps/manutencao.py) |

Catálogo comentado: [docs/06-pyspark.md](docs/06-pyspark.md).

---

## 🚀 Como executar

### Pré-requisitos

- Docker Desktop (ou Docker Engine + Compose v2) com **≥ 8 GB de RAM** e **4 CPUs** alocados
- Portas livres: `29092`, `8080`, `8081`, `8088`, `4040–4044`, `5432`
- Internet para as fontes reais (sem internet use `SOURCE_MODE=mock`)

### Subir o ambiente

```bash
# 1. (opcional) configurar variáveis
cp .env.example .env            # PowerShell: Copy-Item .env.example .env

# 2. construir e subir
docker compose up -d --build

# 3. acompanhar
docker compose ps
docker compose logs -f producer-macro spark-gold-macro
```

O primeiro *build* leva alguns minutos (download do Spark e dos conectores). Em 2–3 minutos os
primeiros dados chegam ao gold e, em seguida, ao PostgreSQL.

### Verificar

| O quê | Onde |
|---|---|
| Mensagens chegando no Kafka | http://localhost:8088 |
| Queries de streaming (taxa, latência, batches) | http://localhost:4041 → aba **Structured Streaming** |
| Cluster Spark | http://localhost:8080 |
| Dados no DW | `docker compose exec postgres psql -U dw -d dw` |

```sql
-- últimos valores de cada indicador
SELECT * FROM dw.vw_indicadores_ultimo_valor;

-- histórico SCD2
SELECT * FROM dw.vw_dim_indicador_historico;

-- juro real (Selic x IPCA 12m)
SELECT * FROM dw.mart_juro_real ORDER BY ano_mes DESC LIMIT 12;

-- candles da última hora
SELECT * FROM dw.vw_ohlcv_ultima_hora;

-- saúde dos dados
SELECT * FROM dw.vw_qualidade_ultima_execucao;
```

Mais consultas: [postgres/consultas_exemplo.sql](postgres/consultas_exemplo.sql)

### Testes

```bash
# produtores (normalizadores, parsing das APIs, mocks)
docker compose run --rm --no-deps --entrypoint python producer-macro -m pytest tests -v

# PySpark (SCD2, point-in-time, quarentena, MERGE idempotente, marts)
docker compose run --rm --no-deps spark-master python3 -m pytest /opt/spark-tests -v
```

### Parar / limpar

```bash
docker compose down          # para (mantém dados)
docker compose down -v       # para e APAGA Kafka, lakehouse e Postgres
```

---

## 📁 Estrutura do repositório

```text
etl_kafka/
├── docker-compose.yml           # toda a infraestrutura
├── .env.example                 # variáveis configuráveis
├── kafka/
│   └── create-topics.sh         # criação idempotente dos tópicos
├── producers/                   # 🐍 produtores Python (uma imagem, 5 serviços)
│   ├── config/
│   │   ├── catalogo_indicadores.json   # catálogo → dim_indicador (SCD2)
│   │   └── moedas_overrides.json       # overrides → dim_moeda (SCD2)
│   ├── src/etl_producers/
│   │   ├── apps/                # referencias, macro, cambio, cripto_rest, cripto_ws
│   │   ├── fontes/              # clientes BCB, World Bank, Treasury, FRED, CoinGecko, Mempool + mock
│   │   └── streams/             # conectores WebSocket + normalizadores
│   └── tests/
├── spark/                       # 🔥 aplicações PySpark
│   ├── Dockerfile               # Spark 3.5.3 + Kafka + Delta + JDBC
│   ├── conf/spark-defaults.conf
│   ├── apps/
│   │   ├── common/              # config, io_delta, scd2, dimensoes, fatos, quarentena, qualidade
│   │   ├── stream_bronze.py     # Kafka → bronze (+ quarentena)
│   │   ├── stream_gold_macro.py # silver/gold macro e câmbio
│   │   ├── stream_gold_cripto.py# silver/gold cripto + OHLCV streaming
│   │   ├── batch_analytics.py   # marts + qualidade de dados
│   │   ├── publish_postgres.py  # gold → PostgreSQL
│   │   └── manutencao.py        # OPTIMIZE / VACUUM / retenção
│   └── tests/
├── postgres/
│   ├── init/                    # DDL do schema dw + views
│   └── consultas_exemplo.sql
└── docs/                        # 📚 documentação detalhada
```

---

## 📚 Documentação

| # | Documento | Conteúdo |
|---|---|---|
| 01 | [Arquitetura](docs/01-arquitetura.md) | Componentes, fluxo, medalhão, garantias de entrega, tempo/fuso, escalabilidade |
| 02 | [Fontes de dados](docs/02-fontes-de-dados.md) | Endpoints, limites, mapeamentos, modo mock |
| 03 | [Tópicos Kafka](docs/03-topicos-kafka.md) | Tópicos, chaves, partições, retenção e contratos JSON |
| 04 | [Modelo dimensional](docs/04-modelo-dimensional.md) | Dicionário de dados de dimensões, fatos, agregados e marts |
| 05 | [SCD tipo 2](docs/05-scd-tipo-2.md) | Teoria, algoritmo com MERGE, membro desconhecido, demonstração passo a passo |
| 06 | [PySpark](docs/06-pyspark.md) | Catálogo das técnicas PySpark usadas, com trechos de código |
| 07 | [Operação (runbook)](docs/07-operacao.md) | Subir, monitorar, reprocessar, manutenção, testes, consultas |
| 08 | [Troubleshooting](docs/08-troubleshooting.md) | Problemas comuns e soluções |
| ADR | [Decisões de arquitetura](docs/adr/) | Registro das principais decisões técnicas |

---

<div align="center">

Feito com ☕, 📨 Kafka e 🔥 PySpark.

</div>
