# 04 · Modelo dimensional (gold) — dicionário de dados

Modelagem **Kimball** em esquema estrela. Convenções:

| Convenção | Significado |
|---|---|
| `sk_*` | *surrogate key*, chave técnica sem significado de negócio |
| `sk_data` | `INT` no formato `yyyyMMdd` (ex.: `20261207`) → `dim_tempo` |
| `-1` | **membro desconhecido**: o fato chegou antes da dimensão (ver [01 §6](01-arquitetura.md#6-late-arriving-dimensions)) |
| `NK` | chave natural (identificador de negócio) |
| `dt_carga` | momento (UTC) da gravação da linha no gold |
| `origem` | `api` (dado real) ou `mock` (sintético) |

Localização: `/opt/lakehouse/gold/<tabela>` (Delta) e `dw.<tabela>` (PostgreSQL).

---

## Dimensões

### `dim_indicador` — SCD tipo 2

Catálogo de indicadores econômicos de todas as fontes (BCB, World Bank, Treasury, FRED).

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_indicador` | BIGINT | Surrogate key (uma por **versão**) |
| `fonte` | STRING | **NK** — `BCB-SGS`, `WORLDBANK`, `TREASURY`, `FRED` |
| `codigo_serie` | STRING | **NK** — código na fonte (ex.: `432`, `NY.GDP.MKTP.CD@BRA`) |
| `nome` | STRING | 🔁 Nome do indicador |
| `descricao` | STRING | 🔁 Descrição |
| `unidade` | STRING | 🔁 Unidade de medida (`% a.a.`, `R$/US$`...) |
| `periodicidade` | STRING | 🔁 `diaria`, `mensal`, `anual` |
| `categoria` | STRING | 🔁 `juros`, `inflacao`, `cambio`, `atividade`, `fiscal` |
| `pais` | STRING | 🔁 ISO-3 |
| `hash_diff` | STRING | SHA-256 dos atributos 🔁 |
| `valid_from` / `valid_to` | TIMESTAMP | Vigência `[from, to)`. Versão 1 vale desde `1900-01-01`; a corrente vai até `9999-12-31` |
| `is_current` | BOOLEAN | Versão vigente |
| `versao` | INT | 1, 2, 3... por chave natural (0 = membro desconhecido) |

🔁 = atributo rastreado: uma mudança gera nova versão.

### `dim_moeda` — SCD tipo 2

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_moeda` | BIGINT | Surrogate key |
| `simbolo` | STRING | **NK** — ISO-4217 (`USD`, `EUR`...) |
| `nome` | STRING | 🔁 Nome da moeda (API PTAX/Moedas + overrides) |
| `tipo_moeda` | STRING | 🔁 `A` ou `B` (regra de paridade PTAX) |
| `descricao_tipo` | STRING | 🔁 Descrição derivada do tipo |
| + colunas SCD2 | | `hash_diff`, `valid_from`, `valid_to`, `is_current`, `versao`, `dt_carga` |

### `dim_criptoativo` — SCD tipo 2

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_criptoativo` | BIGINT | Surrogate key |
| `id_coingecko` | STRING | **NK** — id na CoinGecko (`bitcoin`) |
| `simbolo` | STRING | 🔁 Ticker (`BTC`). Também é a chave de ligação com os trades das exchanges |
| `nome` | STRING | 🔁 Nome |
| `faixa_ranking` | STRING | 🔁 `Top 10`, `Top 11-25`, `Top 26-50`, `Top 51-100`, `Acima de 100` |
| + colunas SCD2 | | |

> O ranking exato muda o tempo todo. Rastrear a **faixa** (atributo derivado) é uma decisão de modelagem que
> evita explosão de versões e mantém o histórico relevante.

### `dim_tempo` — estática

Gerada pelo Spark (`sequence` + `explode`) de 2000-01-01 a 2035-12-31.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_data` | INT | `yyyyMMdd` |
| `data` | DATE | Data |
| `ano`, `semestre`, `trimestre`, `mes`, `dia` | INT | Partes da data |
| `nome_mes`, `ano_mes` | STRING | `Dezembro`, `2026-12` |
| `dia_semana`, `nome_dia_semana` | INT / STRING | 1 = domingo ... 7 = sábado |
| `semana_ano`, `dia_ano` | INT | Semana ISO / dia do ano |
| `fim_de_semana`, `dia_util`, `ultimo_dia_mes` | BOOLEAN | Flags (`dia_util` não considera feriados) |

### `dim_exchange` — tipo 1

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_exchange` | INT | 1 = Coinbase, 2 = Binance, 3 = Kraken, -1 = desconhecida |
| `codigo_exchange` | STRING | NK |
| `nome`, `pais_sede`, `tipo_conexao`, `endpoint` | STRING | Atributos |

---

## Fatos

### `fato_indicador_economico` — transacional

**Grão:** 1 indicador × 1 data de referência. **NK:** `fonte, codigo_serie, data_referencia`.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_data` | INT | → `dim_tempo` |
| `sk_indicador` | BIGINT | → `dim_indicador`, versão vigente **na data de referência** |
| `fonte`, `codigo_serie` | STRING | Chave natural, mantida para facilitar reprocessamento |
| `data_referencia` | DATE | Data do dado (mensais: 1º dia do mês; anuais: 1º de janeiro) |
| `valor` | DOUBLE | **Medida.** Não aditiva (taxas e índices) |
| `origem`, `evento_ts`, `dt_carga` | | Linhagem |

### `fato_cotacao_cambio` — transacional

**Grão:** 1 moeda × 1 boletim PTAX. **NK:** `simbolo, data_hora_cotacao, tipo_boletim`.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_data` | INT | Data **local (Brasília)** do boletim |
| `sk_moeda` | BIGINT | → `dim_moeda` |
| `data_hora_cotacao` | TIMESTAMP | Momento do boletim (**UTC**) |
| `tipo_boletim` | STRING | `Abertura`, `Intermediário`, `Fechamento` |
| `cotacao_compra`, `cotacao_venda` | DOUBLE | R$ por unidade da moeda |
| `paridade_compra`, `paridade_venda` | DOUBLE | Paridade com o USD |
| `spread` | DOUBLE | venda − compra |
| `spread_bps` | DOUBLE | (venda/compra − 1) × 10.000 |

### `fato_preco_cripto` — snapshot periódico

**Grão:** ativo × moeda de cotação × atualização da CoinGecko (~1/min).
Medidas: `preco`, `market_cap`, `volume_24h`, `variacao_24h_pct` (semi-aditivas: não some ao longo do tempo),
mais `market_cap_rank`. Particionada por `data_snapshot`.

### `fato_negociacao_cripto` — transacional, alto volume (só no lakehouse)

**Grão:** 1 negócio executado. **NK:** `exchange, par, trade_id`. Particionada por `data_negociacao`.
Carga: deduplicação no stream (`dropDuplicatesWithinWatermark`) + append idempotente (`txnVersion`), sem
MERGE ([06 §10b](06-pyspark.md#10b--fatos-de-alto-volume-dedup-no-stream--append-idempotente)). O mesmo
vale para `fato_transacao_btc`.

| Coluna | Descrição |
|---|---|
| `sk_data`, `sk_criptoativo`, `sk_exchange` | Chaves das dimensões |
| `par`, `ativo_base`, `moeda_cotacao` | `BTC-USDT` / `BTC` / `USDT` |
| `trade_id` | Dimensão degenerada (id na exchange) |
| `lado` | `compra` / `venda` do **agressor** |
| `preco`, `quantidade`, `valor_nocional` | Medidas (`quantidade` e `valor_nocional` são aditivas) |
| `latencia_ingestao_ms` | `evento_ts − trade_ts`: atraso entre a execução na exchange e a coleta |

### `fato_transacao_btc` — transacional (só no lakehouse)

**Grão:** 1 transação Bitcoin não confirmada. **NK:** `hash`. Medidas: `tamanho_bytes`, `qtd_inputs`,
`qtd_outputs`, `valor_total_saida_btc`, mais o atributo derivado `faixa_valor` (pequena, média, grande, baleia).

### `fato_mempool_btc` — snapshot periódico

**Grão:** 1 leitura do mempool (30 s). Medidas: `qtd_transacoes`, `vsize_total`, `taxas_totais_btc`,
`altura_bloco`, taxas recomendadas (sat/vB) e `blocos_pendentes_estimados` (vsize ÷ 1 MvB).

---

## Agregados calculados em streaming

### `agg_ohlcv_cripto_1min`

Candle de 1 minuto por exchange × ativo × moeda de cotação. É emitido quando a janela fecha, ou seja,
quando o watermark de **2 minutos** passa do fim da janela.

| Coluna | Descrição |
|---|---|
| `inicio_janela`, `fim_janela` | Janela tumbling de 1 min (UTC) |
| `abertura`, `fechamento` | `min_by`/`max_by(preco, trade_ts)` |
| `maxima`, `minima` | Extremos |
| `volume`, `volume_nocional`, `vwap` | Quantidade, notional e preço médio ponderado |
| `qtd_negocios` | Número de trades |
| `desequilibrio_fluxo` | (vol. compra − vol. venda) ÷ volume, entre −1 e 1: pressão compradora ou vendedora |

### `agg_transacoes_btc_1min`

Throughput da rede Bitcoin por minuto: `qtd_transacoes`, `valor_total_btc`, `valor_medio_btc`,
`valor_mediano_btc` (`percentile_approx`), `maior_transacao_btc`, `bytes_total`, `qtd_baleias` (≥ 10 BTC).

---

## Marts analíticos (batch, a cada 5 min)

| Mart | Grão | Principais colunas |
|---|---|---|
| `mart_indicadores_variacao` | indicador × data | `variacao_pct`, `media_movel_7/30`, `zscore_30`, `maximo_12m`, `minimo_12m`, `acumulado_12m_pct` (IPCA/IGP-M), `percentil_historico`, `eh_ultimo_valor` |
| `mart_juro_real` | mês | `selic_meta_media_aa`, `cdi_medio_aa`, `ipca_12m_pct`, `juro_real_selic_pct` = (1+Selic)/(1+IPCA12m)−1, `regime_monetario` |
| `mart_cambio_volatilidade` | moeda × dia | `ptax_venda` (último boletim), `retorno_log`, `volatilidade_21d_aa_pct`, `volatilidade_63d_aa_pct`, `drawdown_pct`, `retorno_ano_pct`, `tendencia` |
| `mart_cripto_arbitragem` | ativo × minuto (7 dias) | `preco_coinbase/binance/kraken`, `spread_pct`, `exchange_mais_cara/barata`, `oportunidade_arbitragem` (> 10 bps) |
| `mart_cripto_resumo_diario` | ativo × dia (USD) | OHLC diário, `retorno_diario_pct`, `volatilidade_7d_pct`, `dominancia_pct`, `ranking_dia` |
| `qualidade_dados` | regra × execução | `status` (OK, FALHA, SEM_DADOS), `qtd_violacoes`, `percentual_violacao` |

> Em `mart_cripto_arbitragem`, a Binance cota em USDT e as demais em USD. A comparação assume
> USDT ≈ USD. O próprio spread mede também o prêmio ou desconto da stablecoin.

---

## Views no PostgreSQL

| View | Uso |
|---|---|
| `dw.vw_indicadores` | Fato + dimensões já resolvidas (inclui a versão da dimensão) |
| `dw.vw_indicadores_ultimo_valor` | Último valor de cada indicador |
| `dw.vw_dim_indicador_historico` | Histórico de versões SCD2 |
| `dw.vw_ptax_fechamento` | PTAX do último boletim de cada dia |
| `dw.vw_ohlcv_ultima_hora` | Candles da última hora |
| `dw.vw_qualidade_ultima_execucao` | Status atual de cada regra de qualidade |
