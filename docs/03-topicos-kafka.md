# 03 · Tópicos Kafka e contratos de mensagem

## Convenção

`<domínio>.<fonte opcional>.<entidade>`, com todas as mensagens em **JSON UTF-8**. Datas usam o formato
`YYYY-MM-DD`, e timestamps usam ISO-8601 em **UTC** com sufixo `Z`.

Toda mensagem contém `evento_ts`, o momento da coleta pelo produtor. Esse campo decide qual versão vence
nos MERGE ("último evento vence") e é a data de vigência no SCD2.

## Tópicos

| Tópico | Partições | Retenção | Chave | Produtor | Consumidor (gold) |
|---|---|---|---|---|---|
| `ref.indicadores` | 1 | **compactado** | `fonte\|codigo_serie` | referencias | `dim_indicador` |
| `ref.moedas` | 1 | **compactado** | `simbolo` | referencias | `dim_moeda` |
| `ref.criptoativos` | 1 | **compactado** | `id_coingecko` | cripto_rest | `dim_criptoativo` |
| `macro.observacoes` | 3 | 30 dias | `fonte\|codigo\|data` | macro | `fato_indicador_economico` |
| `cambio.ptax.cotacoes` | 3 | 30 dias | `moeda\|datahora\|boletim` | cambio | `fato_cotacao_cambio` |
| `cripto.trades` | 6 | 1 dia | `exchange\|par` | cripto_ws | `fato_negociacao_cripto`, `agg_ohlcv_cripto_1min` |
| `cripto.precos` | 3 | 7 dias | `id\|moeda\|ts` | cripto_rest | `fato_preco_cripto` |
| `cripto.btc.transacoes` | 3 | 1 dia | `hash` | cripto_ws | `fato_transacao_btc`, `agg_transacoes_btc_1min` |
| `cripto.btc.mempool` | 1 | 7 dias | `mempool` | cripto_rest | `fato_mempool_btc` |

**Por que compactar os tópicos `ref.*`?** Com compactação, o Kafka mantém o último valor de cada chave, então
o tópico funciona como uma "tabela" de referência sempre completa. Um consumidor novo reconstrói as dimensões
sem depender da retenção por tempo.

**Por que a chave `exchange|par` em trades?** Ela garante **ordem por par em cada exchange**, já que a ordem é
mantida dentro de uma partição, e distribui a carga entre as 6 partições.

Os tópicos são criados por [`kafka/create-topics.sh`](../kafka/create-topics.sh) com `--if-not-exists`.
A criação automática está desligada (`auto.create.topics.enable=false`) para evitar tópicos criados por
erro de digitação.

## Contratos

Os esquemas PySpark equivalentes estão em [`esquemas.py`](../spark/apps/common/esquemas.py), e os campos
obrigatórios de cada tópico estão em [`quarentena.py`](../spark/apps/common/quarentena.py).

### `ref.indicadores`
```json
{"fonte": "BCB-SGS", "codigo_serie": "432", "nome": "Meta Selic",
 "descricao": "Taxa de juros Selic - meta definida pelo Copom", "unidade": "% a.a.",
 "periodicidade": "diaria", "categoria": "juros", "pais": "BRA",
 "evento_ts": "2026-12-07T12:00:00.000000Z"}
```

### `ref.moedas`
```json
{"simbolo": "USD", "nome": "Dolar dos Estados Unidos", "tipo_moeda": "A",
 "origem": "api", "evento_ts": "2026-12-07T12:00:00.000000Z"}
```

### `ref.criptoativos`
```json
{"id_coingecko": "bitcoin", "simbolo": "BTC", "nome": "Bitcoin", "market_cap_rank": 1,
 "origem": "api", "evento_ts": "2026-12-07T12:00:00.000000Z"}
```

### `macro.observacoes`
```json
{"fonte": "BCB-SGS", "codigo_serie": "433", "data_referencia": "2026-10-01", "valor": 0.09,
 "origem": "api", "evento_ts": "2026-12-07T12:00:00.000000Z"}
```

### `cambio.ptax.cotacoes`
```json
{"simbolo": "USD", "data_hora_cotacao": "2026-12-04T16:04:28.581000Z", "tipo_boletim": "Fechamento",
 "cotacao_compra": 5.3521, "cotacao_venda": 5.3527, "paridade_compra": 1.0, "paridade_venda": 1.0,
 "origem": "api", "evento_ts": "2026-12-07T12:00:00.000000Z"}
```

### `cripto.trades`
```json
{"exchange": "BINANCE", "simbolo_original": "BTCUSDT", "ativo_base": "BTC", "moeda_cotacao": "USDT",
 "trade_id": "4352345234", "preco": 97123.45, "quantidade": 0.00213, "lado": "venda",
 "trade_ts": "2026-12-07T12:00:00.123000Z", "evento_ts": "2026-12-07T12:00:00.140211Z"}
```

### `cripto.precos`
```json
{"id_coingecko": "ethereum", "simbolo": "ETH", "nome": "Ethereum", "moeda_cotacao": "BRL",
 "preco": 19850.12, "market_cap": 2.39e12, "volume_24h": 1.1e11, "variacao_24h_pct": -1.32,
 "market_cap_rank": 2, "ultima_atualizacao": "2026-12-07T11:59:41.000000Z",
 "origem": "api", "evento_ts": "2026-12-07T12:00:00.000000Z"}
```

### `cripto.btc.transacoes`
```json
{"hash": "a1b2...", "tx_ts": "2026-12-07T12:00:01.000000Z", "tamanho_bytes": 225,
 "qtd_inputs": 1, "qtd_outputs": 2, "valor_total_saida_btc": 0.0453,
 "evento_ts": "2026-12-07T12:00:01.210000Z"}
```

### `cripto.btc.mempool`
```json
{"qtd_transacoes": 41250, "vsize_total": 21450000, "taxas_totais_btc": 0.81, "altura_bloco": 874512,
 "taxa_mais_rapida": 12, "taxa_meia_hora": 9, "taxa_uma_hora": 7, "taxa_economica": 3, "taxa_minima": 1,
 "snapshot_ts": "2026-12-07T12:00:00.000000Z", "origem": "api", "evento_ts": "2026-12-07T12:00:00.000000Z"}
```

## Evolução de contrato

1. **Campos novos opcionais** são compatíveis: adicione o campo ao produtor e ao `StructType`. O bronze não
   muda.
2. **Renomear ou remover campos** é uma quebra de contrato: crie um campo novo, mantenha o antigo por um
   período e então remova. Mensagens que violarem o contrato vão para a **quarentena**.
3. Em produção, use um **Schema Registry** (Avro ou Protobuf) com compatibilidade `BACKWARD`.
