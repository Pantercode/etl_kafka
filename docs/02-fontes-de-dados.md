# 02 · Fontes de dados

Todas as fontes são **públicas e gratuitas**. Só o FRED exige uma chave, que também é gratuita e
é opcional neste projeto.

## Modos de operação (`SOURCE_MODE`)

| Modo | Comportamento | Quando usar |
|---|---|---|
| `auto` *(padrão)* | Tenta a API real. Se uma coleta falhar, usa dados sintéticos **só naquela coleta** | Uso normal |
| `api` | Só APIs reais. Falhas são registradas e a coleta é re-tentada | Validar integrações |
| `mock` | Só dados sintéticos (inclusive trades WebSocket) | Sem internet, demonstrações, testes de carga |

Todo evento carrega `origem = "api" | "mock"`, que vai até o gold. Para isolar dados sintéticos, filtre por
`origem`. Os dados sintéticos de séries macro e PTAX são **determinísticos por data**: reenviar a mesma data
gera o mesmo valor, o que preserva a idempotência.

> Os WebSockets não têm fallback automático no modo `auto`, porque reconectam sozinhos com backoff
> exponencial. Use `mock` para gerar trades sintéticos.

---

## 🏦 Banco Central do Brasil

### SGS — Sistema Gerenciador de Séries Temporais

| | |
|---|---|
| Endpoint | `GET https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json&dataInicial=dd/MM/yyyy&dataFinal=dd/MM/yyyy` |
| Autenticação | nenhuma |
| Limite | séries diárias aceitam no máximo **10 anos** por consulta. O cliente consulta em janelas de 5 anos |
| Resposta | `[{"data": "02/01/2024", "valor": "11.75"}]` |
| Produtor | `producer-macro` → `macro.observacoes` |
| Frequência | 10 min (`INTERVALO_BCB_SGS_SEGUNDOS`), re-consultando os últimos 15 dias (diárias) ou 120 dias (mensais) para capturar revisões |

Séries configuradas ([catálogo](../producers/config/catalogo_indicadores.json)):

| Código | Indicador | Unidade | Periodicidade |
|---|---|---|---|
| 432 | Meta Selic (Copom) | % a.a. | diária |
| 11 | Selic diária | % a.d. | diária |
| 12 | CDI diário | % a.d. | diária |
| 4389 | CDI anualizado (base 252) | % a.a. | diária |
| 433 | IPCA – variação mensal | % | mensal |
| 189 | IGP-M – variação mensal | % | mensal |
| 1 | Dólar comercial (venda) | R$/US$ | diária |
| 21619 | Euro (venda) | R$/EUR | diária |
| 24364 | IBC-Br dessazonalizado | índice | mensal |

Para adicionar uma série, inclua uma entrada no catálogo. O produtor recarrega o arquivo a cada ciclo,
e a dimensão recebe o novo membro automaticamente.

### PTAX — Câmbio oficial (API Olinda / OData)

| | |
|---|---|
| Moedas | `GET https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/Moedas?$format=json` |
| Cotações | `GET .../CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)?@moeda='USD'&@dataInicial='MM-DD-YYYY'&@dataFinalCotacao='MM-DD-YYYY'&$format=json` |
| Boletins | Abertura (~10h), Intermediário (~11h e ~12h), Fechamento (~13h), em horário de Brasília |
| Resposta | `cotacaoCompra, cotacaoVenda, paridadeCompra, paridadeVenda, dataHoraCotacao, tipoBoletim` |
| Produtores | `producer-referencias` → `ref.moedas`; `producer-cambio` → `cambio.ptax.cotacoes` |
| Frequência | 5 min, re-consultando os últimos 5 dias |
| Transformação | `dataHoraCotacao` (Brasília, fração de segundos variável) → UTC ISO-8601 |

**Tipo de moeda (PTAX):** `A` = paridade cotada em unidades da moeda por USD; `B` = paridade em USD
por unidade da moeda. O gold deriva o atributo `descricao_tipo` a partir dessa regra.

---

## ⚡ Exchanges de criptomoedas (WebSocket)

Fonte da lista: [conduktor/public-streaming-api](https://github.com/conduktor/public-streaming-api).
Todas usam canais **públicos**, sem autenticação.

| Exchange | URL | Inscrição | Particularidade |
|---|---|---|---|
| **Coinbase** | `wss://ws-feed.exchange.coinbase.com` | `{"type":"subscribe","product_ids":["BTC-USD"],"channels":["matches"]}` | `side` é o lado da ordem *maker*; o agressor é o oposto |
| **Binance** | `wss://stream.binance.com:9443/stream?streams=btcusdt@trade/...` | via URL (stream combinado) | cota em **USDT**; `m=true` indica comprador maker, logo o agressor vende. Desconecta a cada 24h (reconexão automática). Nos EUA use `binance.us` |
| **Kraken** | `wss://ws.kraken.com/v2` | `{"method":"subscribe","params":{"channel":"trade","symbol":["BTC/USD"]}}` | envia um *snapshot* dos últimos trades ao se inscrever (duplicatas removidas no Spark) |
| **Blockchain.com** | `wss://ws.blockchain.info/inv` | `{"op":"unconfirmed_sub"}` | cada transação não confirmada da rede Bitcoin; valores em satoshis (÷ 10⁸) |

Todas as exchanges são normalizadas para **um único contrato** (`cripto.trades`). O campo `lado`
representa sempre o **agressor** (quem consumiu liquidez). Código e testes:
[`normalizadores.py`](../producers/src/etl_producers/streams/normalizadores.py).

Pares configurados por `CRIPTO_PARES` (padrão `BTC-USD,ETH-USD`) e convertidos para o formato de cada exchange.

---

## 🔁 Cripto via REST (polling)

| Fonte | Endpoint | Frequência | Tópicos |
|---|---|---|---|
| **CoinGecko** | `GET https://api.coingecko.com/api/v3/coins/markets?vs_currency={usd,brl}&ids=...` | 60 s | `cripto.precos` (snapshot) e `ref.criptoativos` (dimensão) |
| **Mempool.space** | `GET /api/mempool`, `/api/v1/fees/recommended`, `/api/blocks/tip/height` | 30 s | `cripto.btc.mempool` |

* Sem chave, o CoinGecko limita as requisições por minuto. O projeto faz 2 por minuto. Com
  `COINGECKO_API_KEY` (plano Demo), o cabeçalho `x-cg-demo-api-key` é enviado.
* `ref.criptoativos` só é publicado quando nome, símbolo ou **ranking** mudam. A dimensão rastreia a
  **faixa** de ranking (Top 10, Top 11-25...), então subir ou cair de faixa gera nova versão SCD2.

---

## 🌎 Macro global

| Fonte | Endpoint | Autenticação | Séries | Frequência |
|---|---|---|---|---|
| **World Bank** | `GET https://api.worldbank.org/v2/country/{ISO3}/indicator/{ID}?format=json&date=AAAA:AAAA` | nenhuma | PIB (US$) e inflação de BRA e USA | 24 h |
| **US Treasury** | `GET https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/debt_to_penny` | nenhuma | dívida pública total | 6 h |
| **FRED** | `GET https://api.stlouisfed.org/fred/series/observations?series_id=...&api_key=...&file_type=json` | **API key** | DFF, DGS10, DEXBZUS, CPIAUCSL | 1 h |

* **World Bank:** `codigo_serie` usa o formato `INDICADOR@PAIS` (ex.: `NY.GDP.MKTP.CD@BRA`). Valores
  anuais são datados em 1º de janeiro do ano.
* **FRED:** sem `FRED_API_KEY`, as séries ficam desabilitadas, exceto em `SOURCE_MODE=mock`. Valores `"."`
  (sem dado) são ignorados.

---

## Fora do escopo

| Fonte da lista Conduktor | Motivo |
|---|---|
| DexPaprika SSE (`https://mcp.dexpaprika.com/sse`) | É um endpoint de **servidor MCP** (protocolo para agentes de IA), não um feed de dados de mercado |
