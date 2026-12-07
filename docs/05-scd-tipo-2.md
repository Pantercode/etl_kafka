# 05 · SCD tipo 2 (Slowly Changing Dimension)

## O problema

Os atributos descritivos mudam com o tempo. Um indicador pode ser renomeado, uma moeda pode mudar de
descrição e um criptoativo pode subir no ranking. A pergunta é como analisar os fatos **com a descrição que
valia na época**.

| Tipo | Estratégia | Histórico |
|---|---|---|
| SCD 0 | nunca altera | ❌ |
| SCD 1 | sobrescreve | ❌ (usado em `dim_exchange`) |
| **SCD 2** | **nova linha por versão, com vigência** | ✅ (usado em `dim_indicador`, `dim_moeda`, `dim_criptoativo`) |

## Estrutura de uma linha

```text
sk_indicador | fonte   | codigo_serie | nome             | ... | hash_diff | valid_from          | valid_to            | is_current | versao
-------------+---------+--------------+------------------+-----+-----------+---------------------+---------------------+------------+-------
          -1 | N/A     | N/A          | Indicador desc.. | ... | N/A       | 1900-01-01 00:00:00 | 9999-12-31 23:59:59 | true       | 0
           7 | BCB-SGS | 432          | Meta Selic       | ... | 9f2c…     | 1900-01-01 00:00:00 | 2026-12-07 14:03:10 | false      | 1
          19 | BCB-SGS | 432          | Taxa Selic Meta  | ... | 41ab…     | 2026-12-07 14:03:10 | 9999-12-31 23:59:59 | true       | 2
```

* A vigência é **semiaberta**: `valid_from <= t < valid_to`. Assim não há sobreposição nem buracos.
* A primeira versão vale desde **1900-01-01**, para que fatos históricos (backfill) encontrem uma versão
  válida mesmo sendo anteriores à primeira carga da dimensão.
* `valid_from` de uma nova versão é o `evento_ts` do evento que trouxe a mudança.

## Algoritmo (um único MERGE atômico)

Implementação: [`spark/apps/common/scd2.py`](../spark/apps/common/scd2.py) → `aplicar_scd2`.

```mermaid
flowchart TD
    A[micro-batch de referência] --> B["1. último evento por chave natural<br/><code>row_number() over (partition by NK order by evento_ts desc)</code>"]
    B --> C["2. hash_diff = sha2(concat_ws('||', atributos), 256)"]
    C --> D{"3. compara com a versão corrente<br/>(left join por NK)"}
    D -->|NK inexistente| N["NOVO<br/>versao=1, valid_from=1900-01-01"]
    D -->|hash diferente e<br/>evento mais novo| M["ALTERADO<br/>versao=atual+1, valid_from=evento_ts"]
    D -->|hash igual ou<br/>evento atrasado| X[descartado]
    N & M --> E["4. surrogate keys = max(sk) + row_number()<br/>+ materialização"]
    E --> F["5. staged updates<br/>ALTERADO aparece 2x: _merge_key=NK e _merge_key=NULL"]
    F --> G["6. MERGE<br/>matched → expira (is_current=false, valid_to=valid_from novo)<br/>not matched → insere nova versão"]
```

### Por que *staged updates*?

Um MERGE do Delta só executa **uma** ação por linha de origem. Para uma chave alterada precisamos de
**duas**: expirar a versão antiga e inserir a nova. A técnica duplica a linha alterada:

| `_merge_key` | Casa com a versão corrente? | Ação |
|---|---|---|
| chave natural (`BCB-SGS§432`) | sim | `WHEN MATCHED` → expira |
| `NULL` | nunca | `WHEN NOT MATCHED` → insere a versão nova |

As duas ações ficam **num único commit Delta**, então nenhum leitor vê a dimensão com zero ou duas versões
correntes.

```python
(alvo.alias("t")
    .merge(staged.alias("s"),
           "concat_ws('§', t.fonte, t.codigo_serie) = s._merge_key AND t.is_current = true")
    .whenMatchedUpdate(set={"is_current": "false", "valid_to": "s.valid_from"})
    .whenNotMatchedInsert(values={c: f"s.{c}" for c in colunas})
    .execute())
```

### Garantias tratadas

| Situação | Tratamento |
|---|---|
| Mesmo evento reprocessado | hash igual → nenhuma alteração (**idempotente**) |
| Várias mudanças da mesma chave num batch | só o último evento é aplicado |
| Evento atrasado (mais antigo que a versão vigente) | ignorado (`_evento_ts > valid_from atual`) |
| Fato e dimensão no mesmo micro-batch | query orquestrada aplica o SCD2 **antes** dos fatos |
| Fato chega antes da dimensão | `sk = -1` (membro desconhecido) e reparo automático quando a dimensão muda |
| Duas versões correntes por chave | verificado por regra de qualidade (`uma versao corrente por chave`) |

## Lookup point-in-time nos fatos

```python
buscar_sk(fato, dim_indicador, "sk_indicador",
          {"fonte": "fonte", "codigo_serie": "codigo_serie"},
          coluna_ts_fato="_ts_referencia")
# join: f.nk = d.nk AND f.ts >= d.valid_from AND f.ts < d.valid_to   (broadcast da dimensão)
```

Cada fato aponta para a versão vigente **no instante do fato**. Assim:

* `vw_indicadores` mostra a descrição histórica (a que valia na data);
* para análise "com a descrição atual", junte pela chave natural com `is_current = true`.

## 🧪 Demonstração passo a passo

1. Suba o ambiente e aguarde a primeira carga (2 a 3 minutos):
   ```sql
   SELECT * FROM dw.vw_dim_indicador_historico WHERE codigo_serie = '432';
   -- 1 linha, versao = 1
   ```
2. Edite [`producers/config/catalogo_indicadores.json`](../producers/config/catalogo_indicadores.json),
   trocando `"nome": "Meta Selic"` por `"nome": "Taxa Selic Meta (Copom)"`, e salve. Em até 10 s o
   `producer-referencias` detecta a alteração e republica:
   ```bash
   docker compose logs -f producer-referencias
   # ... alteração detectada nos arquivos de configuração — republicando
   ```
3. Em até 30 s o `spark-gold-macro` processa o batch:
   ```bash
   docker compose logs spark-gold-macro | grep SCD2
   # SCD2 dim_indicador: {'novos': 0, 'alterados': 1}
   ```
4. Em até 1 min o publisher atualiza o PostgreSQL:
   ```sql
   SELECT versao, nome, valid_from, valid_to, is_current
   FROM dw.vw_dim_indicador_historico WHERE codigo_serie = '432';
   -- versao 1 | Meta Selic              | 1900-01-01 | 2026-12-07 14:03 | f
   -- versao 2 | Taxa Selic Meta (Copom) | 2026-12-07 | 9999-12-31       | t
   ```
5. Os fatos históricos continuam ligados à versão 1, e os novos dados usam a versão 2:
   ```sql
   SELECT versao_dimensao, indicador, min(data), max(data), count(*)
   FROM dw.vw_indicadores WHERE codigo_serie = '432' GROUP BY 1, 2;
   ```

O mesmo vale para `dim_moeda`: use [`moedas_overrides.json`](../producers/config/moedas_overrides.json),
por exemplo `{"moedas": {"USD": {"nome": "Dolar americano"}}}`.

### Time travel (Delta)

Toda versão da tabela fica disponível. Para ver a dimensão como estava antes da mudança:

```python
spark.read.format("delta").option("versionAsOf", 0).load("/opt/lakehouse/gold/dim_indicador")
DeltaTable.forPath(spark, "/opt/lakehouse/gold/dim_indicador").history().show()
```
