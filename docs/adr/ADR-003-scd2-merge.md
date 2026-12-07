# ADR-003 — SCD2 com MERGE único e staged updates

* **Status:** aceito
* **Contexto:** as dimensões precisam de histórico (SCD2) atualizado em streaming, sem janelas de
  inconsistência para quem lê.
* **Decisão:**
  1. detectar mudanças com `hash_diff` (SHA-256 dos atributos rastreados);
  2. aplicar expiração e inserção num **único MERGE** com a técnica de *staged updates*;
  3. vigência semiaberta `[valid_from, valid_to)`, com a 1ª versão desde 1900-01-01;
  4. membro desconhecido `sk = -1` e reparo dos fatos órfãos na query do próprio fato;
  5. surrogate key `max(sk) + row_number()`, já que há um único escritor por dimensão.
* **Alternativas:** dois comandos (UPDATE + INSERT) criariam uma janela com zero ou duas versões correntes.
  Colunas `IDENTITY` exigiriam versões de Delta ou catálogo fora do escopo.
* **Consequências:** atomicidade e idempotência. A granularidade do histórico é o micro-batch: várias mudanças
  da mesma chave num batch viram uma única versão (a mais recente).
