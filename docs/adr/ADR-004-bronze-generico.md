# ADR-004 — Bronze único e genérico + quarentena

* **Status:** aceito
* **Contexto:** os contratos dos tópicos evoluem, e um erro de parsing no bronze pararia a ingestão de
  todos os domínios.
* **Decisão:** o bronze grava **todas** as mensagens numa tabela com esquema fixo (`topico`, metadados
  Kafka, `chave`, `valor` como string), particionada por `topico` e `data_ingestao`. A validação de contrato
  acontece na transição para a silver, e as mensagens rejeitadas vão para `silver/_quarentena` com o motivo.
* **Consequências:** a ingestão nunca quebra por mudança de contrato, e o bronze permite reprocessar tudo.
  Os jobs silver/gold filtram por partição `topico`, então leem apenas seus arquivos. Nada é descartado em
  silêncio.
