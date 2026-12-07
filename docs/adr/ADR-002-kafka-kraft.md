# ADR-002 — Kafka em modo KRaft

* **Status:** aceito
* **Contexto:** o ambiente local deve ser leve e próximo do que se usa hoje em produção.
* **Decisão:** um broker `confluentinc/cp-kafka:7.7` em modo **KRaft** (controller e broker no mesmo nó),
  sem ZooKeeper. Criação automática de tópicos desligada; tópicos criados por script idempotente.
* **Consequências:** um container a menos e inicialização mais rápida. O ZooKeeper foi removido no Kafka 4.0,
  então KRaft é o caminho suportado. Com RF=1 não há tolerância a falhas, o que é aceitável em ambiente
  local (ver [01 §7](../01-arquitetura.md#7-escalabilidade-do-laptop-para-produção)).
