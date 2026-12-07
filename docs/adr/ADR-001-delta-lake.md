# ADR-001 — Delta Lake como formato do lakehouse

* **Status:** aceito
* **Contexto:** precisamos de atualizações transacionais (MERGE) para deduplicação e SCD2, leitura
  incremental em streaming entre camadas e histórico de versões, tudo sobre armazenamento de arquivos.
* **Decisão:** usar **Delta Lake 3.2** (open source) em todas as camadas, com tabelas endereçadas por caminho.
* **Alternativas consideradas:**
  * *Parquet puro:* sem ACID e sem MERGE. O SCD2 exigiria reescrever partições inteiras.
  * *Apache Iceberg / Hudi:* equivalentes em recursos. O Delta tem a integração mais simples com
    PySpark standalone (um JAR, uma extensão) e uma API Python (`DeltaTable`) madura.
  * *SCD2 direto no PostgreSQL:* tira o processamento do Spark e acopla o DW à ingestão.
* **Consequências:** MERGE atômico, time travel, streaming source/sink e OPTIMIZE/VACUUM. Exige manutenção
  periódica (arquivos pequenos), coberta por `manutencao.py`.
