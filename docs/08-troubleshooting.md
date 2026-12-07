# 08 · Troubleshooting

| Sintoma | Causa provável | Solução |
|---|---|---|
| Jobs Spark em `WAITING`, sem executores (`Initial job has not accepted any resources`) | Worker sem slots de core ou memória livres. Cada aplicação retém 1 slot | Mantenha `SPARK_WORKER_CORES` ≥ número de aplicações (5), aumente `SPARK_WORKER_MEMORY` ou suba menos jobs ([07](07-operacao.md#subir-somente-uma-parte-máquinas-com-pouca-memória)) |
| Containers reiniciando com `exit 137` | Docker Desktop sem memória (OOM) | Aloque ≥ 8 GB em *Settings → Resources* |
| `spark-gold-*` em "aguardando a tabela ... bronze" | Bronze ainda não recebeu o primeiro batch | Normal nos primeiros segundos. Se persistir, veja `docker compose logs spark-bronze` |
| `Initial job has not accepted any resources` | Driver inacessível pelo executor | Confira se o serviço tem `hostname` igual ao nome do serviço (o `submit.sh` usa `$(hostname)`) |
| `bash\r: No such file or directory` | Script `.sh` com CRLF (clone no Windows) | O `.gitattributes` força LF. Rode `git add --renormalize .` e reconstrua |
| Produtor macro com `origem=mock` | API indisponível ou bloqueada (rede corporativa, proxy) | Veja os avisos no log. Para exigir dados reais use `SOURCE_MODE=api` |
| Binance não conecta (HTTP 451) | Restrição geográfica | `BINANCE_WS_URL=wss://stream.binance.us:9443/stream` ou remova `BINANCE` de `CRIPTO_EXCHANGES` |
| CoinGecko retorna 429 | Limite do plano gratuito | Aumente `INTERVALO_COINGECKO_SEGUNDOS` ou configure `COINGECKO_API_KEY` |
| Séries FRED ausentes | Sem `FRED_API_KEY` | Crie uma chave gratuita e defina no `.env` |
| `fato_*` com `sk_* = -1` | Fato chegou antes da dimensão | Resolvido automaticamente no próximo batch. Se persistir, a referência não existe (verifique o catálogo) |
| Linhas em `silver/_quarentena` | Mensagem fora do contrato | Consulte o `motivo` e o `valor` originais e corrija o produtor |
| Postgres não atualiza | `spark-publisher` parado ou com erro em uma tabela | `docker compose logs spark-publisher`. Uma tabela com erro não bloqueia as demais |
| `ConcurrentAppendException` (Delta) | Dois processos escrevendo a mesma tabela | Cada tabela tem um único escritor. Não rode `manutencao` com `DELETE` durante picos. O job reinicia sozinho (`restart: unless-stopped`) |
| Checkpoint incompatível após mudar uma query | Mudança de esquema ou estado | Remova o checkpoint da query (`/opt/lakehouse/_checkpoints/<query>`) e reprocesse ([07](07-operacao.md#reprocessamento)) |
| `latencia_ingestao_ms` negativa e constante em todas as exchanges | Relógio da máquina (e da VM do Docker) atrasado: `trade_ts` vem do relógio da exchange, `evento_ts` do relógio local | Compare `date -u` com o cabeçalho `Date` de uma API (`curl -sI https://api.coinbase.com`). No Windows: *Configurações → Hora → Sincronizar agora*; no WSL: `wsl --shutdown` |
| Trades/tx BTC duplicados após reprocessar | Checkpoint `gold_trades`/`gold_tx_btc` apagado sem apagar as tabelas (escrita por append) | Apague checkpoint, silver e fato juntos ([07](07-operacao.md#reprocessamento)) |
| Porta já em uso | Outro serviço local (ex.: Postgres na 5432) | Defina `POSTGRES_PORT=5433` no `.env`. Para outras portas, ajuste o `docker-compose.yml` |
