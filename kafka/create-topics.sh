#!/usr/bin/env bash
# =============================================================================
# Cria os tópicos do projeto de forma idempotente (--if-not-exists).
# Convenção de nomes: <dominio>.<fonte opcional>.<entidade>
#   ref.*     -> dados de referência (alimentam dimensões SCD2) — compactados
#   macro.*   -> indicadores macroeconômicos
#   cambio.*  -> cotações de câmbio oficiais
#   cripto.*  -> mercado cripto (alto volume)
# =============================================================================
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"

criar_topico() {
  local nome="$1" particoes="$2"; shift 2
  echo ">> criando tópico ${nome} (partições=${particoes} $*)"
  kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$nome" --partitions "$particoes" --replication-factor 1 "$@"
}

DIA_MS=86400000

# Referência (compactação mantém o último valor de cada chave)
criar_topico ref.indicadores   1 --config cleanup.policy=compact
criar_topico ref.moedas        1 --config cleanup.policy=compact
criar_topico ref.criptoativos  1 --config cleanup.policy=compact

# Macro / câmbio (baixo volume, retenção de 30 dias)
criar_topico macro.observacoes      3 --config retention.ms=$((30 * DIA_MS))
criar_topico cambio.ptax.cotacoes   3 --config retention.ms=$((30 * DIA_MS))

# Cripto (alto volume, retenção curta)
criar_topico cripto.trades          6 --config retention.ms=$((1 * DIA_MS))
criar_topico cripto.precos          3 --config retention.ms=$((7 * DIA_MS))
criar_topico cripto.btc.transacoes  3 --config retention.ms=$((1 * DIA_MS))
criar_topico cripto.btc.mempool     1 --config retention.ms=$((7 * DIA_MS))

echo ">> tópicos existentes:"
kafka-topics --bootstrap-server "$BOOTSTRAP" --list
