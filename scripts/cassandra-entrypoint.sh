#!/bin/bash
# Script para inicializar Cassandra com keyspace e tabelas

CASSANDRA_HOST="${CASSANDRA_HOST:-cassandra}"
CASSANDRA_PORT="${CASSANDRA_PORT:-9042}"
MAX_RETRIES=30
RETRY_INTERVAL=30

echo "Aguardando Cassandra estar pronto..."

# Aguardar Cassandra estar disponível
for i in $(seq 1 $MAX_RETRIES); do
    if cqlsh -u "${CASSANDRA_USER:-}" -p "${CASSANDRA_PASSWORD:-}" "$CASSANDRA_HOST" "$CASSANDRA_PORT" -e "DESCRIBE CLUSTER" 2>/dev/null; then
        echo "✓ Cassandra está pronto!"
        break
    fi
    if [ $i -eq $MAX_RETRIES ]; then
        echo "✗ Timeout aguardando Cassandra"
        exit 1
    fi
    echo "  Tentativa $i/$MAX_RETRIES... aguardando $RETRY_INTERVAL segundos"
    sleep $RETRY_INTERVAL
done

# Executar script CQL
echo "Executando script de inicialização..."
if [ -f "/setup_cassandra.cql" ]; then
    cqlsh -u "${CASSANDRA_USER:-}" -p "${CASSANDRA_PASSWORD:-}" "$CASSANDRA_HOST" "$CASSANDRA_PORT" -f /setup_cassandra.cql
    if [ $? -eq 0 ]; then
        echo "✓ Keyspace e tabelas criados com sucesso!"
    else
        echo "✗ Erro ao executar script CQL"
        exit 1
    fi
else
    echo "✗ Arquivo /setup_cassandra.cql não encontrado"
    exit 1
fi