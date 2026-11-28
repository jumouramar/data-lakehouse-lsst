#!/bin/bash

echo "user=monetdb" > ~/.monetdb
echo "password=monetdb" >> ~/.monetdb

# Verifica se o banco já existe tentando conectar
if mclient -d mock_data -s "SELECT 1;" 2>/dev/null; then
    echo "Banco já existe, pulando inicialização."
    exit 0
fi

monetdb create mock_data 2>/dev/null || true

# Setar ANTES do release
monetdb set listenaddr=0.0.0.0 mock_data

monetdb release mock_data 2>/dev/null || true

# Aguarda o banco ficar disponível
sleep 3

mclient -d mock_data < /docker-entrypoint-initdb.d/schema.sql