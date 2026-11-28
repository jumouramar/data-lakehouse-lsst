# data-lakehouse-lsst

## Pré-requisitos

- Docker

## Como rodar

```bash
docker compose up --build -d
```

Na primeira execução:

1. O MonetDB cria a base `mock_data` e importa `docker/monetdb/schema.sql`.
2. O `minio-init` cria os buckets `bronze`, `silver` e `gold` no MinIO e encerra.
3. O ClickHouse cria a base e o usuário definidos no `.env`.
4. O Dagster só sobe depois que o MonetDB e o ClickHouse estiverem saudáveis e os buckets existirem.

## Compose

| Serviço | Acesso | O que faz |
|---|---|---|
| `monetdb` | `localhost:50000`, base `mock_data` | Banco de origem, carregado com o dump `docker/monetdb/schema.sql` |
| `minio` | API `localhost:9000`, console http://localhost:9001 | Armazenamento de objetos (S3) com as camadas do lakehouse |
| `minio-init` | — | Cria os buckets das camadas (definidos em `LAKEHOUSE_BUCKETS`) |
| `clickhouse` | HTTP `localhost:8123`, base `lakehouse`; UI SQL em http://localhost:8123/play | Banco analítico (camada de consumo) |
| `dagster` | http://localhost:3000               | Orquestrador (UI + daemon) com o job de exemplo `test_job` |
