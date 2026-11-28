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
3. O Dagster só sobe depois que o MonetDB estiver saudável e os buckets existirem.

## Compose

| Serviço | Acesso | O que faz |
|---|---|---|
| `monetdb` | `localhost:50000`, base `mock_data` | Banco de origem, carregado com o dump `docker/monetdb/schema.sql` |
| `minio` | API `localhost:9000`, console http://localhost:9001 | Armazenamento de objetos (S3) com as camadas do lakehouse |
| `minio-init` | — | Cria os buckets das camadas (definidos em `LAKEHOUSE_BUCKETS`) |
| `dagster` | http://localhost:3000               | Orquestrador (UI + daemon) com o job de exemplo `test_job` |
