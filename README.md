# data-lakehouse-lsst

## Pré-requisitos

- Docker

## Como rodar

```bash
docker compose up --build -d
```

Na primeira execução:

1. O MonetDB cria a base `mock_data` e importa `docker/monetdb/schema.sql`.
2. O Dagster só sobe depois que o healthcheck do MonetDB passa.

## Compose

| Serviço | Acesso | O que faz |
|---|---|---|
| `monetdb` | `localhost:50000`, base `mock_data` | Banco de origem, carregado com o dump `docker/monetdb/schema.sql` |
| `dagster` | http://localhost:3000               | Orquestrador (UI + daemon) com o job de exemplo `fake_job` |