import dagster as dg

from lsst_lakehouse.etl_factory.job import contracts, etl_jobs
from lsst_lakehouse.etl_factory.schedule import build_etl_schedules
from resources import ClickHouseResource, MiniIOResource, MonetDBResource

defs = dg.Definitions(
    jobs=etl_jobs,
    schedules=build_etl_schedules(contracts, etl_jobs),
    resources={
        "monetdb": MonetDBResource(
            host=dg.EnvVar("MONETDB_HOST"),
            port=dg.EnvVar.int("MONETDB_PORT"),
            database=dg.EnvVar("MONETDB_DATABASE"),
            username=dg.EnvVar("MONETDB_USER"),
            password=dg.EnvVar("MONETDB_PASSWORD"),
        ),
        "object_storage": MiniIOResource(
            endpoint_url=dg.EnvVar("MINIO_ENDPOINT"),
            access_key=dg.EnvVar("MINIO_ROOT_USER"),
            secret_key=dg.EnvVar("MINIO_ROOT_PASSWORD"),
        ),
        "clickhouse": ClickHouseResource(
            host=dg.EnvVar("CLICKHOUSE_HOST"),
            port=dg.EnvVar.int("CLICKHOUSE_PORT"),
            database=dg.EnvVar("CLICKHOUSE_DB"),
            username=dg.EnvVar("CLICKHOUSE_USER"),
            password=dg.EnvVar("CLICKHOUSE_PASSWORD"),
        ),
    },
)
