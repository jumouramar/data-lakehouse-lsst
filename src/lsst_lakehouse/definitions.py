import dagster as dg

from lsst_lakehouse.etl_factory.gold import build_gold_job
from lsst_lakehouse.etl_factory.job import contracts, etl_jobs
from lsst_lakehouse.etl_factory.schedule import build_etl_schedule, build_etl_schedules
from lsst_lakehouse.gold.contracts import load_gold_contracts
from resources import ClickHouseResource, MiniIOResource, MonetDBResource

gold_contracts = load_gold_contracts(set(contracts))
gold_jobs = [build_gold_job(g, contracts) for g in gold_contracts]
gold_schedules = [
    build_etl_schedule(g, job) for g, job in zip(gold_contracts, gold_jobs) if g.schedule
]

defs = dg.Definitions(
    jobs=[*etl_jobs, *gold_jobs],
    schedules=[*build_etl_schedules(contracts, etl_jobs), *gold_schedules],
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
