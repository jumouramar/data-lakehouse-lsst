import dagster as dg

from lsst_lakehouse.jobs.bronze import bronze_jobs
from resources import MiniIOResource, MonetDBResource

defs = dg.Definitions(
    jobs=bronze_jobs,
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
    },
)
