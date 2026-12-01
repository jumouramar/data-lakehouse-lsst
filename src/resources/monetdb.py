from contextlib import contextmanager

import dagster as dg
import polars as pl
import pymonetdb

_MONETDB_TO_POLARS = {
    "tinyint": pl.Int64,
    "smallint": pl.Int64,
    "int": pl.Int64,
    "bigint": pl.Int64,
    "real": pl.Float64,
    "double": pl.Float64,
    "boolean": pl.Boolean,
}


class MonetDBResource(dg.ConfigurableResource):
    host: str
    port: int = 50000
    database: str
    username: str
    password: str

    @contextmanager
    def connect(self):
        conn = pymonetdb.connect(
            hostname=self.host,
            port=self.port,
            database=self.database,
            username=self.username,
            password=self.password,
        )
        try:
            yield conn
        finally:
            conn.close()

    def query(
        self,
        sql: str,
        params: tuple | None = None,
        schema: dict[str, pl.DataType] | None = None,
    ) -> pl.DataFrame:
        with self.connect() as conn:
            cursor = conn.cursor()
            cursor.execute(sql, params)
            rows = cursor.fetchall()
            if schema is None:
                schema = {
                    col.name: _MONETDB_TO_POLARS.get(col.type_code, pl.String)
                    for col in cursor.description
                }
        return pl.DataFrame(rows, schema=schema, orient="row")
