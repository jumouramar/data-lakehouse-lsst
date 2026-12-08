from contextlib import contextmanager

import clickhouse_connect
import dagster as dg
import polars as pl


def _clickhouse_type(dtype: pl.DataType) -> str:
    """Tipo do ClickHouse equivalente ao tipo Polars (sem Nullable)."""
    if isinstance(dtype, pl.Datetime):
        precision = {"ms": 3, "us": 6, "ns": 9}[dtype.time_unit]
        return f"DateTime64({precision})"
    simple = {
        pl.Int8: "Int8",
        pl.Int16: "Int16",
        pl.Int32: "Int32",
        pl.Int64: "Int64",
        pl.UInt8: "UInt8",
        pl.UInt16: "UInt16",
        pl.UInt32: "UInt32",
        pl.UInt64: "UInt64",
        pl.Float32: "Float32",
        pl.Float64: "Float64",
        pl.Boolean: "Bool",
        pl.String: "String",
        pl.Date: "Date",
    }
    for polars_type, ch_type in simple.items():
        if dtype == polars_type:
            return ch_type
    raise ValueError(f"tipo Polars sem equivalente no ClickHouse: {dtype}")


def _quote(identifier: str) -> str:
    return "`" + identifier.replace("`", "``") + "`"


class ClickHouseResource(dg.ConfigurableResource):
    """Banco analítico: recebe as tabelas da camada gold."""

    host: str
    port: int = 8123
    database: str
    username: str
    password: str

    @contextmanager
    def client(self):
        client = clickhouse_connect.get_client(
            host=self.host,
            port=self.port,
            database=self.database,
            username=self.username,
            password=self.password,
        )
        try:
            yield client
        finally:
            client.close()

    def query(self, sql: str) -> pl.DataFrame:
        with self.client() as client:
            return pl.from_arrow(client.query_arrow(sql))

    def create_table_sql(
        self,
        table: str,
        schema: dict[str, pl.DataType],
        order_by: list[str],
        nullable: set[str],
    ) -> str:
        columns = []
        for name, dtype in schema.items():
            ch_type = _clickhouse_type(dtype)
            if name in nullable:
                ch_type = f"Nullable({ch_type})"
            columns.append(f"    {_quote(name)} {ch_type}")
        order = ", ".join(_quote(c) for c in order_by) if order_by else ""
        return (
            f"CREATE TABLE {_quote(self.database)}.{_quote(table)} (\n"
            + ",\n".join(columns)
            + f"\n) ENGINE = MergeTree ORDER BY ({order})"
        )

    def replace_table(
        self,
        table: str,
        df: pl.DataFrame,
        order_by: list[str],
        nullable: set[str] | None = None,
    ) -> int:
        """Substitui a tabela inteira pelo conteúdo de `df`, de forma atômica.

        Carrega em `<tabela>__novo` e troca com a tabela atual (EXCHANGE TABLES), de modo
        que quem consulta (Metabase) nunca vê a tabela vazia ou pela metade.

        `nullable`: colunas que aceitam nulo. Padrão: todas, exceto as de `order_by`
        (o ClickHouse não aceita chave de ordenação anulável).
        """
        missing = [c for c in order_by if c not in df.columns]
        if missing:
            raise ValueError(f"order_by com colunas inexistentes em {table}: {missing}")
        if nullable is None:
            nullable = set(df.columns) - set(order_by)
        null_keys = [c for c in order_by if df[c].null_count()]
        if null_keys:
            raise ValueError(f"colunas de order_by com valores nulos em {table}: {null_keys}")

        db = _quote(self.database)
        target, staging = f"{db}.{_quote(table)}", f"{db}.{_quote(table + '__novo')}"
        ddl = self.create_table_sql(table + "__novo", dict(df.schema), order_by, nullable)

        with self.client() as client:
            client.command(f"DROP TABLE IF EXISTS {staging}")
            client.command(ddl)
            if df.height:
                # CompatLevel.oldest(): strings como large_string em vez de string_view.
                client.insert_arrow(f"{table}__novo", df.to_arrow(compat_level=pl.CompatLevel.oldest()))
            exists = client.command(f"EXISTS TABLE {target}")
            if exists:
                client.command(f"EXCHANGE TABLES {staging} AND {target}")
                client.command(f"DROP TABLE {staging}")
            else:
                client.command(f"RENAME TABLE {staging} TO {target}")
        return df.height
