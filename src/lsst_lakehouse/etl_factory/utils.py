from datetime import date

import dagster as dg
import polars as pl

from lsst_lakehouse.contracts import Contract
from resources import MiniIOResource

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"
GOLD_BUCKET = "gold"
_DAY = "_day"


def _key(table: str, day: str) -> str:
    return f"{table}/date={day}/{table}.parquet"


def read_silver_table(storage: MiniIOResource, contract: Contract) -> pl.DataFrame:
    """Tabela inteira da silver: todos os dias (incremental) ou a cópia mais recente (snapshot)."""
    days = storage.list_days(SILVER_BUCKET, contract.name)
    if not days:
        raise dg.Failure(
            f"Tabela '{contract.name}' não tem dados na silver. Rode o job etl_{contract.name} antes."
        )
    if not contract.is_incremental:
        days = days[-1:]
    return pl.concat(
        storage.read_parquet(SILVER_BUCKET, _key(contract.name, d)) for d in days
    )


def _load_reference(storage: MiniIOResource, ref: Contract, column: str) -> pl.Series:
    """Valores da coluna referenciada por uma FK, lidos da bronze.

    Snapshot: a cópia mais recente; incremental: todos os dias.
    """
    days = storage.list_days(BRONZE_BUCKET, ref.name)
    if not days:
        raise dg.Failure(
            f"Tabela referenciada '{ref.name}' não tem dados na bronze. Rode o job etl_{ref.name} antes."
        )
    if not ref.is_incremental:
        days = days[-1:]
    return pl.concat(
        storage.read_parquet(BRONZE_BUCKET, _key(ref.name, d)).select(column)
        for d in days
    ).to_series()


def build_query(contract: Contract, until: date) -> tuple[str, tuple | None]:
    """Consulta da extração: colunas do contrato; no modo incremental, só linhas anteriores a `until`."""
    columns = ", ".join(f'"{c.name}"' for c in contract.columns)
    sql = f'SELECT {columns} FROM "{contract.source_schema}"."{contract.source_table}"'
    if not contract.is_incremental:
        return sql, None
    return f'{sql} WHERE "{contract.time_column}" < %s', (until.isoformat(),)


def split_by_day(
    contract: Contract, df: pl.DataFrame, today: date
) -> dict[str, pl.DataFrame]:
    """Separa as linhas em um DataFrame por dia.

    Incremental: o dia vem dos 10 primeiros caracteres da coluna de data/hora
    (formato ISO, ``AAAA-MM-DD hh:mm:ss``).
    Snapshot: a tabela não tem data; a cópia inteira fica no dia da extração.
    """
    if not contract.is_incremental:
        return {today.isoformat(): df}
    day = pl.col(contract.time_column).str.slice(0, 10)
    return {
        key[0]: part.sort(contract.time_column)
        for key, part in df.with_columns(_day=day)
        .partition_by("_day", as_dict=True, include_key=False)
        .items()
    }
