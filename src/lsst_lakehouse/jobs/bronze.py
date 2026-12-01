from datetime import date

import dagster as dg
import polars as pl

from lsst_lakehouse.contracts import CONTRACTS_DIR, Contract, load_contracts
from resources import MiniIOResource, MonetDBResource

BRONZE_BUCKET = "bronze"


def build_query(contract: Contract, until: date) -> tuple[str, tuple | None]:
    """Consulta da extração: colunas do contrato; no modo incremental, só linhas anteriores a `until`."""
    columns = ", ".join(f'"{c.name}"' for c in contract.columns)
    sql = f'SELECT {columns} FROM "{contract.source_schema}"."{contract.source_table}"'
    if not contract.is_incremental:
        return sql, None
    return f'{sql} WHERE "{contract.time_column}" < %s', (until.isoformat(),)


def split_by_day(contract: Contract, df: pl.DataFrame, today: date) -> dict[str, pl.DataFrame]:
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
        for key, part in df.with_columns(_day=day).partition_by("_day", as_dict=True, include_key=False).items()
    }


def build_bronze_job(contract: Contract) -> dg.JobDefinition:
    """Cria o job de extração de uma tabela a partir do seu contrato."""
    contract_file = contract.path.relative_to(CONTRACTS_DIR).as_posix()
    mode = (
        f'incremental por "{contract.time_column}" (todos os dias até ontem)'
        if contract.is_incremental
        else "snapshot completo (cópia no dia da extração)"
    )

    @dg.op(
        name=f"extract_{contract.name}",
        description=f"Extrai `{contract.source_schema}.{contract.source_table}` ({mode}).",
    )
    def extract(
        context: dg.OpExecutionContext,
        monetdb: MonetDBResource,
        object_storage: MiniIOResource,
    ) -> None:
        today = date.today()
        sql, params = build_query(contract, until=today)
        df = monetdb.query(sql, params, schema=contract.polars_schema)
        days = split_by_day(contract, df, today)
        context.log.info(f"{df.height} linhas de {contract.name} em {len(days)} dia(s)")

        for day, part in sorted(days.items()):
            key = f"{contract.name}/date={day}/{contract.name}.parquet"
            path = object_storage.write_parquet(part, BRONZE_BUCKET, key)
            context.log.info(f"{part.height} linhas gravadas em {path}")
            context.log_event(
                dg.AssetMaterialization(
                    asset_key=["bronze", contract.name],
                    partition=day,
                    description=contract.description,
                    metadata={
                        "linhas": part.height,
                        "caminho": dg.MetadataValue.path(path),
                        "modo": contract.mode,
                        "contrato": contract_file,
                    },
                )
            )

    @dg.job(
        name=f"bronze_{contract.name}",
        description=f"{contract.description}\n\nExtração: {mode}. Contrato: `contracts/{contract_file}`.",
        tags={"camada": "bronze", "origem": "monetdb", "modo": contract.mode},
    )
    def _job():
        extract()

    return _job


bronze_jobs = [build_bronze_job(c) for c in load_contracts()]
