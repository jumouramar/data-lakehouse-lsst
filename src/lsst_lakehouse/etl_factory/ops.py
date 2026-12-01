import json
from datetime import date

import dagster as dg
import polars as pl

from lsst_lakehouse.contracts import CONTRACTS_DIR, Contract
from lsst_lakehouse.etl_factory.utils import (
    _DAY,
    BRONZE_BUCKET,
    SILVER_BUCKET,
    _key,
    _load_reference,
    build_query,
    split_by_day,
)
from lsst_lakehouse.validation import (
    Violation,
    cast_to_silver,
    check_references,
    validate,
)
from resources import MiniIOResource, MonetDBResource


def _contract_file(contract: Contract) -> str:
    return contract.path.relative_to(CONTRACTS_DIR).as_posix()


def extraction_mode(contract: Contract) -> str:
    return (
        f'incremental por "{contract.time_column}" (todos os dias até ontem)'
        if contract.is_incremental
        else "snapshot completo (cópia no dia da extração)"
    )


def build_extract_op(contract: Contract) -> dg.OpDefinition:
    """Op MonetDB -> bronze: grava um Parquet por dia com as colunas do contrato."""
    contract_file = _contract_file(contract)

    @dg.op(
        name=f"extract_{contract.name}",
        description=f"Extrai `{contract.source_schema}.{contract.source_table}` ({extraction_mode(contract)}).",
        out=dg.Out(dg.Nothing),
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
            path = object_storage.write_parquet(
                part, BRONZE_BUCKET, _key(contract.name, day)
            )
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

    return extract


def build_to_silver_op(
    contract: Contract, contracts: dict[str, Contract]
) -> dg.OpDefinition:
    """Op bronze -> silver: tipa e valida todos os dias da bronze; grava só se tudo passar."""
    contract_file = _contract_file(contract)
    references = sorted({c.reference for c in contract.columns if c.reference})
    for table, _ in references:
        if table not in contracts:
            raise ValueError(
                f"{contract_file}: references aponta para '{table}', que não tem contrato"
            )

    rules = ["tipos", "nulidade"]
    if contract.primary_key:
        rules.append(f"pk ({', '.join(contract.primary_key)})")
    if references:
        rules.append("fk (" + ", ".join(f"{t}.{c}" for t, c in references) + ")")

    @dg.op(
        name=f"bronze_to_silver_{contract.name}",
        description=f"Tipa e valida `{contract.name}` ({'; '.join(rules)}).",
        ins={"after_extract": dg.In(dg.Nothing)},
    )
    def to_silver(
        context: dg.OpExecutionContext, object_storage: MiniIOResource
    ) -> None:
        days = object_storage.list_days(BRONZE_BUCKET, contract.name)
        if not days:
            raise dg.Failure(f"Sem dados na bronze para {contract.name}.")

        lookups = {
            (t, c): _load_reference(object_storage, contracts[t], c)
            for t, c in references
        }

        # Incremental: um grupo com todos os dias; snapshot: um grupo por dia.
        groups = [days] if contract.is_incremental else [[d] for d in days]
        violations: list[Violation] = []
        outputs: dict[str, pl.DataFrame] = {}

        for group in groups:
            label = None if contract.is_incremental else group[0]
            typed_days = []
            for day in group:
                raw = object_storage.read_parquet(
                    BRONZE_BUCKET, _key(contract.name, day)
                )
                typed, cast_violations = cast_to_silver(raw, contract, day)
                violations += cast_violations
                if not cast_violations:
                    typed_days.append(typed.with_columns(pl.lit(day).alias(_DAY)))
            if len(typed_days) < len(group):
                continue

            df = pl.concat(typed_days)
            group_violations = validate(df, contract, label) + check_references(
                df, contract, lookups, label
            )
            violations += group_violations
            if not group_violations:
                for day in group:
                    outputs[day] = df.filter(pl.col(_DAY) == day).drop(_DAY)

        if violations:
            for v in violations:
                context.log.error(str(v))
            raise dg.Failure(
                description=f"{len(violations)} violação(ões) do contrato {contract_file}; nada foi gravado na silver.",
                metadata={
                    "violacoes": dg.MetadataValue.json(
                        [v.as_dict() for v in violations]
                    )
                },
            )

        for day, part in sorted(outputs.items()):
            path = object_storage.write_parquet(
                part, SILVER_BUCKET, _key(contract.name, day)
            )
            context.log.info(f"{part.height} linhas gravadas em {path}")
            context.log_event(
                dg.AssetMaterialization(
                    asset_key=["silver", contract.name],
                    partition=day,
                    description=contract.description,
                    metadata={
                        "linhas": part.height,
                        "caminho": dg.MetadataValue.path(path),
                        "validacoes": ", ".join(rules),
                        "schema": dg.MetadataValue.json(
                            {k: str(v) for k, v in part.schema.items()}
                        ),
                        "contrato": contract_file,
                    },
                )
            )
        context.log.info(
            f"{len(outputs)} dia(s) gravados; validações aprovadas: {json.dumps(rules, ensure_ascii=False)}"
        )

    return to_silver
