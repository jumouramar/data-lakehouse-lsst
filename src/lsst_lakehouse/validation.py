from dataclasses import asdict, dataclass

import polars as pl

from lsst_lakehouse.contracts import Contract

DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S%.f"
SAMPLE_SIZE = 5


@dataclass(frozen=True)
class Violation:
    rule: str
    column: str
    rows: int
    sample: list
    day: str | None = None

    def as_dict(self) -> dict:
        return {k: v for k, v in asdict(self).items() if v is not None}

    def __str__(self) -> str:
        where = f" [{self.day}]" if self.day else ""
        return f"{self.rule}{where} em '{self.column}': {self.rows} linha(s), ex.: {self.sample}"


def _sample(series: pl.Series) -> list:
    return [str(v) for v in series.head(SAMPLE_SIZE).to_list()]


def _cast_expr(name: str, source: pl.DataType, target: pl.DataType) -> pl.Expr:
    col = pl.col(name)
    if source == pl.String and isinstance(target, pl.Datetime):
        return col.str.to_datetime(
            DATETIME_FORMAT, time_unit=target.time_unit, strict=False
        )
    if source == pl.String and target == pl.Date:
        return col.str.to_date("%Y-%m-%d", strict=False)
    return col.cast(target, strict=False)


def cast_to_silver(
    df: pl.DataFrame, contract: Contract, day: str | None = None
) -> tuple[pl.DataFrame, list[Violation]]:
    """Seleciona as colunas do contrato e converte para os tipos da silver."""
    missing = [c.name for c in contract.columns if c.name not in df.columns]
    if missing:
        return df, [Violation("coluna_ausente", m, df.height, [], day) for m in missing]

    typed = df.select(
        _cast_expr(c.name, df.schema[c.name], c.silver_polars_type).alias(c.name)
        for c in contract.columns
    )
    violations = []
    for c in contract.columns:
        failed = df[c.name].is_not_null() & typed[c.name].is_null()
        if failed.any():
            violations.append(
                Violation(
                    "conversao",
                    c.name,
                    int(failed.sum()),
                    _sample(df.filter(failed)[c.name]),
                    day,
                )
            )
    return typed, violations


def check_schema(df: pl.DataFrame, expected: dict[str, pl.DataType]) -> list[Violation]:
    """Colunas e tipos exatamente como `expected` (usado na gold, que é gerada por código)."""
    violations = []
    for name, dtype in expected.items():
        if name not in df.columns:
            violations.append(Violation("coluna_ausente", name, df.height, []))
        elif df.schema[name] != dtype:
            violations.append(Violation("tipo", name, df.height, [f"esperado {dtype}, obtido {df.schema[name]}"]))
    for name in df.columns:
        if name not in expected:
            violations.append(Violation("coluna_extra", name, df.height, []))
    return violations


def validate(
    df: pl.DataFrame, contract: Contract, day: str | None = None
) -> list[Violation]:
    """Nulidade e unicidade da chave primária (dados já tipados)."""
    violations = []
    for c in contract.columns:
        if not c.nullable:
            nulls = df[c.name].null_count()
            if nulls:
                violations.append(Violation("nulo", c.name, nulls, [], day))

    pk = contract.primary_key
    if pk:
        dup = df.filter(pl.struct(pk).is_duplicated())
        if dup.height:
            sample = _sample(dup.select(pl.concat_str(pk, separator="|")).to_series())
            violations.append(
                Violation("pk_duplicada", ",".join(pk), dup.height, sample, day)
            )
    return violations


def check_references(
    df: pl.DataFrame,
    contract: Contract,
    lookups: dict[tuple[str, str], pl.Series],
    day: str | None = None,
) -> list[Violation]:
    """Chaves estrangeiras: cada valor não nulo deve existir em `lookups[(tabela, coluna)]`."""
    violations = []
    for c in contract.columns:
        if not c.reference:
            continue
        valid = (
            lookups[c.reference]
            .cast(df.schema[c.name], strict=False)
            .drop_nulls()
            .unique()
        )
        orphan = df[c.name].is_not_null() & ~df[c.name].is_in(valid)
        if orphan.any():
            violations.append(
                Violation(
                    "fk_orfa",
                    f"{c.name} -> {c.references}",
                    int(orphan.sum()),
                    _sample(df.filter(orphan)[c.name].unique()),
                    day,
                )
            )
    return violations
