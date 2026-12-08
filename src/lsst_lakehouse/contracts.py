import os
from dataclasses import dataclass
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import polars as pl
import yaml

CONTRACTS_DIR = Path(
    os.getenv("CONTRACTS_DIR", Path(__file__).resolve().parents[2] / "contracts")
)

# Fuso padrão dos horários em `schedule` quando o contrato não informa `timezone`.
DEFAULT_TIMEZONE = "America/Sao_Paulo"

# Subpasta de contracts/ com os contratos da camada gold.
GOLD_SUBDIR = "gold"

_TYPES = {
    "tinyint": pl.Int64,
    "smallint": pl.Int64,
    "int": pl.Int64,
    "bigint": pl.Int64,
    "real": pl.Float64,
    "double": pl.Float64,
    "boolean": pl.Boolean,
    "varchar": pl.String,
    "char": pl.String,
    "clob": pl.String,
}

# Tipos de destino na silver (campo opcional `silver_type` da coluna). Sem ele, a
# coluna mantém o tipo da origem.
_SILVER_TYPES = {
    **_TYPES,
    "datetime": pl.Datetime("us"),
    "date": pl.Date,
}

_MODES = ("incremental", "snapshot")


class ContractError(ValueError):
    pass


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool = True
    primary_key: bool = False
    references: str | None = None
    silver_type: str | None = None

    @property
    def polars_type(self) -> pl.DataType:
        """Tipo na origem e na bronze."""
        return _TYPES[self.type]

    @property
    def silver_polars_type(self) -> pl.DataType:
        """Tipo na silver: `silver_type`, se definido; senão, o mesmo da origem."""
        return _SILVER_TYPES[self.silver_type] if self.silver_type else self.polars_type

    @property
    def reference(self) -> tuple[str, str] | None:
        """`references: tabela.coluna` separado em (tabela, coluna)."""
        if not self.references:
            return None
        table, column = self.references.split(".", 1)
        return table, column


@dataclass(frozen=True)
class Schedule:
    """Seção opcional `schedule` do contrato: quando o job ETL da tabela roda."""

    cron: str
    timezone: str = DEFAULT_TIMEZONE
    enabled: bool = True


@dataclass(frozen=True)
class Contract:
    name: str
    description: str
    source_schema: str
    source_table: str
    mode: str
    time_column: str | None
    columns: tuple[Column, ...]
    path: Path
    schedule: Schedule | None = None

    @property
    def is_incremental(self) -> bool:
        return self.mode == "incremental"

    @property
    def polars_schema(self) -> dict[str, pl.DataType]:
        return {c.name: c.polars_type for c in self.columns}

    @property
    def silver_schema(self) -> dict[str, pl.DataType]:
        return {c.name: c.silver_polars_type for c in self.columns}

    @property
    def primary_key(self) -> list[str]:
        return [c.name for c in self.columns if c.primary_key]


def _parse(path: Path) -> Contract:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))

    def fail(msg: str):
        raise ContractError(f"{path.name}: {msg}")

    try:
        columns = tuple(
            Column(
                name=c["name"],
                type=c["type"],
                nullable=c.get("nullable", True),
                primary_key=c.get("primary_key", False),
                references=c.get("references"),
                silver_type=c.get("silver_type"),
            )
            for c in raw["columns"]
        )
        extraction = raw["extraction"]
        source = raw["source"]
        sched = raw.get("schedule")
        schedule = (
            Schedule(
                cron=sched["cron"],
                timezone=sched.get("timezone", DEFAULT_TIMEZONE),
                enabled=sched.get("enabled", True),
            )
            if sched
            else None
        )
        contract = Contract(
            name=raw["name"],
            description=raw.get("description", ""),
            source_schema=source["schema"],
            source_table=source["table"],
            mode=extraction["mode"],
            time_column=extraction.get("time_column"),
            columns=columns,
            path=path,
            schedule=schedule,
        )
    except (KeyError, TypeError) as exc:
        fail(f"campo obrigatório ausente ou inválido: {exc}")

    if contract.name != path.stem:
        fail(f"'name' ({contract.name}) difere do nome do arquivo")
    if contract.mode not in _MODES:
        fail(f"extraction.mode deve ser um de {_MODES}, não '{contract.mode}'")
    names = [c.name for c in columns]
    if len(names) != len(set(names)):
        fail("há colunas repetidas")
    if contract.is_incremental and contract.time_column not in names:
        fail(f"time_column '{contract.time_column}' não está entre as colunas")
    unknown = sorted({c.type for c in columns} - _TYPES.keys())
    if unknown:
        fail(f"tipos não suportados: {unknown}")
    unknown_silver = sorted({c.silver_type for c in columns if c.silver_type} - _SILVER_TYPES.keys())
    if unknown_silver:
        fail(f"silver_type não suportados: {unknown_silver}")
    bad_refs = [c.references for c in columns if c.references and "." not in c.references]
    if bad_refs:
        fail(f"references deve ter o formato tabela.coluna: {bad_refs}")
    if contract.schedule:
        try:
            ZoneInfo(contract.schedule.timezone)
        except (ZoneInfoNotFoundError, ValueError):
            fail(f"schedule.timezone desconhecido: '{contract.schedule.timezone}'")
    return contract


def load_contracts(directory: Path = CONTRACTS_DIR) -> list[Contract]:
    """Lê os contratos das tabelas de origem, inclusive em subpastas (ex.: contracts/monetdb/).

    A pasta contracts/gold/ fica de fora: tem formato próprio (lsst_lakehouse.gold.contracts).
    """
    gold_dir = directory / GOLD_SUBDIR
    paths = sorted(p for p in directory.rglob("*.yaml") if not p.is_relative_to(gold_dir))
    if not paths:
        raise ContractError(f"nenhum contrato encontrado em {directory}")
    return [_parse(p) for p in paths]
