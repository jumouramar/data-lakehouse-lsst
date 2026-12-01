import os
from dataclasses import dataclass
from pathlib import Path

import polars as pl
import yaml

CONTRACTS_DIR = Path(
    os.getenv("CONTRACTS_DIR", Path(__file__).resolve().parents[2] / "contracts")
)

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

    @property
    def polars_type(self) -> pl.DataType:
        return _TYPES[self.type]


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

    @property
    def is_incremental(self) -> bool:
        return self.mode == "incremental"

    @property
    def polars_schema(self) -> dict[str, pl.DataType]:
        return {c.name: c.polars_type for c in self.columns}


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
            )
            for c in raw["columns"]
        )
        extraction = raw["extraction"]
        source = raw["source"]
        contract = Contract(
            name=raw["name"],
            description=raw.get("description", ""),
            source_schema=source["schema"],
            source_table=source["table"],
            mode=extraction["mode"],
            time_column=extraction.get("time_column"),
            columns=columns,
            path=path,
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
    return contract


def load_contracts(directory: Path = CONTRACTS_DIR) -> list[Contract]:
    """Lê todos os contratos, inclusive em subpastas (ex.: contracts/monetdb/)."""
    paths = sorted(directory.rglob("*.yaml"))
    if not paths:
        raise ContractError(f"nenhum contrato encontrado em {directory}")
    return [_parse(p) for p in paths]
