"""Contratos da camada gold: contracts/gold/<tabela>.yaml.

    name: execucao_tarefas
    description: ...
    depends_on: [task, performance, data_transformation]   # tabelas da silver
    transform: execucao_tarefas                             # função em gold/transforms.py (padrão: name)
    clickhouse:
      order_by: [etapa, task_id]                            # colunas não anuláveis
    schedule:                                               # opcional, igual aos contratos de origem
      cron: '0 3 * * *'
    columns:
    - name: task_id
      type: int                     # int, bigint, double, varchar, boolean, datetime, date...
      nullable: false
      primary_key: true
"""

from dataclasses import dataclass
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import polars as pl
import yaml

from lsst_lakehouse.contracts import (
    _SILVER_TYPES,
    CONTRACTS_DIR,
    DEFAULT_TIMEZONE,
    GOLD_SUBDIR,
    ContractError,
    Schedule,
)
from lsst_lakehouse.gold.transforms import TRANSFORMS

GOLD_DIR = CONTRACTS_DIR / GOLD_SUBDIR


@dataclass(frozen=True)
class GoldColumn:
    name: str
    type: str
    nullable: bool = True
    primary_key: bool = False
    description: str = ""
    # Gold não tem chaves estrangeiras verificadas; atributo existe para reaproveitar validation.py.
    reference: None = None

    @property
    def polars_type(self) -> pl.DataType:
        return _SILVER_TYPES[self.type]


@dataclass(frozen=True)
class GoldContract:
    name: str
    description: str
    depends_on: tuple[str, ...]
    transform: str
    order_by: tuple[str, ...]
    columns: tuple[GoldColumn, ...]
    path: Path
    schedule: Schedule | None = None

    @property
    def schema(self) -> dict[str, pl.DataType]:
        return {c.name: c.polars_type for c in self.columns}

    @property
    def primary_key(self) -> list[str]:
        return [c.name for c in self.columns if c.primary_key]

    @property
    def nullable_columns(self) -> set[str]:
        return {c.name for c in self.columns if c.nullable}


def _parse(path: Path, source_tables: set[str]) -> GoldContract:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))

    def fail(msg: str):
        raise ContractError(f"gold/{path.name}: {msg}")

    try:
        sched = raw.get("schedule")
        contract = GoldContract(
            name=raw["name"],
            description=raw.get("description", ""),
            depends_on=tuple(raw["depends_on"]),
            transform=raw.get("transform", raw["name"]),
            order_by=tuple(raw["clickhouse"]["order_by"]),
            columns=tuple(
                GoldColumn(
                    name=c["name"],
                    type=c["type"],
                    nullable=c.get("nullable", True),
                    primary_key=c.get("primary_key", False),
                    description=c.get("description", ""),
                )
                for c in raw["columns"]
            ),
            path=path,
            schedule=(
                Schedule(
                    cron=sched["cron"],
                    timezone=sched.get("timezone", DEFAULT_TIMEZONE),
                    enabled=sched.get("enabled", True),
                )
                if sched
                else None
            ),
        )
    except (KeyError, TypeError) as exc:
        fail(f"campo obrigatório ausente ou inválido: {exc}")

    names = [c.name for c in contract.columns]
    if contract.name != path.stem:
        fail(f"'name' ({contract.name}) difere do nome do arquivo")
    if contract.transform not in TRANSFORMS:
        fail(f"transform '{contract.transform}' não está registrada em gold/transforms.py (TRANSFORMS)")
    if not contract.depends_on:
        fail("depends_on não pode ser vazio")
    unknown_deps = sorted(set(contract.depends_on) - source_tables)
    if unknown_deps:
        fail(f"depends_on cita tabelas sem contrato de origem: {unknown_deps}")
    if len(names) != len(set(names)):
        fail("há colunas repetidas")
    unknown_types = sorted({c.type for c in contract.columns} - _SILVER_TYPES.keys())
    if unknown_types:
        fail(f"tipos não suportados: {unknown_types}")
    bad_order = [c for c in contract.order_by if c not in names or c in contract.nullable_columns]
    if not contract.order_by or bad_order:
        fail(f"clickhouse.order_by deve listar colunas existentes com nullable: false; inválidas: {bad_order}")
    if contract.schedule:
        try:
            ZoneInfo(contract.schedule.timezone)
        except (ZoneInfoNotFoundError, ValueError):
            fail(f"schedule.timezone desconhecido: '{contract.schedule.timezone}'")
    return contract


def load_gold_contracts(source_tables: set[str], directory: Path = GOLD_DIR) -> list[GoldContract]:
    """Lê os contratos gold. `source_tables`: nomes dos contratos de origem (para validar depends_on)."""
    return [_parse(p, source_tables) for p in sorted(directory.glob("*.yaml"))]
