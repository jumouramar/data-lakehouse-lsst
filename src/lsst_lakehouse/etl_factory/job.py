import dagster as dg

from lsst_lakehouse.contracts import CONTRACTS_DIR, Contract, load_contracts
from lsst_lakehouse.etl_factory.ops import (
    build_extract_op,
    build_to_silver_op,
    extraction_mode,
)


def build_etl_job(
    contract: Contract, contracts: dict[str, Contract]
) -> dg.JobDefinition:
    """Cria o job de uma tabela: extração para a bronze e, em seguida, tipagem/validação para a silver."""
    contract_file = contract.path.relative_to(CONTRACTS_DIR).as_posix()
    extract = build_extract_op(contract)
    to_silver = build_to_silver_op(contract, contracts)

    @dg.job(
        name=f"etl_{contract.name}",
        description=(
            f"{contract.description}\n\n"
            f"MonetDB -> bronze ({extraction_mode(contract)}) -> silver (tipagem e validação). "
            f"Contrato: `contracts/{contract_file}`."
        ),
        tags={"camadas": "bronze,silver", "origem": "monetdb", "modo": contract.mode},
    )
    def _job():
        to_silver(after_extract=extract())

    return _job


_contracts = {c.name: c for c in load_contracts()}
etl_jobs = [build_etl_job(c, _contracts) for c in _contracts.values()]
