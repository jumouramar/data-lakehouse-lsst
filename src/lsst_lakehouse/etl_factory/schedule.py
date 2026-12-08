import dagster as dg

from lsst_lakehouse.contracts import CONTRACTS_DIR, Contract


def build_etl_schedule(
    contract: Contract, job: dg.JobDefinition
) -> dg.ScheduleDefinition:
    sched = contract.schedule
    contract_file = contract.path.relative_to(CONTRACTS_DIR).as_posix()
    try:
        return dg.ScheduleDefinition(
            name=f"{job.name}_schedule",
            job=job,
            cron_schedule=sched.cron,
            execution_timezone=sched.timezone,
            default_status=(
                dg.DefaultScheduleStatus.RUNNING
                if sched.enabled
                else dg.DefaultScheduleStatus.STOPPED
            ),
            description=f"Executa {job.name} ({sched.cron}, {sched.timezone}). Contrato: `contracts/{contract_file}`.",
        )
    except dg.DagsterInvalidDefinitionError as exc:
        raise ValueError(
            f"{contract_file}: schedule.cron inválido '{sched.cron}'"
        ) from exc


def build_etl_schedules(
    contracts: dict[str, Contract], jobs: list[dg.JobDefinition]
) -> list[dg.ScheduleDefinition]:
    jobs_by_name = {j.name: j for j in jobs}
    return [
        build_etl_schedule(c, jobs_by_name[f"etl_{c.name}"])
        for c in contracts.values()
        if c.schedule
    ]
