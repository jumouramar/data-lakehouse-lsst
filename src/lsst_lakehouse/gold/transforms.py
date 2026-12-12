from collections.abc import Callable

import polars as pl

Silver = dict[str, pl.DataFrame]


def execucao_tarefas(silver: Silver) -> pl.DataFrame:
    """Uma linha por tarefa: etapa do workflow, status, início, fim e duração.

    `performance` pode ter mais de um registro por tarefa (subtarefas); nesse caso
    vale o menor início e o maior fim.
    """
    tempos = (
        silver["performance"]
        .group_by("task_id")
        .agg(
            inicio=pl.col("starttime").min(),
            fim=pl.col("endtime").max(),
            registros_performance=pl.len().cast(pl.Int64),
        )
    )
    etapas = silver["data_transformation"].select(dt_id="id", etapa="tag")
    return (
        silver["task"]
        .join(etapas, on="dt_id", how="left")
        .join(tempos, left_on="id", right_on="task_id", how="left")
        .select(
            task_id="id",
            identificador="identifier",
            etapa="etapa",
            status="status",
            inicio="inicio",
            fim="fim",
            duracao_s=(pl.col("fim") - pl.col("inicio")).dt.total_microseconds()
            / 1_000_000,
            registros_performance=pl.col("registros_performance").fill_null(0),
        )
        .sort("task_id")
    )


TRANSFORMS: dict[str, Callable[[Silver], pl.DataFrame]] = {
    "execucao_tarefas": execucao_tarefas,
}
