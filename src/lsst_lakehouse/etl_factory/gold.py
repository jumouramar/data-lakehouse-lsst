import dagster as dg

from lsst_lakehouse.contracts import CONTRACTS_DIR, Contract
from lsst_lakehouse.etl_factory.utils import GOLD_BUCKET, read_silver_table
from lsst_lakehouse.gold.contracts import GoldContract
from lsst_lakehouse.gold.transforms import TRANSFORMS
from lsst_lakehouse.validation import check_schema, validate
from resources import ClickHouseResource, MiniIOResource


def build_gold_job(
    gold: GoldContract, sources: dict[str, Contract]
) -> dg.JobDefinition:
    contract_file = gold.path.relative_to(CONTRACTS_DIR).as_posix()
    transform = TRANSFORMS[gold.transform]

    @dg.op(
        name=f"silver_to_gold_{gold.name}",
        description=f"Gera `{gold.name}` a partir de {', '.join(gold.depends_on)} e carrega no ClickHouse.",
    )
    def to_gold(
        context: dg.OpExecutionContext,
        object_storage: MiniIOResource,
        clickhouse: ClickHouseResource,
    ) -> None:
        silver = {
            t: read_silver_table(object_storage, sources[t]) for t in gold.depends_on
        }
        context.log.info(
            "Silver lida: " + ", ".join(f"{t}={df.height}" for t, df in silver.items())
        )

        df = transform(silver)
        violations = check_schema(df, gold.schema)
        if not violations:
            df = df.select(gold.schema.keys())
            violations = validate(df, gold)
        if violations:
            for v in violations:
                context.log.error(str(v))
            raise dg.Failure(
                description=f"{len(violations)} violação(ões) do contrato {contract_file}; nada foi gravado na gold.",
                metadata={
                    "violacoes": dg.MetadataValue.json(
                        [v.as_dict() for v in violations]
                    )
                },
            )

        path = object_storage.write_parquet(
            df, GOLD_BUCKET, f"{gold.name}/{gold.name}.parquet"
        )
        rows = clickhouse.replace_table(
            gold.name, df, order_by=list(gold.order_by), nullable=gold.nullable_columns
        )
        context.log.info(
            f"{rows} linhas gravadas em {path} e em {clickhouse.database}.{gold.name}"
        )

        context.log_event(
            dg.AssetMaterialization(
                asset_key=["gold", gold.name],
                description=gold.description,
                metadata={
                    "linhas": rows,
                    "caminho": dg.MetadataValue.path(path),
                    "clickhouse": f"{clickhouse.database}.{gold.name}",
                    "depende_de": ", ".join(f"silver/{t}" for t in gold.depends_on),
                    "contrato": contract_file,
                },
            )
        )

    @dg.job(
        name=f"gold_{gold.name}",
        description=f"{gold.description}\n\nSilver -> gold -> ClickHouse. Contrato: `contracts/{contract_file}`.",
        tags={"camadas": "gold", "destino": "clickhouse"},
    )
    def _job():
        to_gold()

    return _job
