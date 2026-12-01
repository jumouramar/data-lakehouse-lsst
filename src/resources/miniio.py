import io

import dagster as dg
import polars as pl
import s3fs


class MiniIOResource(dg.ConfigurableResource):
    """Armazenamento de objetos compatível com S3 (MinIO)."""

    endpoint_url: str
    access_key: str
    secret_key: str

    def _fs(self) -> s3fs.S3FileSystem:
        return s3fs.S3FileSystem(
            key=self.access_key,
            secret=self.secret_key,
            client_kwargs={"endpoint_url": self.endpoint_url},
        )

    def list_days(self, bucket: str, table: str) -> list[str]:
        """Dias (AAAA-MM-DD) com arquivo da tabela no bucket, em ordem crescente."""
        prefix = f"{bucket}/{table}/date="
        paths = self._fs().glob(f"{prefix}*/{table}.parquet")
        return sorted(p.removeprefix(prefix).split("/", 1)[0] for p in paths)

    def read_parquet(self, bucket: str, key: str) -> pl.DataFrame:
        with self._fs().open(f"{bucket}/{key}", "rb") as f:
            return pl.read_parquet(f)

    def write_parquet(self, df: pl.DataFrame, bucket: str, key: str) -> str:
        """Grava o DataFrame em Parquet (sobrescreve se já existir) e devolve o caminho s3://."""
        buffer = io.BytesIO()
        df.write_parquet(buffer)
        path = f"{bucket}/{key}"
        with self._fs().open(path, "wb") as f:
            f.write(buffer.getvalue())
        return f"s3://{path}"
