import dagster as dg


@dg.job(description="Job de teste.")
def test_job():
    pass


defs = dg.Definitions(jobs=[test_job])
