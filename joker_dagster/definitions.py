"""
Joker Games mini pipeline:
  raw_installs, raw_sessions (Python)  ->  dbt models (SQL)  ->  retention_report (Python)
Writes to DuckDB locally; in production this step would load into Snowflake.
"""
import os
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from dagster import (
    AssetExecutionContext, AssetKey, Definitions, MaterializeResult, MetadataValue,
    ScheduleDefinition, asset, define_asset_job,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = str(ROOT / "data" / "joker.duckdb")
os.environ.setdefault("JOKER_DB_PATH", DB_PATH)

dbt_project = DbtProject(project_dir=ROOT / "joker_dbt", profiles_dir=ROOT / "joker_dbt")
dbt_project.prepare_if_dev()
# On a fresh clone (outside `dagster dev`) the dbt manifest does not exist yet: build it once.
if not dbt_project.manifest_path.exists():
    DbtCliResource(project_dir=dbt_project).cli(["--quiet", "parse"], target_path=dbt_project.target_path).wait()

APP_IDS = [11, 12, 14, 16]
INSTALL_DATE = pd.Timestamp("2025-03-01")
LAST_DATE = pd.Timestamp("2025-03-16")


def _write_raw(df: pd.DataFrame, table: str) -> None:
    with duckdb.connect(DB_PATH) as con:
        con.execute("create schema if not exists raw")
        con.register("df", df)
        con.execute(f"create or replace table raw.{table} as select * from df")


# ---------- 1) EXTRACT/LOAD: load raw data into the warehouse ----------
@asset(group_name="raw", key=AssetKey(["raw", "installs"]))
def raw_installs(context: AssetExecutionContext) -> MaterializeResult:
    """Mirrors the case: 4 apps, all installs on 2025-03-01 (synthetic data)."""
    rng = np.random.default_rng(42)
    rows = []
    for app in APP_IDS:
        for i in range(int(rng.integers(800, 1500))):
            rows.append({"user_id": f"{app}_{i}", "app_id": app, "install_date": INSTALL_DATE})
    df = pd.DataFrame(rows)
    _write_raw(df, "installs")
    return MaterializeResult(metadata={"rows": len(df)})


@asset(group_name="raw", key=AssetKey(["raw", "sessions"]), deps=[AssetKey(["raw", "installs"])])
def raw_sessions(context: AssetExecutionContext) -> MaterializeResult:
    """Sessions spread over 16 days per user, with different stickiness per app."""
    rng = np.random.default_rng(7)
    with duckdb.connect(DB_PATH, read_only=True) as con:
        installs = con.execute("select user_id, app_id from raw.installs").df()
    stickiness = {11: 0.45, 12: 0.30, 14: 0.55, 16: 0.25}
    days = (LAST_DATE - INSTALL_DATE).days + 1
    rows = []
    for u, app in installs.itertuples(index=False):
        p = stickiness[app]
        if rng.random() > 0.9:          # 10% never open the app on D0
            start = 1
        else:
            start = 0
        for d in range(start, days):
            if d == 0 or rng.random() < p * (0.85 ** d):
                for _ in range(int(rng.integers(1, 4))):
                    rows.append({
                        "user_id": u, "app_id": app,
                        "session_date": INSTALL_DATE + pd.Timedelta(days=d),
                        "session_length_sec": int(rng.integers(0, 900)),
                    })
    df = pd.DataFrame(rows)
    _write_raw(df, "sessions")
    return MaterializeResult(metadata={"rows": len(df)})


# ---------- 2) TRANSFORM: dbt models become Dagster assets ----------
@dbt_assets(manifest=dbt_project.manifest_path)
def joker_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    # `build` = run + test: downstream assets do not run if tests fail
    yield from dbt.cli(["build"], context=context).stream()


# ---------- 3) SERVE: build a report from the result ----------
@asset(group_name="reporting", deps=[AssetKey(["mart_retention"])])
def retention_report(context: AssetExecutionContext) -> MaterializeResult:
    with duckdb.connect(DB_PATH, read_only=True) as con:
        df = con.execute("select * from analytics.mart_retention").df()
    out = ROOT / "data" / "retention_report.csv"
    df.to_csv(out, index=False)
    best = df.loc[df["d1_retention_pct"].idxmax(), "app_id"]
    return MaterializeResult(metadata={
        "preview": MetadataValue.md(df.to_markdown(index=False)),
        "best_d1_app": int(best),
    })


daily_job = define_asset_job("daily_retention_job", selection="*")

defs = Definitions(
    assets=[raw_installs, raw_sessions, joker_dbt_assets, retention_report],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
    schedules=[ScheduleDefinition(job=daily_job, cron_schedule="0 6 * * *",
                                  execution_timezone="Europe/London")],
)
