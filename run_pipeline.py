"""Run the whole pipeline locally (VS Code terminal), straight into PostgreSQL.

    python run_pipeline.py check                 # Java, Spark, .env, Postgres connection
    python run_pipeline.py setup                 # schemas + staging/DW tables (01, 02)
    python run_pipeline.py bronze                # API -> data/bronze  (10 initial + 12 vessels)
    python run_pipeline.py bronze-incremental    # API -> data/bronze  (11 incremental + 12 vessels)
    python run_pipeline.py backfill              # data/bronze/_landing_local -> Bronze folders (01)
    python run_pipeline.py silver                # data/bronze -> project_staging.* (20, 21, 22, 23)
    python run_pipeline.py gold                  # project_staging -> project_dw + DQ + views (04-07)
    python run_pipeline.py all                   # setup + silver + gold (Bronze files must exist)

Add --dry-run to `silver` to transform and print counts without writing.
Results are visible in pgAdmin: database maritime_dwbi -> Schemas.
"""
import json
import os
import runpy
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
SQL = ROOT / "sql" / "gold_postgres"


def _script(rel):
    from common.local_dbutils import dbutils
    dbutils.widgets.removeAll()          # each script starts with its own widget defaults
    print(f"\n===== {rel} =====")
    runpy.run_path(str(ROOT / rel), run_name="__main__")


def _notebook(rel):
    """Run all code cells of an .ipynb in order, from the notebook's folder."""
    from common.local_dbutils import dbutils
    dbutils.widgets.removeAll()
    print(f"\n===== {rel} =====")
    path = ROOT / rel
    nb = json.loads(path.read_text(encoding="utf-8"))
    cwd = os.getcwd()
    os.chdir(path.parent)
    try:
        g = {"__name__": "__main__"}
        for cell in nb["cells"]:
            if cell["cell_type"] == "code":
                src = "".join(cell["source"])
                if src.lstrip().startswith(("%", "!")):
                    continue                  # skip notebook magics
                exec(compile(src, str(path), "exec"), g)
    finally:
        os.chdir(cwd)


def check():
    import shutil
    import subprocess
    print("Python :", sys.version.split()[0])
    java = shutil.which("java")
    print("Java   :", java or "NOT FOUND - install Java 17 and set JAVA_HOME")
    if java:
        subprocess.run([java, "-version"])
    from common.env import load_env  # noqa: F401
    print("Token  :", "set" if os.environ.get("GFW_API_TOKEN") else "MISSING in .env (only needed for bronze)")
    from common.pg import get_conn
    with get_conn() as c, c.cursor() as cur:
        cur.execute("SELECT version()")
        print("Postgres:", cur.fetchone()[0][:60])
    from common.local_dbutils import spark, BRONZE_ROOT
    print("Spark  :", spark.version, "| Bronze folder:", BRONZE_ROOT)
    print("All OK")


def setup():
    from common.pg import get_conn, run_sql_file
    with get_conn() as c, c.cursor() as cur:
        for s in ("project_bronze", "project_staging", "project_dw", "project_audit", "project_reporting"):
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {s}")
    run_sql_file(SQL / "00_bronze_schema.sql")
    run_sql_file(SQL / "01_staging_schema.sql")
    run_sql_file(SQL / "02_dw_schema.sql")

def silver(dry_run=False):
    os.environ["DRY_RUN"] = "true" if dry_run else "false"
    _script("silver/20_stg_port_visits.py")
    _script("silver/21_stg_vessel_events.py")
    _script("silver/22_stg_ais_gaps.py")
    if not dry_run:
        _notebook("silver/23_stg_vessels.ipynb")


def _log_gold_run(run_id: str, status: str, started_at: str, finished_at: str, error_msg: str = None):
    from common.pg import get_conn
    total_dw_rows = None
    if status == "SUCCESS":
        with get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT COALESCE(SUM(n_live_tup), 0)::bigint
                FROM pg_stat_user_tables
                WHERE schemaname = 'project_dw'
                """
            )
            # Fallback to exact count across key DW tables if stats haven't analyzed yet
            cur.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM project_dw.dim_vessel) +
                    (SELECT COUNT(*) FROM project_dw.dim_port) +
                    (SELECT COUNT(*) FROM project_dw.fact_port_visit) +
                    (SELECT COUNT(*) FROM project_dw.fact_vessel_event) +
                    (SELECT COUNT(*) FROM project_dw.fact_ais_gap)
                """
            )
            total_dw_rows = cur.fetchone()[0]

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO project_audit.pipeline_run_log
                (run_id, layer, notebook_name, entity, status, started_at_utc, finished_at_utc, rows_in, rows_out, error_message)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                run_id,
                "gold",
                "gold_postgres_sql_suite",
                "project_dw",
                status,
                started_at,
                finished_at,
                total_dw_rows,
                total_dw_rows,
                error_msg,
            ),
        )


def gold():
    from common.pg import run_sql_file
    run_id = f"gold_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    started_at = datetime.now(timezone.utc).isoformat()
    try:
        run_sql_file(SQL / "04_load_dimensions.sql")
        run_sql_file(SQL / "05_load_facts.sql")
        run_sql_file(SQL / "06_dq_checks.sql")
        run_sql_file(SQL / "07_reporting_views.sql")
        finished_at = datetime.now(timezone.utc).isoformat()
        _log_gold_run(run_id, "SUCCESS", started_at, finished_at)
        print(f"[audit] Logged Gold run {run_id} (SUCCESS) to project_audit.pipeline_run_log")
    except Exception as exc:
        finished_at = datetime.now(timezone.utc).isoformat()
        _log_gold_run(run_id, "FAILED", started_at, finished_at, str(exc))
        raise


def counts():
    from common.pg import table_count
    for t in ("stg_port_visits", "stg_vessel_events", "stg_ais_gaps", "stg_vessels", "stg_rejects"):
        try:
            print(f"  project_staging.{t:18} {table_count('project_staging.' + t):>8}")
        except Exception as e:  # table not created yet
            print(f"  project_staging.{t:18} -> {e.__class__.__name__}")


if __name__ == "__main__":
    args = sys.argv[1:] or ["check"]
    step, dry = args[0], "--dry-run" in args
    if step == "check":
        check()
    elif step == "setup":
        setup()
    elif step == "bronze":
        _notebook("bronze/10_bronze_events_initial.ipynb")
        _notebook("bronze/12_bronze_vessels_enrichment.ipynb")
    elif step == "bronze-incremental":
        _notebook("bronze/11_bronze_events_incremental.ipynb")
        _notebook("bronze/12_bronze_vessels_enrichment.ipynb")
    elif step == "backfill":
        _notebook("bronze/01_backfill_from_landing.ipynb")
    elif step == "bronze-pg":
        _script("bronze/13_bronze_to_postgres.py")
    elif step == "all":
        setup()
        _script("bronze/13_bronze_to_postgres.py")
        silver()
        counts()
        gold()
    elif step == "silver":
        silver(dry)
        counts()
    elif step == "gold":
        gold()
    else:
        sys.exit(__doc__)