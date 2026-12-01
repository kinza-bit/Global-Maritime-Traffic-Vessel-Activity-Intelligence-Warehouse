import glob
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from psycopg2.extras import execute_values  # noqa: E402
from common.pg import get_conn  # noqa: E402

BRONZE_GFW = ROOT / "data" / "bronze" / "gfw"


def load_entity(cur, table_sql: str, pattern: Path, extra_val=None):
    files = sorted(glob.glob(str(pattern), recursive=True))
    total = 0
    for fpath in files:
        rel_path = os.path.relpath(fpath, ROOT).replace("\\", "/")
        batch = []
        with open(fpath, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                if extra_val is not None:
                    batch.append((extra_val, rel_path, line))
                else:
                    batch.append((rel_path, line))
                if len(batch) >= 5000:
                    execute_values(cur, table_sql, batch, page_size=5000)
                    total += len(batch)
                    batch.clear()
        if batch:
            execute_values(cur, table_sql, batch, page_size=5000)
            total += len(batch)
    return total


def main():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            TRUNCATE TABLE
                project_bronze.raw_port_visits,
                project_bronze.raw_vessel_events,
                project_bronze.raw_ais_gaps,
                project_bronze.raw_vessels
            RESTART IDENTITY;
        """)

        pv = load_entity(
            cur,
            "INSERT INTO project_bronze.raw_port_visits (source_file, payload) VALUES %s",
            BRONZE_GFW / "events" / "port_visit" / "**" / "*.json*",
        )
        print(f"[bronze-pg] raw_port_visits   : {pv} rows")

        ve_total = 0
        for etype in ("fishing", "loitering", "encounter"):
            ve_total += load_entity(
                cur,
                "INSERT INTO project_bronze.raw_vessel_events (event_type, source_file, payload) VALUES %s",
                BRONZE_GFW / "events" / etype / "**" / "*.json*",
                extra_val=etype,
            )
        print(f"[bronze-pg] raw_vessel_events : {ve_total} rows")

        gaps = load_entity(
            cur,
            "INSERT INTO project_bronze.raw_ais_gaps (source_file, payload) VALUES %s",
            BRONZE_GFW / "events" / "gap" / "**" / "*.json*",
        )
        print(f"[bronze-pg] raw_ais_gaps      : {gaps} rows")

        vessels = load_entity(
            cur,
            "INSERT INTO project_bronze.raw_vessels (source_file, payload) VALUES %s",
            BRONZE_GFW / "vessels" / "**" / "*.json*",
        )
        print(f"[bronze-pg] raw_vessels       : {vessels} rows")


if __name__ == "__main__":
    main()