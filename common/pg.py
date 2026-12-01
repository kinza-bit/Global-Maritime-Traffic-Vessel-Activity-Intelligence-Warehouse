"""Write Spark DataFrames straight into PostgreSQL (replaces Delta MERGE / save).

    from common.pg import upsert_df, append_df, table_count

    upsert_df(silver, "project_staging.stg_port_visits", key="event_id")   # = Delta MERGE
    append_df(audit_df, "project_audit.pipeline_run_log")                 # = Delta append

Connection settings come from .env: PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD.
Data is sent with COPY (fast; 300k rows take seconds), so PostgreSQL itself
converts text to the column types defined in sql/gold_postgres/01_staging_schema.sql.
"""
import csv
import datetime as _dt
import decimal
import io
import os

import psycopg2

from common import env  # noqa: F401  (loads .env, sets UTC)

NULL = r"\N"


def get_conn():
    return psycopg2.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5432")),
        dbname=os.environ.get("PG_DB", "maritime_dwbi"),
        user=os.environ.get("PG_USER", "postgres"),
        password=os.environ.get("PG_PASSWORD", ""),
    )


def _split(table):
    schema, name = table.split(".", 1) if "." in table else ("public", table)
    return schema, name


def _q(ident):
    return '"' + ident.replace('"', '""') + '"'


def _qt(table):
    s, n = _split(table)
    return f"{_q(s)}.{_q(n)}"


def _pg_type(spark_type):
    t = spark_type.simpleString()
    if t.startswith("decimal"):
        return t.replace("decimal", "NUMERIC")
    return {
        "string": "TEXT", "int": "INTEGER", "bigint": "BIGINT", "smallint": "SMALLINT",
        "double": "DOUBLE PRECISION", "float": "REAL", "boolean": "BOOLEAN",
        "timestamp": "TIMESTAMP", "timestamp_ntz": "TIMESTAMP", "date": "DATE",
    }.get(t, "TEXT")  # arrays, maps, structs -> TEXT


def _cell(v):
    if v is None:
        return NULL
    if isinstance(v, bool):
        return "t" if v else "f"
    if isinstance(v, (list, tuple)):
        return "|".join("" if x is None else str(x) for x in v)  # 'CARGO|TANKER'
    if isinstance(v, _dt.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, (_dt.date, decimal.Decimal)):
        return str(v)
    if hasattr(v, "asDict"):  # struct
        import json
        return json.dumps(v.asDict(recursive=True), default=str)
    return str(v)


def _table_columns(cur, table):
    s, n = _split(table)
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position", (s, n))
    return [r[0] for r in cur.fetchall()]


def _copy(cur, df, target, cols):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    rows = 0
    # Format timestamps inside Spark (session TZ = UTC). Collecting them as Python
    # datetimes would shift them to the laptop's local time (e.g. +5h in Pakistan).
    from pyspark.sql import functions as F
    types = dict(df.dtypes)
    sel = [F.date_format(F.col(c), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias(c)
           if types[c].startswith("timestamp") else F.col(c) for c in cols]
    for r in df.select(*sel).toLocalIterator():
        w.writerow([_cell(v) for v in r])
        rows += 1
    buf.seek(0)
    col_sql = ", ".join(_q(c) for c in cols)
    cur.copy_expert(
        f"COPY {target} ({col_sql}) FROM STDIN WITH (FORMAT csv, NULL '{NULL}')", buf)
    return rows


def ensure_table(cur, table, df):
    """CREATE TABLE IF NOT EXISTS from the DataFrame schema, and add any new
    columns (the local version of Delta's mergeSchema)."""
    s, _ = _split(table)
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {_q(s)}")
    cols = ", ".join(f"{_q(f.name)} {_pg_type(f.dataType)}" for f in df.schema.fields)
    cur.execute(f"CREATE TABLE IF NOT EXISTS {_qt(table)} ({cols})")
    existing = set(_table_columns(cur, table))
    for f in df.schema.fields:
        if f.name not in existing:
            cur.execute(f"ALTER TABLE {_qt(table)} ADD COLUMN {_q(f.name)} {_pg_type(f.dataType)}")


def append_df(df, table, create=True):
    """Append rows (Delta .mode('append').save(...) replacement)."""
    with get_conn() as conn, conn.cursor() as cur:
        if create:
            ensure_table(cur, table, df)
        n = _copy(cur, df, _qt(table), df.columns)
    print(f"[pg] appended {n} rows -> {table}")
    return n


def overwrite_df(df, table):
    """TRUNCATE then load (Delta .mode('overwrite') replacement)."""
    with get_conn() as conn, conn.cursor() as cur:
        ensure_table(cur, table, df)
        cur.execute(f"TRUNCATE {_qt(table)}")
        n = _copy(cur, df, _qt(table), df.columns)
    print(f"[pg] overwrote {table} with {n} rows")
    return n


def upsert_df(df, table, key, only_if_newer=None):
    """Delta MERGE replacement:
        WHEN MATCHED [AND condition] THEN UPDATE ALL / WHEN NOT MATCHED THEN INSERT ALL.

    key           : merge key column (must be the PRIMARY KEY / UNIQUE in Postgres)
    only_if_newer : optional column name; update only when the incoming value is
                    >= the stored one (NULL counts as very old). Mirrors the
                    `_bronze_ingest_ts` rule in 20/21_stg_*.py.
    The target table must already exist (run sql/gold_postgres/01_staging_schema.sql).
    """
    keys = [key] if isinstance(key, str) else list(key)
    with get_conn() as conn, conn.cursor() as cur:
        target_cols = _table_columns(cur, table)
        if not target_cols:
            raise RuntimeError(f"{table} does not exist. Run 01_staging_schema.sql first.")
        missing = [c for c in df.columns if c not in target_cols]
        if missing:
            raise RuntimeError(f"Columns not in {table}: {missing}. Fix the DDL or the DataFrame.")
        cols = [c for c in target_cols if c in df.columns]
        tmp = "_tmp_upsert"
        cur.execute(f"DROP TABLE IF EXISTS {tmp}")
        cur.execute(f"CREATE TEMP TABLE {tmp} (LIKE {_qt(table)} INCLUDING DEFAULTS) ON COMMIT DROP")
        n = _copy(cur, df, tmp, cols)
        col_sql = ", ".join(_q(c) for c in cols)
        upd = ", ".join(f"{_q(c)} = EXCLUDED.{_q(c)}" for c in cols if c not in keys)
        where = ""
        if only_if_newer:
            c = _q(only_if_newer)
            where = (f" WHERE COALESCE(EXCLUDED.{c}, TIMESTAMP '1900-01-01') >= "
                     f"COALESCE({_qt(table)}.{c}, TIMESTAMP '1900-01-01')")
        conflict = ", ".join(_q(k) for k in keys)
        action = f"DO UPDATE SET {upd}{where}" if upd else "DO NOTHING"
        cur.execute(
            f"INSERT INTO {_qt(table)} ({col_sql}) SELECT {col_sql} FROM {tmp} "
            f"ON CONFLICT ({conflict}) {action}")
        affected = cur.rowcount
    print(f"[pg] upsert {table}: {n} rows sent, {affected} inserted/updated")
    return affected


def table_count(table):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {_qt(table)}")
        return cur.fetchone()[0]


def run_sql_file(path):
    """Run a plain .sql file (no psql meta-commands like \\copy or \\ir)."""
    with open(path, encoding="utf-8") as f, get_conn() as conn, conn.cursor() as cur:
        cur.execute(f.read())
    print(f"[pg] ran {path}")
