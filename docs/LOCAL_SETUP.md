# Running the project locally (VS Code + PostgreSQL / pgAdmin)

Azure (ADLS, Key Vault, Databricks) is gone. The same pipeline now runs on a laptop:

```
GFW API ──► data/bronze/ (raw JSONL files, same folder layout as the old `bronze` container)
              │  PySpark (local)  – same transform modules as before
              ▼
        PostgreSQL  project_staging.*   (Silver, written directly – no CSV export)
              │  sql/gold_postgres/04–07
              ▼
        PostgreSQL  project_dw.* + project_reporting.*  ──► pgAdmin / Power BI
```

| Azure / Databricks | Local replacement |
|---|---|
| ADLS `abfss://bronze@stmaritimeks…` | `data/bronze/` folder (`BRONZE_ROOT`) |
| Delta tables in `silver` + MERGE | PostgreSQL tables + `INSERT … ON CONFLICT` (`common/pg.py`) |
| `silver/_quarantine`, `silver/_audit` | `project_audit.schema_drift_quarantine`, `project_audit.pipeline_run_log` |
| Key Vault / secret scope `maritime-kv` | `.env` file (`GFW_API_TOKEN=…`) |
| `dbutils`, `spark`, `display`, widgets | `common/local_dbutils.py` (same names, so notebook code barely changed) |
| Databricks Workflows | `python run_pipeline.py <step>` |

---

## Part A – Install software (once per laptop)

1. **Python 3.11** from python.org. On Windows tick **“Add python.exe to PATH”**.
2. **Java 17 (JDK)** – Eclipse Temurin 17 (adoptium.net). In the installer enable **“Set JAVA_HOME”**. Spark will not start without Java.
3. **PostgreSQL + pgAdmin 4** – the EDB installer includes pgAdmin. Remember the `postgres` password. (You already have PostgreSQL 18 from Phase 3 – reuse it.)
4. **VS Code** with the extensions **Python** and **Jupyter** (both by Microsoft).
5. **Git**.

Check in a new terminal:
```
python --version      # 3.11.x
java -version         # 17.x
```

## Part B – Get the project into VS Code

6. `git clone https://github.com/kinza-bit/Global-Maritime-Traffic-Vessel-Activity-Intelligence-Warehouse.git`
7. VS Code → **File → Open Folder…** → the cloned folder.
8. Create a branch: `git checkout -b migrate/local-postgres`
9. Copy the updated files into the folder (overwrite when asked).
10. Open the terminal (**Ctrl+`**) and create a virtual environment:
    ```
    python -m venv .venv
    .venv\Scripts\activate          # Windows (PowerShell / cmd)
    source .venv/bin/activate       # macOS / Linux
    pip install -r requirements-dev.txt
    ```
    If PowerShell blocks activation: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`, then try again.
11. **Ctrl+Shift+P → “Python: Select Interpreter”** → pick the `.venv` one.

## Part C – Prepare the database in pgAdmin

12. pgAdmin → **Servers → PostgreSQL** → right-click **Databases → Create → Database…** → name `maritime_dwbi` → Save.
    *If `maritime_dwbi` from Phase 3 still exists, it already holds your loaded warehouse. To keep it, create a new one (e.g. `maritime_dwbi_v2`) and use that name in `.env`.*
13. Copy `.env.template` to `.env` (same folder) and fill in:
    ```
    GFW_API_TOKEN=<your GFW token>
    PG_HOST=localhost
    PG_PORT=5432
    PG_DB=maritime_dwbi
    PG_USER=postgres
    PG_PASSWORD=<your postgres password>
    ```
    `.env` is git-ignored – never commit it.
14. Test everything: `python run_pipeline.py check` → prints Python, Java, Postgres and Spark versions, ends with `All OK`.
15. Create schemas and tables: `python run_pipeline.py setup`
    In pgAdmin right-click the database → **Refresh** → you see `project_staging`, `project_dw`, `project_audit`, `project_reporting`.

## Part D – Put the raw data in `data/bronze/` (pick ONE)

The layout under `data/bronze/` is exactly the old container layout:
`gfw/events/<port_visit|gap|fishing|loitering|encounter>/load_type=…/ingest_date=…/*.jsonl`,
`gfw/vessels/…`, `_manifest/`, `_state/watermark.json`.

- **D1 – You downloaded the Azure `bronze` container** (Azure Storage Explorer): copy its contents into `data/bronze/`. Done.
- **D2 – You have the pre-fetched `_landing_local` chunk files**: put them in `data/bronze/_landing_local/`, then run `python run_pipeline.py backfill`.
- **D3 – Download again from the API**: first try a small window – open `bronze/10_bronze_events_initial.ipynb`, set `START_MONTH = END_MONTH = "2025-01"`, run all cells. When that works, set the real range (`2025-01` to `2025-02`) and run `python run_pipeline.py bronze` (events + vessel enrichment). This is slow because of the API, not Spark. Later loads: `python run_pipeline.py bronze-incremental`.

## Part E – Silver: Bronze files → PostgreSQL `project_staging`

16. Test without writing: `python run_pipeline.py silver --dry-run`
17. Load: `python run_pipeline.py silver`
    It runs `20_stg_port_visits.py`, `21_stg_vessel_events.py`, `22_stg_ais_gaps.py`, `23_stg_vessels.ipynb` and prints the row count per table. Re-running is safe (upsert by `event_id` / `vessel_id` / `reject_id`).
    `20` checks for **296199** unique port visits (your full data set). With different data, switch the check off:
    PowerShell `$env:EXPECTED_UNIQUE_IDS=""` · cmd `set EXPECTED_UNIQUE_IDS=` · bash `export EXPECTED_UNIQUE_IDS=`
18. In pgAdmin: `project_staging → Tables → stg_port_visits` → right-click **View/Edit Data → First 100 Rows**.

## Part F – Gold, DQ and reporting

19. `python run_pipeline.py gold` → runs `04_load_dimensions`, `05_load_facts`, `06_dq_checks`, `07_reporting_views`.
20. pgAdmin → **Tools → Query Tool** → open (folder icon) `sql/gold_postgres/08_analytical_queries.sql` → **F5**. Same for `09_olap_queries.sql`.
21. `10_indexing_before_after.sql` contains `\echo` lines (psql only). Run it with
    `psql -U postgres -d maritime_dwbi -f sql/gold_postgres/10_indexing_before_after.sql`, or delete the `\echo` lines and run it in pgAdmin.
22. Power BI: unchanged – connect to `localhost` / `maritime_dwbi`, the `project_reporting` views.

From scratch in one go (after Part D): `python run_pipeline.py all`

## Part G – Using the notebooks in VS Code

- Open any `.ipynb`, click **Select Kernel** (top right) → `.venv`. The first cell (“Local setup”) must run first – it provides `dbutils`, `spark`, `display`.
- Databricks widgets now read environment variables of the same name in capitals (`dry_run` → `DRY_RUN`, `run_id` → `RUN_ID`), otherwise their default.
- `.py` scripts in `silver/` run directly: `python silver/22_stg_ais_gaps.py`.

## Part H – Tests and Git

- `pytest -q` (37 tests, ~3 min, all run in UTC).
- Commit only code: `data/` and `.env` are git-ignored.
  `git add -A && git commit -m "Run pipeline locally with PostgreSQL" && git push -u origin migrate/local-postgres` → open a Pull Request.

## Troubleshooting

| Problem | Fix |
|---|---|
| `JAVA_HOME is not set` / `Java gateway process exited` | Install JDK 17, set `JAVA_HOME`, reopen VS Code |
| `Python worker failed to connect back` (Windows) | Make sure the `.venv` interpreter is selected; `PYSPARK_PYTHON` is set automatically |
| `WARN … winutils.exe` on Windows | Harmless – the pipeline never writes files through Spark |
| `password authentication failed` | Check `PG_PASSWORD` in `.env` |
| `relation project_staging.… does not exist` | Run `python run_pipeline.py setup` |
| `Columns not in project_staging.…` | Spark schema and `01_staging_schema.sql` differ – fix the DDL |
| Out of memory | Add `SPARK_DRIVER_MEMORY=6g` to `.env` |
| Times 5 hours off | Don't remove the UTC settings in `common/env.py` |

No longer needed: `silver/export_silver_to_csv.py`, `sql/gold_postgres/03_load_staging_from_csv.sql`, `sql/silver_spark/*` (Delta DDL), `docs/azure_setup.md` (kept for history).
