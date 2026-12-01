"""Local stand-ins for the Databricks globals: dbutils, spark, display.

Put this at the top of every notebook / script that used Databricks:

    from common.local_dbutils import dbutils, spark, display, BRONZE_ROOT

What it covers (only what this repo uses):
  dbutils.fs.put / head / ls / mv / rm / mkdirs   -> plain files under data/
  dbutils.secrets.get(scope, key)                 -> .env value (gfw-api-token -> GFW_API_TOKEN)
  dbutils.widgets.text / dropdown / get           -> default value, or env var override
  spark                                           -> local SparkSession (UTC, ANSI on)
  display(df)                                     -> df.show()
"""
import os
import re
import shutil
import sys
from pathlib import Path

from common.env import REPO_ROOT

DATA_ROOT = Path(os.environ.get("DATA_ROOT", REPO_ROOT / "data")).resolve()
BRONZE_ROOT = (DATA_ROOT / "bronze").as_posix()   # forward slashes, also on Windows (C:/...)
EXPORT_ROOT = (DATA_ROOT / "export").as_posix()

# Windows: make Spark's Python workers use this same interpreter (the .venv one)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def _local(path):
    """Accept 'file:/x', 'dbfs:/x' or a plain path and return a local path string."""
    p = str(path)
    for prefix in ("file://", "file:", "dbfs:"):
        if p.startswith(prefix):
            p = p[len(prefix):]
            break
    if re.match(r"^/[A-Za-z]:/", p):  # '/C:/Users/..' from 'file:///C:/Users/..'
        p = p[1:]
    return p


class _FileInfo:
    def __init__(self, p: Path):
        self.path = str(p) + ("/" if p.is_dir() else "")
        self.name = p.name + ("/" if p.is_dir() else "")
        self.size = 0 if p.is_dir() else p.stat().st_size

    def isDir(self):
        return self.path.endswith("/")

    def isFile(self):
        return not self.isDir()

    def __repr__(self):
        return f"FileInfo(path={self.path!r}, size={self.size})"


class _FS:
    def put(self, path, contents, overwrite=False):
        p = Path(_local(path))
        if p.exists() and not overwrite:
            raise FileExistsError(f"{p} exists (overwrite=False)")
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(contents, encoding="utf-8")
        return True

    def head(self, path, max_bytes=65536):
        with open(_local(path), "rb") as f:
            return f.read(max_bytes).decode("utf-8", errors="replace")

    def ls(self, path):
        p = Path(_local(path))
        if not p.exists():
            raise FileNotFoundError(f"{p} does not exist")
        if p.is_file():
            return [_FileInfo(p)]
        return [_FileInfo(c) for c in sorted(p.iterdir())]

    def mv(self, src, dst, recurse=False):
        d = Path(_local(dst))
        d.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(_local(src), str(d))
        return True

    def cp(self, src, dst, recurse=False):
        s, d = Path(_local(src)), Path(_local(dst))
        d.parent.mkdir(parents=True, exist_ok=True)
        if s.is_dir():
            shutil.copytree(s, d, dirs_exist_ok=True)
        else:
            shutil.copy2(s, d)
        return True

    def rm(self, path, recurse=False):
        p = Path(_local(path))
        if not p.exists():
            return False
        if p.is_dir():
            if not recurse:
                raise IsADirectoryError(f"{p} is a folder; use recurse=True")
            shutil.rmtree(p)
        else:
            p.unlink()
        return True

    def mkdirs(self, path):
        Path(_local(path)).mkdir(parents=True, exist_ok=True)
        return True


class _Secrets:
    def get(self, scope=None, key=None):
        env_name = key.upper().replace("-", "_")
        value = os.environ.get(env_name)
        if not value:
            raise RuntimeError(f"Secret '{key}' not found. Add {env_name}=... to your .env file")
        return value


class _Widgets:
    """Widgets become defaults. Override any widget with an env var of the
    same name in capitals, e.g.  DRY_RUN=true python silver/20_stg_port_visits.py"""

    def __init__(self):
        self._values = {}

    def text(self, name, default="", label=None):
        self._values.setdefault(name, os.environ.get(name.upper(), default))

    def dropdown(self, name, default, choices=None, label=None):
        self.text(name, default)

    combobox = dropdown

    def get(self, name):
        if name not in self._values:
            raise KeyError(f"Widget '{name}' was never defined")
        return self._values[name]

    def removeAll(self):
        self._values.clear()


class _DBUtils:
    fs = _FS()
    secrets = _Secrets()
    widgets = _Widgets()


dbutils = _DBUtils()


def get_spark():
    from pyspark.sql import SparkSession
    return (
        SparkSession.builder.appName("maritime-local")
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        # The transforms build very wide plans; skip whole-stage codegen to avoid
        # "Code grows beyond 64 KB" log spam (Spark would fall back anyway).
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .getOrCreate()
    )


spark = get_spark()  # started on import, like the `spark` global on Databricks
spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "ERROR"))  # hide Spark's noisy WARN logs


def display(df, n=20):
    if hasattr(df, "show"):
        df.show(n, truncate=False)
    else:
        print(df)
