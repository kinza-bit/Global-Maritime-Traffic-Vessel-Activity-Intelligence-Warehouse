"""Loads .env (KEY=value lines) and forces UTC. Imported by local_dbutils and pg."""
import os
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

# The pipeline works in UTC (as on Databricks). Make Python agree on Linux/macOS.
os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()


def load_env(path=REPO_ROOT / ".env"):
    """Real environment variables win over .env values."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


load_env()
