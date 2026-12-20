# Databricks notebook source
# Launcher: runs one pipeline on Databricks. No Pipeline logic belongs here

# COMMAND ----------


import importlib
import logging
from pathlib import Path
import sys


MONTHLY_STEPS = {
    "ingest": "src.ingest.__main__",
    "bronze": "src.bronze.__main__",
    "silver": "src.silver.__main__",
    "gold": "src.gold.__main__",
    "quality": "src.quality.__main__",
}

REFERENCE_STEPS = {
    "ingest_zones": "src.ingest.zones",
    "silver_zones": "src.silver.zones",
}

STEPS = {**REFERENCE_STEPS, ** MONTHLY_STEPS}

# COMMAND ----------

# No usable defaults: a missing job parameter must fail, not run the wrong thing
CHOOSE = "-- choose a step --"
dbutils.widgets.dropdown("step", CHOOSE, [CHOOSE, *STEPS])
dbutils.widgets.text("year", "")
dbutils.widgets.text("month", "")

step = dbutils.widgets.get("step")
year = dbutils.widgets.get("year")
month = dbutils.widgets.get("month")

if step not in STEPS:
    raise ValueError(f"Unknown step {step!r}; expected one of {list(STEPS)}")

# COMMAND ----------

# Find the repo root (the folder that holds src/) so that `import src...` works
here = Path.cwd()
root = next((p for p in (here, *here.parents) if (p / "src" / "common.py").exists()), None)
if root is None:
    raise RuntimeError(f"No src/ folder found above {here}. Run this from the Git folder.")
if str(root) not in sys.path:
    sys.path.insert(0, str(root))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", force=True)
logging.getLogger("py4j").setLevel(logging.WARNING)

# COMMAND ----------

args = ["--env", "databricks"]
if step in MONTHLY_STEPS:
    args += ["--year", year, "--month", month]

sys.argv = [step, *args]
print("Running: ", " ".join(sys.argv))

try:
    exit_code = importlib.import_module(STEPS[step]).main()
except SystemExit as err:
    exit_code = err.code

if exit_code != 0:
    raise RuntimeError(f"Step {step!r} failed with exit code {exit_code}. See the log lines above")

print(f"Step {step!r} finished OK")