# Databricks notebook source
# First task of the monthly job: decide which month to run and share it with the other tasks

# COMMAND ----------

import sys
from datetime import datetime, timezone
from pathlib import Path

# COMMAND ----------

# Blank by default: a scheduled run works out the month itself
dbutils.widgets.text("target_year", "")
dbutils.widgets.text("target_month", "")

year_text = dbutils.widgets.get("target_year").strip()
month_text = dbutils.widgets.get("target_month").strip()

# COMMAND ----------

# Find the repo root(the folder that holds src/) so that `import src...` works
here = Path.cwd()
root = next((p for p in (here, *here.parents) if (p / "src" / "common.py").exists()), None)
if root is None:
    raise RuntimeError(f"No src/ folder found above {here}. Run this from the Git folder")
if str(root) not in sys.path:
    sys.path.insert(0,str(root))

# COMMAND ----------
from src.common import load_config, target_month
if bool(year_text) != bool(month_text):
    raise ValueError("Fill in both target_year and target_month, or leave both blank")

config = load_config("databricks")

if year_text:
    year, month = int(year_text), int(month_text)
    reason = "job parameters"
else:
    lag = config["orchestration"]["publish_lag_months"]
    today = datetime.now(timezone.utc).date()
    year, month = target_month(today, lag)
    reason = f"{today} minus {lag} months"

if not 1 <= month <= 12:
    raise ValueError(f"target_month must be 1-12, got {month}")

first_year = config["source"]["first_year"]
if year < first_year:
    raise ValueError(f"target_year must be {first_year} or later, got {year}")

# COMMAND ----------

# Task Values are Databricks version of Airflow's Xcom
dbutils.jobs.taskValues.set(key="year", value = year)
dbutils.jobs.taskValues.set(key="month", value = month)
print(f"Resolved month: {year}-{month:02d} (from {reason})")