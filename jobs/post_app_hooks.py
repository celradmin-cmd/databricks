# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Post app hooks
# MAGIC A job step that calls one or more of the app's `/api/public/hooks/*` routes, e.g.
# MAGIC `sync-bourbons-weighted-from-databricks` after the floor is re-weighted. Fails the
# MAGIC run if any hook fails, so the job's failure email says so.

# COMMAND ----------

dbutils.widgets.text("app_base_url", "https://dev.thecelr.com", "App URL (prod: https://thecelr.com)")
dbutils.widgets.text("hooks", "", "Comma-separated hook names")

# COMMAND ----------

# MAGIC %run ../app_hooks

# COMMAND ----------

APP_URL = dbutils.widgets.get("app_base_url").rstrip("/")
HOOKS = [h.strip() for h in dbutils.widgets.get("hooks").split(",") if h.strip()]
assert HOOKS, "no hooks given"

failed = []
for hook in HOOKS:
    res = post_app_hook(APP_URL, hook)
    print(f"{hook}: {res}")
    if not res.get("ok"):
        failed.append(f"{hook}: {res.get('error') or res}")

if failed:
    raise Exception(f"CELR APP HOOKS ({APP_URL}) — {len(failed)} failed:\n" + "\n".join(failed))
