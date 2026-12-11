# Databricks notebook source
# MAGIC %md
# MAGIC # App hooks — shared helper
# MAGIC `%run` by notebooks that call the app's `/api/public/hooks/*` routes (`08`,
# MAGIC `jobs/post_app_hooks`). AWS builds of the app require the `HOOKS_SECRET` in an
# MAGIC `x-hook-secret` header; it is read from the Databricks secret
# MAGIC `hooks_secret_scope` / `hooks_secret_key` (job parameters, set per target in
# MAGIC `databricks.yml`). No secret stored: the call goes out without the header, which
# MAGIC only works against a build that has no `HOOKS_SECRET`.

# COMMAND ----------

import requests

dbutils.widgets.text("hooks_secret_scope", "celr-app", "Secret scope holding the app's HOOKS_SECRET")
dbutils.widgets.text("hooks_secret_key", "hooks-secret-dev", "Secret key (prod: hooks-secret-prod)")


def _hook_headers():
    scope = dbutils.widgets.get("hooks_secret_scope").strip()
    key = dbutils.widgets.get("hooks_secret_key").strip()
    try:
        return {"x-hook-secret": dbutils.secrets.get(scope, key)}
    except Exception as e:
        print(f"[warn] no hook secret at {scope}/{key} ({type(e).__name__}) — calling without x-hook-secret")
        return {}


def post_app_hook(app_url, hook, timeout=300):
    """POST {app_url}/api/public/hooks/{hook}. Returns a dict with at least `ok`;
    never raises, so the caller decides whether a failed sync fails the run."""
    url = f"{app_url.rstrip('/')}/api/public/hooks/{hook}"
    headers = _hook_headers()
    try:
        r = requests.post(url, headers=headers, timeout=timeout)
        out = r.json() if r.headers.get("Content-Type", "").startswith("application/json") else {"ok": r.ok}
        out["http_status"] = r.status_code
        if r.status_code == 401:
            out["ok"] = False
            out["error"] = ("401 Unauthorized — the hook secret in Databricks doesn't match the app's HOOKS_SECRET"
                            if headers else
                            "401 Unauthorized — no hook secret stored in Databricks (hooks_secret_scope / hooks_secret_key)")
        return out
    except Exception as e:
        return {"ok": False, "error": str(e)}
