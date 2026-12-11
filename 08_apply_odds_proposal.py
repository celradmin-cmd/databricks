# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Apply margin changes and approved re-weights
# MAGIC
# MAGIC Puts two kinds of change on the live floor. The app starts this job the moment
# MAGIC someone sets a new house margin or approves a proposal on `/admin/odds` (when
# MAGIC `DATABRICKS_ODDS_APPLY_JOB_ID` is set in the app's environment); schedule it every
# MAGIC 15 minutes as well, so a change still lands if that trigger fails. A run with
# MAGIC nothing to do exits in seconds. **Neither kind changes the odds** — band
# MAGIC probabilities are fixed in `00`; both only change which bottles inside each band
# MAGIC get drawn.
# MAGIC
# MAGIC ## A new house margin target (`app.house_margin_targets`)
# MAGIC The newest row with no `applied_at` is the change to make. `00` already reads the
# MAGIC newest row, so applying it is: re-weight every spirit's floor with
# MAGIC `04_replenish_floor.py` (which `%run`s `00`), sync the app, stamp `applied_at`.
# MAGIC Older unapplied rows are stamped `superseded`.
# MAGIC
# MAGIC ## An approved re-weight proposal (`app.odds_proposals`, from `07`)
# MAGIC 1. **Claim** the proposal (`approved → applying`), so two runs can't apply it twice.
# MAGIC 2. **Re-weight the floor** by running `04_replenish_floor.py` for that spirit,
# MAGIC    against the floor as it is now (bottles ship between proposal and approval).
# MAGIC 3. **Sync to the app** — POST the `sync-*-weighted-from-databricks` hook, so
# MAGIC    Supabase (where draws happen) gets the new weights immediately.
# MAGIC 4. Record before/after margins in `apply_result` and mark it `applied`.
# MAGIC
# MAGIC Proposals from before odds were fixed (`curve_shift`) are marked `failed`:
# MAGIC they would change the odds.
# MAGIC
# MAGIC If the re-weight fails the proposal is marked `failed`. A failed sync leaves it
# MAGIC `applied` — the floor in Databricks is right, the app just hasn't pulled it yet —
# MAGIC and fails the run so you hear about it.

# COMMAND ----------

# MAGIC %run ./00_celr_odds_config

# COMMAND ----------

dbutils.widgets.text("catalog", "prod_celr", "Unity Catalog")
dbutils.widgets.text("app_schema", "app", "App schema")
dbutils.widgets.text("app_base_url", "https://thecelr.com", "App URL (for the sync hooks)")
dbutils.widgets.text("approval_max_age_hours", "24", "Ignore approvals older than this")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry run (show what would apply)")

CATALOG   = dbutils.widgets.get("catalog")
APP       = dbutils.widgets.get("app_schema")
APP_URL   = dbutils.widgets.get("app_base_url").rstrip("/")
MAX_AGE_H = int(dbutils.widgets.get("approval_max_age_hours"))
DRY_RUN   = dbutils.widgets.get("dry_run") == "true"

# COMMAND ----------

# MAGIC %run ./margin_guard_common

# COMMAND ----------

import datetime as dt, json
import requests

def pct(x):
    return "n/a" if x is None else f"{x * 100:.1f}%"

def sql_str(v):
    return "NULL" if v is None else "'" + str(v).replace("'", "''") + "'"

def floor_margins(spirit, tiers):
    fl = load_floor(spirit)
    out = {}
    for t in tiers:
        ev, _v, wr = payout_stats(fl.get(t, []))
        out[t] = {"margin": None if ev is None else 1 - ev, "win_rate": wr}
    return out

def reweight_and_sync(spirit):
    """Re-weight one spirit's floor with 04 (which loads the current margin target)
    and POST the app's sync hook. Raises if 04 fails; returns the sync result."""
    dbutils.notebook.run("./04_replenish_floor", 3600,
                         {"catalog": CATALOG, "app_schema": APP, "spirit": spirit, "dry_run": "false"})
    try:
        r = requests.post(f"{APP_URL}/api/public/hooks/{SYNC_HOOKS[spirit]}", timeout=300)
        sync = r.json() if r.headers.get("Content-Type", "").startswith("application/json") else {"ok": r.ok}
        sync["http_status"] = r.status_code
    except Exception as e:
        sync = {"ok": False, "error": str(e)}
    return sync

def sync_problem(spirit, what, sync):
    return (f"[{spirit}] {what} applied in Databricks, but the app sync failed: "
            f"{sync.get('error') or sync}. POST {APP_URL}/api/public/hooks/{SYNC_HOOKS[spirit]} to finish.")

ensure_tables()
problems = []

# COMMAND ----------

# MAGIC %md ## 1. House margin target

# COMMAND ----------

pending = spark.sql(f"""SELECT target_margin, set_by, CAST(set_at AS STRING) AS set_at FROM {MARGIN_TBL}
                        WHERE applied_at IS NULL AND apply_result IS NULL ORDER BY set_at DESC""").collect()
if not pending:
    print(f"No house margin change to apply (in force: {HOUSE_MARGIN_TARGET:.2%}, {HOUSE_MARGIN_SOURCE}).")
else:
    newest = pending[0]
    target = float(newest["target_margin"])
    print(f"House margin change: {target:.2%} set by {newest['set_by']} at {newest['set_at']}"
          + (f" ({len(pending) - 1} older unapplied change(s) superseded)" if len(pending) > 1 else ""))
    if abs(target - HOUSE_MARGIN_TARGET) > 1e-12:
        # 00 ran before a newer row landed, or the newest row isn't the pending one.
        problems.append(f"house margin {target:.2%} is pending but 00 loaded {HOUSE_MARGIN_TARGET:.2%} — "
                        f"re-run this job")
    elif not DRY_RUN:
        claimed = spark.sql(f"""UPDATE {MARGIN_TBL} SET apply_result = 'applying'
                                WHERE set_at = TIMESTAMP '{newest['set_at']}' AND applied_at IS NULL
                                  AND apply_result IS NULL""").collect()[0][0]
        if not claimed:
            print("  already claimed by another run — skipping")
        else:
            spark.sql(f"""UPDATE {MARGIN_TBL} SET apply_result = 'superseded', applied_at = current_timestamp()
                          WHERE applied_at IS NULL AND apply_result IS NULL
                            AND set_at < TIMESTAMP '{newest['set_at']}'""")
            result, failed = {}, False
            for spirit in FLOOR_TABLES:
                tiers = sorted(SELLABLE_TIERS)
                before = floor_margins(spirit, tiers)
                try:
                    sync = reweight_and_sync(spirit)
                except Exception as e:
                    failed = True
                    result[spirit] = {"error": str(e)[:1000]}
                    problems.append(f"[{spirit}] re-weight for the {target:.2%} margin target FAILED: {e}")
                    continue
                after = floor_margins(spirit, tiers)
                result[spirit] = {"before": before, "after": after, "app_sync": sync}
                if not sync.get("ok"):
                    problems.append(sync_problem(spirit, f"{target:.2%} margin target", sync))
                for t in tiers:
                    print(f"  {spirit:<8} tier {t}: expected margin {pct(before[t]['margin'])} -> "
                          f"{pct(after[t]['margin'])}")
            # A failure leaves applied_at NULL with the error recorded, so the next run
            # doesn't loop on it; setting the margin again on /admin/odds retries.
            spark.sql(f"""UPDATE {MARGIN_TBL}
                          SET apply_result = {sql_str(('failed: ' if failed else '') + json.dumps(result, default=str))},
                              applied_at = {'NULL' if failed else 'current_timestamp()'}
                          WHERE set_at = TIMESTAMP '{newest['set_at']}'""")

# COMMAND ----------

# MAGIC %md ## 2. Approved re-weight proposals

# COMMAND ----------

if not DRY_RUN:
    spark.sql(f"""UPDATE {PROPOSAL_TBL} SET status = 'expired', apply_result = 'approval older than {MAX_AGE_H}h'
                  WHERE status = 'approved' AND decided_at < current_timestamp() - INTERVAL {MAX_AGE_H} HOURS""")
approved = spark.sql(f"SELECT * FROM {PROPOSAL_TBL} WHERE status = 'approved' ORDER BY decided_at").collect()
print(f"{len(approved)} approved proposal(s) to apply.")

# COMMAND ----------

for prop in approved:
    pid, spirit = prop["proposal_id"], prop["spirit"]
    tiers = json.loads(prop["tiers_json"])
    print(f"\n=== {spirit} proposal {pid} (approved by {prop['decided_by']}) ===")
    for p in tiers:
        print(f"  tier {p['tier']}: {p['kind']}")
    if DRY_RUN:
        continue

    claimed = spark.sql(f"UPDATE {PROPOSAL_TBL} SET status = 'applying' "
                        f"WHERE proposal_id = {sql_str(pid)} AND status = 'approved'").collect()[0][0]
    if not claimed:
        print("  already claimed by another run — skipping")
        continue

    if any(p["kind"] != "reweight" for p in tiers):
        msg = "odds are fixed now; this proposal would change them — not applied"
        spark.sql(f"UPDATE {PROPOSAL_TBL} SET status = 'failed', apply_result = {sql_str(msg)} "
                  f"WHERE proposal_id = {sql_str(pid)}")
        problems.append(f"[{spirit}] proposal {pid}: {msg}")
        print(f"  {msg}")
        continue

    tier_list = sorted({int(p["tier"]) for p in tiers})
    before = floor_margins(spirit, tier_list)
    try:
        sync = reweight_and_sync(spirit)
    except Exception as e:
        spark.sql(f"UPDATE {PROPOSAL_TBL} SET status = 'failed', apply_result = {sql_str(str(e)[:2000])} "
                  f"WHERE proposal_id = {sql_str(pid)}")
        problems.append(f"[{spirit}] proposal {pid} FAILED: {e}")
        print(f"  FAILED: {e}")
        continue

    after = floor_margins(spirit, tier_list)
    if not sync.get("ok"):
        problems.append(sync_problem(spirit, f"proposal {pid}", sync))
    result = {"before": before, "after": after, "app_sync": sync}
    spark.sql(f"UPDATE {PROPOSAL_TBL} SET status = 'applied', applied_at = current_timestamp(), "
              f"apply_result = {sql_str(json.dumps(result, default=str))} WHERE proposal_id = {sql_str(pid)}")
    for t in tier_list:
        print(f"  tier {t}: expected margin {pct(before[t]['margin'])} -> {pct(after[t]['margin'])}, "
              f"win rate {pct(before[t]['win_rate'])} -> {pct(after[t]['win_rate'])}")
    print(f"  applied; app sync {'ok' if sync.get('ok') else 'FAILED'}")

if DRY_RUN:
    print("\nDRY RUN — nothing applied.")
if problems:
    raise Exception("CELR MARGIN APPLY:\n" + "\n".join(problems))
