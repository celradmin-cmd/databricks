# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # 01 · Classify + Enrich
# MAGIC
# MAGIC **Input:** `silver.bottles`, the orderable Passion Spirits catalog built by
# MAGIC `ingestion/build_passion_spirits_silver_gold.py`. Passion Spirits is the only
# MAGIC source of app bottles: Kindred / mock inventory no longer feeds the floor.
# MAGIC Each SKU becomes up to `UNITS_PER_SKU` **units** (rows) — see step 1.
# MAGIC **Output:** curated `bourbon_catalog` / `agave_catalog` Gold tables where every
# MAGIC bottle has (a) its eligible tier(s) and band, and
# MAGIC (b) an LLM-generated **rarity** (`common` / `rare` / `legendary`) and **one-sentence
# MAGIC description**, produced by **Llama 4 Maverick** via Databricks Foundation Model APIs.
# MAGIC
# MAGIC Steps:
# MAGIC 1. Read source inventory.
# MAGIC 2. Assign each bottle a **primary tier** (closest-to-par) + all eligible tiers.
# MAGIC 3. **Enrich** each bottle with rarity + description (Llama 4 Maverick, structured JSON out).
# MAGIC 4. Write `bourbon_catalog` + a per-tier **odds breakdown** view.
# MAGIC
# MAGIC No image generation. `image_url` is left null here — populate it from the retailer's real
# MAGIC product photography downstream (the safer choice for trademarked bottles anyway). Llama 4
# MAGIC Maverick is a Databricks-hosted pay-per-token endpoint: no AWS credentials, no Bedrock quota.

# COMMAND ----------

# MAGIC %run ./00_celr_odds_config

# COMMAND ----------

dbutils.widgets.text("environment", "dev", "Environment (prod/dev)")
dbutils.widgets.text("llm_endpoint", "databricks-llama-4-maverick", "Foundation Model endpoint")
dbutils.widgets.text("llm_temperature", "0.2", "LLM temperature")
dbutils.widgets.dropdown("enrich", "true", ["true", "false"], "Run LLM enrichment?")

ENV         = dbutils.widgets.get("environment")
CATALOG     = f"{ENV}_celr"                       # Unity Catalog: celr_prod / celr_dev
SILVER_BOTTLES    = f"{CATALOG}.silver.bottles"
BOURBON_CATALOG_TBL = f"{CATALOG}.gold.bourbon_catalog"
AGAVE_CATALOG_TBL = f"{CATALOG}.gold.agave_catalog"
BOURBON_ODDS_VIEW   = f"{CATALOG}.gold.bourbon_tier_odds_breakdown"
AGAVE_ODDS_VIEW   = f"{CATALOG}.gold.agave_tier_odds_breakdown"

LLM_ENDPOINT = dbutils.widgets.get("llm_endpoint").strip()
LLM_TEMP     = float(dbutils.widgets.get("llm_temperature"))
DO_ENRICH    = dbutils.widgets.get("enrich") == "true"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read the Passion Spirits catalog and lay out units
# MAGIC One SKU is one bottle a player can win. On the floor it sits as up to
# MAGIC `UNITS_PER_SKU` units (rows, each with its own `bottle_serial`), capped by the
# MAGIC SKU's stock, so a ship/store that retires one unit leaves the bottle drawable.
# MAGIC Odds are set per SKU, not per unit (`sku_cell_weights` in `00`), so extra units
# MAGIC never make a bottle more likely.
# MAGIC
# MAGIC Units are carried from the previous gold catalog by `bottle_serial`, with their
# MAGIC never-re-use flags (`ever_placed`, `app_status`, `first_placed_at`): a unit that
# MAGIC has been on the app is never handed out again, and a new unit with the next
# MAGIC `unit_no` takes its place. Units of a SKU that is no longer orderable are kept
# MAGIC only if they were placed (for the ledger), flagged `is_orderable = false` so
# MAGIC `04_replenish_floor.py` pulls them off the floor. Rarity and the one-line
# MAGIC description are carried per SKU too, so the LLM runs once per new bottle.

# COMMAND ----------

import uuid
import pandas as pd
from pyspark.sql import functions as F

# All whiskey (bourbon included) is the app's whiskey cask, whose id is still 'bourbon'
# (gold.bourbon_catalog). 'bourbon' rows are from before the loader made whiskey one group.
SPIRIT_CATEGORY = {"bourbon": "WHISKEY", "whiskey": "WHISKEY", "agave": "AGAVE"}

def unit_serial(sku, unit_no):
    """Deterministic id for unit N of a SKU (uuid, as the app's id column needs)."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"celr:passion-spirits:{sku}:unit:{unit_no}"))

silver = (spark.table(SILVER_BOTTLES)
    .where(F.col("spirit").isin(list(SPIRIT_CATEGORY)) & F.col("value").isNotNull())
    # A few liqueurs, rums and cocktails also carry a whiskey tag: their own type
    # (product_type_path) says what they are, so only real whiskey joins the cask.
    # No type path = matched by name ("bourbon"), which the loader already vetted.
    .where((F.col("spirit") != "whiskey") | F.col("product_type_path").isNull()
           | F.col("product_type_path").startswith("spirits/whiskey/"))
    .select("sku", "spirit", "name", "distillery", "description",
            F.col("value").cast("double").alias("retail_value"), "image_url",
            "inventory_quantity")
    .toPandas())
print(f"{len(silver)} orderable Passion Spirits bottles in {SILVER_BOTTLES}: "
      + ", ".join(f"{k} {v}" for k, v in silver["spirit"].value_counts().items()))

# Previous units, read before this notebook overwrites gold.
prev_cols = ["bottle_serial", "sku", "unit_no", "name", "distillery", "description", "rarity",
             "retail_value", "image_url", "category", "app_status", "ever_placed", "first_placed_at"]
prev_parts = []
for tbl in (BOURBON_CATALOG_TBL, AGAVE_CATALOG_TBL):
    if spark.catalog.tableExists(tbl) and {"sku", "unit_no"} <= set(spark.table(tbl).columns):
        prev_parts.append(spark.table(tbl).where(F.col("sku").isNotNull()).select(*prev_cols).toPandas())
prev = pd.concat(prev_parts) if prev_parts else pd.DataFrame(columns=prev_cols)
# pandas turns SQL NULL into NaN / NaT; bool(NaN) is True, so normalise to None first.
prev = prev.astype(object).where(pd.notna(prev), None)
print(f"{len(prev)} units carried from the previous gold catalog.")

_SESSION_TZ = spark.conf.get("spark.sql.session.timeZone")

def _ts(v):
    """toPandas() returns timestamps as tz-naive pandas Timestamps in the session time
    zone, and Spark Connect refuses to convert a tz-naive Timestamp back. Localise it."""
    if v is None:
        return None
    t = pd.Timestamp(v)
    if t.tzinfo is None:
        t = t.tz_localize(_SESSION_TZ)
    return t.to_pydatetime()

# Which units are live on a floor right now, read from the floor itself rather than
# trusting a stored app_status that another job may not have refreshed.
on_floor = set()
for tbl in (f"{CATALOG}.app.bourbons_weighted", f"{CATALOG}.app.agave_weighted"):
    if spark.catalog.tableExists(tbl):
        on_floor |= {r["id"] for r in spark.table(tbl).select("id").collect()}

def _used(u):
    return bool(u["ever_placed"]) or u["bottle_serial"] in on_floor

def _status(u):
    if u["bottle_serial"] in on_floor:
        return "in_app"
    return "retired" if u["ever_placed"] else "available"

units = []
prev_by_sku = {sku: g.to_dict("records") for sku, g in prev.groupby("sku")} if len(prev) else {}
for b in silver.to_dict("records"):
    old = sorted(prev_by_sku.pop(b["sku"], []), key=lambda u: u["unit_no"])
    known = next((u for u in old if u.get("rarity")), {})
    base = {
        "sku": b["sku"], "name": b["name"], "category": SPIRIT_CATEGORY[b["spirit"]],
        "retail_value": float(b["retail_value"]), "image_url": b["image_url"],
        "distillery": b["distillery"] or known.get("distillery"),
        # the short LLM sentence from an earlier run beats the store's long copy
        "description": known.get("description") or b["description"],
        "rarity": known.get("rarity"), "is_orderable": True,
    }
    qty = b["inventory_quantity"]
    want_fresh = min(UNITS_PER_SKU, max(int(qty) if pd.notna(qty) else 1, 1))
    kept = [u for u in old if _used(u)]
    live = sum(u["bottle_serial"] in on_floor for u in old)
    want_fresh = max(0, want_fresh - live)          # top up to UNITS_PER_SKU live units
    fresh = [u for u in old if not _used(u)][:want_fresh]
    next_no = max([int(u["unit_no"]) for u in old], default=0) + 1
    while len(fresh) < want_fresh:
        fresh.append({"bottle_serial": unit_serial(b["sku"], next_no), "unit_no": next_no,
                      "app_status": "available", "ever_placed": False, "first_placed_at": None})
        next_no += 1
    for u in kept + fresh:
        units.append({**base, "bottle_serial": u["bottle_serial"], "unit_no": int(u["unit_no"]),
                      "app_status": _status(u),
                      "ever_placed": bool(u["ever_placed"]), "first_placed_at": _ts(u["first_placed_at"])})

# SKUs that dropped out of the orderable catalog: keep only units that were placed.
dropped = 0
for sku, old in prev_by_sku.items():
    for u in old:
        if _used(u):
            units.append({**{k: u[k] for k in prev_cols}, "unit_no": int(u["unit_no"]),
                          "app_status": _status(u),
                          "ever_placed": bool(u["ever_placed"]), "is_orderable": False,
                          "first_placed_at": _ts(u["first_placed_at"])})
        else:
            dropped += 1
print(f"{len(units)} units ({sum(u['is_orderable'] for u in units)} orderable); "
      f"{dropped} unused units of no-longer-orderable bottles dropped.")

UNIT_SCHEMA = ("bottle_serial string, sku string, unit_no int, name string, category string, "
               "distillery string, description string, rarity string, retail_value double, "
               "image_url string, is_orderable boolean, app_status string, ever_placed boolean, "
               "first_placed_at timestamp")
_order = [c.split()[0] for c in UNIT_SCHEMA.split(", ")]
src = spark.createDataFrame([tuple(u.get(c) for c in _order) for u in units], UNIT_SCHEMA)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Assign tiers + bands
# MAGIC `primary_tier` = where the bottle sits closest to par. `eligible_tiers` = every tier whose
# MAGIC curve can host it (the replacement engine uses this to fill a gap in any tier).

# COMMAND ----------

from pyspark.sql.types import IntegerType, ArrayType, StructType, StructField, DoubleType

# Helpers from 00_celr_odds_config (primary_tier, eligible_tiers, band_index).
@F.udf(returnType=IntegerType())
def udf_primary_tier(rv):
    return primary_tier(rv)

@F.udf(returnType=ArrayType(StructType([
    StructField("tier", IntegerType()),
    StructField("multiple", DoubleType()),
    StructField("band_idx", IntegerType()),
])))
def udf_eligible(rv):
    return [(int(t), float(m), int(b)) for (t, m, b) in eligible_tiers(rv)]

@F.udf(returnType=IntegerType())
def udf_primary_band(rv):
    t = primary_tier(rv)
    return band_index(rv, t) if t is not None else None

catalog = (src
    .withColumn("primary_tier", udf_primary_tier("retail_value"))
    .withColumn("primary_band", udf_primary_band("retail_value"))
    .withColumn("eligible_tiers", udf_eligible("retail_value"))
    .withColumn("placeable", F.col("primary_tier").isNotNull()))

unplaceable = catalog.where(~F.col("placeable"))
if unplaceable.count() > 0:
    print("Bottles that fit no tier curve (review these):")
    unplaceable.select("name", "retail_value").show(truncate=False)

# Placed units stay even if they no longer fit a tier: they are the never-re-use
# ledger, and dropping one would let a later run mint its unit_no again.
catalog = catalog.where(F.col("placeable") | F.col("ever_placed")
                        | F.col("app_status").isin("in_app", "retired"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Enrich: rarity + one-sentence description (Llama 4 Maverick)
# MAGIC For each distinct bottle **missing** `rarity`, `description`, or `distillery`
# MAGIC we ask Llama 4 Maverick to fill them in. **Structured output** pins the
# MAGIC response to a JSON schema, so rarity is always one of the three enum values — no parsing
# MAGIC guesswork. This rarity is the LLM's judgment of real-world scarcity; it is independent of
# MAGIC the tier/band math (which stays purely retail-value driven).
# MAGIC
# MAGIC Runs once per SKU, not per unit. SKUs enriched on an earlier run carry their rarity
# MAGIC and description forward (step 1) and are skipped — no LLM call, no overwrite.
# MAGIC
# MAGIC Auth is automatic inside Databricks via the MLflow deployments client — no token to manage.

# COMMAND ----------

import json
import mlflow.deployments

_deploy = mlflow.deployments.get_deploy_client("databricks")

SYSTEM = (
    "You are an expert on Liquor. For the given bottle, decide its "
    "collectibility rarity and write one vivid sentence describing it.\n"
    "- rarity: exactly one of common, rare, legendary. Judge by real-world availability and "
    "secondary-market demand: widely-available shelf bottles are common; allocated or "
    "hard-to-find bottles are rare; highly sought, very limited, or iconic bottles "
    "(e.g. Pappy Van Winkle, the Buffalo Trace Antique Collection) are legendary.\n"
    "- description: exactly ONE sentence, 30 words or fewer, focused on flavor and character. "
    "No price, no marketing fluff, no unverifiable claims."
    "- distillery: What distillery is this bottle from? If unknown, say so"
)

# Structured output: rarity constrained to the enum, description free text.
RESP_FMT = {
    "type": "json_schema",
    "json_schema": {
        "name": "Liquor_enrichment",
        "schema": {
            "type": "object",
            "properties": {
                "rarity": {"type": "string", "enum": ["common", "rare", "legendary"]},
                "description": {"type": "string"},
                "distillery":{"type": "string"}
            },
            "required": ["rarity", "description", "distillery"],
        },
        "strict": True,
    },
}

def _price_rarity(rv):
    return "common" if rv < 50 else ("rare" if rv < 250 else "legendary")

def enrich(name, distillery, retail_value):
    """Return (rarity, description, distillery). Falls back to price-derived rarity + generic text on error,
    so one bad LLM call never fails the whole batch."""
    user = f"Bottle: {name}"
    if distillery:
        user += f" by {distillery}"
    user += f". Approximate retail ${int(retail_value)}."
    try:
        resp = _deploy.predict(endpoint=LLM_ENDPOINT, inputs={
            "messages": [{"role": "system", "content": SYSTEM},
                         {"role": "user", "content": user}],
            "max_tokens": 200,
            "temperature": LLM_TEMP,
            "response_format": RESP_FMT,
        })
        out = json.loads(resp["choices"][0]["message"]["content"])
        rarity = out["rarity"].strip().lower()
        if rarity not in ("common", "rare", "legendary"):
            rarity = _price_rarity(retail_value)
        return rarity, out["description"].strip(), out["distillery"].strip()
    except Exception as e:
        print(f"  ! enrich failed for {name}: {e} — using price-derived fallback")
        return _price_rarity(retail_value), None, None

# COMMAND ----------

import pandas as pd

rows = (catalog.select("sku", "name", "distillery", "retail_value", "rarity", "description")
        .dropDuplicates(["sku"]).toPandas().to_dict("records"))

def _populated(r):
    return bool(r.get("rarity")) and bool(r.get("description")) and bool(r.get("distillery"))

results = []
skipped = 0
for r in rows:
    if _populated(r):
        skipped += 1
        continue  # rarity/description/distillery carried from the last run — no LLM call
    if DO_ENRICH:
        rarity, desc, distillery = enrich(r["name"], r.get("distillery"), r["retail_value"])
    else:
        rarity, desc, distillery = r.get("rarity") or _price_rarity(r["retail_value"]), r.get("description"), r.get("distillery")
    results.append({"sku": r["sku"], "llm_rarity": rarity,
                     "llm_description": desc, "llm_distillery": distillery})
    print(f"[{rarity:9}] {r['name']}: {desc}")

print(f"enriched {len(results)} of {len(rows)} distinct SKUs ({skipped} already complete, skipped)")

enrich_df = spark.createDataFrame(pd.DataFrame(results)) if results else None

# Overlay LLM values only where they exist; coalesce keeps the carried value for
# every row that was skipped above (enrich_df has no match for it, so llm_* is null).
# Joined on sku (one bottle, every unit of it) — NOT name, which two different SKUs
# (e.g. 750ml and 1.75L) can share. The store's distillery wins over the LLM's guess.
if enrich_df is not None:
    catalog = catalog.join(enrich_df, on="sku", how="left")\
        .withColumn("rarity", F.coalesce(F.col("llm_rarity"), F.col("rarity")))\
        .withColumn("description", F.coalesce(F.col("llm_description"), F.col("description")))\
        .withColumn("distillery", F.coalesce(F.col("distillery"), F.col("llm_distillery")))\
        .drop("llm_rarity", "llm_description", "llm_distillery")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Alternative: enrich the whole table in one shot with `ai_query` (serverless only)
# MAGIC If you're on serverless compute (DBR 18.2+), you can skip the Python loop and let Databricks
# MAGIC fan the calls out in a single SQL statement. Same endpoint, same schema. Left as reference.
# MAGIC
# MAGIC ```sql
# MAGIC SELECT *,
# MAGIC   ai_query(
# MAGIC     'databricks-llama-4-maverick',
# MAGIC     CONCAT('Bottle: ', name, ' by ', distillery, '. Approximate retail $', CAST(retail_value AS INT),
# MAGIC            '. Give collectibility rarity (common/rare/legendary) and one vivid sentence.'),
# MAGIC     responseFormat => '{"type":"json_schema","json_schema":{"name":"e","schema":{"type":"object",
# MAGIC       "properties":{"rarity":{"type":"string","enum":["common","rare","legendary"]},
# MAGIC       "description":{"type":"string"}},"required":["rarity","description"]},"strict":true}}',
# MAGIC     failOnError => false
# MAGIC   ) AS enrichment
# MAGIC FROM celr_dev.silver.source_inventory;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write the Gold catalog + odds breakdown
# MAGIC `bourbon_catalog` is the curated pool the floor and replacement engine draw from. It is
# MAGIC **derived/reference data**, not operational truth. `image_url` is null — fill from the
# MAGIC retailer's product photos downstream.

# COMMAND ----------

whiskeyCatalog = catalog.filter(F.upper("category") == 'WHISKEY')
agaveCatalog = catalog.filter(F.upper("category") == 'AGAVE')

# COMMAND ----------

whiskeyCatalog.display()

# COMMAND ----------

(agaveCatalog.select(
    "bottle_serial", "name", F.col("category").alias("category"), "description", "rarity",
    F.col("retail_value").cast("double").alias("retail_value"),
    F.col("distillery"),
    "primary_tier", "primary_band", "eligible_tiers",
    "image_url", "sku", "unit_no", "is_orderable",
    F.current_timestamp().alias("cataloged_at"),
    # Carried from the previous gold catalog — see step 1. Without these the
    # overwrite below would wipe the never-re-use ledger.
    "app_status", "ever_placed", "first_placed_at",
 )
 .write.mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(AGAVE_CATALOG_TBL))

print(f"Wrote {spark.table(AGAVE_CATALOG_TBL).count()} bottles to {AGAVE_CATALOG_TBL}")
display(spark.table(AGAVE_CATALOG_TBL).select("name", "retail_value", "primary_tier", "rarity", "description"))

# COMMAND ----------

(whiskeyCatalog.select(
    "bottle_serial", "name", F.col("category").alias("category"), "description", "rarity",
    F.col("retail_value").cast("double").alias("retail_value"),
    F.col("distillery"),
    "primary_tier", "primary_band", "eligible_tiers",
    "image_url", "sku", "unit_no", "is_orderable",
    F.current_timestamp().alias("cataloged_at"),
    # Carried from the previous gold catalog — see step 1. Without these the
    # overwrite below would wipe the never-re-use ledger.
    "app_status", "ever_placed", "first_placed_at",
 )
 .write.mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(BOURBON_CATALOG_TBL))

print(f"Wrote {spark.table(BOURBON_CATALOG_TBL).count()} bottles to {BOURBON_CATALOG_TBL}")
display(spark.table(BOURBON_CATALOG_TBL).select("name", "retail_value", "primary_tier", "rarity", "description"))

# COMMAND ----------

# Odds breakdown per tier/band — the data behind "Where your $X lands".
from pyspark.sql import Row

breakdown_rows = []
for tier in SELLABLE_TIERS:
    for bi in range(len(ODDS_CURVE)):
        breakdown_rows.append(Row(
            tier=tier, pull_price=TIER_PRICE[tier], band_idx=bi,
            value_range=band_label(tier, bi),
            target_pct=float(target_prob(bi) * 100),
        ))
odds_meta = spark.createDataFrame(breakdown_rows)

placed = (whiskeyCatalog.select("primary_tier", "primary_band")
          .groupBy("primary_tier","primary_band").count()
          .withColumnRenamed("primary_tier", "tier")
          .withColumnRenamed("primary_band", "band_idx")
          .withColumnRenamed("count", "bottles_in_band"))

(odds_meta.join(placed, on=["tier", "band_idx"], how="left")
    .fillna({"bottles_in_band": 0})
    .orderBy("tier", "band_idx")
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(BOURBON_ODDS_VIEW))

display(spark.table(BOURBON_ODDS_VIEW).orderBy("tier", "band_idx"))

# COMMAND ----------

breakdown_rows = []
for tier in SELLABLE_TIERS:
    for bi in range(len(ODDS_CURVE)):
        breakdown_rows.append(Row(
            tier=tier, pull_price=TIER_PRICE[tier], band_idx=bi,
            value_range=band_label(tier, bi),
            target_pct=float(target_prob(bi) * 100),
        ))
odds_meta = spark.createDataFrame(breakdown_rows)

placed = (agaveCatalog.select("primary_tier", "primary_band")
          .groupBy("primary_tier","primary_band").count()
          .withColumnRenamed("primary_tier", "tier")
          .withColumnRenamed("primary_band", "band_idx")
          .withColumnRenamed("count", "bottles_in_band"))

(odds_meta.join(placed, on=["tier", "band_idx"], how="left")
    .fillna({"bottles_in_band": 0})
    .orderBy("tier", "band_idx")
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(AGAVE_ODDS_VIEW))

display(spark.table(AGAVE_ODDS_VIEW).orderBy("tier", "band_idx"))

# COMMAND ----------

