# Databricks notebook source
# MAGIC %md
# MAGIC # Passion Spirits: bronze → silver → gold → app
# MAGIC
# MAGIC Run right after `load_passion_spirits_inventory.py` (same job, next task).
# MAGIC
# MAGIC | Layer | Table | Grain |
# MAGIC |---|---|---|
# MAGIC | bronze | `passion_spirits_{whiskey,agave,wine}` | current state, one row per SKU (the loader) |
# MAGIC | bronze | `passion_spirits_snapshots` | append-only, one row per SKU per load (the loader) |
# MAGIC | silver | `bottles` | one conformed row per SKU across all three spirits (`app.*` shows whiskey as `bourbon`, the app's id for its whiskey cask) |
# MAGIC | silver | `bottle_price_history` | one row per price change per SKU, with `valid_from` / `valid_to` |
# MAGIC | gold | `bottle_details` | what the app shows on "Bottle details" |
# MAGIC | gold | `bottle_value_history` | one point per price change: what the app charts as "Value history" |
# MAGIC | app | `bottle_details`, `bottle_value_history` | views over gold; the app's `sync-bottle-history-from-databricks` hook reads these |
# MAGIC
# MAGIC ## Value
# MAGIC `value = round((price_min + price_max) / 2, 2)`, the midpoint of the feed's price range
# MAGIC (falls back to whichever side exists). Products with no price are left out of history.
# MAGIC Only orderable bottles (`is_orderable`) reach silver.bottles and gold; the feed has no
# MAGIC price for the rest.
# MAGIC
# MAGIC ## bottle_id
# MAGIC `uuid5(NAMESPACE_URL, "celr:passion-spirits:<sku>")`. Deterministic, so it never changes
# MAGIC between runs, and a `uuid` like every other catalog id in the app. **At cutover**,
# MAGIC `01_classify_and_enrich.py` should use `silver.bottles.bottle_id` as `bottle_serial`: the
# MAGIC app's catalog id (`*_weighted.id`, `rips.bourbon_id` / `agave_id`) then *is* this id, and
# MAGIC value history joins to catalog bottles and pulled bottles with no mapping table.
# MAGIC
# MAGIC History is change-only: a bottle whose price never moved has one point. The app adds a
# MAGIC final point at `bottle_details.last_seen_at` so a steady price still draws a flat line.
# MAGIC
# MAGIC Everything is rebuilt from bronze each run (`CREATE OR REPLACE`), so it is safe to re-run.

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_celr")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("silver_schema", "silver")
dbutils.widgets.text("gold_schema", "gold")
dbutils.widgets.text("app_schema", "app")
# The identity the web app's Databricks token belongs to. It reads the app.* views
# below; in prod the job runs as a service principal that owns them, so grant it.
dbutils.widgets.text("app_reader", "")

CATALOG = dbutils.widgets.get("catalog")
BRONZE, SILVER, GOLD, APP = (f"{CATALOG}.{dbutils.widgets.get(k)}"
                             for k in ("bronze_schema", "silver_schema", "gold_schema", "app_schema"))
# whiskey = all whiskey, bourbon included. The app's id for that cask is still 'bourbon'
# (01 writes it to gold.bourbon_catalog; the app's bottle_details only takes bourbon/agave/wine),
# so the app.* views show it as 'bourbon'. bronze.passion_spirits_bourbon is from before
# whiskey was one group: it is no longer loaded, so it is not read (its rows would go stale).
SPIRITS = ("whiskey", "agave", "wine")
APP_SPIRIT_SQL = "CASE WHEN spirit = 'whiskey' THEN 'bourbon' ELSE spirit END AS spirit"
print(f"catalog={CATALOG}")

for schema in (SILVER, GOLD, APP):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# COMMAND ----------

import uuid
from pyspark.sql.types import StringType

spark.udf.register("ps_bottle_id",
                   lambda sku: str(uuid.uuid5(uuid.NAMESPACE_URL, f"celr:passion-spirits:{sku}")) if sku else None,
                   StringType())

VALUE_SQL = "round((coalesce(price_min, price_max) + coalesce(price_max, price_min)) / 2, 2)"

# COMMAND ----------

# MAGIC %md
# MAGIC ## silver.bottles

# COMMAND ----------

bronze_union = "\nUNION ALL\n".join(
    f"SELECT * FROM {BRONZE}.passion_spirits_{s}"
    for s in SPIRITS if spark.catalog.tableExists(f"{BRONZE}.passion_spirits_{s}"))
if not bronze_union:
    raise SystemExit("No bronze passion_spirits_* tables yet: run load_passion_spirits_inventory.py first.")

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.bottles
COMMENT 'Orderable Passion Spirits bottles, one conformed row per SKU (build_passion_spirits_silver_gold.py)'
AS
-- only bottles that can be ordered now: the feed nulls the price of the rest
SELECT * FROM (
SELECT
  ps_bottle_id(sku)                                        AS bottle_id,
  sku, upc, spirit, name, slug,
  brand,
  house,
  coalesce(house, brand)                                   AS distillery,
  try_element_at(split(product_type_path, '/'), -1)            AS category,
  product_type_path,
  age_years,
  CASE WHEN age_years IS NOT NULL THEN concat(age_years, ' years') END AS age_statement,
  abv,
  coalesce(proof, round(abv * 2, 1))                       AS proof,
  CAST(volume_ml AS INT)                                   AS volume_ml,
  coalesce(country, label_country)                         AS country,
  try_element_at(regions, 1)                                AS region,
  regions,
  description_text                                         AS description,
  array_distinct(concat(coalesce(release_tags, array()), coalesce(certifications, array()),
                        coalesce(ownership_tags, array())))  AS tags,
  global_rating,
  coalesce(primary_image_url, thumbnail_url)               AS image_url,
  primary_image_background,
  price_min, price_max,
  {VALUE_SQL}                                              AS value,
  inventory_quantity, is_in_stock, is_orderable,
  coalesce(is_active, true)                                AS is_active,
  first_seen_at, last_changed_at,
  pulled_at                                                AS last_seen_at,
  'passion_spirits'                                        AS source
FROM ({bronze_union})
WHERE sku IS NOT NULL
-- a SKU re-classified between runs sits in two bronze tables; keep the live, newest one
QUALIFY row_number() OVER (PARTITION BY sku ORDER BY coalesce(is_active, true) DESC, pulled_at DESC) = 1
)
WHERE is_orderable
""")
print(f"silver.bottles: {spark.table(f'{SILVER}.bottles').count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## silver.bottle_price_history
# MAGIC Collapses the snapshots to the runs where the price range actually changed.

# COMMAND ----------

if not spark.catalog.tableExists(f"{BRONZE}.passion_spirits_snapshots"):
    raise SystemExit("No bronze.passion_spirits_snapshots yet: run the loader with dry_run=false first.")

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER}.bottle_price_history
COMMENT 'Passion Spirits price per SKU, one row per change (build_passion_spirits_silver_gold.py)'
AS
WITH snap AS (
  -- one row per SKU per run; if a run somehow wrote a SKU twice, keep one
  SELECT sku, spirit, pulled_at, price_min, price_max, inventory_quantity, is_in_stock
  FROM {BRONZE}.passion_spirits_snapshots
  WHERE sku IS NOT NULL AND coalesce(price_min, price_max) IS NOT NULL
  QUALIFY row_number() OVER (PARTITION BY sku, pulled_at ORDER BY run_id) = 1
),
flagged AS (
  SELECT *,
    lag(price_min) OVER w AS prev_min,
    lag(price_max) OVER w AS prev_max,
    row_number()   OVER w AS n
  FROM snap
  WINDOW w AS (PARTITION BY sku ORDER BY pulled_at)
),
changes AS (
  SELECT * FROM flagged
  WHERE n = 1 OR NOT (prev_min <=> price_min AND prev_max <=> price_max)
)
SELECT
  ps_bottle_id(sku) AS bottle_id,
  sku, spirit, price_min, price_max,
  {VALUE_SQL}       AS value,
  inventory_quantity, is_in_stock,
  pulled_at                                               AS valid_from,
  lead(pulled_at) OVER (PARTITION BY sku ORDER BY pulled_at) AS valid_to,
  lead(pulled_at) OVER (PARTITION BY sku ORDER BY pulled_at) IS NULL AS is_current
FROM changes
""")
print(f"silver.bottle_price_history: {spark.table(f'{SILVER}.bottle_price_history').count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold + app

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.bottle_details
COMMENT 'Bottle facts for the app''s Bottle details tab (build_passion_spirits_silver_gold.py)'
AS
SELECT bottle_id, sku, spirit, name, brand, distillery, category, age_years, age_statement,
       abv, proof, volume_ml, country, region, description, tags, image_url,
       price_min, price_max, value, is_in_stock, is_active, last_seen_at, source
FROM {SILVER}.bottles
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.bottle_value_history
COMMENT 'Value history points (one per price change) for the app chart (build_passion_spirits_silver_gold.py)'
AS
-- whole seconds: the app pages on recorded_at, and the SQL API returns only milliseconds
SELECT bottle_id, sku, spirit, date_trunc('SECOND', valid_from) AS recorded_at, value, price_min, price_max,
       'passion_spirits' AS source
FROM {SILVER}.bottle_price_history
WHERE sku IN (SELECT sku FROM {SILVER}.bottles)
""")

# The app reads only {catalog}.app.*; views keep gold the single source of truth.
# unit_ids: the floor ids (`*_weighted.id`, `rips.bourbon_id` / `agave_id`) of every unit
# 01 has laid out for the SKU. Units have their own ids (uuid5 of "<sku>:unit:<n>"), so
# the app matches a pulled or floor bottle to these facts through this list. Read live
# from the gold catalogs, so a unit 01 adds after this notebook still shows up.
_unit_srcs = [t for t in (f"{GOLD}.bourbon_catalog", f"{GOLD}.agave_catalog") if spark.catalog.tableExists(t)]
_units_sql = (" UNION ALL ".join(f"SELECT sku, bottle_serial FROM {t} WHERE sku IS NOT NULL" for t in _unit_srcs)
              or "SELECT CAST(NULL AS STRING) AS sku, CAST(NULL AS STRING) AS bottle_serial WHERE false")
spark.sql(f"""
CREATE OR REPLACE VIEW {APP}.bottle_details AS
SELECT d.* EXCEPT (spirit), {APP_SPIRIT_SQL.replace("spirit", "d.spirit", 2)},
       coalesce(u.unit_ids, array()) AS unit_ids
FROM {GOLD}.bottle_details d
LEFT JOIN (SELECT sku, array_sort(collect_set(bottle_serial)) AS unit_ids
           FROM ({_units_sql}) GROUP BY sku) u USING (sku)
""")
spark.sql(f"CREATE OR REPLACE VIEW {APP}.bottle_value_history AS "
          f"SELECT * EXCEPT (spirit), {APP_SPIRIT_SQL} FROM {GOLD}.bottle_value_history")

# Every supplier image of a product, so /admin/bottle-images can offer the distributor's other
# photos when the chosen one shows a box or a badge.
if spark.catalog.tableExists(f"{BRONZE}.passion_spirits_image_manifest"):
    spark.sql(f"""
    CREATE OR REPLACE VIEW {APP}.bottle_image_gallery AS
    SELECT sku, spirit, s3_key, cdn_url, background, bottle_only, silhouette_symmetry,
           is_thumbnail, gallery_position, width, height
    FROM {BRONZE}.passion_spirits_image_manifest
    WHERE status = 'ok' AND s3_key IS NOT NULL
    """)

# The app's sync-bottle-history hook and image tools read these views with its own token.
_app_reader = dbutils.widgets.get("app_reader").strip()
if _app_reader:
    for _v in ("bottle_details", "bottle_value_history", "bottle_image_gallery"):
        if not spark.catalog.tableExists(f"{APP}.{_v}"):
            continue
        spark.sql(f"GRANT SELECT ON TABLE {APP}.{_v} TO `{_app_reader}`")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check

# COMMAND ----------

display(spark.sql(f"""
SELECT d.spirit, count(*) AS bottles, count(d.value) AS priced,
       sum(CASE WHEN h.points > 1 THEN 1 ELSE 0 END) AS with_price_changes,
       max(h.points) AS max_points
FROM {GOLD}.bottle_details d
LEFT JOIN (SELECT bottle_id, count(*) AS points FROM {GOLD}.bottle_value_history GROUP BY 1) h USING (bottle_id)
GROUP BY d.spirit ORDER BY d.spirit
"""))

dupes = spark.sql(f"SELECT bottle_id, recorded_at FROM {GOLD}.bottle_value_history "
                  f"GROUP BY ALL HAVING count(*) > 1").count()
assert dupes == 0, f"{dupes} duplicate (bottle_id, recorded_at) points: the app's primary key would reject them"
