# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # 05 · Replenish the app floor
# MAGIC
# MAGIC When a player ships a bottle home (or vaults it), the app deletes that row
# MAGIC from the floor on both sides — `retireBottle()` in
# MAGIC `celr/src/lib/bourbons.functions.ts` removes it from Supabase and fires
# MAGIC `deleteBottleFromDatabricks()` against `app.*_weighted`. Nothing puts a bottle
# MAGIC back. This notebook is what puts a bottle back.
# MAGIC
# MAGIC ## The two things a departure breaks
# MAGIC
# MAGIC **1. Depth.** The cell the bottle occupied is one bottle shallower. Enough
# MAGIC departures and a cell empties, which takes its band's probability to zero.
# MAGIC
# MAGIC **2. Odds — and this one is live today.** A bottle's `weight` is
# MAGIC `target_prob * WEIGHT_SCALE / n`, computed against the `n` bottles that were
# MAGIC in its cell *at build time*. Delete one row and the survivors keep their old
# MAGIC weight, so the cell's **total** weight falls while every other cell's stays
# MAGIC put. A band built with two bottles that loses one has its probability halved.
# MAGIC The app has been deleting rows without recomputing weights, so the live curve
# MAGIC has been drifting away from `ODDS_CURVE` with every shipment.
# MAGIC
# MAGIC So replenishment is two passes, and the second matters even on a run that
# MAGIC finds nothing to replace:
# MAGIC
# MAGIC | Pass | What it does |
# MAGIC |---|---|
# MAGIC | A · Swap | For each departed bottle, place a never-used reserve bottle of equivalent value |
# MAGIC | A2 · Return | A stored bottle the player later sold back goes back on the floor |
# MAGIC | B · Reweight | Re-file every bottle's (tier, band) slots from its current `retail_value`, then recompute `weight` for **every** cell |
# MAGIC | C · Report | List cells still below target, for `05_inventory_reorder_alert.py` |
# MAGIC
# MAGIC ## How a replacement is chosen
# MAGIC A bottle's band membership is decided entirely by `retail_value / tier_price`.
# MAGIC Two bottles of the same retail value therefore occupy the **same cells in the
# MAGIC same tiers** — swap one for the other and the floor's composition is bit-for-bit
# MAGIC unchanged. So the match is ranked:
# MAGIC
# MAGIC 0. **same** — another unit of the departed bottle's own Passion Spirits SKU,
# MAGIC    when one is in stock and never placed. The same bottle goes back up.
# MAGIC 1. **exact** — the reserve bottle's full `(tier, band)` set is identical to the
# MAGIC    departed bottle's. Zero odds distortion. Almost always available, because
# MAGIC    the set only changes when a value crosses a band edge.
# MAGIC 2. **primary** — same `(tier, band)` for the departed bottle's home tier, but
# MAGIC    it differs in some other tier. Its home cell is preserved; a secondary cell
# MAGIC    shifts by one bottle, which pass B then reweights away.
# MAGIC 3. **nearest** — closest retail value available. Used only when the reserve
# MAGIC    pool has nothing better; logged so you can see the quality degrading.
# MAGIC
# MAGIC Each reserve bottle is claimed at most once per run and marked `ever_placed`
# MAGIC the moment it is used, so it can never be handed out twice.
# MAGIC
# MAGIC ## Idempotency
# MAGIC Every replacement is written to `app.replenishment_log`, keyed on the `rip_id`
# MAGIC that caused it. A rip already in the log is never replaced again, so re-running
# MAGIC this notebook — or running it twice concurrently — cannot double-stock the
# MAGIC floor. Pass B is idempotent by construction.
# MAGIC
# MAGIC ## Where it runs
# MAGIC As `celr-replenish-floor`, which a table-update trigger starts within about a minute
# MAGIC of `app.rips` changing (the app pushes each ship / store decision there as it
# MAGIC happens), and again in `celr-inventory-daily` after the full rip catch-up. It deliberately does **not** run inline on the checkout path:
# MAGIC `decideRip` already does a wallet credit, two table writes and two emails, and
# MAGIC a warehouse round-trip there would put floor replenishment in the blast radius
# MAGIC of a user-facing request. The floor can be a few minutes stale; a failed
# MAGIC shipment decision cannot.
# MAGIC
# MAGIC After this runs, hit the app's `sync-bourbons-weighted-from-databricks` /
# MAGIC `sync-agave-weighted-from-databricks` hook to pull the new floor into Supabase.
# MAGIC
# MAGIC `dry_run=true` reports every decision without writing anything.

# COMMAND ----------

# MAGIC %run ./00_celr_odds_config

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_celr", "Unity Catalog (dev_celr / prod_celr)")
dbutils.widgets.text("gold_schema", "gold", "Gold schema")
dbutils.widgets.text("app_schema", "app", "App schema")
dbutils.widgets.dropdown("spirit", "both", ["both", "bourbon", "agave"], "Spirit to replenish")
dbutils.widgets.text("pulls_per_tier_per_day", str(PULLS_PER_TIER_PER_DAY), "Expected pulls per tier per day (sizes cell depth)")
dbutils.widgets.text("max_pool_rows", "50000", "Safety cap on rows pulled to the driver")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry run (decide + report, no writes)")

CATALOG      = dbutils.widgets.get("catalog")
GOLD         = dbutils.widgets.get("gold_schema")
APP          = dbutils.widgets.get("app_schema")
SPIRIT_ARG   = dbutils.widgets.get("spirit")
PULLS_PER_DAY = int(dbutils.widgets.get("pulls_per_tier_per_day"))
MAX_POOL     = int(dbutils.widgets.get("max_pool_rows"))
DRY_RUN      = dbutils.widgets.get("dry_run") == "true"

RIPS_TBL = f"{CATALOG}.{APP}.rips"
LOG_TBL  = f"{CATALOG}.{APP}.replenishment_log"
GAP_TBL  = f"{CATALOG}.{GOLD}.floor_gaps"   # read by 05_inventory_reorder_alert.py

SPIRITS = {
    "bourbon": {
        "gold":     f"{CATALOG}.{GOLD}.bourbon_catalog",
        "floor":    f"{CATALOG}.{APP}.bourbons_weighted",
        "rip_col":  "bourbon_id",
    },
    "agave": {
        "gold":     f"{CATALOG}.{GOLD}.agave_catalog",
        "floor":    f"{CATALOG}.{APP}.agave_weighted",
        "rip_col":  "agave_id",
    },
}
TARGETS = list(SPIRITS) if SPIRIT_ARG == "both" else [SPIRIT_ARG]

SLOT_NAMES = ["primary", "secondary", "tertiary", "quaternary", "quinary"]
APP_SYNC_SLOTS = 5   # see 02_build_bourbon_app_floor_weighted.py — all 5 tiers are sellable now
TIERS = sorted(SELLABLE_TIERS)
BANDS = list(range(len(ODDS_CURVE)))

print(f"catalog={CATALOG} spirits={TARGETS} pulls_per_tier_per_day={PULLS_PER_DAY} dry_run={DRY_RUN}")

# COMMAND ----------

# MAGIC %md ## Setup — the replenishment ledger
# MAGIC One row per replacement. `rip_id` is the idempotency key: a rip that appears
# MAGIC here has already been compensated for and is skipped on every later run.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {LOG_TBL} (
        rip_id STRING,
        spirit STRING,
        departed_bottle_id STRING,
        departed_retail_value DOUBLE,
        replacement_bottle_serial STRING,
        replacement_retail_value DOUBLE,
        match_quality STRING,
        replaced_at TIMESTAMP,
        note STRING
    ) USING DELTA
""")

# COMMAND ----------

# MAGIC %md ## Shared helpers

# COMMAND ----------

def cell_set(retail_value):
    """The full set of (tier, band) cells a bottle of this value occupies.
    This IS the bottle's identity as far as the odds curve is concerned."""
    return frozenset((t, b) for (t, _m, b) in eligible_tiers(retail_value))


def home_cell(retail_value):
    """The bottle's closest-to-par (tier, band) — its primary placement."""
    et = eligible_tiers(retail_value)
    return (et[0][0], et[0][2]) if et else None


def placement_columns(retail_value):
    """Wide slot columns for a bottle, in the same closest-to-par order the floor
    builder uses. Weights are left at 0 — pass B sets every weight on the floor
    from the real per-cell counts, so anything written here would be overwritten."""
    et = eligible_tiers(retail_value)
    assert len(et) <= APP_SYNC_SLOTS, (
        f"a ${retail_value} bottle needs {len(et)} slots but the app sync reads "
        f"{APP_SYNC_SLOTS} — check SELLABLE_TIERS"
    )
    out = {}
    for i, name in enumerate(SLOT_NAMES):
        if i < len(et):
            tier, _mult, band = et[i]
            out[f"{name}_tier"], out[f"{name}_band"], out[f"{name}_weight"] = tier, band, 0
        else:
            out[f"{name}_tier"], out[f"{name}_band"], out[f"{name}_weight"] = None, None, None
    return out


def floor_placements(floor_df):
    """Explode a wide floor into one row per (bottle, tier, band) placement."""
    parts = []
    for name in SLOT_NAMES:
        parts.append(floor_df.select(
            F.col("id"),
            F.col(f"{name}_tier").alias("tier"),
            F.col(f"{name}_band").alias("band_idx"),
        ).where(F.col(f"{name}_tier").isNotNull()))
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def census(floor_df):
    """{(tier, band): n bottles currently in that cell}."""
    rows = (floor_placements(floor_df)
            .groupBy("tier", "band_idx").count().collect())
    return {(int(r["tier"]), int(r["band_idx"])): int(r["count"]) for r in rows}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pass A · Swap in a replacement for every departed bottle
# MAGIC Runs on the driver. The reserve pool is a few thousand rows at most and the
# MAGIC "claim each bottle once" constraint is inherently sequential, so a Spark join
# MAGIC would be both slower and harder to read. `max_pool_rows` guards the assumption.

# COMMAND ----------

def pick_replacement(target_value, pool, want_sku=None):
    """Best never-used reserve bottle for a departed bottle of `target_value`.

    Another unit of the departed bottle's own Passion Spirits SKU wins outright
    (`same`): the player sees the same bottle back on the floor. Otherwise the
    ranking below picks the closest bottle by value.

    `pool` is a list of dicts, mutated: the chosen bottle is removed so it cannot
    be handed out twice within this run. Returns (bottle, match_quality) or
    (None, 'none') when the pool is empty."""
    if not pool:
        return None, "none"

    want_cells = cell_set(target_value)
    want_home = home_cell(target_value)

    def rank(candidate):
        cells = candidate["_cells"]
        if want_sku and candidate.get("sku") == want_sku:
            quality = 0                                   # same bottle (SKU)
        elif cells == want_cells:
            quality = 1                                   # exact
        elif want_home is not None and want_home in cells:
            quality = 2                                   # primary preserved
        else:
            quality = 3                                   # nearest only
        # Within a quality tier, closest retail value wins.
        return (quality, abs(candidate["retail_value"] - target_value))

    best = min(pool, key=rank)
    quality = ["same", "exact", "primary", "nearest"][rank(best)[0]]
    pool.remove(best)
    return best, quality


def load_reserve_pool(gold_table):
    """Never-placed, priced, placeable bottles — the stock this notebook can draw on.

    `ever_placed` is the sticky ledger from `sync_collection_from_unicorn.py`:
    once a bottle has been on the app it is out of the pool forever, which is the
    whole point of that column."""
    g = spark.table(gold_table)
    missing = [c for c in ("ever_placed", "app_status") if c not in g.columns]
    if missing:
        raise ValueError(
            f"{gold_table} is missing {missing}. Run sync_collection_from_unicorn.py "
            f"Part 2 first — without the ledger this notebook cannot tell a fresh bottle "
            f"from one that has already been on the app, and would re-use stock."
        )

    pool_df = (g
        .where(~F.coalesce(F.col("ever_placed"), F.lit(False)))
        .where(F.col("app_status") != "retired")
        .where(F.col("retail_value").isNotNull())
        .where(F.coalesce(F.col("is_orderable"), F.lit(True)) if "is_orderable" in g.columns else F.lit(True))
        .select("bottle_serial",
                (F.col("sku") if "sku" in g.columns else F.col("bottle_serial")).alias("sku"),
                "name", "distillery", "description", "rarity",
                F.col("retail_value").cast("double").alias("retail_value"), "image_url"))

    n = pool_df.count()
    if n > MAX_POOL:
        raise ValueError(
            f"reserve pool is {n} rows, above the max_pool_rows guard of {MAX_POOL}. "
            f"Raise the widget deliberately, or this notebook will pull all of it to the driver."
        )

    pool = [r.asDict() for r in pool_df.collect()]
    # Bottles outside the curve entirely (too cheap / too dear for any sellable
    # tier) can never be placed; drop them here rather than failing mid-loop.
    usable, unplaceable = [], 0
    for b in pool:
        cells = cell_set(b["retail_value"])
        if not cells:
            unplaceable += 1
            continue
        b["_cells"] = cells
        usable.append(b)
    if unplaceable:
        print(f"  {unplaceable} reserve bottles fit no sellable tier's curve "
              f"(retail outside ${CURVE_LO * TIER_PRICE[min(TIERS)]:.0f}"
              f"–${CURVE_HI * TIER_PRICE[max(TIERS)]:.0f}); ignored.")
    return usable


def find_departures(spirit):
    """Rips that removed a bottle from the floor and have not yet been compensated.

    'sold' is excluded on purpose: `decideRip`'s sell branch never calls
    retireBottle(), so a sold-back bottle is still physically on the floor and needs
    no replacement."""
    rip_col = SPIRITS[spirit]["rip_col"]
    gone = (spark.table(RIPS_TBL)
        .where(f"{rip_col} IS NOT NULL AND status IN ('shipped', 'stored')")
        .select(
            F.col("id").alias("rip_id"),
            F.col(rip_col).alias("departed_bottle_id"),
            F.col("bourbon_retail_value").cast("double").alias("departed_retail_value"),
            F.col("decided_at"),
        ))
    already = (spark.table(LOG_TBL)
        .where(F.col("spirit") == spirit)
        .select("rip_id").distinct())
    return (gone.join(already, "rip_id", "left_anti")
                .orderBy(F.col("decided_at").asc_nulls_last())
                .collect())

def find_returns(spirit):
    """Stored bottles the player later sold back: house stock again, so they go back
    on the floor. A sold rip counts only when an earlier run logged it as a
    departure (the bottle had been retired), the bottle is not on the floor now,
    and it has not been returned already (log key `return:<rip_id>`). A pull
    sold back without being stored never left the floor, so the on-floor check
    skips it. The returned bottle is re-added from gold at today's value; pass B
    re-weights its cells along with everything else."""
    cfg = SPIRITS[spirit]
    rip_col = cfg["rip_col"]
    log = spark.table(LOG_TBL).where(F.col("spirit") == spirit).select("rip_id")
    departed = log.where(~F.col("rip_id").startswith("return:")).distinct()
    returned = log.where(F.col("rip_id").startswith("return:")) \
                  .select(F.expr("substring(rip_id, 8)").alias("rip_id")).distinct()
    on_floor = spark.table(cfg["floor"]).select(F.col("id").alias("bottle_serial"))
    g = spark.table(cfg["gold"])
    sold = (spark.table(RIPS_TBL)
        .where(f"{rip_col} IS NOT NULL AND status = 'sold'")
        .select(F.col("id").alias("rip_id"), F.col(rip_col).alias("bottle_serial"))
        .join(departed, "rip_id", "left_semi")
        .join(returned, "rip_id", "left_anti")
        .join(on_floor, "bottle_serial", "left_anti"))
    return (sold.join(g.select("bottle_serial",
                               (F.col("sku") if "sku" in g.columns else F.lit(None).cast("string")).alias("sku"),
                               "name", "distillery", "description", "rarity",
                               F.col("retail_value").cast("double").alias("retail_value"), "image_url"),
                      "bottle_serial", "left")
                .collect())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pass A0 · Keep the floor in step with the Passion Spirits catalog
# MAGIC A floor unit whose bottle is no longer orderable can't be shipped, so it comes
# MAGIC off the floor and is replaced like a departure (log key `stale:<id>`). Every
# MAGIC other unit takes its current price, name and image from gold, so pass B re-files
# MAGIC it at today's value.

# COMMAND ----------

# Never pull more than this share of a floor as "no longer orderable" in one run.
MAX_STALE_SHARE = 0.25
CATALOG_WARNINGS = []


def sync_floor_with_catalog(spirit):
    cfg = SPIRITS[spirit]
    g = spark.table(cfg["gold"])
    if not {"sku", "is_orderable"} <= set(g.columns):
        print("  [info] gold has no Passion Spirits columns yet (run 01): floor not refreshed.")
        return []
    floor = spark.table(cfg["floor"])
    if "sku" not in floor.columns:   # floor built before the Passion Spirits cutover
        floor = floor.withColumn("sku", F.lit(None).cast("string"))
    cur = g.select(F.col("bottle_serial").alias("id"), F.col("sku").alias("_sku"),
                   F.col("name").alias("_name"), F.col("image_url").alias("_img"),
                   F.col("retail_value").alias("_rv"), "is_orderable")
    joined = floor.join(cur, "id", "left")
    stale = (joined
        .where(~F.coalesce(F.col("is_orderable"), F.lit(False)) & (F.coalesce(F.col("rarity"), F.lit("")) != "placeholder"))
        .select("id", F.col("retail_value").cast("double").alias("rv")).collect())
    stale_ids = [r["id"] for r in stale]
    floor_n = joined.count()
    # A catalog that has dropped most of the floor at once is a missing or broken
    # gold table, not Passion Spirits delisting everything overnight. Agave has no
    # Passion Spirits catalog at all (Dec 2026): without this, every agave unit read
    # as "not in gold" and the whole floor was pulled with nothing to replace it.
    if floor_n and len(stale_ids) > MAX_STALE_SHARE * floor_n:
        msg = (f"{len(stale_ids)} of {floor_n} {spirit} floor units are not orderable in "
               f"{cfg['gold']} — more than {MAX_STALE_SHARE:.0%}, so the catalog looks missing "
               f"or broken. Floor left as is (not refreshed, nothing pulled); re-weighting still runs.")
        print(f"  [WARN] {msg}")
        CATALOG_WARNINGS.append(msg)
        return []
    print(f"  {len(stale_ids)} floor units are no longer orderable (or not in gold) — pulling them.")
    already = {r["rip_id"] for r in spark.table(LOG_TBL).where(F.col("spirit") == spirit)
                                       .select("rip_id").collect()}
    deps = [{"rip_id": f"stale:{r['id']}", "departed_bottle_id": r["id"],
             "departed_retail_value": r["rv"], "decided_at": None}
            for r in stale if f"stale:{r['id']}" not in already]
    if DRY_RUN:
        return deps
    refreshed = (joined.where(~F.col("id").isin(stale_ids) if stale_ids else F.lit(True))
        .withColumn("sku", F.coalesce(F.col("_sku"), F.col("sku")))
        .withColumn("name", F.coalesce(F.col("_name"), F.col("name")))
        .withColumn("image_url", F.coalesce(F.col("_img"), F.col("image_url")))
        .withColumn("retail_value", F.coalesce(F.round(F.col("_rv")).cast("bigint"),
                                               F.col("retail_value").cast("bigint")))
        .drop("_sku", "_name", "_img", "_rv", "is_orderable"))
    refreshed.cache()
    refreshed.count()
    refreshed.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(cfg["floor"])
    refreshed.unpersist()
    return deps

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pass B · Recompute every weight on the floor
# MAGIC Not limited to the cells this run touched. Weights drift whenever the app
# MAGIC deletes a row, which happens continuously and outside this notebook, so the
# MAGIC only safe move is to recompute the whole floor from its current counts each
# MAGIC time. Cheap — a few thousand rows — and it makes the run self-healing: the
# MAGIC floor is correct after this pass regardless of what state it was in before.

# COMMAND ----------

def compute_floor_weights(floor_df, spirit):
    """{(id, slot_name): weight} for every placed slot on the floor, from
    `cell_weights()` in `00_celr_odds_config`: each cell's total is its band's
    budget, split by bottle value so cheaper bottles in the cell are drawn more.

    Computed on the driver, not in a Python UDF: a UDF on this column started a
    Python worker per task, and on the shared cluster that worker handshake timed
    out (`TimeoutError: timed out` at `out.count()`). A floor is a few thousand
    placements, so collecting them is cheap.

    A placed slot with no band, or a band outside `ODDS_CURVE`, is a real
    inconsistency, so it fails the job rather than quietly writing a NULL weight
    and taking the cell's odds to zero."""
    parts = []
    for name in SLOT_NAMES:
        parts.append(floor_df.select(
            F.col("id"), F.lit(name).alias("slot"),
            (F.coalesce(F.col("sku"), F.col("id")) if "sku" in floor_df.columns else F.col("id")).alias("sku"),
            F.col("retail_value").cast("double").alias("retail_value"),
            F.col(f"{name}_tier").alias("tier"),
            F.col(f"{name}_band").alias("band_idx"),
        ).where(F.col(f"{name}_tier").isNotNull()))
    slots = parts[0]
    for part in parts[1:]:
        slots = slots.unionByName(part)

    cells = {}
    for r in slots.collect():
        if r["band_idx"] is None or not 0 <= int(r["band_idx"]) < len(ODDS_CURVE):
            raise ValueError(
                f"floor row {r['id']} placed in tier {r['tier']} ({r['slot']}) has "
                f"band={r['band_idx']} — a placement with no valid band never matches "
                f"its cell and loses its odds")
        key = (int(r["tier"]), int(r["band_idx"]))
        cells.setdefault(key, []).append(r)

    # Per bottle (SKU), split across its units — see sku_cell_weights in 00.
    weights = {}
    for (tier, band), rows in cells.items():
        items = [((r["id"], r["slot"]), r["sku"], (r["retail_value"] or 0.0) / TIER_PRICE[tier])
                 for r in rows]
        weights.update(sku_cell_weights(band, items, prob=target_prob(band, tier, spirit)))
    return weights


def reband_floor(floor_df):
    """Re-derive every real bottle's slot columns from its CURRENT retail_value.

    Band membership is decided entirely by retail_value / tier_price, but the slots
    are only computed when a bottle is placed. When a retail value changes later
    (catalog re-pricing flows through the sync), the bottle kept its old slots — a
    $140 bottle still filed in a $100–$125 band, drawn at that band's odds. The Oct
    2026 floor had cells averaging above their own band's ceiling (a 1.00–1.25x
    cell at 1.40x) for exactly this reason, and those strays held the payout up no
    matter how the weights were split. Re-filing every run makes it self-healing.

    Placeholder rows are left alone: their value is a stand-in for one specific
    gap cell, and re-filing it would spread the placeholder into other tiers.
    Returns (rebanded_df, n_rows_changed, n_rows_unplaceable)."""
    slot_cols = [f"{n}_{k}" for n in SLOT_NAMES for k in ("tier", "band", "weight")]
    rows = floor_df.select("id", "rarity", F.col("retail_value").cast("double").alias("retail_value"),
                           *[f"{n}_{k}" for n in SLOT_NAMES for k in ("tier", "band")]).collect()
    new_slots, changed, unplaceable = [], 0, 0
    for r in rows:
        if (r["rarity"] or "") == "placeholder" or r["retail_value"] is None:
            new_slots.append((r["id"], *[r[c] if not c.endswith("_weight") else None
                                        for c in slot_cols], False))
            continue
        cols = placement_columns(r["retail_value"])
        moved = any((cols[f"{n}_tier"], cols[f"{n}_band"]) != (r[f"{n}_tier"], r[f"{n}_band"])
                    for n in SLOT_NAMES)
        changed += moved
        unplaceable += cols["primary_tier"] is None
        new_slots.append((r["id"], *[cols[c] for c in slot_cols], moved))
    schema = "id string, " + ", ".join(
        f"_{c} int" for c in slot_cols) + ", _moved boolean"
    fresh = spark.createDataFrame(new_slots, schema)
    out = floor_df.join(fresh, "id", "left")
    for c in slot_cols:
        out = out.withColumn(c, F.col(f"_{c}")).drop(f"_{c}")
    return out.drop("_moved"), changed, unplaceable


def reweight_floor(floor_table, spirit):
    """Re-file every bottle from its current retail value (`reband_floor`), then
    rewrite every `*_weight` so each cell's total weight equals
    `target_prob * WEIGHT_SCALE` again, split inside the cell by `cell_weights()`.
    Returns the verification report."""
    floor, n_moved, n_unplaceable = reband_floor(spark.table(floor_table))
    print(f"  Re-filed {n_moved} bottles whose retail value no longer matched their "
          f"tier/band slots.")
    if n_unplaceable:
        print(f"  !! {n_unplaceable} bottles' retail value now fits no sellable tier — they stay "
              f"on the table but can't be drawn. Pull them from the floor.")
    weights = compute_floor_weights(floor, spirit)

    out = floor
    for name in SLOT_NAMES:
        w = spark.createDataFrame(
            [(i, wt) for (i, slot), wt in weights.items() if slot == name],
            f"id string, _{name}_w int")
        out = (out.join(w, "id", "left")
                  .withColumn(f"{name}_weight",
                              F.when(F.col(f"{name}_tier").isNull(), F.lit(None).cast("int"))
                               .otherwise(F.col(f"_{name}_w")))
                  .drop(f"_{name}_w"))

    if DRY_RUN:
        print(f"  DRY RUN: would reweight {out.count()} rows in {floor_table}.")
        return verify(out, spirit)

    # Materialize before overwriting the table we are reading from.
    out.cache()
    out.count()
    out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(floor_table)
    out.unpersist()
    print(f"  Reweighted {spark.table(floor_table).count()} rows in {floor_table}.")
    return verify(spark.table(floor_table), spirit)


def verify(floor_df, spirit):
    """Actual vs. target probability per (tier, band), from the weights on the floor.

    Carries `weight` as well as the cell, which `floor_placements` does not, so it
    builds its own union rather than reusing it."""
    parts = []
    for name in SLOT_NAMES:
        parts.append(floor_df.select(
            F.col(f"{name}_tier").alias("tier"),
            F.col(f"{name}_band").alias("band_idx"),
            F.col(f"{name}_weight").alias("weight"),
            F.col("retail_value").cast("double").alias("retail_value"),
        ).where(F.col(f"{name}_tier").isNotNull()))
    slots = parts[0]
    for p in parts[1:]:
        slots = slots.unionByName(p)

    # The payout a player actually faces per tier: weight x value over the whole
    # tier. Band shares can all read OK while this is far off, if cells are
    # stocked high in their bands — that is how a 0.89x design ran at ~1.0x.
    payout_by_tier, payout_by_cell = {}, {}
    for r in slots.collect():
        t, b = int(r["tier"]), int(r["band_idx"])
        wm = (int(r["weight"] or 0), (r["retail_value"] or 0.0) / TIER_PRICE[t])
        payout_by_tier.setdefault(t, []).append(wm)
        payout_by_cell.setdefault((t, b), []).append(wm)

    band_totals = {(int(r["tier"]), int(r["band_idx"])): (int(r["w"] or 0), int(r["n"]))
                   for r in slots.groupBy("tier", "band_idx")
                                 .agg(F.sum("weight").alias("w"), F.count(F.lit(1)).alias("n"))
                                 .collect()}
    ok = True
    for t in TIERS:
        tier_total = sum(w for (tt, _b), (w, _n) in band_totals.items() if tt == t)
        payout = floor_payout(payout_by_tier.get(t, []))
        payout_txt = f"{payout:.3f}x" if payout is not None else "n/a"
        payout_flag = ("OK" if payout is not None
                       and abs(payout - TARGET_PAYOUT_MULTIPLE) <= HOUSE_MARGIN_TOLERANCE else "!!")
        if payout_flag == "!!":
            ok = False
        print(f"\n  Tier {t} (${TIER_PRICE[t]}) — total weight {tier_total}, "
              f"floor payout {payout_txt} vs design {TARGET_PAYOUT_MULTIPLE:.3f}x {payout_flag}")
        for b in BANDS:
            w, n = band_totals.get((t, b), (0, 0))
            pct = (w / tier_total * 100) if tier_total else 0.0
            tgt = target_prob(b, t, spirit) * 100
            flag = "OK" if abs(pct - tgt) < 0.05 else "!!"
            if flag == "!!":
                ok = False
            want = target_cell_count(b, PULLS_PER_DAY)
            depth = "" if n >= want else f"  SHORT {want - n}"
            # The cell's weighted-average multiple vs. where cell_weights() aims it.
            # "HIGH" = even the cheapest bottles here sit above the band target, so
            # weighting can't bring it down — this cell is lifting the payout. "LOW" =
            # even the priciest sit below it — this cell is holding the payout down.
            # Fix by stocking in-band bottles on the other side (band_target_value).
            avg = floor_payout(payout_by_cell.get((t, b), []))
            tgt_m = band_target_multiple(b)
            avg_flag = "  HIGH" if avg is not None and avg > tgt_m + 0.02 else (
                       "  LOW " if avg is not None and avg < tgt_m - 0.02 else "      ")
            avg_txt = (f"avg {avg:5.2f}x / aim {tgt_m:5.2f}x" + avg_flag) if avg is not None else " " * 30
            print(f"    band{b}: target {tgt:5.2f}%  actual {pct:5.2f}%  {avg_txt}  "
                  f"({n:>3} bottles / want {want:>3}){depth} {flag}")
    print("\n  Curve and payout match ODDS_CURVE." if ok else
          "\n  !! Curve or payout does NOT match ODDS_CURVE / the margin target — a payout off "
          "design means HIGH or LOW cells can't reach their band targets (buy toward "
          "band_target_value); "
          "investigate before the next sync.")
    return band_totals

# COMMAND ----------

# MAGIC %md ## Run

# COMMAND ----------

import datetime

LOG_SCHEMA = ("rip_id string, spirit string, departed_bottle_id string, "
              "departed_retail_value double, replacement_bottle_serial string, "
              "replacement_retail_value double, match_quality string, "
              "replaced_at timestamp, note string")

FLOOR_BASE_COLS = ["id", "sku", "name", "distillery", "description", "rarity",
                   "retail_value", "image_url", "created_at"]

all_gaps = []

for spirit in TARGETS:
    cfg = SPIRITS[spirit]
    print(f"\n{'=' * 72}\n{spirit.upper()}\n{'=' * 72}")

    floor_before = spark.table(cfg["floor"])
    print(f"Floor: {floor_before.count()} bottles on {cfg['floor']}")

    pool = load_reserve_pool(cfg["gold"])
    print(f"Reserve pool: {len(pool)} never-placed bottles.")

    departures = find_departures(spirit)
    print(f"Departures needing replacement: {len(departures)}")

    # Bottles Passion Spirits stopped selling come off the floor, and are replaced
    # like a shipped bottle. Prices, names and images are refreshed from gold.
    departures += sync_floor_with_catalog(spirit)

    # ---- Pass A ---------------------------------------------------------------
    new_rows, log_rows = [], []
    quality_counts = {"same": 0, "exact": 0, "primary": 0, "nearest": 0, "none": 0}
    # Departed floor ids are gold bottle_serials; their SKU lets pass A put the
    # same Passion Spirits bottle back when another unit is in stock.
    dep_ids = [d["departed_bottle_id"] for d in departures if d["departed_bottle_id"]]
    g_cols = spark.table(cfg["gold"]).columns
    dep_sku = ({r["bottle_serial"]: r["sku"] for r in spark.table(cfg["gold"])
                .where(F.col("bottle_serial").isin(dep_ids)).select("bottle_serial", "sku").collect()}
               if dep_ids and "sku" in g_cols else {})
    now = datetime.datetime.now()

    for dep in departures:
        value = dep["departed_retail_value"]
        if value is None:
            # No recorded value means no band, so no like-for-like target. Leave it
            # for the gap-fill report rather than guessing and distorting a cell.
            log_rows.append((dep["rip_id"], spirit, dep["departed_bottle_id"], None,
                             None, None, "none", now,
                             "departed bottle had no retail_value on the rip; "
                             "not replaced — covered by the gap report instead"))
            quality_counts["none"] += 1
            continue

        pick, quality = pick_replacement(float(value), pool, dep_sku.get(dep["departed_bottle_id"]))
        quality_counts[quality] += 1
        if pick is None:
            log_rows.append((dep["rip_id"], spirit, dep["departed_bottle_id"], float(value),
                             None, None, "none", now,
                             "reserve pool exhausted — buy more stock"))
            continue

        row = {
            "id": pick["bottle_serial"],
            "sku": pick["sku"],
            "name": pick["name"],
            "distillery": pick["distillery"],
            "description": pick["description"],
            "rarity": pick["rarity"],
            "retail_value": int(round(pick["retail_value"])),
            "image_url": pick["image_url"],
            "created_at": now,
        }
        row.update(placement_columns(pick["retail_value"]))
        new_rows.append(row)
        log_rows.append((dep["rip_id"], spirit, dep["departed_bottle_id"], float(value),
                         pick["bottle_serial"], float(pick["retail_value"]), quality, now, None))

    print("Match quality: " + ", ".join(f"{k}={v}" for k, v in quality_counts.items() if v))
    if quality_counts["nearest"]:
        print(f"  [warn] {quality_counts['nearest']} replacements were value-nearest only — "
              f"the reserve pool no longer covers the bands being drawn from. "
              f"Pass C below says what to buy.")
    if quality_counts["none"]:
        print(f"  [warn] {quality_counts['none']} departures could NOT be replaced. "
              f"The floor is shrinking.")

    # ---- Pass A2 · bought-back bottles go back on the floor ------------------
    for r in find_returns(spirit):
        if r["retail_value"] is None or not cell_set(r["retail_value"]):
            log_rows.append((f"return:{r['rip_id']}", spirit, r["bottle_serial"], None, None, None,
                             "returned", now, "bought back, but gold has no placeable value for it — "
                             "not re-added; check gold"))
            continue
        row = {"id": r["bottle_serial"], "sku": r["sku"], "name": r["name"],
               "distillery": r["distillery"], "description": r["description"],
               "rarity": r["rarity"], "retail_value": int(round(r["retail_value"])),
               "image_url": r["image_url"], "created_at": now}
        row.update(placement_columns(r["retail_value"]))
        new_rows.append(row)
        log_rows.append((f"return:{r['rip_id']}", spirit, r["bottle_serial"], float(r["retail_value"]),
                         r["bottle_serial"], float(r["retail_value"]), "returned", now,
                         "stored bottle sold back — re-added to the floor"))
        print(f"  Returned to the floor (bought back): {r['name']} (${r['retail_value']:,.0f})")

    # ---- Write pass A ---------------------------------------------------------
    if new_rows and not DRY_RUN:
        slot_cols = [f"{n}_{s}" for n in SLOT_NAMES for s in ("tier", "band", "weight")]
        ordered = FLOOR_BASE_COLS + slot_cols
        add_df = spark.createDataFrame(
            [tuple(r.get(c) for c in ordered) for r in new_rows],
            ", ".join(
                [f"{c} string" for c in ("id", "sku", "name", "distillery", "description", "rarity")]
                + ["retail_value bigint", "image_url string", "created_at timestamp"]
                + [f"{c} int" for c in slot_cols]
            ),
        )
        add_df.write.mode("append").option("mergeSchema", "true").saveAsTable(cfg["floor"])
        print(f"Appended {len(new_rows)} replacement bottles to {cfg['floor']}.")

        # Spend them in the ledger in the same run. If this fails the bottles are on
        # a floor but still look fresh in gold, which is the one state that lets a
        # later run place them a second time — so it is loud, not swallowed.
        serials = spark.createDataFrame([(r["id"],) for r in new_rows], "bottle_serial string")
        (DeltaTable.forName(spark, cfg["gold"]).alias("t")
            .merge(serials.alias("s"), "t.bottle_serial = s.bottle_serial")
            .whenMatchedUpdate(set={
                "app_status": "'in_app'",
                "ever_placed": "true",
                "first_placed_at": "COALESCE(t.first_placed_at, current_timestamp())",
            })
            .execute())
        print(f"Marked {len(new_rows)} bottles as in_app / ever_placed in {cfg['gold']}.")
    elif new_rows:
        print(f"DRY RUN: would append {len(new_rows)} bottles to {cfg['floor']} "
              f"and mark them spent in {cfg['gold']}.")
        for r in new_rows[:5]:
            print(f"    {r['retail_value']:>6}  {r['name'][:48]:<48} "
                  f"-> tier {r['primary_tier']} band {r['primary_band']}")

    if log_rows and not DRY_RUN:
        (spark.createDataFrame(log_rows, LOG_SCHEMA)
             .write.mode("append").saveAsTable(LOG_TBL))
        print(f"Logged {len(log_rows)} replacement decisions to {LOG_TBL}.")

    # ---- Pass B ---------------------------------------------------------------
    print(f"\nReweighting {cfg['floor']} against the curve in force (base or approved):")
    band_totals = reweight_floor(cfg["floor"], spirit)

    # ---- Pass C ---------------------------------------------------------------
    # What the floor is still short of, cell by cell. This is the buy list.
    for t in TIERS:
        for b in BANDS:
            _w, n = band_totals.get((t, b), (0, 0))
            want = target_cell_count(b, PULLS_PER_DAY)
            if n < want:
                all_gaps.append((
                    spirit, t, TIER_PRICE[t], b, band_label(t, b),
                    float(band_target_value(t, b)), n, want, want - n,
                    float(target_prob(b, t, spirit)), now,
                ))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish the gap table
# MAGIC `05_inventory_reorder_alert.py` reads this rather than recomputing it, so the
# MAGIC numbers in the reorder email are exactly the numbers this run acted on.

# COMMAND ----------

GAP_SCHEMA = ("spirit string, tier int, pull_price int, band_idx int, value_range string, "
              "target_retail_value double, bottles_on_floor int, target_bottles int, "
              "shortfall int, band_probability double, computed_at timestamp")

if DRY_RUN:
    print(f"DRY RUN: {len(all_gaps)} short cells; {GAP_TBL} not written.")
    for g in sorted(all_gaps, key=lambda r: -r[8])[:15]:
        print(f"  {g[0]:<8} tier {g[1]} band{g[3]} {g[4]:>14}  "
              f"on floor {g[6]:>3} / want {g[7]:>3}  short {g[8]}")
else:
    (spark.createDataFrame(all_gaps, GAP_SCHEMA)
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GAP_TBL))
    print(f"Wrote {len(all_gaps)} short cells to {GAP_TBL}.")

print("\nNext: call the app's sync-bourbons-weighted-from-databricks / "
      "sync-agave-weighted-from-databricks hook to pull this floor into Supabase.")

for _w in CATALOG_WARNINGS:
    print(f"\n[WARN] {_w}")
