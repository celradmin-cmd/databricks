# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · CËLR Odds Config (shared)
# MAGIC
# MAGIC The single source of truth for the **house odds curve** and tier/price mapping.
# MAGIC `%run` this notebook from every other notebook in this folder so they all place
# MAGIC bottles into the *same* bands and assign the *same* weights.
# MAGIC
# MAGIC ## The curve
# MAGIC A bottle's band is decided by `retail_value / tier_price` — its **multiple of
# MAGIC par**. Below 1.0x the player got back less retail than they paid: that is a
# MAGIC loss. At or above 1.0x it is a win.
# MAGIC
# MAGIC **Odds and house margin are set separately (Dec 2026).**
# MAGIC
# MAGIC 1. **Odds are fixed.** `ODDS_CURVE` is the market-standard outcomes table
# MAGIC    (37 / 38 / 22 / 2.2 over the same multiples of par): 24.2% win rate. This is
# MAGIC    what players are told and it does not move when the margin moves. Nothing
# MAGIC    automatic changes it: the margin guard (`07`) re-weights, it never re-odds.
# MAGIC 2. **The house margin is one number**, `HOUSE_MARGIN_TARGET` (default 7%).
# MAGIC    Change it on `/admin/odds` (or add a row to `app.house_margin_targets`) and
# MAGIC    `08_apply_odds_proposal.py` re-weights both floors and syncs the app.
# MAGIC    Allowed range `HOUSE_MARGIN_RANGE`.
# MAGIC
# MAGIC ## How the margin moves without moving the odds
# MAGIC A band is a dollar *range*. Its probability says how often a pull lands in
# MAGIC it; which bottles inside it get drawn — the cheap end or the pricey end —
# MAGIC decides what it pays out. `cell_weights()` keeps each cell's total weight at
# MAGIC exactly its band probability and tilts weight inside the cell until the cell
# MAGIC averages `band_target_position()` of the way up its band. That position is
# MAGIC solved from `HOUSE_MARGIN_TARGET`: payout is linear in it, so
# MAGIC
# MAGIC     position = (1 − margin − Σ p·lo) / Σ p·(hi − lo)
# MAGIC
# MAGIC On this curve: 0% of the way up → 26.8% margin, 22% → 20%, 49% → 12%,
# MAGIC 65% → 7%, 100% → −3.6%. Every band uses the same position, so stock
# MAGIC should be bought around `band_target_value()` in every band.
# MAGIC
# MAGIC The position is a *design* target: a cell can only reach it if it holds
# MAGIC bottles on both sides of it. `floor_payout()` (printed by every builder) and
# MAGIC the margin guard measure what the stocked floor really pays.
# MAGIC
# MAGIC ## Where the shape comes from
# MAGIC The source table is 37 / 38 / 22 / 2.2 (0.50–0.70x / 0.70–1.00x / 1.00–1.60x /
# MAGIC 1.60x+) and sums to 99.2%; the missing 0.8% sits in the deep-loss band. Its
# MAGIC 1.00–1.60x bucket is split here at 1.25x (18.5% / 3.5%) and its 1.60x+ bucket
# MAGIC 1.6 / 0.5 / 0.1 across the three tail bands. The app's tier page merges the
# MAGIC 1.00–1.60x bands back together, so players see the source table.
# MAGIC
# MAGIC ## History
# MAGIC Launch curve (Dec 2026, before odds and margin were split):
# MAGIC 7.5/62.5/24/4/1.5/0.4/0.1 — 30% win rate, ~0.935x payout (6.5% edge), with
# MAGIC cells weighted to mid-band for losses and 20% up for wins. Margin was changed
# MAGIC by the guard moving probability between bands, i.e. by changing the odds.
# MAGIC
# MAGIC Before launch (Oct–Dec 2026): 33/42/21.5/2.5/0.8/0.15/0.05 — 25% win rate,
# MAGIC ~0.84x payout (16% house edge), margin guard band 15–20%.
# MAGIC
# MAGIC Oct 2026: 36.4/39/18.5/3.5/2/0.5/0.1 (24.6% win rate, 0.8935x on midpoints)
# MAGIC simulated at ~1.0x on the live floor — cells were drawn evenly, so floors
# MAGIC stocked toward the top of their bands paid out far above design. That is why
# MAGIC weights are set inside the cell by value.
# MAGIC
# MAGIC Before that, a curve of 29.2/30.8/31.8/5/2/0.9/0.3 ran a 40% win rate at 0.9975x
# MAGIC payout: no house edge.
# MAGIC
# MAGIC Everything below is the *only* place odds and margin are set. Change a number
# MAGIC here and every notebook follows. Re-run the self-test after any edit.

# COMMAND ----------

# Pull price for each tier (the "dollar amount you spent on the pull").
TIER_PRICE = {1: 50, 2: 100, 5: 250, 3: 500, 4: 1000}

# Tiers the app actually sells. ONLY these get placements on a floor.
#
# Tier 5 ($250) went live alongside tiers 1-4 — `celr/src/lib/tiers.ts`,
# `payments.functions.ts` and `bourbons.functions.ts` all sell it. That made the
# fifth (quinary) wide-slot column load-bearing rather than unused: a bottle
# eligible for all five tiers now genuinely needs all five placements carried
# through, in `bourbons_weighted`/`agave_weighted`, `merge_weighted_catalog`,
# `weighted_tier_catalog`, and the SELECT in `weighted-sync.server.ts`. If you
# ever need to pull a tier from sale again, remove it here first — the builders'
# `len(TIERS) <= APP_SYNC_SLOTS` assert is what would catch a slot mismatch if
# a 6th tier were added without widening the schema the same way.
SELLABLE_TIERS = (1, 2, 3, 4, 5)

# The house curve, as multiplier bands of the pull price.
# Each tuple: (lo_multiple_inclusive, hi_multiple_exclusive, target_probability).
# Bands must be contiguous, ascending, and sum to 1.0 — all asserted below.
ODDS_CURVE = [
    (0.50, 0.70, 0.3780),  # deep loss        -> $25–$35 on a $50 pull   (37% + the table's missing 0.8%)
    (0.70, 1.00, 0.3800),  # shallow loss     -> $35–$50
    # ---------------------------------------------------------------- win line
    (1.00, 1.25, 0.1850),  # the win          -> $50–$62   } the table's 22%
    (1.25, 1.60, 0.0350),  # good win         -> $62–$80   }
    (1.60, 3.00, 0.0160),  # nice win         -> $80–$150  } the table's 2.2%
    (3.00, 8.00, 0.0050),  # big win          -> $150–$400 }
    (8.00, 16.00, 0.0010), # grail            -> $400–$800 }
]

# Weights are integers so the pull selector stays simple. SCALE = the total weight
# budget a single tier's curve is divided into. With a shared ~1,000-bottle pool, a
# single (tier, band) cell can hold hundreds of real bottles at once (a bottle's
# price can make it eligible for several tiers' cells simultaneously) —
# weight_for_band() splits the band's fixed budget (target_prob * WEIGHT_SCALE)
# evenly across all of them, and with too small a scale that per-bottle share rounds
# down to 0, silently zeroing the band's odds. 1,000,000 keeps a nonzero weight (>=1)
# up to ~thousands of bottles per cell even for the 0.3% grail band — comfortably
# above anything a 1,000–4,000-row floor will ever produce.
WEIGHT_SCALE = 1_000_000

# The lowest and highest multiple the curve covers. A bottle whose retail value falls
# outside [CURVE_LO * price, CURVE_HI * price] does NOT belong in that tier.
CURVE_LO = ODDS_CURVE[0][0]    # 0.50
CURVE_HI = ODDS_CURVE[-1][1]   # 16.0

# First band index at or above par — the boundary between "lost" and "won".
# Derived, not hardcoded, so re-cutting the bands can't leave it stale.
WIN_BAND_MIN = next(i for i, (lo, _hi, _p) in enumerate(ODDS_CURVE) if lo >= 1.0)

# COMMAND ----------

# MAGIC %md ### Curve integrity — these run on every `%run` of this notebook

# COMMAND ----------

_probs = [p for (_lo, _hi, p) in ODDS_CURVE]
assert abs(sum(_probs) - 1.0) < 1e-9, f"ODDS_CURVE probabilities sum to {sum(_probs)}, not 1.0"
assert all(p > 0 for p in _probs), "every band needs a positive probability"
for _i in range(len(ODDS_CURVE) - 1):
    assert ODDS_CURVE[_i][1] == ODDS_CURVE[_i + 1][0], (
        f"band {_i} ends at {ODDS_CURVE[_i][1]} but band {_i + 1} starts at "
        f"{ODDS_CURVE[_i + 1][0]} — bands must be contiguous or bottles fall through the gap"
    )
assert any(lo == 1.0 for (lo, _hi, _p) in ODDS_CURVE), (
    "a band must start exactly at 1.0x, or the win/loss line falls mid-band and "
    "win_rate() becomes meaningless"
)
assert set(SELLABLE_TIERS) <= set(TIER_PRICE), "SELLABLE_TIERS references a tier with no price"

# COMMAND ----------

# MAGIC %md
# MAGIC ### House margin — the knob
# MAGIC `HOUSE_MARGIN_TARGET` is the newest row in `app.house_margin_targets`, or
# MAGIC `HOUSE_MARGIN_DEFAULT` while that table is empty or missing. `/admin/odds` adds
# MAGIC rows; `08_apply_odds_proposal.py` re-weights the floors for the newest one. The
# MAGIC odds above never change with it — only where inside each band the draws land.

# COMMAND ----------

HOUSE_MARGIN_DEFAULT = 0.07        # launch target (Dec 2026)
HOUSE_MARGIN_RANGE = (0.03, 0.20)  # what /admin/odds and the table may set; outside it is refused
HOUSE_MARGIN_TOLERANCE = 0.015     # the guard acts when a floor's expected margin is off target by more
# The catalog this run reads and writes (job parameter `catalog`; dev_celr by default,
# so a notebook run by hand never touches prod). Callers define the same widget.
try:
    _CONFIG_CATALOG = dbutils.widgets.get("catalog")
except Exception:
    dbutils.widgets.text("catalog", "dev_celr", "Unity Catalog (dev_celr / prod_celr)")
    _CONFIG_CATALOG = dbutils.widgets.get("catalog")
HOUSE_MARGIN_TABLE = f"{_CONFIG_CATALOG}.app.house_margin_targets"


def band_target_position(margin=None):
    """How far up every band (0 = its cheap edge, 1 = its pricey edge) the weighted
    cells must average for the floor to keep `margin` of pull revenue. Payout is
    linear in the position, so this is solved exactly, not searched."""
    m = HOUSE_MARGIN_TARGET if margin is None else margin
    floor_ev = sum(p * lo for (lo, _hi, p) in ODDS_CURVE)
    per_unit = sum(p * (hi - lo) for (lo, hi, p) in ODDS_CURVE)
    pos = (1.0 - m - floor_ev) / per_unit
    if not 0.0 <= pos <= 1.0:
        raise ValueError(
            f"a {m:.1%} house margin is out of reach of these odds: it needs draws {pos:.0%} of "
            f"the way up every band. Reachable: {1 - floor_ev - per_unit:.1%} to {1 - floor_ev:.1%}.")
    return pos


def _validate_house_margin(m):
    lo, hi = HOUSE_MARGIN_RANGE
    if not lo - 1e-9 <= m <= hi + 1e-9:
        raise ValueError(f"house margin {m:.2%} is outside the allowed {lo:.0%}–{hi:.0%}")
    band_target_position(m)   # and reachable on this curve


def _load_house_margin_target():
    """(margin, source) — the newest row in HOUSE_MARGIN_TABLE, else the default."""
    try:
        rows = spark.sql(f"SELECT target_margin, set_by, CAST(set_at AS STRING) AS set_at "
                         f"FROM {HOUSE_MARGIN_TABLE} ORDER BY set_at DESC LIMIT 1").collect()
    except Exception as e:
        if "TABLE_OR_VIEW_NOT_FOUND" in str(e):
            return HOUSE_MARGIN_DEFAULT, "default (no house_margin_targets table yet)"
        raise
    if not rows:
        return HOUSE_MARGIN_DEFAULT, "default (house_margin_targets is empty)"
    m = float(rows[0]["target_margin"])
    _validate_house_margin(m)
    return m, f"{HOUSE_MARGIN_TABLE}, set {rows[0]['set_at']} by {rows[0]['set_by']}"


_validate_house_margin(HOUSE_MARGIN_DEFAULT)
HOUSE_MARGIN_TARGET, HOUSE_MARGIN_SOURCE = _load_house_margin_target()
HOUSE_MARGIN_MIN = max(0.0, HOUSE_MARGIN_TARGET - HOUSE_MARGIN_TOLERANCE)
HOUSE_MARGIN_MAX = HOUSE_MARGIN_TARGET + HOUSE_MARGIN_TOLERANCE

# Where inside each band a weighted cell should average (0 = cheapest edge,
# 1 = priciest). One position for every band, solved from the margin target.
BAND_TARGET_POSITION = [band_target_position()] * len(ODDS_CURVE)

print(f"House margin target {HOUSE_MARGIN_TARGET:.2%} ({HOUSE_MARGIN_SOURCE}) -> cells weighted "
      f"{BAND_TARGET_POSITION[0]:.0%} of the way up their bands; guard band "
      f"{HOUSE_MARGIN_MIN:.1%}–{HOUSE_MARGIN_MAX:.1%}")

# COMMAND ----------

def band_index(retail_value, tier):
    """Return the 0-based band index for a bottle's retail value within a tier, or None
    if the bottle's value is outside the curve for that tier (too cheap or too pricey)."""
    price = TIER_PRICE.get(tier)
    if price is None or retail_value is None or price <= 0:
        return None
    m = float(retail_value) / float(price)
    for i, (lo, hi, _p) in enumerate(ODDS_CURVE):
        # inclusive low, exclusive high; final band is inclusive on the top edge
        if (lo <= m < hi) or (i == len(ODDS_CURVE) - 1 and m == hi):
            return i
    return None


def eligible_tiers(retail_value):
    """All SELLABLE tiers whose curve can host this retail value, with the multiplier
    for each. Returns list of (tier, multiple, band_index) sorted by closeness to par.

    Only sellable tiers are returned — see the SELLABLE_TIERS comment above. Because
    there are four of them, this list is never longer than the four wide slot columns
    downstream, so a placement can never be silently dropped."""
    out = []
    for tier in SELLABLE_TIERS:
        bi = band_index(retail_value, tier)
        if bi is not None:
            out.append((tier, float(retail_value) / TIER_PRICE[tier], bi))
    # closest-to-par first -> the bottle's most "natural" home tier
    out.sort(key=lambda t: abs(t[1] - 1.0))
    return out


def primary_tier(retail_value):
    """The single best home tier for a bottle: where it sits closest to par. None if it
    fits no sellable tier (retail < $25 fits nothing; retail > $16k fits nothing)."""
    et = eligible_tiers(retail_value)
    return et[0][0] if et else None


def band_label(tier, band_idx):
    """Human-readable value range for a band, e.g. '$50–$62'. Drives the UI breakdown
    and the reorder alert's 'buy bottles in this range' lines."""
    price = TIER_PRICE[tier]
    lo, hi, _ = ODDS_CURVE[band_idx]
    return f"${int(round(lo * price))}–${int(round(hi * price))}"


def band_mid_value(tier, band_idx):
    """Arithmetic midpoint retail value of a band, in dollars. Used as the 'what a
    bottle in this cell should be worth' target when sourcing replacements and when
    quoting a max buy price. An approximation: real bottles are not uniformly
    distributed inside a band, but for the narrow low bands the error is small and
    for the wide tail bands the cell needs only a handful of bottles anyway."""
    price = TIER_PRICE[tier]
    lo, hi, _ = ODDS_CURVE[band_idx]
    return (lo + hi) / 2.0 * price


def band_target_multiple(band_idx):
    """The multiple of par a cell in this band should average once weighted —
    BAND_TARGET_POSITION of the way up the band."""
    lo, hi, _p = ODDS_CURVE[band_idx]
    return lo + BAND_TARGET_POSITION[band_idx] * (hi - lo)


def band_target_value(tier, band_idx):
    """band_target_multiple in dollars for a tier: what the average bottle drawn
    from this cell should be worth. The sourcing target for the cell — buy bottles
    around here, not at the band midpoint."""
    return band_target_multiple(band_idx) * TIER_PRICE[tier]


def cell_weights(band_idx, multiples, prob=None):
    """Integer weights for the bottles in ONE (tier, band) cell, given each
    bottle's multiple of par (retail_value / tier price), in the same order.

    The weights sum to the band's budget (prob * WEIGHT_SCALE) — so the band's
    probability is exactly what the curve says, the same guarantee
    weight_for_band() gives. What changes is the split inside the cell:
    exponential tilting, w_i ~ exp(-theta * position_i), with theta found by
    bisection so the cell's weighted-average multiple lands on
    band_target_multiple(). A cell that averages above its target leans toward
    its cheaper bottles (theta > 0); one that averages below leans toward its
    pricier ones (theta < 0). Raising HOUSE_MARGIN_TARGET pulls every target
    down, lowering it pushes every target up — the band probabilities, i.e. the
    odds, are the same either way.

    If the target is beyond what the cell's bottles can reach (every bottle is
    above it, or every bottle is below it), theta tops out and the nearest
    bottles carry almost all the weight; the floor then pays out off target and
    floor_payout() / the margin guard show by how much. Every bottle keeps a
    weight of at least 1, so nothing on the floor is undrawable.

    `prob` is the band's probability for the cell's tier (target_prob()).
    Omitted, it is the ODDS_CURVE probability."""
    import math
    n = len(multiples)
    if n == 0:
        return []
    lo, hi, p = ODDS_CURVE[band_idx]
    budget = (p if prob is None else prob) * WEIGHT_SCALE
    target = band_target_multiple(band_idx)
    span = (hi - lo) or 1.0
    pos = [min(max((m - lo) / span, 0.0), 1.0) for m in multiples]

    def shares(theta):
        top = max(-theta * x for x in pos)          # subtract the max: no overflow either way
        raw = [math.exp(-theta * x - top) for x in pos]
        tot = sum(raw)
        return [r / tot for r in raw]

    def mean(theta):
        return sum(s * m for s, m in zip(shares(theta), multiples))

    # mean() falls as theta rises. +-60: exp(-60) ~ 1e-26, past it the split stops changing.
    LIMIT = 60.0
    if mean(LIMIT) >= target:
        theta = LIMIT                   # even all-in on the cheapest bottles is above target
    elif mean(-LIMIT) <= target:
        theta = -LIMIT                  # even all-in on the priciest is below target
    else:
        lo_t, hi_t = -LIMIT, LIMIT
        for _ in range(80):
            mid = (lo_t + hi_t) / 2
            if mean(mid) > target:
                lo_t = mid
            else:
                hi_t = mid
        theta = (lo_t + hi_t) / 2
    return [max(1, int(round(budget * s))) for s in shares(theta)]


def floor_payout(placements):
    """A tier's real expected payout multiple from the weights on a floor:
    sum(weight * multiple) / sum(weight), over (weight, multiple) pairs for every
    bottle placed in that tier. This — not expected_multiple() — is what a player
    actually faces; compare the two after every build."""
    tot = sum(w for w, _m in placements)
    return sum(w * m for w, m in placements) / tot if tot else None


# ---- Passion Spirits floor: many units of one bottle, spread across bottles ----
# The floor is built from the Passion Spirits catalog (silver.bottles), where one
# SKU is one bottle a player can win. A SKU can sit on the floor as several units
# (rows), so a ship/store that retires one unit doesn't take the bottle away.
UNITS_PER_SKU = 2

# No single bottle gets more than this share of a tier's draws. Without it,
# cell_weights() piles a win band's weight onto its one cheapest bottle and the
# same bottle comes up again and again. Capping pushes that weight onto the
# other bottles in the cell (the payout check after each build shows the cost).
# A cell with too few bottles to stay under the cap splits evenly instead.
MAX_SKU_SHARE = 0.03


def sku_cell_weights(band_idx, items, prob=None):
    """Integer weights for ONE (tier, band) cell whose rows are units of bottles.

    `items` is a list of (key, sku, multiple) — one per row in the cell. Weight is
    worked out per SKU (cell_weights() over one multiple per SKU, then capped at
    MAX_SKU_SHARE of the tier), and each SKU's weight is split evenly across its
    units. So a bottle stocked as 2 units is drawn exactly as often as one stocked
    as 1: copies add depth, never odds. Returns {key: weight}."""
    if not items:
        return {}
    by_sku = {}
    for key, sku, m in items:
        by_sku.setdefault(sku, {"keys": [], "m": m})["keys"].append(key)
    skus = list(by_sku)
    w = [float(x) for x in cell_weights(band_idx, [by_sku[k]["m"] for k in skus], prob)]

    cap = MAX_SKU_SHARE * WEIGHT_SCALE
    budget = sum(w)
    if cap * len(skus) >= budget:         # the cap is reachable: water-fill under it
        capped = set()
        for _ in range(len(skus)):
            over = [i for i, x in enumerate(w) if i not in capped and x > cap]
            if not over:
                break
            capped.update(over)
            spare = sum(w[i] - cap for i in over)
            for i in over:
                w[i] = cap
            free = [i for i in range(len(w)) if i not in capped]
            free_tot = sum(w[i] for i in free)
            for i in free:
                w[i] += spare * (w[i] / free_tot if free_tot else 1.0 / len(free))
    else:                                 # too few bottles to stay under the cap
        w = [budget / len(skus)] * len(skus)

    out = {}
    for sku, wt in zip(skus, w):
        keys = by_sku[sku]["keys"]
        for key in keys:
            out[key] = max(1, int(round(wt / len(keys))))
    return out


def repeat_chance(probs, pulls=10):
    """Chance that `pulls` draws from a tier include the same bottle twice, from
    each bottle's (SKU's) share of the tier's draws. Birthday-problem estimate:
    1 - exp(-C(pulls, 2) * sum(p^2)). The app also stops a player getting a bottle
    they had in their last 9 cracks; this is the spread before that rule."""
    import math
    tot = sum(probs) or 1.0
    s2 = sum((p / tot) ** 2 for p in probs)
    return 1.0 - math.exp(-pulls * (pulls - 1) / 2 * s2)


def weight_for_band(band_idx, n_bottles_in_band, tier=None, spirit=None):
    """Weight for ONE bottle so the band's total weight hits its target probability,
    split evenly across however many bottles currently sit in that band.

    band_total = target_prob * WEIGHT_SCALE ; per-bottle = band_total / n.

    This is what keeps tier odds stable no matter how many bottles fill a band. It
    also means the weights are only correct for the `n` they were computed against:
    remove a bottle from a cell without recomputing and that cell's total weight —
    and therefore its odds — drops in proportion. Any process that adds or removes
    a floor row MUST recompute the affected cells (see `04_replenish_floor.py`)."""
    if n_bottles_in_band <= 0:
        return 0
    return int(round(target_prob(band_idx, tier, spirit) * WEIGHT_SCALE / n_bottles_in_band))


def tier_probs(tier=None, spirit=None):
    """The band probabilities for one (spirit, tier). Every tier and spirit runs the
    same fixed odds — ODDS_CURVE. The arguments stay so callers needn't change if
    per-tier odds ever come back; the house margin is set by HOUSE_MARGIN_TARGET."""
    return [p for (_lo, _hi, p) in ODDS_CURVE]


def target_prob(band_idx, tier=None, spirit=None):
    return tier_probs(tier, spirit)[band_idx]

# COMMAND ----------

# MAGIC %md
# MAGIC ### How deep each cell should be stocked
# MAGIC Odds come from `weight`, not from counts, so a cell with one bottle has exactly
# MAGIC the same probability as a cell with fifty. Depth buys two other things:
# MAGIC **variety** (players in the 42% band shouldn't keep seeing the same bottle)
# MAGIC and **headroom** (a cell that empties takes its band's probability to zero and
# MAGIC silently reshapes the whole curve).
# MAGIC
# MAGIC Depth is sized by **how fast a cell empties**, not by how often it is drawn.
# MAGIC A buyback leaves the bottle on the floor, so the only thing that removes one is
# MAGIC a ship/store — `SHIP_RATE` of pulls. A cell therefore loses about
# MAGIC `pulls_per_day x band probability x SHIP_RATE` bottles a day, and it needs
# MAGIC enough to last `RESTOCK_DAYS` until the next delivery, with a hard minimum so
# MAGIC even the 0.05% grail band can't run dry and every cell has a cheap bottle for
# MAGIC `cell_weights()` to lean on. This is the single definition of "stocked" used by
# MAGIC both `04_replenish_floor.py` (what is short) and `05_inventory_reorder_alert.py`
# MAGIC (what to buy).
# MAGIC
# MAGIC The old rule (`band probability x 250` per tier) sized cells as if odds still
# MAGIC came from row counts, and asked for ~3,300 bottles to stock what a few hundred
# MAGIC cover.

# COMMAND ----------

# Expected pulls per tier per day. The one number here that is a business forecast,
# not a design choice — override it with the `pulls_per_tier_per_day` widget in
# 04/05 once real volume is known.
PULLS_PER_TIER_PER_DAY = 100

# Share of pulls that take the bottle off the floor (shipped or vaulted). The other
# 95% are bought back and the bottle stays on the floor. Low end of 5-10% (Dec 2026;
# was 0.10). If more than 5% ship, cells empty faster: raise this and re-run 05.
SHIP_RATE = 0.05

# Days of departures a cell should be able to absorb before a restock lands.
RESTOCK_DAYS = 7

# No cell ever goes below this, however rare its band: one ship can't empty it,
# and there is spread for cell_weights() to tilt toward the cheaper bottle.
MIN_BOTTLES_PER_CELL = 3

# Below this fraction of target, a cell is "low" and the reorder alert fires.
REORDER_THRESHOLD = 0.50


def target_cell_count(band_idx, pulls_per_day=None):
    """How many bottles cell (any tier, this band) should hold when fully stocked:
    RESTOCK_DAYS of expected departures, never fewer than MIN_BOTTLES_PER_CELL."""
    import math
    ppd = PULLS_PER_TIER_PER_DAY if pulls_per_day is None else pulls_per_day
    departures = ppd * target_prob(band_idx) * SHIP_RATE * RESTOCK_DAYS
    return max(MIN_BOTTLES_PER_CELL, int(math.ceil(departures)))


def max_buy_price(tier, band_idx, gross_margin):
    """The most you can pay for a bottle destined for this cell and still clear
    `gross_margin` against its retail value.

    Margin is taken against retail, not against the pull price: a bottle bought at
    $36 and placed as a $56-retail win is a 35% gross margin on retail. That is the
    number the reorder alert quotes, because it is the number you negotiate with."""
    if not 0.0 <= gross_margin < 1.0:
        raise ValueError(f"gross_margin must be in [0, 1), got {gross_margin}")
    return band_target_value(tier, band_idx) * (1.0 - gross_margin)


def is_win_band(band_idx):
    """True if a bottle in this band is worth at least what the pull cost."""
    return band_idx is not None and band_idx >= WIN_BAND_MIN


def win_rate(tier=None, spirit=None):
    """Probability that any single pull returns a bottle worth >= the pull price."""
    return sum(tier_probs(tier, spirit)[WIN_BAND_MIN:])


def expected_multiple():
    """Designed retail value returned per dollar of pull price: each band's
    probability times band_target_multiple() — where cell_weights() puts the
    cell's average, not the band midpoint.

    This is the house's payout ratio; 1 minus it is the house edge on GMV. At 1.0 the
    floor gives back exactly the pull price in retail value and the curve earns
    nothing. It is a design number: floor_payout() is what the stocked floor
    actually pays, and only matches this when every cell can reach its target."""
    return sum(p * band_target_multiple(i) for i, (_lo, _hi, p) in enumerate(ODDS_CURVE))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Self-test — asserts the odds and the margin, prints the tier-1 breakdown
# MAGIC Fails loudly if an edit to `ODDS_CURVE` moves the win rate off the source
# MAGIC table's 24%, or if the in-band weighting stops delivering the margin target.
# MAGIC Widen the tolerances here only deliberately: they are the contract, not a
# MAGIC formality.

# COMMAND ----------

TARGET_WIN_RATE = 0.242                          # the source table's 22% + 2.2%
TARGET_PAYOUT_MULTIPLE = 1.0 - HOUSE_MARGIN_TARGET   # what builders compare floor_payout() to

_wr = win_rate()
_ev = expected_multiple()

print(f"Win rate:       {_wr * 100:.1f}%   (1 win per {1 / _wr:.1f} pulls)")
print(f"Payout ratio:   {_ev:.4f}x of pull price  (house margin {(1 - _ev) * 100:.2f}%)")
print(f"In-band target: {BAND_TARGET_POSITION[0]:.1%} of the way up every band")
print(f"Win line:       band {WIN_BAND_MIN} and above ({ODDS_CURVE[WIN_BAND_MIN][0]:.2f}x+)")
print(f"Share of wins in band {WIN_BAND_MIN}: {ODDS_CURVE[WIN_BAND_MIN][2] / _wr * 100:.1f}%")
print(f"Big winners (1.6x+): {sum(p for (lo, _hi, p) in ODDS_CURVE if lo >= 1.6) * 100:.2f}%")
print(f"Grail (8x+):         {sum(p for (lo, _hi, p) in ODDS_CURVE if lo >= 8.0) * 100:.2f}%")
print("Margin -> in-band position on these odds: " + ", ".join(
    f"{m:.0%} -> {band_target_position(m):.0%}" for m in (0.03, 0.05, 0.07, 0.10, 0.15, 0.20)))

assert abs(_wr - TARGET_WIN_RATE) < 0.005, (
    f"win rate is {_wr:.3f}, target {TARGET_WIN_RATE} — ODDS_CURVE no longer matches the source table"
)
assert abs(_ev - TARGET_PAYOUT_MULTIPLE) < 1e-9, (
    f"payout ratio is {_ev:.4f}, but a {HOUSE_MARGIN_TARGET:.1%} margin needs "
    f"{TARGET_PAYOUT_MULTIPLE:.4f} — band_target_position() is out of step with expected_multiple()"
)

# cell_weights leans both ways and always keeps the band's budget.
_cell = [1.00 + 0.025 * i for i in range(11)]            # bottles spread across band 2 (1.00–1.25x)
for _f in (0.10, 0.50, 0.90):
    BAND_TARGET_POSITION[2] = _f
    _w = cell_weights(2, _cell, prob=0.185)
    _avg = sum(w * m for w, m in zip(_w, _cell)) / sum(_w)
    assert abs(sum(_w) - 0.185 * WEIGHT_SCALE) < 20, "cell_weights must keep the band budget"
    assert abs(_avg - band_target_multiple(2)) < 0.002, (
        f"cell_weights missed a {_f:.0%} in-band target: averages {_avg:.4f}x, wants {band_target_multiple(2):.4f}x")
BAND_TARGET_POSITION[2] = band_target_position()

print(f"\nTier 1 (${TIER_PRICE[1]} pull) bands:")
for _i, (_lo, _hi, _p) in enumerate(ODDS_CURVE):
    _mark = "WIN " if is_win_band(_i) else "loss"
    print(f"  band {_i} [{_mark}]: {band_label(1, _i):>10}  ->  {_p * 100:>5.1f}%   "
          f"(weight if 1 bottle: {weight_for_band(_i, 1)})")

print("\nA $300 bottle is eligible for tiers:", eligible_tiers(300))
print("Its primary (closest-to-par) tier:", primary_tier(300))

# sku_cell_weights: copies never add odds, the cap holds, the budget is kept.
_items = [("a1", "A", 1.01), ("a2", "A", 1.01)] + [(f"s{i}", f"S{i}", 1.05 + i * 0.01) for i in range(10)]
_sw = sku_cell_weights(2, _items, prob=0.215)
assert abs(sum(_sw.values()) - 0.215 * WEIGHT_SCALE) < 50, "sku_cell_weights must keep the band budget"
assert _sw["a1"] + _sw["a2"] <= MAX_SKU_SHARE * WEIGHT_SCALE + 2, "one bottle above MAX_SKU_SHARE"
assert _sw["a1"] == _sw["a2"], "units of one bottle share its weight evenly"

