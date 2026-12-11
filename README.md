# databricks

All Things Celr databricks.

## Notebooks, in run order

| Notebook | What it does |
|---|---|
| `00_celr_odds_config.py` | The odds curve. `%run` by everything else. Self-tests on every run. |
| `ingestion/load_kindred_bottles_to_bronze.py` | Loads the real Kindred bottle CSV (from a UC volume) into `bronze.kindred_bottles_raw` and merges it into `bronze.bourbon_inventory` / `agave_inventory`. Replaces the mock generators. |
| `ingestion/scrape_bottle_images.py` | Finds each Kindred bottle's photo on its brand site, saves it to the `bronze.bottle_images` volume, and records it in `bronze.bottle_image_manifest`. Fix misses via `bronze.bottle_image_overrides`. |
| `ingestion/load_passion_spirits_inventory.py` | Pulls the Passion Spirits Store Inventory API into `bronze.passion_spirits_{whiskey,agave,wine}` (all whiskey, bourbon included, is one group; every field + `raw_json`), copies all bottle images to the app's image bucket (defaults to **dev**: `dev_celr` + dev bucket) (`images/bottles/<spirit>/<sha256>`), detects transparent/white backgrounds, and sets each bottle's `primary_image_*`. API key in secret `passion-spirits/store-inventory-key`. |
| `ingestion/build_passion_spirits_silver_gold.py` | Run right after the Passion Spirits loader. Builds `silver.bottles` (one conformed row per SKU) and `silver.bottle_price_history` (one row per price change, from the loader's append-only `bronze.passion_spirits_snapshots`), then `gold.bottle_details` / `gold.bottle_value_history`, exposed as `app.*` views for the app's `sync-bottle-history-from-databricks` hook. Value = midpoint of `price_min`/`price_max`. `bottle_id` = `uuid5("celr:passion-spirits:<sku>")`: at cutover, use it as `bottle_serial` in `01` so app ids match. |
| `mock_data_generator/generate_*_bottles.py` | *(superseded by the Kindred loader)* Creates synthetic bottle inventory in bronze. |
| `01_classify_and_enrich.py` | `silver.bottles` (Passion Spirits, orderable only) → gold: lays each bottle out as up to `UNITS_PER_SKU` units, assigns tiers/bands, LLM rarity + description once per bottle. |
| `02_build_bourbon_app_floor_weighted.py` / `03_..._agave_...` | gold → `app.*_weighted`: builds a floor from scratch, weighted per bottle, and prints each tier's spread. |
| `04_sync_collection_from_unicorn.py` | Pulls the real collection; **Part 2 maintains the never-re-use ledger.** |
| `05_replenish_floor.py` | Refills the floor after shipments and reweights it. **Schedule this.** |
| `06_inventory_reorder_alert.py` | Emails what to buy and what to pay. **Schedule this.** |
| `07_pull_simulation.py` | Simulates pulls tier by tier; feeds the dashboard below. Run ad hoc. |
| `07_margin_guard.py` | Hourly: house margin (expected from the floor, realized from `app.rips`); proposes odds fixes for approval on `/admin/odds`. **Schedule this.** |
| `08_apply_odds_proposal.py` | Applies approved proposals: activates the curve, re-weights via `04`, syncs the app. **Schedule this** (every 15 min). |
| `margin_guard_common.py` | Shared tables + floor-payout math for `07`/`08`. `%run` only. |

## Passion Spirits is the only source

The app floor is built only from the Passion Spirits catalog. Kindred, Unicorn and
the mock generators no longer feed it. Run order:

```
ingestion/load_passion_spirits_inventory.py      (dry_run=false)
ingestion/build_passion_spirits_silver_gold.py   -> silver.bottles (orderable only)
01_classify_and_enrich.py                        -> gold.*_catalog (units)
02 / 03 (dry_run=false)                          -> app.*_weighted
app hook: sync-*-weighted-from-databricks (not the one-time replace: it drops image URLs)
04_replenish_floor.py                            daily, after the inventory load
```

**Units.** A bottle (SKU) sits on the floor as up to `UNITS_PER_SKU` (2) rows, limited
by its stock, so a ship/store that retires one row leaves the bottle drawable. Odds are
set per bottle, not per row (`sku_cell_weights` in `00`): extra units never make a
bottle more likely. Each unit has its own id, so the never-re-use ledger still works.

**Spread.** No bottle gets more than `MAX_SKU_SHARE` (3%) of a tier's draws when the
cell has enough bottles to allow it; `02`/`03` print, per tier, how many bottles it
draws from and the chance 10 cracks repeat a bottle. Even 60 evenly spread bottles
repeat within 10 cracks about half the time, so the app also has a rule:

**No repeats in the app.** `draw_fresh_bottle()` (Supabase) skips any bottle from the
player's last 9 cracks of that spirit. The skipped weight goes to the other bottles in
the same band, so every band keeps its odds and the margin is unchanged.

**Bottles that stop selling.** `04` pulls floor units whose bottle is no longer
orderable and replaces them like a shipped bottle (logged as `stale:<id>`), and refreshes
every unit's price, name and image from gold before re-weighting.

## The odds curve

Tuned to two targets, both asserted in `00_celr_odds_config.py`:

Launch curve (Dec 2026): the house keeps less for now to win players over.
Before launch it was ~0.84x / 16% edge / 25% win rate (see History in `00`).

- **~0.935x payout** — the house keeps ~6.5% of GMV from the curve (target
  5–8%). Instant sellback pays 100% of retail, so this is the edge on an
  instant seller.
- **30% win rate** — a bottle worth at least the pull price about every 3 pulls,
  with 80% of those wins in band 2 (1.00–1.25x par), the band immediately above
  the loss line. Big wins (1.6x+) are 2% of pulls, grails (8x+) 0.1%.

Inside each band, weight is split by value (`cell_weights()`): cheaper bottles
are drawn more often, so a cell averages `BAND_TARGET_POSITION` of the way up its
band (20% for win bands, i.e. a win is usually a bottle just over what was paid)
instead of whatever its stocked bottles happen to average. Equal splits are why
the Oct 2026 floor simulated at ~1.0x against a 0.89x design. `02`/`03`/`04`
print each tier's real floor payout next to the design target after every
build/reweight — that number, not the band shares, is the one to watch.

Band 2 is split at 1.25x specifically to make that pair possible; a single wide
1.00–1.60x win band costs ~8% more payout at the same win rate.

Edit `ODDS_CURVE` and the self-test tells you immediately if you have moved either
target. Nothing else in the repo hardcodes a probability.

## Two invariants that are easy to break

**1. Odds live in `weight`, not in row counts.** A bottle's weight is
`target_prob * WEIGHT_SCALE / n`, where `n` is how many bottles shared its cell
when the weight was written. Add or remove a floor row without recomputing that
cell and its band's probability moves. The app deletes rows continuously
(`retireBottle()`), so `05_replenish_floor.py` recomputes **every** weight on
**every** run — including runs that replace nothing.

**2. A physical bottle is shown on the app once, ever.** Enforced by the sticky
`ever_placed` / `first_placed_at` columns, written to gold *and* bronze by
`04_sync_collection_from_unicorn.py` Part 2 and set immediately by `02`/`03`/`05`
as they place bottles. `app_status` is *not* sufficient on its own: it is
recomputed from live state each run, so a bottle that leaves the floor without
being ripped reads as `available` again.

Bronze carries the flags too, because `01_classify_and_enrich.py` rebuilds gold
with `mode("overwrite")` — flags that lived only in gold would be destroyed on
every enrichment run and the whole spent pool would look fresh.

## Margin guard

Keeps the house margin inside **5–8%** of pull revenue (launch band; 15–20% before), with a human approving
every odds change.

- **Expected margin**: what the live floor pays on average, from its weights.
  Outside the band, `07` proposes a fix: re-weight the floor, then if needed shift
  up to 2 points of probability between the 0.70–1.00x and 1.00–1.25x bands. The
  guardrails (`HOUSE_MARGIN_*`, `MIN/MAX_WIN_RATE`, `MAX_DRIFT_PER_BAND`) are in `00`.
  When they stop it short, the proposal says "capped". The lasting fix is then
  cheaper bottles in the cells `04` marks `HIGH`.
- **Realized margin**: from `app.rips` over 24h/7d/30d. Below 15% it **only
  notifies**, with a z-score saying whether luck explains it. It never changes
  odds because players won.
- **Approval**: `/admin/odds` in the app shows the proposal, an AI-written
  explanation (the model explains; every number is computed by the guard), and
  Approve/Reject. Approve starts `08`, which writes the curve to
  `app.odds_curve_versions`, re-weights via `04`, and POSTs the weighted sync hook.
- **Approved curves stick**: `00` loads active rows from `app.odds_curve_versions`,
  so `02`/`03`/`04` weight with the approved curve rather than reverting it.

### Jobs to create
| Job | Notebook | Schedule | Parameters |
|---|---|---|---|
| `celr-margin-guard` | `07_margin_guard.py` | hourly | `dry_run=false`, `app_base_url` |
| `celr-apply-odds` | `08_apply_odds_proposal.py` | every 15 min, max 1 concurrent run | `dry_run=false`, `app_base_url` |

Put the recipients on each job's **on failure** notification. Both jobs fail on
purpose when there's something to tell you, like `05_inventory_reorder_alert.py`. Set the apply job's id as
`DATABRICKS_ODDS_APPLY_JOB_ID` in the app's environment, so Approve starts it
immediately instead of waiting for the next 15-minute run.

## Scheduling

```
sync-rips-to-databricks (app hook)
  └─> 05_replenish_floor.py          daily
        └─> sync-*-weighted-from-databricks (app hook)
  └─> 06_inventory_reorder_alert.py  daily, after 05
```

`06` raises an exception when there is stock to buy, so the **job's** "on failure"
notification carries the buy list. Recipients go in the Databricks job definition,
never in source. A quiet day sends nothing.

To act on the buy list, re-run a generator with
`restock_from_reorder=true, write_mode=append` — it takes its demand straight from
`gold.reorder_recommendations`. Restock refuses to run in `overwrite` mode, since
that would delete the bronze rows holding the `ever_placed` ledger.

## Tier 5

Tier 5 ($250) is sellable now — `SELLABLE_TIERS` includes it, matching
`celr/src/lib/tiers.ts`, `payments.functions.ts`, and `bourbons.functions.ts`,
which all sell it. That makes the fifth (quinary) wide slot column load-bearing:
a bottle eligible for all five tiers needs all five placements carried through,
or one of them silently loses its odds contribution on sync.

Five places had to move together for this to work, and all five are done:
`bourbons_weighted`/`agave_weighted` (new columns, migration
`20261002171026_...`), `merge_weighted_catalog`, `weighted_tier_catalog`, the
SELECT in `weighted-sync.server.ts` (both `syncWeightedFromDatabricks` and
`replaceWeightedFromDatabricks`), and `APP_SYNC_SLOTS = 5` in `02`/`03`/`05`/`07`.
The builders' `len(TIERS) <= APP_SYNC_SLOTS` assert is what would catch the next
one of these going out of sync if a 6th tier is ever added.

**Confirm the Stripe side separately** — `payments.functions.ts` looks up prices
by lookup key (`celr_tier_5_pack` / `celr_agave_tier_5_pack`); if those don't
exist in Stripe yet, a card-funded tier-5 checkout throws `Tier 5 price not
configured` rather than failing silently. Not something this repo can verify.

## Pull simulation + dashboard

`07_pull_simulation.py` plays the app for you: it draws `pulls_per_session` (100,
by default — one person's night) bottles per tier, `n_sessions` times (1,000 by
default, for statistical depth), and writes four tables:

| Table | Grain | Answers |
|---|---|---|
| `gold.pull_simulation_tier_kpi` | spirit, tier | Simulated win rate & payout vs. the config's own targets; avg/median/p90/worst losing streak; best/worst/median session net. |
| `gold.pull_simulation_streaks` | spirit, tier, losses-before-a-win | "How many pulls between wins" as a histogram — "3 losses then a win" is one row. |
| `gold.pull_simulation_sessions` | spirit, tier, session | One row per simulated 100-pull session: total spent, total won, net. |
| `gold.pull_simulation_pulls` | spirit, tier, pull # | Full pull-by-pull detail, but **only for the designated example session** — this is the concrete walkthrough, not all 1,000 sessions' worth of rows. |

Two draw modes, set by the `source` widget:
- `live_floor` (default) — draws from `app.bourbons_weighted`/`agave_weighted`
  exactly the way `draw_weighted_bottle()` does: today's real inventory, gaps and
  placeholder rows included (flagged via `is_placeholder`, not hidden).
- `theoretical` — samples `ODDS_CURVE` directly, independent of current stock. Use
  this to demo the *designed* game, or as a check when the floor is thin: on this
  setting the simulated win rate/payout should converge to `00`'s targets as
  `n_sessions` grows.

`random_seed` is blank by default, so every run draws a fresh sequence and the
numbers move a little run to run (they used to be pinned to seed 42, which made
every run against the same floor identical). The seed each run used is stored in
`pull_simulation_tier_kpi.seed` and shown on the dashboard; put it back in the
widget to replay that exact run.

### Dashboard

`dashboards/pull_simulation.lvdash.json` is a ready-to-import Lakeview dashboard
over those four tables — three pages, "Overview" (KPI table, win-rate-vs-target bar,
streak-distribution bar, session-net variance), "Profits" (the house's side:
revenue, retail value given out, payout x, house profit and margin per tier, plus how often a session
loses the house money) and "Walkthrough" (one table + one
running-total line chart per tier, pull by pull, for a single bourbon session —
literally "3 losses, then a $62 win on a $50 pull").

**Import it:** Databricks UI → **Dashboards** → **Create dashboard** → **︙** menu →
**Import dashboard file** → pick `pull_simulation.lvdash.json` → set its SQL
warehouse → open it. Re-running `07` with `dry_run=false` refreshes the tables in
place; the dashboard's cache/schedule picks up the new numbers without touching
the dashboard file again.

If you ever need to change the tier set (`SELLABLE_TIERS`/`TIER_PRICE` in `00`),
regenerate the dashboard rather than hand-editing the JSON:
`python3 databricks/dashboards/build_pull_simulation_dashboard.py` — it rebuilds
the per-tier walkthrough page to match whatever `00` currently says, then
re-import the file.

**A thing to know about the Lakeview JSON format**, confirmed by round-tripping a
dashboard through a live workspace: the `queryLines` array is concatenated by the
server with **no separator** between elements — `["...computed_at", "FROM t"]`
becomes the single invalid token `computed_atFROM t`. The generator script joins
each dataset's SQL with explicit `\n` before writing a single array element, which
the server accepts and later re-splits back into one element per line on its own.
Don't hand-edit `queryLines` in the generated file as a list of logical lines
without newlines — it will silently produce broken SQL that only fails when the
dashboard tries to run the query.

**Widget spec versions are per widget type**, and a wrong one doesn't fail the
import — it swaps that one widget for "Invalid widget definition is imported"
and carries on, so the dashboard looks mostly fine. Charts (bar, line) are `version: 3`;
counters are `version: 2`; tables are `version: 1` with the long-form column
objects the table editor exports (`type`, `displayAs`, `numberFormat`, ...) —
see `table_column` in the generator. A table at v3 fails with "spec/version must
be equal to constant"; a v3-style `format` object on a table column fails with
'unknown property "type"'. Each of these cost a round of widgets on import.

**Not deployed from here.** None of the Databricks CLI profiles on this machine
reach `prod_celr` — the one that authenticates is a different workspace (catalogs
`devramp`/`samples`/`system`, not `prod_celr`), and the other profiles need an
interactive `databricks auth login` this session can't do non-interactively. Run
`07` in the real workspace yourself (or re-auth a profile here — e.g.
`! databricks auth login --profile <name>` — and I can run it and import the
dashboard for you).
