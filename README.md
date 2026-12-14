# databricks

All Things Celr databricks.

## Notebooks, in run order

| Notebook | What it does |
|---|---|
| `00_celr_odds_config.py` | The odds curve. `%run` by everything else. Self-tests on every run. |
| `ingestion/load_passion_spirits_inventory.py` | Pulls the Passion Spirits Store Inventory API into `bronze.passion_spirits_{whiskey,agave,wine}` (all whiskey, bourbon included, is one group; every field + `raw_json`), copies all bottle images to the app's image bucket (defaults to **dev**: `dev_celr` + dev bucket) (`images/bottles/<spirit>/<sha256>`), detects transparent/white backgrounds, and sets each bottle's `primary_image_*`. API key in secret `passion-spirits/store-inventory-key`. |
| `ingestion/build_passion_spirits_silver_gold.py` | Run right after the Passion Spirits loader. Builds `silver.bottles` (one conformed row per SKU) and `silver.bottle_price_history` (one row per price change, from the loader's append-only `bronze.passion_spirits_snapshots`), then `gold.bottle_details` / `gold.bottle_value_history`, exposed as `app.*` views for the app's `sync-bottle-history-from-databricks` hook. Value = midpoint of `price_min`/`price_max`. `bottle_id` = `uuid5("celr:passion-spirits:<sku>")`: at cutover, use it as `bottle_serial` in `01` so app ids match. |
| `01_classify_and_enrich.py` | `silver.bottles` (Passion Spirits, orderable only) → gold: lays each bottle out as up to `UNITS_PER_SKU` units, assigns tiers/bands, LLM rarity + description once per bottle. |
| `04_replenish_floor.py` | Restocks the floor after a ship / store (same Passion Spirits SKU first, then nearest value), puts bought-back bottles back, and re-weights every cell. Runs in `celr-replenish-floor` (triggered by `app.rips`) and in the daily job. |
| `05_inventory_reorder_alert.py` | Emails what to buy and what to pay. Daily. |
| `06_pull_simulation.py` | By hand, not in a job: simulates sessions of pulls per tier (live floor or the designed curve) into `gold.pull_simulation_*` for the dashboard in `dashboards/`. `dry_run=true` prints the KPIs without writing. |
| `07_margin_guard.py` | Hourly: house margin (expected from the floor, realized from `app.rips`); proposes re-weights for approval on `/admin/odds`. Never changes odds. |
| `08_apply_odds_proposal.py` | Applies house margin changes and approved re-weights: re-weights via `04`, syncs the app. Every 15 min. |
| `margin_guard_common.py` | Shared tables + floor-payout math for `07`/`08`. `%run` only. |

Retired notebooks (Kindred / Unicorn ingestion, mock generators, the from-scratch floor
builders `02`/`03`) are in `archive/`, which the
bundle does not deploy.

## Passion Spirits is the only source

The app floor is built only from the Passion Spirits catalog. Kindred, Unicorn and
the mock generators no longer feed it. Run order:

```
ingestion/load_passion_spirits_inventory.py      (dry_run=false)
ingestion/build_passion_spirits_silver_gold.py   -> silver.bottles (orderable only)
01_classify_and_enrich.py                        -> gold.*_catalog (units)
04_replenish_floor.py                            -> app.*_weighted (on every rips change, and daily)
app hook: sync-*-weighted-from-databricks (not the one-time replace: it drops image URLs)
```

**Units.** A bottle (SKU) sits on the floor as up to `UNITS_PER_SKU` (2) rows, limited
by its stock, so a ship/store that retires one row leaves the bottle drawable. Odds are
set per bottle, not per row (`sku_cell_weights` in `00`): extra units never make a
bottle more likely. Each unit has its own id, so the never-re-use ledger still works.

**Spread.** No bottle gets more than `MAX_SKU_SHARE` (3%) of a tier's draws when the
cell has enough bottles to allow it; the archived builders `02`/`03` printed, per tier, how many bottles it
draws from and the chance 10 cracks repeat a bottle. Even 60 evenly spread bottles
repeat within 10 cracks about half the time, so the app also has a rule:

**No repeats in the app.** `draw_fresh_bottle()` (Supabase) skips any bottle from the
player's last 9 cracks of that spirit. The skipped weight goes to the other bottles in
the same band, so every band keeps its odds and the margin is unchanged.

**Bottles that stop selling.** `04` pulls floor units whose bottle is no longer
orderable and replaces them like a shipped bottle (logged as `stale:<id>`), and refreshes
every unit's price, name and image from gold before re-weighting.

## The odds curve and the house margin

Odds and margin are set separately (Dec 2026), both in `00_celr_odds_config.py`:

- **Odds are fixed**: `ODDS_CURVE` is the market-standard outcomes table — 37.8 /
  38 / 18.5 / 3.5 / 1.6 / 0.5 / 0.1 over 0.5x–16x of par, i.e. 37% / 38% / 22% /
  2.2% in the source's four buckets. **24.2% win rate.** Nothing automatic changes
  it; the self-test fails if an edit moves the win rate.
- **The margin is one number**: `HOUSE_MARGIN_TARGET` (7% at launch, allowed
  3–20%). It is the newest row in `app.house_margin_targets`; set it on
  `/admin/odds` and `08` re-weights both floors and syncs the app within minutes.

How the margin moves without moving the odds: each band's total weight is its
probability, always. Inside a band, `cell_weights()` tilts weight toward cheaper or
pricier bottles until the cell averages `band_target_position()` of the way up its
band. That position is solved from the margin target — payout is linear in it:

| Margin | Draws land this far up every band | Payout |
|---|---|---|
| 3% | 78% | 0.97x |
| 7% (launch) | 65% | 0.93x |
| 10% | 55% | 0.90x |
| 15% | 39% | 0.85x |
| 20% | 22% | 0.80x |

Instant sellback pays 100% of retail, so the margin is the edge on an instant seller.

The position is a design target: a cell reaches it only if it holds bottles on both
sides of it. `04` prints each tier's real floor payout next to the design
target after every build/reweight, and `04` marks cells that can't reach their
target `HIGH` (stocked too pricey) or `LOW` (too cheap). That payout, not the band
shares, is the number to watch; `05` tells you what to buy (`band_target_value`).

History: until Dec 2026 the margin was changed by moving probability between bands
(the launch curve 7.5/62.5/24/4/1.5/0.4/0.1, 30% win rate) — see History in `00`.

## Two invariants that are easy to break

**1. Odds live in `weight`, not in row counts.** A bottle's weight is
`target_prob * WEIGHT_SCALE / n`, where `n` is how many bottles shared its cell
when the weight was written. Add or remove a floor row without recomputing that
cell and its band's probability moves. The app deletes rows continuously
(`retireBottle()`), so `04_replenish_floor.py` recomputes **every** weight on
**every** run — including runs that replace nothing.

**2. A physical bottle is shown on the app once, ever.** Enforced by the sticky
`ever_placed` / `first_placed_at` columns in gold, set by `04` the moment it places a
bottle (a bought-back bottle going back up is the one exception: it is the same
physical bottle returning, logged as `return:<rip_id>`). `app_status` is *not* sufficient on its own: it is
recomputed from live state each run, so a bottle that leaves the floor without
being ripped reads as `available` again.

Bronze carries the flags too, because `01_classify_and_enrich.py` rebuilds gold
with `mode("overwrite")` — flags that lived only in gold would be destroyed on
every enrichment run and the whole spent pool would look fresh.

## Margin guard

Keeps each tier's expected margin within ±1.5 points (`HOUSE_MARGIN_TOLERANCE`) of
`HOUSE_MARGIN_TARGET`, with a human approving every re-weight. **It never changes
the odds.**

- **Expected margin**: what the live floor pays on average, from its weights.
  Off target, `07` proposes re-weighting the floor (shipped bottles leave cells
  lopsided). If the stocked bottles can't reach the target even re-weighted, the
  proposal takes it as close as it goes, says "capped", and the alert names the
  bands to restock and in which direction.
- **Realized margin**: from `app.rips` over 24h/7d/30d. Below the band it **only
  notifies**, with a z-score saying whether luck explains it.
- **Approval**: `/admin/odds` in the app shows the proposal, an AI-written
  explanation (the model explains; every number is computed by the guard), and
  Approve/Reject. Approve starts `08`, which re-weights via `04` and POSTs the
  weighted sync hook.
- **Changing the margin**: the same page has a house margin control. Saving writes
  a row to `app.house_margin_targets` and starts `08`, which re-weights both
  spirits for the new target. `07` holds off proposing while that is pending.

### Jobs
Defined in `resources/jobs.yml` and deployed as a bundle — see "Deploying" below.

| Job | Notebook | Schedule |
|---|---|---|
| `celr-margin-guard` | `07_margin_guard.py` | hourly |
| `celr-apply-margin` | `08_apply_odds_proposal.py` | every 15 min, max 1 concurrent run, queued |
| `celr-inventory-daily` | load → silver/gold → `01` → `04` → sync hooks, `05` | daily 05:00 Chicago |

Several jobs fail on purpose when there's something to tell you, so failure emails
are the alerts (`failure_emails` in the bundle). Set the apply job's id as
`DATABRICKS_ODDS_APPLY_JOB_ID` in each app environment (dev and prod jobs have
different ids), so Approve and a margin change start it immediately.

## Deploying

`databricks.yml` is a Databricks Asset Bundle with two targets:

| | `dev` | `prod` |
|---|---|---|
| Branch | `dev` | `main` (deploy refuses any other) |
| Catalog / app | `dev_celr` / dev.thecelr.com | `prod_celr` / thecelr.com |
| Schedules | paused (development mode); job names prefixed `[dev …]` | live |
| Runs as | `celr-prod-jobs` (the CI deployer; has the same grants on `dev_celr` as on `prod_celr`) | `prod_service_principal` |

`.github/workflows/deploy-bundle.yml` deploys on every push to `dev` or `main` (setup
in its header). By hand:

```
databricks bundle validate -t dev -p celr
databricks bundle deploy   -t dev -p celr
databricks bundle run celr_apply_margin -t dev -p celr
```

Every notebook defaults to `dev_celr` and dev.thecelr.com, so running one by hand
can't touch prod; jobs pass the target's values as parameters. Hooks to the app send
`x-hook-secret` from the Databricks secret `celr-app/hooks-secret-<env>` (`app_hooks.py`).

## Scheduling

```
celr-replenish-floor   on any change to app.rips (at most once a minute)
  04_replenish_floor.py -> sync-*-weighted-from-databricks (app hook)

celr-inventory-daily   05:00 Chicago
  sync-rips-to-databricks, Passion Spirits load, silver/gold, 01
  -> 04_replenish_floor.py -> sync-*-weighted-from-databricks
  -> 05_inventory_reorder_alert.py

celr-margin-guard      hourly (07)       celr-apply-margin   every 15 min + on demand (08)
```

The app pushes every ship, store and sell decision to `app.rips` as it happens, so
`celr-replenish-floor` restocks within about a minute. It watches `rips`, not the
floor tables: `04` writes the floor, and would re-trigger itself.

`05` raises an exception when there is stock to buy, so the **job's** "on failure"
notification carries the buy list. Recipients go in the Databricks job definition,
never in source. A quiet day sends nothing.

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
`replaceWeightedFromDatabricks`), and `APP_SYNC_SLOTS = 5` in `04`.
The builders' `len(TIERS) <= APP_SYNC_SLOTS` assert is what would catch the next
one of these going out of sync if a 6th tier is ever added.

**Confirm the Stripe side separately** — `payments.functions.ts` looks up prices
by lookup key (`celr_tier_5_pack` / `celr_agave_tier_5_pack`); if those don't
exist in Stripe yet, a card-funded tier-5 checkout throws `Tier 5 price not
configured` rather than failing silently. Not something this repo can verify.

## Pull simulation

`06_pull_simulation.py` simulates pulls tier by tier and writes `gold.pull_simulation_*`;
`dashboards/` builds a Lakeview dashboard from those tables (import
`dashboards/pull_simulation.lvdash.json`, which reads `dev_celr`; for prod, regenerate it
with `python3 dashboards/build_pull_simulation_dashboard.py --catalog prod_celr`. The notes
on the Lakeview JSON format are in the generator). Dev's copy is "[dev] Pull simulation"
in celradmin's workspace folder. It is not in any job: run it by hand. The tables were dropped in Dec 2026,
so the first non-dry run recreates them.
