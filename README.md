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
| `07_margin_guard.py` | Hourly: house margin (expected from the floor, realized from `app.rips`); proposes re-weights for approval on `/admin/odds`. Never changes odds. |
| `08_apply_odds_proposal.py` | Applies house margin changes and approved re-weights: re-weights via `04`, syncs the app. Every 15 min. |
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
sides of it. `02`/`03`/`04` print each tier's real floor payout next to the design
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
| Runs as | the deployer | `prod_service_principal` |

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
