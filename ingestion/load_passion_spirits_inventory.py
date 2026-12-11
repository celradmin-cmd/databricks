# Databricks notebook source
# MAGIC %md
# MAGIC # Load Passion Spirits inventory to bronze
# MAGIC
# MAGIC Pulls the whole store catalog from the Passion Spirits **Store Inventory API**
# MAGIC (`GET /api/products/external/store-inventory`, docs:
# MAGIC https://platform-ps-files.s3.us-east-2.amazonaws.com/docs/API/inventory.html), splits it
# MAGIC into three bronze tables, and copies every bottle image into the app's image bucket.
# MAGIC
# MAGIC | Table | What |
# MAGIC |---|---|
# MAGIC | `bronze.passion_spirits_bourbon` | one row per SKU in a bourbon category |
# MAGIC | `bronze.passion_spirits_agave` | one row per SKU in a tequila / mezcal / agave category |
# MAGIC | `bronze.passion_spirits_wine` | one row per SKU in a wine category |
# MAGIC | `bronze.passion_spirits_whiskey` | one row per SKU in any other whiskey category (scotch, single malt, …; not moonshine). For sizing only: nothing downstream reads it |
# MAGIC | `bronze.passion_spirits_categories` | every category seen, with product counts and which table it feeds |
# MAGIC | `bronze.passion_spirits_image_manifest` | one row per product image: S3 key, size, detected background |
# MAGIC
# MAGIC ## Why the whole catalog, not `?category=`
# MAGIC The API has no category list, and `category=<id>` skips products assigned only to a
# MAGIC subcategory. So every page is pulled and each product is classified from the category
# MAGIC slugs embedded in it (`spirits/whiskey/bourbon`, `…/tequila…`, `wine/…`). Check
# MAGIC `passion_spirits_categories` after the first run: rows with `feeds = null` were not
# MAGIC matched, so adjust `AGAVE_WORDS` / `WINE_ROOTS` below if a category is missing.
# MAGIC Products with **no** product-type category (empty, or white-label only) fall back to
# MAGIC keywords in the name / image alt text / description; `classified_by` says which was used.
# MAGIC
# MAGIC ## What is kept
# MAGIC Every field the API returns, flattened, **plus `raw_json`** (the product exactly as
# MAGIC received) so anything not flattened today can be parsed later without re-pulling.
# MAGIC Also parsed from the description and categories: ABV, proof, volume, age statement,
# MAGIC country, region, brand, house, certifications and recommendation tags.
# MAGIC
# MAGIC Bronze keeps **every** product, in stock or not: `is_in_stock` / `is_orderable` say
# MAGIC whether it is available now, so a bottle that sells out is updated rather than lost.
# MAGIC Products that drop out of the feed are kept with `is_active = false`.
# MAGIC
# MAGIC Each run also appends one row per SKU to `passion_spirits_snapshots` (price, stock,
# MAGIC content hash). The product tables hold only the current price; the snapshots are the
# MAGIC price history that `build_passion_spirits_silver_gold.py` turns into value history.
# MAGIC
# MAGIC ## Images
# MAGIC Every image (thumbnail, lifestyle, gallery) is downloaded once and stored under the
# MAGIC app's content-addressed path `images/bottles/<spirit>/<sha256>.<ext>`, served by
# MAGIC CloudFront at `<cdn_base>/images/…`. Each image's background is measured from its
# MAGIC border pixels: `transparent`, `white` or `photo`. The bottle's `primary_image_*` is the
# MAGIC best cutout: transparent first (usually the thumbnail), then white, then the
# MAGIC thumbnail as-is. A cutout counts only if its silhouette is just the bottle (`bottle_only`):
# MAGIC some thumbnails are transparent but carry a promo badge or celebrity inset (e.g. Heaven's
# MAGIC Door 10), so a clean gallery cutout wins over them. (Sample check 2026-12-04: the thumbnail was a transparent PNG in every
# MAGIC product; the last gallery image is a cutout for some products but a lifestyle photo
# MAGIC for others, so position alone is not trusted.)
# MAGIC
# MAGIC ## Environments
# MAGIC Defaults point at **dev**: `dev_celr`, `celr-dev-web-bottle-images-652816804147`,
# MAGIC `https://dev.thecelr.com`. For prod set `catalog=prod_celr`,
# MAGIC `bucket=celr-prod-web-bottle-images-652816804147`, `cdn_base=https://thecelr.com`.
# MAGIC
# MAGIC ## Secrets / access
# MAGIC - API key: Databricks secret `secret_scope` / `secret_key` (sent as `Authorization: Bearer`).
# MAGIC - S3: Unity Catalog **service credential** `aws_service_credential` (`celr-dev-images` /
# MAGIC   `celr-prod-images`), backed by the IAM role in `celer-infra/frontend/databricks.tf`, which can
# MAGIC   read/write `images/bottles/*` only. Works on serverless. Fallbacks: `aws_secret_scope` with
# MAGIC   `aws_access_key_id` / `aws_secret_access_key`, or a cluster instance profile.

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_celr", "Unity Catalog (dev_celr first; prod_celr once verified)")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze schema")
dbutils.widgets.text("api_base_url", "https://api.passionspirits.com", "API base URL")
dbutils.widgets.text("secret_scope", "passion-spirits", "Secret scope holding the API key")
dbutils.widgets.text("secret_key", "store-inventory-key", "Secret key name of the API key")
dbutils.widgets.text("max_pages", "0", "Stop after N pages (0 = all; for testing)")
dbutils.widgets.dropdown("whiskey_scope", "bourbon", ["bourbon", "all_whiskey"],
                         "Bourbon table: bourbon categories only, or every whiskey")
dbutils.widgets.text("bucket", "celr-dev-web-bottle-images-652816804147", "Image S3 bucket (prod: celr-prod-web-bottle-images-652816804147)")
dbutils.widgets.text("cdn_base", "https://dev.thecelr.com", "Public base URL that serves /images/* (prod: https://thecelr.com)")
dbutils.widgets.text("aws_region", "us-east-1", "AWS region of the bucket")
dbutils.widgets.text("aws_service_credential", "celr-dev-images", "UC service credential for the bucket (prod: celr-prod-images)")
dbutils.widgets.text("aws_secret_scope", "", "Fallback: secret scope with AWS keys (used only if no service credential)")
dbutils.widgets.text("image_workers", "8", "Parallel image downloads")
dbutils.widgets.dropdown("download_images", "true", ["true", "false"], "Download images to S3?")
dbutils.widgets.dropdown("overwrite_images", "false", ["true", "false"], "Re-download images already in the manifest?")
dbutils.widgets.dropdown("dry_run", "true", ["true", "false"], "Dry run (pull + classify only, no writes)")

CATALOG        = dbutils.widgets.get("catalog")
BRONZE         = dbutils.widgets.get("bronze_schema")
API_BASE       = dbutils.widgets.get("api_base_url").rstrip("/")
SECRET_SCOPE   = dbutils.widgets.get("secret_scope")
SECRET_KEY     = dbutils.widgets.get("secret_key")
MAX_PAGES      = int(dbutils.widgets.get("max_pages") or 0)
WHISKEY_SCOPE  = dbutils.widgets.get("whiskey_scope")
BUCKET         = dbutils.widgets.get("bucket").strip()
CDN_BASE       = dbutils.widgets.get("cdn_base").rstrip("/")
REGION         = dbutils.widgets.get("aws_region")
AWS_CREDENTIAL = dbutils.widgets.get("aws_service_credential").strip()
AWS_SCOPE      = dbutils.widgets.get("aws_secret_scope").strip()
IMAGE_WORKERS  = int(dbutils.widgets.get("image_workers"))
DOWNLOAD_IMGS  = dbutils.widgets.get("download_images") == "true"
OVERWRITE_IMGS = dbutils.widgets.get("overwrite_images") == "true"
DRY_RUN        = dbutils.widgets.get("dry_run") == "true"

T = lambda name: f"{CATALOG}.{BRONZE}.passion_spirits_{name}"
# `whiskey` holds non-bourbon whiskey (scotch, single malt, rye, ...) for sizing only:
# build_passion_spirits_silver_gold.py doesn't read it, so it never reaches the app.
SPIRIT_TABLES  = {s: T(s) for s in ("bourbon", "agave", "wine", "whiskey")}
CATEGORY_TABLE = T("categories")
MANIFEST_TABLE = T("image_manifest")
ENDPOINT       = f"{API_BASE}/api/products/external/store-inventory"

print(f"endpoint={ENDPOINT}\ntables={list(SPIRIT_TABLES.values())}\nbucket={BUCKET} cdn={CDN_BASE}\n"
      f"whiskey_scope={WHISKEY_SCOPE} max_pages={MAX_PAGES or 'all'} download_images={DOWNLOAD_IMGS} "
      f"dry_run={DRY_RUN}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parsing and classification (pure Python)

# COMMAND ----------

# --- helpers start ---
import hashlib, html, json, re

AGAVE_WORDS = {"tequila", "mezcal", "agave", "sotol", "raicilla", "bacanora"}
WINE_ROOTS  = {"wine", "wines"}
SPIRIT_PRIORITY = ("agave", "bourbon", "wine", "whiskey")  # if a product matches several
WHISKEY_EXCLUDE = {"moonshine"}  # whiskey subcategories not loaded at all


def _segments(slug):
    return [s for s in (slug or "").lower().strip("/").split("/") if s]


def classify(categories, whiskey_scope="bourbon"):
    """Return (spirit or None, all spirits matched) from a product's categories."""
    hits = set()
    for c in categories or []:
        segs = _segments(c.get("slug"))
        name = (c.get("name") or "").strip().lower()
        if not segs and not name:
            continue
        path = "/".join(segs)
        if path == "spirits/whiskey/bourbon" or path.startswith("spirits/whiskey/bourbon/"):
            hits.add("bourbon")
        elif (segs[:2] == ["spirits", "whiskey"] and len(segs) > 2
              and not any(x in WHISKEY_EXCLUDE for x in segs[2:])):
            hits.add("bourbon" if whiskey_scope == "all_whiskey" else "whiskey")
        if any(any(w in s for w in AGAVE_WORDS) for s in segs) or name in AGAVE_WORDS:
            hits.add("agave")
        if (segs and segs[0] in WINE_ROOTS) or name in WINE_ROOTS:
            hits.add("wine")
    spirit = next((s for s in SPIRIT_PRIORITY if s in hits), None)
    return spirit, sorted(hits)


_NAME_RULES = (("agave", re.compile(r"\b(tequila|mezcal|agave|sotol|raicilla|bacanora)\b", re.I)),
               ("bourbon", re.compile(r"\bbourbon\b", re.I)),
               ("wine", re.compile(r"\b(wine|cabernet|merlot|pinot|chardonnay|sauvignon|zinfandel|syrah|"
                                   r"malbec|riesling|champagne|prosecco|ros[ée]|bordeaux|burgundy|rioja)\b", re.I)))


def classify_by_text(*texts):
    """Fallback for products with no product-type category (empty or white-label only)."""
    blob = " ".join(t for t in texts if t)
    return next((s for s, rx in _NAME_RULES if rx.search(blob)), None)


def html_to_text(desc):
    if not desc:
        return None
    t = re.sub(r"(?i)<br\s*/?>|</li>|</p>|</h\d>", "\n", desc)
    t = re.sub(r"<[^>]+>", "", t)
    t = html.unescape(t).replace("\xa0", " ")
    lines = [re.sub(r"[ \t]+", " ", l).strip() for l in t.splitlines()]
    return "\n".join(l for l in lines if l) or None


_FOOTER = re.compile(
    r"([^\W\d_][^|<>\n\d]{1,60}?)\s*\|\s*([\d.]+)\s*%\s*ABV\s*\|\s*([\d.,]+)\s*(ml|mL|ML|cl|CL|l|L|oz)\b"
    r"(?:\s*\|\s*([A-Za-z][A-Za-z .&'-]{1,40}))?")


def _num(x):
    try:
        return float(str(x).replace(",", ""))
    except (TypeError, ValueError):
        return None


_AGE = (re.compile(r"\b(\d{1,2})[\s-]*(?:year|yr)s?[\s-]*old\b", re.I),
        re.compile(r"\baged\s+(\d{1,2})\s+years?\b", re.I),
        re.compile(r"\bage\s*[-:]\s*(\d{1,2})\s+years?\b", re.I),
        re.compile(r"\b(\d{1,2})[\s-]*years?\s+(?:aged|straight|bourbon|whiskey|reposado|a[ñn]ejo)\b", re.I))


def age_from(*texts):
    for t in texts:
        for rx in _AGE:
            m = rx.search(t or "")
            if m:
                return int(m.group(1))
    return None


def parse_description(text):
    """Pull structured facts out of the description text (best effort, all nullable)."""
    out = {"label_spirit_type": None, "abv": None, "proof": None, "volume_ml": None,
           "label_country": None, "age_years": None}
    if not text:
        return out
    m = None
    for m in _FOOTER.finditer(text):
        pass  # keep the last footer line, which is the spec line ("Bourbon Whiskey | 46.5% ABV | 700ml | USA")
    if m:
        out["label_spirit_type"] = m.group(1).strip()
        out["abv"] = _num(m.group(2))
        vol, unit = _num(m.group(3)), m.group(4).lower()
        if vol is not None:
            out["volume_ml"] = vol * {"ml": 1, "cl": 10, "l": 1000, "oz": 29.5735}[unit]
        out["label_country"] = (m.group(5) or "").strip() or None
    if out["abv"] is None:
        a = re.search(r"([\d.]+)\s*%\s*(?:ABV|alc)", text, re.I)
        out["abv"] = _num(a.group(1)) if a else None
    p = re.search(r"([\d.]+)\s*proof\b", text, re.I) or re.search(r"\bproof\s*[:\-]?\s*([\d.]+)", text, re.I)
    out["proof"] = _num(p.group(1)) if p else (round(out["abv"] * 2, 2) if out["abv"] else None)
    out["age_years"] = age_from(text)
    return out


def _under(categories, prefix):
    """Names of categories strictly below a slug prefix, e.g. explore/region/<x>."""
    p = prefix.strip("/") + "/"
    return sorted({(c.get("name") or "").strip() for c in categories or []
                   if (c.get("slug") or "").startswith(p) and (c.get("name") or "").strip()})


def flatten_product(p, whiskey_scope="bourbon"):
    cats = [{"id": c.get("id"), "name": c.get("name"), "slug": c.get("slug")} for c in p.get("categories") or []]
    spirit, matched = classify(cats, whiskey_scope)
    imgs = p.get("images") or {}
    thumb, life = imgs.get("thumbnail") or {}, imgs.get("lifestyle") or {}
    has_type_cat = any((c["slug"] or "").split("/")[0] in ("spirits", "wine", "wines") for c in cats)
    classified_by = "category" if spirit else None
    if spirit is None and not has_type_cat:
        spirit = classify_by_text(p.get("name"), thumb.get("alternativeText"), life.get("alternativeText"),
                                  html_to_text(p.get("description")))
        classified_by = "text" if spirit else None
    gallery = [{"position": i, "url": g.get("url"), "alt_text": g.get("alternativeText")}
               for i, g in enumerate(imgs.get("gallery") or []) if g.get("url")]
    price, inv = p.get("priceRange") or {}, p.get("inventory") or {}
    qty = inv.get("quantity")
    desc_text = html_to_text(p.get("description"))
    facts = parse_description(desc_text)
    facts["age_years"] = age_from(p.get("name")) or facts["age_years"]
    type_paths = sorted({c["slug"] for c in cats if (c["slug"] or "").split("/")[0] in ("spirits", "wine", "wines")},
                        key=lambda s: (-s.count("/"), s))
    raw = json.dumps(p, sort_keys=True, ensure_ascii=False)
    return spirit, {
        "sku": p.get("sku"), "upc": p.get("upc"), "name": p.get("name"), "slug": p.get("slug"),
        "description_html": p.get("description"), "description_text": desc_text,
        "global_rating": _num(p.get("globalRating")),
        "price_min": _num(price.get("min")), "price_max": _num(price.get("max")),
        "inventory_quantity": int(qty) if qty is not None else None,
        "allow_out_of_stock": inv.get("allowOutOfStock"),
        "is_in_stock": bool(qty and qty > 0),
        "is_orderable": price.get("min") is not None and (bool(qty and qty > 0) or bool(inv.get("allowOutOfStock"))),
        "product_type_path": type_paths[0] if type_paths else None,
        "matched_spirits": matched, "classified_by": classified_by,
        **facts,
        "brand": (_under(cats, "explore/shop-by-brand") or [None])[0],
        "house": (_under(cats, "explore/shop-by-house") or [None])[0],
        "country": (_under(cats, "explore/country-of-origin") or [None])[0],
        "regions": _under(cats, "explore/region"),
        "abv_band": (_under(cats, "explore/abv") or [None])[0],
        "certifications": _under(cats, "explore/certification"),
        "ownership_tags": _under(cats, "explore/ownership"),
        "release_tags": _under(cats, "explore/releases"),
        "recommendation_tags": _under(cats, "recommendations"),
        "categories": cats,
        "category_slugs": sorted({c["slug"] for c in cats if c["slug"]}),
        "thumbnail_url": thumb.get("url"), "thumbnail_alt": thumb.get("alternativeText"),
        "lifestyle_url": life.get("url"), "lifestyle_alt": life.get("alternativeText"),
        "gallery": gallery, "gallery_count": len(gallery),
        "raw_json": raw, "content_hash": hashlib.sha256(raw.encode()).hexdigest(),
    }


def image_entries(row):
    """Every distinct image URL of a flattened product, with its role(s)."""
    by_url = {}
    for g in row["gallery"]:
        by_url.setdefault(g["url"], {"source_url": g["url"], "alt_text": g["alt_text"],
                                     "gallery_position": g["position"]})
    for role in ("thumbnail", "lifestyle"):
        u = row.get(f"{role}_url")
        if u:
            by_url.setdefault(u, {"source_url": u, "alt_text": row.get(f"{role}_alt"), "gallery_position": None})
    last = row["gallery"][-1]["url"] if row["gallery"] else None
    for u, e in by_url.items():
        e.update(is_thumbnail=(u == row.get("thumbnail_url")), is_lifestyle=(u == row.get("lifestyle_url")),
                 is_last_in_gallery=(u == last))
    return list(by_url.values())


def pick_primary(images):
    """Best cutout of one product: just-the-bottle transparent > just-the-bottle white > a cutout
    with something else in it (badge, inset photo, second bottle) > the thumbnail as-is."""
    ok = [i for i in images if i.get("status") == "ok"]
    def rank(i):
        bg = {"transparent": 0, "white": 1}.get(i.get("background"), 2)
        if bg < 2 and i.get("bottle_only") is False:
            bg += 2   # still a cutout, but only if no clean one exists
        # Within a class: thumbnail first, then (per supplier convention) the last gallery image.
        return (bg, not i.get("is_thumbnail"), not i.get("is_last_in_gallery"), i.get("gallery_position") or 0)
    ok.sort(key=rank)
    if ok and (ok[0].get("background") in ("transparent", "white") or ok[0].get("is_thumbnail")):
        return ok[0]
    return next((i for i in ok if i.get("is_thumbnail")), ok[0] if ok else None)
# --- helpers end ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Pull every page

# COMMAND ----------

import time, uuid, requests
from datetime import datetime, timezone

API_KEY = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)
RUN_ID = str(uuid.uuid4())
PULLED_AT = datetime.now(timezone.utc)
session = requests.Session()
session.headers.update({"Authorization": f"Bearer {API_KEY}", "Accept": "application/json",
                        "User-Agent": "celr-inventory-loader/1.0"})


def get_page(page, attempts=5):
    for n in range(1, attempts + 1):
        r = session.get(ENDPOINT, params={"page": page, "pageSize": 100}, timeout=60)
        if r.status_code in (401, 403):
            raise SystemExit(f"API refused the key ({r.status_code}): {r.text[:300]} — check "
                             f"secret {SECRET_SCOPE}/{SECRET_KEY}.")
        if r.status_code == 200:
            body = r.json()
            if body.get("success") is False:
                raise RuntimeError(f"API error on page {page}: {body.get('error')}")
            return body
        if n == attempts:
            r.raise_for_status()
        time.sleep(min(30, 2 ** n))  # 500s and other transient errors: back off and retry


products, page, page_count, total = [], 1, None, None
while True:
    body = get_page(page)
    pg = body.get("pagination") or {}
    page_count, total = pg.get("pageCount") or 0, pg.get("total")
    products.extend(body.get("products") or [])
    print(f"page {page}/{page_count}: {len(body.get('products') or [])} products")
    if page >= page_count or (MAX_PAGES and page >= MAX_PAGES):
        break
    page += 1

PULL_COMPLETE = not MAX_PAGES or page >= page_count
seen = {}
for p in products:  # order is stable without sort; keep the first occurrence of a SKU
    if p.get("sku"):
        seen.setdefault(p["sku"], p)
print(f"\npulled {len(products)} rows, {len(seen)} unique SKUs (API total={total}); complete={PULL_COMPLETE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Classify into bourbon / agave / wine

# COMMAND ----------

from collections import Counter, defaultdict

rows = {s: [] for s in SPIRIT_TABLES}
unclassified = 0
cat_counts, cat_info, cat_feeds = Counter(), {}, defaultdict(Counter)
for p in seen.values():
    spirit, row = flatten_product(p, WHISKEY_SCOPE)
    for c in row["categories"]:
        cat_counts[c["id"]] += 1
        cat_info[c["id"]] = c
        if spirit:
            cat_feeds[c["id"]][spirit] += 1
    if spirit is None:
        unclassified += 1
        continue
    row.update(spirit=spirit, pulled_at=PULLED_AT, last_seen_run=RUN_ID)
    rows[spirit].append(row)

for s, r in rows.items():
    print(f"{s:8} {len(r):6} products   in stock: {sum(x['is_in_stock'] for x in r):6}   "
          f"orderable: {sum(x['is_orderable'] for x in r):6}")
print(f"{'other':8} {unclassified:6} products (not wine/bourbon/agave — not loaded)")

categories = [{
    "category_id": cid, "name": cat_info[cid]["name"], "slug": cat_info[cid]["slug"],
    "product_count": n,
    "feeds": ",".join(sorted(cat_feeds[cid])) or None,
    "spirit_type_root": (cat_info[cid]["slug"] or "").split("/")[0] in ("spirits", "wine", "wines"),
    "pulled_at": PULLED_AT,
} for cid, n in cat_counts.items()]
print("\nProduct-type categories that fed nothing (check these if a wine/agave category is missing):")
for c in sorted(categories, key=lambda c: -c["product_count"]):
    if c["spirit_type_root"] and not c["feeds"]:
        print(f"  {c['product_count']:5}  {c['slug']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write the bronze tables (MERGE by SKU)

# COMMAND ----------

from pyspark.sql import types as Tt

CAT_STRUCT = Tt.StructType([Tt.StructField("id", Tt.LongType()), Tt.StructField("name", Tt.StringType()),
                            Tt.StructField("slug", Tt.StringType())])
GAL_STRUCT = Tt.StructType([Tt.StructField("position", Tt.IntegerType()), Tt.StructField("url", Tt.StringType()),
                            Tt.StructField("alt_text", Tt.StringType())])
S, D, L, B, TS = Tt.StringType(), Tt.DoubleType(), Tt.LongType(), Tt.BooleanType(), Tt.TimestampType()
ARR_S = Tt.ArrayType(S)
PRODUCT_SCHEMA = Tt.StructType([Tt.StructField(n, t) for n, t in [
    ("sku", S), ("upc", S), ("name", S), ("slug", S), ("spirit", S),
    ("description_html", S), ("description_text", S), ("global_rating", D),
    ("price_min", D), ("price_max", D), ("inventory_quantity", L), ("allow_out_of_stock", B),
    ("is_in_stock", B), ("is_orderable", B), ("product_type_path", S), ("matched_spirits", ARR_S), ("classified_by", S),
    ("label_spirit_type", S), ("abv", D), ("proof", D), ("volume_ml", D), ("label_country", S), ("age_years", L),
    ("brand", S), ("house", S), ("country", S), ("regions", ARR_S), ("abv_band", S), ("certifications", ARR_S),
    ("ownership_tags", ARR_S), ("release_tags", ARR_S), ("recommendation_tags", ARR_S),
    ("categories", Tt.ArrayType(CAT_STRUCT)), ("category_slugs", ARR_S),
    ("thumbnail_url", S), ("thumbnail_alt", S), ("lifestyle_url", S), ("lifestyle_alt", S),
    ("gallery", Tt.ArrayType(GAL_STRUCT)), ("gallery_count", L),
    ("raw_json", S), ("content_hash", S), ("pulled_at", TS), ("last_seen_run", S),
]])
SNAPSHOT_TABLE = T("snapshots")
SNAPSHOT_SCHEMA = Tt.StructType([Tt.StructField(n, t) for n, t in [
    ("run_id", S), ("pulled_at", TS), ("sku", S), ("spirit", S), ("price_min", D), ("price_max", D),
    ("inventory_quantity", L), ("is_in_stock", B), ("is_orderable", B), ("content_hash", S),
]])
EXTRA_COLS = """first_seen_at TIMESTAMP, last_changed_at TIMESTAMP, is_active BOOLEAN,
  primary_image_url STRING, primary_image_s3_key STRING, primary_image_source_url STRING,
  primary_image_background STRING, primary_image_updated_at TIMESTAMP"""


def ensure_product_table(table):
    cols = ",\n  ".join(f"{f.name} {f.dataType.simpleString()}" for f in PRODUCT_SCHEMA.fields)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} (\n  {cols},\n  {EXTRA_COLS}\n) USING DELTA "
              f"COMMENT 'Passion Spirits Store Inventory API, one row per SKU (load_passion_spirits_inventory.py)'")


def merge_products(table, data):
    ensure_product_table(table)
    df = spark.createDataFrame(data, PRODUCT_SCHEMA) if data else spark.createDataFrame([], PRODUCT_SCHEMA)
    df.createOrReplaceTempView("ps_incoming")
    names = [f.name for f in PRODUCT_SCHEMA.fields]
    set_cols = ",\n      ".join(f"t.{n} = s.{n}" for n in names if n != "sku")
    spark.sql(f"""
      MERGE INTO {table} t USING ps_incoming s ON t.sku = s.sku
      WHEN MATCHED THEN UPDATE SET
      {set_cols},
      t.is_active = true,
      t.last_changed_at = CASE WHEN t.content_hash <=> s.content_hash THEN t.last_changed_at ELSE s.pulled_at END
      WHEN NOT MATCHED THEN INSERT ({", ".join(names)}, first_seen_at, last_changed_at, is_active)
      VALUES ({", ".join("s." + n for n in names)}, s.pulled_at, s.pulled_at, true)""")
    if PULL_COMPLETE:  # only a full pull can say a product left the feed
        spark.sql(f"UPDATE {table} SET is_active = false WHERE last_seen_run <> '{RUN_ID}' AND is_active")


if DRY_RUN:
    print("dry_run: nothing written. Sample rows:")
    for s, r in rows.items():
        for x in r[:2]:
            print(s, {k: x[k] for k in ("sku", "name", "abv", "volume_ml", "age_years", "brand", "country",
                                         "price_min", "inventory_quantity", "is_in_stock")})
else:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{BRONZE}")
    for s, table in SPIRIT_TABLES.items():
        merge_products(table, rows[s])
        print(f"merged {len(rows[s])} rows into {table}")
    spark.createDataFrame(categories).write.mode("overwrite").option("overwriteSchema", "true") \
        .saveAsTable(CATEGORY_TABLE)
    print(f"wrote {len(categories)} categories to {CATEGORY_TABLE}")
    # Append-only price/stock snapshot, one row per SKU per run. The product tables above are
    # current state (MERGE overwrites price), so this is the only record of how a price moved.
    # silver.bottle_price_history is built from it (build_passion_spirits_silver_gold.py).
    snap = [(RUN_ID, x["pulled_at"], x["sku"], x["spirit"], x["price_min"], x["price_max"],
             x["inventory_quantity"], x["is_in_stock"], x["is_orderable"], x["content_hash"])
            for r in rows.values() for x in r if x["sku"]]
    spark.createDataFrame(snap, SNAPSHOT_SCHEMA).write.mode("append").saveAsTable(SNAPSHOT_TABLE)
    print(f"appended {len(snap)} rows to {SNAPSHOT_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Images → S3 (content-addressed), background detection, primary image

# COMMAND ----------

import io
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from concurrent.futures import ThreadPoolExecutor, as_completed
from PIL import Image
import numpy as np
from scipy import ndimage

EXT = {"image/png": "png", "image/jpeg": "jpg", "image/webp": "webp", "image/gif": "gif"}


def analyse(data):
    """Size + background class from the outer 3% border of the image."""
    im = Image.open(io.BytesIO(data))
    w, h = im.size
    has_alpha = im.mode in ("RGBA", "LA") or "transparency" in im.info
    im = im.convert("RGBA")
    if max(w, h) > 400:
        im.thumbnail((400, 400))
    sw, sh = im.size
    b = max(2, int(min(sw, sh) * 0.03))
    px = im.load()
    border = [px[x, y] for y in range(sh) for x in range(sw) if x < b or y < b or x >= sw - b or y >= sh - b]
    transp = sum(1 for p in border if p[3] < 16) / len(border)
    white = sum(1 for p in border if p[3] < 16 or min(p[:3]) >= 235) / len(border)
    # Cutouts often touch the frame edge (a bottle neck or base), so 80% clean border is enough;
    # lifestyle photos score near 0 (sample: 0.0–0.002).
    bg = "transparent" if has_alpha and transp >= 0.8 else "white" if white >= 0.8 else "photo"
    bottle_only, symmetry, objects = shape_check(im, bg)
    return {"width": w, "height": h, "has_transparency": has_alpha, "border_transparent_ratio": round(transp, 3),
            "border_white_ratio": round(white, 3), "background": bg,
            "bottle_only": bottle_only, "silhouette_symmetry": symmetry, "silhouette_objects": objects}


def shape_check(im, background):
    """Is this cutout just one bottle? Some supplier cutouts carry a promo badge or a celebrity
    inset next to the bottle; the edges are still clean, so only the silhouette shows it.
    A lone bottle is a near mirror image around its body's axis (sample: 0.93+); a badge hanging
    off one side drops that sharply (Heaven's Door 10 'celebrity brand' badge: 0.58).
    Returns (bottle_only, symmetry, objects); all None for photos."""
    a = np.asarray(im)
    if background == "transparent":
        mask = a[..., 3] >= 128
    elif background == "white":
        mask = (a[..., 3] >= 128) & (a[..., :3].min(axis=2) < 235)
    else:
        return None, None, None
    mask = ndimage.binary_fill_holes(ndimage.binary_closing(mask, iterations=2))
    lab, n = ndimage.label(mask)
    if n == 0:
        return False, 0.0, 0
    sizes = ndimage.sum(mask, lab, range(1, n + 1))
    keep = [i + 1 for i, sz in enumerate(sizes) if sz >= 0.05 * sizes.max()]   # ignore specks
    mask = np.isin(lab, keep)
    ys = np.nonzero(mask)[0]
    top, bottom = int(ys.min()), int(ys.max())
    # Mirror axis from the lower half, where the bottle's body is.
    centres = [(r.min() + r.max()) / 2 for r in (np.flatnonzero(mask[y]) for y in range((top + bottom) // 2, bottom + 1))
               if r.size]
    axis = float(np.median(centres))
    cols = np.round(2 * axis - np.arange(mask.shape[1])).astype(int)
    inside = (cols >= 0) & (cols < mask.shape[1])
    mirrored = np.zeros_like(mask)
    mirrored[:, inside] = mask[:, cols[inside]]
    sym = float((mask & mirrored).sum() / (mask | mirrored).sum())
    return bool(len(keep) == 1 and sym >= 0.85), round(sym, 3), len(keep)


manifest = []
for s, r in rows.items():
    for row in r:
        for e in image_entries(row):
            manifest.append({"sku": row["sku"], "spirit": s, **e})
print(f"{len(manifest)} product images, {len({m['source_url'] for m in manifest})} distinct URLs")

if DRY_RUN or not DOWNLOAD_IMGS:
    print("skipping image download (dry_run or download_images=false)")
else:
    if AWS_CREDENTIAL:   # Unity Catalog service credential (works on serverless)
        s3 = boto3.Session(botocore_session=dbutils.credentials.getServiceCredentialsProvider(AWS_CREDENTIAL),
                           region_name=REGION).client("s3")
    elif AWS_SCOPE:
        s3 = boto3.client("s3", region_name=REGION,
                          aws_access_key_id=dbutils.secrets.get(AWS_SCOPE, "aws_access_key_id"),
                          aws_secret_access_key=dbutils.secrets.get(AWS_SCOPE, "aws_secret_access_key"))
    else:                # cluster instance profile / default chain
        s3 = boto3.client("s3", region_name=REGION)
    try:
        s3.list_objects_v2(Bucket=BUCKET, Prefix="images/bottles/", MaxKeys=1)
    except (NoCredentialsError, ClientError) as e:
        raise SystemExit(f"S3 preflight failed for {BUCKET} (credential={AWS_CREDENTIAL or AWS_SCOPE or 'default'}): "
                         f"{e}. Create the UC service credential '{AWS_CREDENTIAL}' from the IAM role in "
                         "celer-infra/frontend/databricks.tf (output databricks_images_role_arn), and grant "
                         "yourself ACCESS on it.")

    SHAPE_COLS = ["bottle_only", "silhouette_symmetry", "silhouette_objects"]
    done = {}
    if not OVERWRITE_IMGS and spark.catalog.tableExists(MANIFEST_TABLE):
        prev = spark.table(MANIFEST_TABLE)
        cols = ["source_url", "s3_key", "cdn_url", "sha256", "content_type", "bytes", "width", "height",
                "has_transparency", "border_transparent_ratio", "border_white_ratio", "background"]
        cols += [c for c in SHAPE_COLS if c in prev.columns]
        for r in prev.where("status = 'ok'").select(*cols).collect():
            done[r["source_url"]] = r.asDict()

    def fetch(url, spirit):
        prev = done.get(url)
        if prev and (prev.get("background") == "photo" or prev.get("bottle_only") is not None):
            return url, {**prev, "status": "ok", "error": None}
        if prev:
            # Stored before the shape check existed: re-read it once to classify, no re-upload.
            try:
                resp = requests.get(url, timeout=60)
                resp.raise_for_status()
                info = analyse(resp.content)
                return url, {**prev, **{c: info[c] for c in SHAPE_COLS}, "status": "ok", "error": None}
            except Exception:
                return url, {**prev, "status": "ok", "error": None}
        try:
            resp = requests.get(url, timeout=60)
            resp.raise_for_status()
            data = resp.content
            ctype = resp.headers.get("Content-Type", "").split(";")[0].strip().lower()
            ext = EXT.get(ctype) or url.rsplit(".", 1)[-1].lower()[:4]
            sha = hashlib.sha256(data).hexdigest()
            key = f"images/bottles/{spirit}/{sha}.{ext}"
            info = analyse(data)
            s3.put_object(Bucket=BUCKET, Key=key, Body=data, ContentType=ctype or f"image/{ext}",
                          CacheControl="public, max-age=31536000, immutable")
            return url, {"s3_key": key, "cdn_url": f"{CDN_BASE}/{key}", "sha256": sha, "content_type": ctype,
                         "bytes": len(data), **info, "status": "ok", "error": None}
        except Exception as e:  # keep going; the manifest records what failed
            return url, {"status": "failed", "error": str(e)[:500]}

    first_spirit = {}
    for m in manifest:
        first_spirit.setdefault(m["source_url"], m["spirit"])
    results = {}
    with ThreadPoolExecutor(max_workers=IMAGE_WORKERS) as pool:
        futs = [pool.submit(fetch, u, sp) for u, sp in first_spirit.items()]
        for i, f in enumerate(as_completed(futs), 1):
            u, res = f.result()
            results[u] = res
            if i % 200 == 0:
                print(f"  {i}/{len(futs)} images")
    now = datetime.now(timezone.utc)
    for m in manifest:
        m.update(results[m["source_url"]], downloaded_at=now)
    ok = sum(1 for r in results.values() if r["status"] == "ok")
    print(f"images ok={ok} failed={len(results) - ok}; backgrounds: "
          f"{Counter(r.get('background') for r in results.values() if r['status'] == 'ok')}; "
          f"cutouts with extras (badge/inset/second object): "
          f"{sum(1 for r in results.values() if r.get('bottle_only') is False)}")

    MANIFEST_SCHEMA = Tt.StructType([Tt.StructField(n, t) for n, t in [
        ("sku", S), ("spirit", S), ("source_url", S), ("alt_text", S), ("gallery_position", L),
        ("is_thumbnail", B), ("is_lifestyle", B), ("is_last_in_gallery", B), ("status", S), ("error", S),
        ("s3_key", S), ("cdn_url", S), ("sha256", S), ("content_type", S), ("bytes", L), ("width", L),
        ("height", L), ("has_transparency", B), ("border_transparent_ratio", D), ("border_white_ratio", D),
        ("background", S), ("bottle_only", B), ("silhouette_symmetry", D), ("silhouette_objects", L),
        ("downloaded_at", TS)]])
    mdf = spark.createDataFrame([{f.name: m.get(f.name) for f in MANIFEST_SCHEMA.fields} for m in manifest],
                                MANIFEST_SCHEMA)
    mdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(MANIFEST_TABLE)
    print(f"wrote {len(manifest)} rows to {MANIFEST_TABLE}")

    # Primary image per product → product tables.
    by_sku = defaultdict(list)
    for m in manifest:
        by_sku[(m["spirit"], m["sku"])].append(m)
    for s, table in SPIRIT_TABLES.items():
        picks = []
        for (sp, sku), imgs in by_sku.items():
            best = pick_primary(imgs) if sp == s else None
            if best:
                picks.append((sku, best["cdn_url"], best["s3_key"], best["source_url"], best["background"]))
        if not picks:
            continue
        spark.createDataFrame(picks, "sku string, url string, s3_key string, src string, bg string") \
            .createOrReplaceTempView("ps_primary")
        spark.sql(f"""
          MERGE INTO {table} t USING ps_primary p ON t.sku = p.sku
          WHEN MATCHED AND NOT (t.primary_image_s3_key <=> p.s3_key) THEN UPDATE SET
            t.primary_image_url = p.url, t.primary_image_s3_key = p.s3_key,
            t.primary_image_source_url = p.src, t.primary_image_background = p.bg,
            t.primary_image_updated_at = current_timestamp()""")
        print(f"{table}: primary image set for {len(picks)} products "
              f"({Counter(p[4] for p in picks)})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Check

# COMMAND ----------

if not DRY_RUN:
    for s, table in SPIRIT_TABLES.items():
        display(spark.sql(f"""
          SELECT '{s}' AS spirit, count(*) AS products, count_if(is_active) AS active,
                 count_if(is_in_stock) AS in_stock, count_if(primary_image_url IS NOT NULL) AS with_image,
                 count_if(primary_image_background = 'transparent') AS transparent,
                 count_if(primary_image_background = 'white') AS white,
                 count_if(abv IS NOT NULL) AS with_abv, count_if(volume_ml IS NOT NULL) AS with_volume
          FROM {table}"""))
