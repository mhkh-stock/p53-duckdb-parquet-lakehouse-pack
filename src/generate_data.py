"""Generate the SAMPLE raw drops for P53 (seed 53, deterministic).

Fictional business: Bahawalpur Home & Kitchen Wholesale.
Raw sources land the way they do in real life:
  - monthly order-line CSVs, Jan-Jun 2026 (discount_pct column only
    appears from April: schema evolution)
  - customers / products dimension CSVs
  - a June JSON drop from an "API" (new lines + a re-drop of lines
    already in the June CSV)
Defects are planted on distinct rows and written to
data/raw/planted_defects_SAMPLE.csv as ground truth, so the pipeline
can be scored exactly. SAMPLE data only; no real business or person.
"""
import csv
import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
SEED = 53
MONTHS = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"]
REGIONS = {
    "South Punjab": ["Bahawalpur", "Multan", "Rahim Yar Khan", "Dera Ghazi Khan"],
    "Central Punjab": ["Lahore", "Faisalabad", "Sahiwal", "Okara"],
    "Sindh": ["Sukkur", "Hyderabad", "Larkana", "Karachi"],
    "Khyber Pakhtunkhwa": ["Peshawar", "Mardan", "Abbottabad", "Swat"],
}
CATEGORIES = {
    "Cookware": (900, 6500),
    "Small Appliances": (2500, 18000),
    "Dinnerware": (600, 5500),
    "Storage & Organisation": (300, 3200),
    "Cleaning": (200, 2400),
}
CHANNELS = ["wholesale", "retail", "online"]
SEGMENTS = ["kirana_store", "restaurant", "hotel", "online_reseller", "institution"]
FIRST = ["Ahmed", "Fatima", "Ali", "Ayesha", "Bilal", "Hira", "Usman", "Zainab",
         "Hamza", "Maryam", "Omar", "Noor", "Yusuf", "Iqra", "Shahid", "Rabia"]
LAST = ["Khan", "Malik", "Chaudhry", "Sheikh", "Raza", "Iqbal", "Aslam", "Tariq",
        "Nazir", "Farooq", "Saleem", "Anwar"]


def build_dimensions(rng):
    customers = []
    region_names = list(REGIONS)
    for i in range(1, 421):
        region = region_names[i % len(region_names)] if i % 7 else rng.choice(region_names)
        customers.append({
            "customer_id": f"C{i:04d}",
            "customer_name": f"{rng.choice(FIRST)} {rng.choice(LAST)} Traders",
            "segment": rng.choice(SEGMENTS),
            "city": rng.choice(REGIONS[region]),
            "region": region,
            "signup_month": f"2025-{rng.randint(1, 12):02d}",
        })
    products = []
    pid = 0
    for cat, (lo, hi) in CATEGORIES.items():
        for j in range(24):
            pid += 1
            price = rng.randrange(lo, hi, 50)
            products.append({
                "product_id": f"P{pid:04d}",
                "product_name": f"{cat.split()[0]} Item {j + 1:02d}",
                "category": cat,
                "list_price_pkr": price,
                "unit_cost_pkr": round(price * rng.uniform(0.55, 0.78)),
            })
    return customers, products


def base_lines(rng, customers, products):
    """Clean order lines per month. Returns dict month -> [row dict]."""
    by_month = {}
    line_seq = 0
    order_seq = 0
    weights = [1.0, 0.92, 1.08, 1.15, 1.22, 1.3]
    for mi, month in enumerate(MONTHS):
        rows = []
        n_orders = int(520 * weights[mi])
        for _ in range(n_orders):
            order_seq += 1
            cust = rng.choice(customers)
            channel = rng.choices(CHANNELS, weights=[0.55, 0.3, 0.15])[0]
            day = rng.randint(1, 28)
            for _ in range(rng.randint(1, 4)):
                line_seq += 1
                prod = rng.choice(products)
                jitter = rng.choice([0, 0, 0, -50, 50, 100])
                row = {
                    "order_line_id": f"L{line_seq:06d}",
                    "order_id": f"O{order_seq:06d}",
                    "order_date": f"{month}-{day:02d}",
                    "customer_id": cust["customer_id"],
                    "product_id": prod["product_id"],
                    "channel": channel,
                    "qty": rng.randint(1, 24),
                    "unit_price_pkr": max(100, prod["list_price_pkr"] + jitter),
                }
                if month >= "2026-04":  # schema evolution: new column
                    row["discount_pct"] = rng.choice([0, 0, 0, 5, 5, 10, 10, 15])
                rows.append(row)
        by_month[month] = rows
    return by_month


def plant_defects(rng, by_month, customers, products):
    """Plant defects on distinct rows. Returns (api_rows, ledger)."""
    ledger = []

    def note(kind, n, detail):
        ledger.append({"defect": kind, "planted_rows": n, "detail": detail})

    all_rows = [r for m in MONTHS for r in by_month[m]]
    used = set()

    def pick(month, n):
        pool = [r for r in by_month[month] if r["order_line_id"] not in used]
        chosen = rng.sample(pool, n)
        used.update(r["order_line_id"] for r in chosen)
        return chosen

    # 1. exact duplicates: copies appended to the same month file
    dupes = []
    for month in MONTHS:
        for r in pick(month, 10):
            dupes.append((month, dict(r)))
    for month, r in dupes:
        by_month[month].append(r)
    note("exact_duplicate", 60, "identical copy of an existing line in same file")

    # 2. conflicting duplicates: same order_line_id, different qty,
    #    arriving in the NEXT month file (later ingest wins)
    for i, month in enumerate(MONTHS[:-1]):
        for r in pick(month, 5):
            c = dict(r)
            c["qty"] = int(r["qty"]) + 3
            nxt = MONTHS[i + 1]
            if nxt >= "2026-04" and "discount_pct" not in c:
                c["discount_pct"] = 0
            by_month[nxt].append(c)
    note("conflicting_duplicate", 25, "same order_line_id, qty+3, next month file")

    # 3-4. null keys (mutate distinct rows in place)
    for month in MONTHS:
        for r in pick(month, 5):
            r["customer_id"] = ""
    note("null_customer_id", 30, "customer_id blank")
    for month in MONTHS[:4]:
        for r in pick(month, 5):
            r["product_id"] = ""
    note("null_product_id", 20, "product_id blank")

    # 5. bad dates
    bad = ["2026-02-30", "32/13/2026", "", "not-a-date", "2026-13-01"]
    n = 0
    for month in MONTHS:
        for r in pick(month, 5 if month != "2026-06" else 10):
            r["order_date"] = bad[n % len(bad)]
            n += 1
    note("bad_order_date", 35, "impossible / unparseable / blank order_date")

    # 6. type drift, recoverable: qty "2 pcs", price "Rs 1,250"
    for month in MONTHS[:4]:
        for r in pick(month, 10):
            r["qty"] = f"{r['qty']} pcs"
    note("qty_type_drift", 40, "qty stored as text like '12 pcs' (recoverable)")
    for month in MONTHS[2:]:
        for r in pick(month, 10):
            r["unit_price_pkr"] = f"Rs {int(r['unit_price_pkr']):,}"
    note("price_type_drift", 40, "unit_price_pkr stored as 'Rs 1,250' (recoverable)")

    # 7. invalid numerics
    for month in MONTHS[:3]:
        for r in pick(month, 5):
            r["qty"] = -abs(int(r["qty"]))
    note("negative_qty", 15, "qty below zero")
    for month in MONTHS[3:]:
        for r in pick(month, 3 if month != "2026-06" else 4):
            r["unit_price_pkr"] = 0
    note("nonpositive_price", 10, "unit_price_pkr zero")

    # 8. orphan foreign keys
    for month in MONTHS[:5]:
        for r in pick(month, 5):
            r["customer_id"] = "C9999"
    note("orphan_customer_id", 25, "customer_id not in customers dimension")
    for month in MONTHS[1:]:
        for r in pick(month, 5):
            r["product_id"] = "P9999"
    note("orphan_product_id", 25, "product_id not in products dimension")

    # 9. discount out of range (only where the column exists)
    for month in ["2026-04", "2026-05", "2026-06"]:
        for r in pick(month, 4):
            r["discount_pct"] = 150
    note("discount_out_of_range", 12, "discount_pct = 150")

    # 10. late-arriving clean lines: May-dated, land in the June file
    late = []
    seq = 900000
    for i in range(80):
        seq += 1
        cust = rng.choice(customers)
        prod = rng.choice(products)
        late.append({
            "order_line_id": f"L{seq:06d}",
            "order_id": f"O{seq:06d}",
            "order_date": f"2026-05-{rng.randint(1, 28):02d}",
            "customer_id": cust["customer_id"],
            "product_id": prod["product_id"],
            "channel": rng.choice(CHANNELS),
            "qty": rng.randint(1, 24),
            "unit_price_pkr": prod["list_price_pkr"],
            "discount_pct": rng.choice([0, 5, 10]),
        })
    by_month["2026-06"].extend(late)
    note("late_arriving", 80, "clean May-dated lines inside the June file")

    # 11. API JSON drop: 150 new June lines + 50 exact re-drops
    api = []
    for i in range(150):
        seq += 1
        cust = rng.choice(customers)
        prod = rng.choice(products)
        api.append({
            "order_line_id": f"L{seq:06d}",
            "order_id": f"O{seq:06d}",
            "order_date": f"2026-06-{rng.randint(1, 28):02d}",
            "customer_id": cust["customer_id"],
            "product_id": prod["product_id"],
            "channel": "online",
            "qty": rng.randint(1, 24),
            "unit_price_pkr": prod["list_price_pkr"],
            "discount_pct": rng.choice([0, 0, 5, 10]),
        })
    clean_june = [r for r in by_month["2026-06"]
                  if r["order_line_id"] not in used
                  and str(r["order_date"]).startswith("2026-06")]
    redrop = [dict(r) for r in rng.sample(clean_june, 50)]
    api.extend(redrop)
    note("api_new_lines", 150, "new June lines arriving only via JSON API drop")
    note("api_redrop_duplicate", 50, "June CSV lines re-dropped via JSON API")
    return api, ledger


def write_csv(path, rows, fields):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def main():
    rng = random.Random(SEED)
    RAW.mkdir(parents=True, exist_ok=True)
    customers, products = build_dimensions(rng)
    by_month = base_lines(rng, customers, products)
    base_counts = {m: len(by_month[m]) for m in MONTHS}
    api, ledger = plant_defects(rng, by_month, customers, products)

    write_csv(RAW / "customers_SAMPLE.csv", customers,
              ["customer_id", "customer_name", "segment", "city", "region", "signup_month"])
    write_csv(RAW / "products_SAMPLE.csv", products,
              ["product_id", "product_name", "category", "list_price_pkr", "unit_cost_pkr"])
    for month in MONTHS:
        fields = ["order_line_id", "order_id", "order_date", "customer_id",
                  "product_id", "channel", "qty", "unit_price_pkr"]
        if month >= "2026-04":
            fields.append("discount_pct")
        rows = by_month[month][:]
        rng.shuffle(rows)
        write_csv(RAW / f"orders_{month}_SAMPLE.csv", rows, fields)
    with open(RAW / "api_orders_2026-06_SAMPLE.json", "w") as f:
        json.dump({"source": "SAMPLE API drop", "exported_at": "2026-07-01T09:00:00",
                   "orders": api}, f, indent=1)
    write_csv(RAW / "planted_defects_SAMPLE.csv", ledger,
              ["defect", "planted_rows", "detail"])
    total = sum(len(by_month[m]) for m in MONTHS) + len(api)
    print(f"customers={len(customers)} products={len(products)}")
    print("base lines per month:", base_counts)
    print(f"raw order lines total (incl. defects + API): {total}")


if __name__ == "__main__":
    main()
