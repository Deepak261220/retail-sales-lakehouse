"""Retail Sales Lakehouse - local pipeline.

Bronze: raw CSV as landed in ADLS Gen2.
Silver: cleaned, typed, deduplicated rows with data quality checks.
Gold: KPI aggregations (sales, return rate, top products, channel, city, month).

Pure standard library - no external dependencies.
Run from the project root:  python3 src/run_pipeline.py
"""
import csv
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INPUT = ROOT / "data" / "sample" / "retail_orders.csv"
OUTPUT = ROOT / "output"

REQUIRED = ["order_id", "order_date", "customer_id", "product_id",
            "product_name", "quantity", "unit_price", "order_total",
            "channel", "store_city", "is_returned"]


def bronze():
    with open(INPUT, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    print(f"Bronze: {len(rows)} raw rows from {INPUT.name}")
    return rows


def silver(rows):
    clean, rejected, seen = [], [], set()
    dq = {"null_required": 0, "duplicate_order_id": 0, "bad_date": 0,
          "non_positive_quantity_or_price": 0, "total_mismatch": 0,
          "bad_return_flag": 0}
    for r in rows:
        if any(r.get(c) in (None, "") for c in REQUIRED):
            dq["null_required"] += 1
            rejected.append(r)
            continue
        if r["order_id"] in seen:
            dq["duplicate_order_id"] += 1
            rejected.append(r)
            continue
        try:
            order_date = datetime.strptime(r["order_date"], "%Y-%m-%d").date()
            qty = int(r["quantity"])
            price = float(r["unit_price"])
            total = float(r["order_total"])
            returned = int(r["is_returned"])
        except ValueError:
            dq["bad_date"] += 1
            rejected.append(r)
            continue
        if qty <= 0 or price <= 0:
            dq["non_positive_quantity_or_price"] += 1
            rejected.append(r)
            continue
        if abs(qty * price - total) > 0.01:
            dq["total_mismatch"] += 1
            rejected.append(r)
            continue
        if returned not in (0, 1):
            dq["bad_return_flag"] += 1
            rejected.append(r)
            continue
        seen.add(r["order_id"])
        clean.append({
            "order_id": r["order_id"], "order_date": order_date.isoformat(),
            "order_month": order_date.strftime("%Y-%m"),
            "customer_id": r["customer_id"], "product_id": r["product_id"],
            "product_name": r["product_name"].strip(), "quantity": qty,
            "unit_price": price, "order_total": round(total, 2),
            "channel": r["channel"].strip().lower(),
            "store_city": r["store_city"].strip(), "is_returned": returned,
        })
    print(f"Silver: {len(clean)} clean rows, {len(rejected)} rejected")
    print(f"Data quality checks: {dq}")
    return clean, dq


def gold(clean):
    gross = sum(r["order_total"] for r in clean)
    returned_rows = [r for r in clean if r["is_returned"] == 1]
    kept = [r for r in clean if r["is_returned"] == 0]
    returned_value = sum(r["order_total"] for r in returned_rows)
    net = gross - returned_value
    kpis = {
        "total_orders": len(clean),
        "gross_sales": round(gross, 2),
        "returned_orders": len(returned_rows),
        "returned_value": round(returned_value, 2),
        "net_sales": round(net, 2),
        "return_rate_pct": round(100 * len(returned_rows) / len(clean), 2) if clean else 0,
        "avg_order_value_net": round(net / len(kept), 2) if kept else 0,
        "units_sold_net": sum(r["quantity"] for r in kept),
        "unique_customers": len({r["customer_id"] for r in clean}),
        "unique_products": len({r["product_id"] for r in clean}),
    }

    def agg(key):
        d = defaultdict(lambda: {"orders": 0, "net_sales": 0.0, "units": 0, "returns": 0})
        for r in clean:
            e = d[r[key]]
            e["orders"] += 1
            e["returns"] += r["is_returned"]
            if r["is_returned"] == 0:
                e["net_sales"] += r["order_total"]
                e["units"] += r["quantity"]
        return [{"name": k, "orders": v["orders"],
                 "net_sales": round(v["net_sales"], 2), "units": v["units"],
                 "returns": v["returns"],
                 "return_rate_pct": round(100 * v["returns"] / v["orders"], 2)}
                for k, v in d.items()]

    tables = {
        "sales_by_month": sorted(agg("order_month"), key=lambda x: x["name"]),
        "sales_by_channel": sorted(agg("channel"), key=lambda x: -x["net_sales"]),
        "sales_by_city": sorted(agg("store_city"), key=lambda x: -x["net_sales"]),
        "top_products": sorted(agg("product_name"), key=lambda x: -x["net_sales"]),
    }
    return kpis, tables


def write_csv(path, rows, fields):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def main():
    OUTPUT.mkdir(exist_ok=True)
    clean, dq = silver(bronze())
    kpis, tables = gold(clean)
    kpis["data_quality"] = dq
    kpis["silver_rows"] = len(clean)

    write_csv(OUTPUT / "silver_retail_orders.csv", clean, list(clean[0].keys()))
    for name, rows in tables.items():
        write_csv(OUTPUT / f"gold_{name}.csv", rows,
                  ["name", "orders", "net_sales", "units", "returns", "return_rate_pct"])
    with open(OUTPUT / "gold_kpi_summary.json", "w", encoding="utf-8") as f:
        json.dump({"kpis": kpis, "tables": tables}, f, indent=2)

    print("\n=== KPI SUMMARY (synthetic data) ===")
    for k, v in kpis.items():
        print(f"{k}: {v}")
    print("\nTop products by net sales:")
    for p in tables["top_products"]:
        print(f"  {p['name']}: ${p['net_sales']:,.2f} net, {p['units']} units, "
              f"{p['orders']} orders, return rate {p['return_rate_pct']}%")
    print("\nSales by channel:")
    for c in tables["sales_by_channel"]:
        print(f"  {c['name']}: ${c['net_sales']:,.2f} net, {c['orders']} orders")
    print("\nSales by city:")
    for c in tables["sales_by_city"]:
        print(f"  {c['name']}: ${c['net_sales']:,.2f} net, {c['orders']} orders")
    print(f"\nOutput written to {OUTPUT}")


if __name__ == "__main__":
    main()
