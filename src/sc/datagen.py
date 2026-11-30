"""Synthetic Olist-shaped data generator (stdlib only, deterministic per seed).

Used when the real Olist dataset is not available (tests, demos, CI). It reproduces the
real schema, the real quirks that matter to the pipeline (orders without items, one order
without payment, review_id shared by two orders, categories missing from the translation
table, estimated delivery dates without time) and injects a small, *documented* set of
dirty rows so validation / quarantine logic has something to catch.

Output layout (identical to the project's real `Data/` folder):
    <out>/raw/<9 original Olist file names>
    <out>/cleaned/olist_orders_cleaned.csv, olist_order_payments_cleaned.csv, olist_order_reviews_cleaned.csv
"""
from __future__ import annotations

import argparse
import csv
import math
import os
import random
from datetime import datetime, timedelta

STATES = {  # state: (weight, lat, lng)
    "SP": (42, -23.5, -46.6), "RJ": (13, -22.9, -43.2), "MG": (12, -19.9, -43.9), "RS": (6, -30.0, -51.2),
    "PR": (5.5, -25.4, -49.3), "SC": (4, -27.6, -48.5), "BA": (3.5, -12.9, -38.5), "DF": (2.5, -15.8, -47.9),
    "GO": (2.5, -16.7, -49.3), "ES": (2, -20.3, -40.3), "PE": (1.7, -8.0, -34.9), "CE": (1.4, -3.7, -38.5),
    "PA": (1, -1.4, -48.5), "MT": (1, -15.6, -56.1), "MA": (0.7, -2.5, -44.3), "MS": (0.7, -20.4, -54.6),
    "PB": (0.5, -7.1, -34.9), "RN": (0.5, -5.8, -35.2), "PI": (0.5, -5.1, -42.8), "AL": (0.4, -9.6, -35.7),
}
CITIES = {"SP": ["sao paulo", "campinas", "santos", "guarulhos"], "RJ": ["rio de janeiro", "niteroi"],
          "MG": ["belo horizonte", "uberlandia"], "RS": ["porto alegre", "caxias do sul"],
          "PR": ["curitiba", "londrina"], "SC": ["florianopolis", "joinville"]}
CATEGORIES = {  # pt -> en (None = missing from the translation table, as in the real data)
    "beleza_saude": "health_beauty", "esporte_lazer": "sports_leisure", "informatica_acessorios": "computers_accessories",
    "moveis_decoracao": "furniture_decor", "utilidades_domesticas": "housewares", "cama_mesa_banho": "bed_bath_table",
    "relogios_presentes": "watches_gifts", "telefonia": "telephony", "brinquedos": "toys", "automotivo": "auto",
    "perfumaria": "perfumery", "ferramentas_jardim": "garden_tools", "cool_stuff": "cool_stuff",
    "eletronicos": "electronics", "papelaria": "stationery", "bebes": "baby", "livros_tecnicos": "books_technical",
    "pc_gamer": None, "portateis_cozinha_e_preparadores_de_alimentos": None,
}
PAY_TYPES = [("credit_card", 74), ("boleto", 19), ("voucher", 5.5), ("debit_card", 1.5)]
STATUS = [("delivered", 96.5), ("shipped", 1.1), ("canceled", 0.6), ("unavailable", 0.6), ("invoiced", 0.3),
          ("processing", 0.3), ("created", 0.05), ("approved", 0.05)]
FMT = "%Y-%m-%d %H:%M:%S"


def _wchoice(rng, pairs):
    return rng.choices([p[0] for p in pairs], weights=[p[1] for p in pairs])[0]


def _hex(rng, n=32):
    return "".join(rng.choice("0123456789abcdef") for _ in range(n))


def _write(path, header, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


def generate(out_dir: str, n_orders: int = 2000, seed: int = 42, start: str = "2017-01-01",
             months: int = 20, dirty: bool = True) -> dict:
    rng = random.Random(seed)
    t0 = datetime.fromisoformat(start)
    span = int(months * 30.4 * 86400)
    raw = os.path.join(out_dir, "raw")
    cleaned = os.path.join(out_dir, "cleaned")

    # ---- geolocation (several rows per zip prefix, like the real file)
    state_list = list(STATES)
    zips, geo_rows = {}, []
    for i in range(max(60, n_orders // 15)):
        st = _wchoice(rng, [(s, STATES[s][0]) for s in state_list])
        zp = f"{rng.randint(1000, 99990):05d}"
        if zp in zips:
            continue
        city = rng.choice(CITIES.get(st, [f"cidade {st.lower()} {i % 5}"]))
        zips[zp] = (st, city)
        for _ in range(rng.randint(1, 4)):
            lat = STATES[st][1] + rng.uniform(-0.6, 0.6)
            lng = STATES[st][2] + rng.uniform(-0.6, 0.6)
            geo_rows.append([zp, f"{lat:.15f}", f"{lng:.15f}", city, st])
    zip_list = list(zips)

    def pick_zip():
        if rng.random() < 0.02:  # zip prefix absent from geolocation (real-data quirk)
            return f"{rng.randint(1000, 99990):05d}"
        return rng.choice(zip_list)

    # ---- sellers / products
    n_sellers = max(30, n_orders // 30)
    sellers = []
    for _ in range(n_sellers):
        zp = pick_zip()
        st, city = zips.get(zp, ("SP", "sao paulo"))
        sellers.append([_hex(rng), zp, city, st])
    cats = list(CATEGORIES)
    n_products = max(100, n_orders // 3)
    products = []
    for _ in range(n_products):
        c = rng.choice(cats) if rng.random() > 0.015 else ""
        products.append([_hex(rng), c, rng.randint(20, 70) if c else "", rng.randint(100, 2000) if c else "",
                         rng.randint(1, 6) if c else "", rng.randint(50, 12000), rng.randint(15, 80),
                         rng.randint(5, 40), rng.randint(10, 50)])
    translation = [[k, v] for k, v in CATEGORIES.items() if v]

    # ---- customers / orders
    customers, orders, items, payments, reviews = [], [], [], [], []
    unique_ids = []
    for i in range(n_orders):
        cid = _hex(rng)
        if unique_ids and rng.random() < 0.03:
            uid = rng.choice(unique_ids)
        else:
            uid = _hex(rng)
            unique_ids.append(uid)
        zp = pick_zip()
        st, city = zips.get(zp, (_wchoice(rng, [(s, STATES[s][0]) for s in state_list]), "sao paulo"))
        customers.append([cid, uid, zp, city, st])

        oid = _hex(rng)
        # growth over time: square-root-skewed purchase timestamp
        purchase = t0 + timedelta(seconds=int(span * math.sqrt(rng.random())))
        status = _wchoice(rng, STATUS)
        approved = purchase + timedelta(minutes=rng.randint(5, 900)) if status not in ("created",) else None
        carrier = deliv = None
        if status in ("delivered", "shipped") and approved:
            carrier = approved + timedelta(hours=rng.randint(6, 96))
        if status == "delivered" and carrier:
            late = rng.random() < 0.075
            base = timedelta(days=rng.randint(3, 14), hours=rng.randint(0, 23))
            deliv = carrier + base
            est_days = (deliv - purchase).days + (-rng.randint(2, 12) if late else rng.randint(3, 20))
            estimated = (purchase + timedelta(days=max(est_days, 5))).replace(hour=0, minute=0, second=0)
        else:
            estimated = (purchase + timedelta(days=rng.randint(15, 40))).replace(hour=0, minute=0, second=0)
        orders.append([oid, cid, status, purchase.strftime(FMT),
                       approved.strftime(FMT) if approved else "",
                       carrier.strftime(FMT) if carrier else "", deliv.strftime(FMT) if deliv else "",
                       estimated.strftime(FMT)])

        # real Olist: every order has items or a payment (cancelled/unavailable orders without items were still paid)
        has_items = status not in ("unavailable", "canceled", "created") or rng.random() < 0.15 or i == 7
        total = 0.0
        if has_items:
            for n in range(1, min(1 + int(rng.expovariate(1.8)), 5) + 1):
                price = round(math.exp(rng.gauss(4.3, 0.9)), 2)
                freight = round(max(5.0, rng.gauss(20, 9)), 2)
                total += price + freight
                items.append([oid, n, rng.choice(products)[0], rng.choice(sellers)[0],
                              ((approved or purchase) + timedelta(days=rng.randint(3, 7))).strftime(FMT),
                              f"{price:.2f}", f"{freight:.2f}"])
        if not has_items:
            total = round(math.exp(rng.gauss(4.3, 0.9)), 2) + round(max(5.0, rng.gauss(20, 9)), 2)
        if i != 7:  # exactly one order without any payment (real-data quirk); it always has items
            n_pay = 1 if rng.random() < 0.97 else 2
            for s in range(1, n_pay + 1):
                share = total if n_pay == 1 else (total / 2)
                ptype = _wchoice(rng, PAY_TYPES)
                payments.append([oid, s, ptype,
                                 rng.choice([1, 1, 1, 2, 3, 4, 6, 10]) if ptype == "credit_card" else 1,
                                 f"{share:.2f}"])
        if status in ("delivered", "shipped", "canceled") and rng.random() < 0.98:
            late_now = deliv is not None and deliv.date() > estimated.date()
            score = rng.choices([1, 2, 3, 4, 5], weights=[30, 8, 10, 20, 32] if late_now else [4, 2, 8, 20, 66])[0]
            comment = rng.choice(["", "", "", "Recebi bem antes do prazo", "Produto \"ruim\", nao recomendo",
                                  "Chegou com defeito,\ntrocaram rapidamente", "Otimo!"])
            title = "" if not comment else rng.choice(["", "Recomendo", "Atraso"])
            created = (deliv or purchase + timedelta(days=10)) + timedelta(days=rng.randint(0, 3))
            reviews.append([_hex(rng), oid, score, title, comment, created.strftime("%Y-%m-%d 00:00:00"),
                            (created + timedelta(days=rng.randint(0, 5), hours=rng.randint(1, 20))).strftime(FMT)])
    if len(reviews) > 3:  # a review_id that covers two orders (real-data quirk)
        reviews[-1][0] = reviews[0][0]

    # ---- cleaned copies (the project's cleaning phase rewrote the estimated date as yyyy-MM-dd)
    cleaned_orders = [r[:7] + [r[7][:10]] for r in orders]

    # ---- documented dirty rows, injected into the RAW-only datasets read by the batch job
    dirty_log = {}
    if dirty and len(items) > 20:
        dup = [items[3][:], items[10][:], items[10][:]]
        neg = items[5][:]; neg[5] = "-12.50"
        zero_freight_bad = items[6][:]; zero_freight_bad[6] = "not_a_number"
        orphan_order = items[8][:]; orphan_order[0] = "f" * 32; orphan_order[1] = 1
        orphan_product = items[9][:]; orphan_product[2] = "e" * 32; orphan_product[1] = 99
        items += dup + [neg, zero_freight_bad, orphan_order, orphan_product]
        customers.append(customers[2][:])
        products.append(products[4][:])
        sellers.append(sellers[1][:])
        dirty_log = {"order_items": {"exact_duplicates": 3, "negative_price": 1, "non_numeric_freight": 1,
                                     "orphan_order_id": 1, "orphan_product_id": 1},
                     "customers": {"duplicate_customer_id": 1}, "products": {"duplicate_product_id": 1},
                     "sellers": {"duplicate_seller_id": 1}}

    hdr = {
        "olist_customers_dataset.csv": ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
        "olist_sellers_dataset.csv": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
        "olist_products_dataset.csv": ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght", "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"],
        "olist_geolocation_dataset.csv": ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng", "geolocation_city", "geolocation_state"],
        "product_category_name_translation.csv": ["product_category_name", "product_category_name_english"],
        "olist_orders_dataset.csv": ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"],
        "olist_order_items_dataset.csv": ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"],
        "olist_order_payments_dataset.csv": ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"],
        "olist_order_reviews_dataset.csv": ["review_id", "order_id", "review_score", "review_comment_title", "review_comment_message", "review_creation_date", "review_answer_timestamp"],
    }
    data = {"olist_customers_dataset.csv": customers, "olist_sellers_dataset.csv": sellers,
            "olist_products_dataset.csv": products, "olist_geolocation_dataset.csv": geo_rows,
            "product_category_name_translation.csv": translation, "olist_orders_dataset.csv": orders,
            "olist_order_items_dataset.csv": items, "olist_order_payments_dataset.csv": payments,
            "olist_order_reviews_dataset.csv": reviews}
    for fname, rows in data.items():
        _write(os.path.join(raw, fname), hdr[fname], rows)
    _write(os.path.join(cleaned, "olist_orders_cleaned.csv"), hdr["olist_orders_dataset.csv"], cleaned_orders)
    _write(os.path.join(cleaned, "olist_order_payments_cleaned.csv"), hdr["olist_order_payments_dataset.csv"], payments)
    _write(os.path.join(cleaned, "olist_order_reviews_cleaned.csv"), hdr["olist_order_reviews_dataset.csv"], reviews)
    return {"rows": {k: len(v) for k, v in data.items()}, "dirty_injected": dirty_log, "out_dir": out_dir}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Generate synthetic Olist-shaped CSV files")
    ap.add_argument("--out", default="Data")
    ap.add_argument("--orders", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--no-dirty", action="store_true", help="do not inject dirty rows")
    a = ap.parse_args(argv)
    info = generate(a.out, a.orders, a.seed, dirty=not a.no_dirty)
    print("Generated synthetic Olist data:", info)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
