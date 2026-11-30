# Spark data validation report

Generated: 2026-11-28 19:40:20  
Data lake: `file:///tmp/lake_clean`

**Summary:** PASS: 83 | INFO: 9 | WARNING: 4 | FAIL: 0

**Overall: PASS (with warnings)**

## orders

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 2,000 rows |
| PASS | column count | 8 columns (expected 8) |
| PASS | NULLs in required columns | none |
| INFO | NULLs in optional columns | order_delivered_carrier_date=36, order_delivered_customer_date=63 |
| PASS | missing key ['order_id'] | 0 violations |
| PASS | duplicate key ['order_id'] | 0 violations |
| PASS | data types parse (dates/numbers/ints) | 5 typed columns OK |
| PASS | status values | all statuses known |
| INFO | status distribution | delivered=1,937, shipped=27, unavailable=13, invoiced=11, canceled=7, processing=4, approved=1 |
| PASS | approved before purchase | 0 violations |
| PASS | carrier pick-up before purchase | 0 violations |
| PASS | delivery before purchase | 0 violations |
| PASS | estimated date before purchase | 0 violations |
| PASS | carrier pick-up before approval | 0 violations |
| PASS | delivery before carrier pick-up | 0 violations |
| PASS | status 'delivered' without delivery date | 0 violations |
| PASS | delivery date on non-delivered order | 0 violations |
| PASS | customer_id exists in customers.customer_id | 0 violations |
| INFO | orders without items | unavailable=11, canceled=7 (expected for canceled/unavailable orders) |
| WARNING | orders without any payment | 1 orders |
| PASS | Silver matches local Data/cleaned | rows 2,000 vs 2,000; content hash equal |

## payments

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 2,069 rows |
| PASS | column count | 5 columns (expected 5) |
| PASS | NULLs in required columns | none |
| PASS | missing key ['order_id', 'payment_sequential'] | 0 violations |
| PASS | duplicate key ['order_id', 'payment_sequential'] | 0 violations |
| PASS | data types parse (dates/numbers/ints) | 3 typed columns OK |
| PASS | payment_value >= 0 | 0 violations |
| PASS | payment_value = 0 | 0 violations |
| PASS | installments >= 1 | 0 violations |
| PASS | payment_sequential >= 1 | 0 violations |
| PASS | payment_type known | 0 violations |
| PASS | payment_type 'not_defined' | 0 violations |
| PASS | payment_sequential continuous (1..n) | 0 violations |
| PASS | order_id exists in orders.order_id | 0 violations |
| WARNING | payment total = item price + freight | 4 of 1,981 orders differ by > 0.01 (typically installment interest / vouchers) |
| PASS | Silver matches local Data/cleaned | rows 2,069 vs 2,069; content hash equal |

## reviews

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 1,930 rows |
| PASS | column count | 7 columns (expected 7) |
| PASS | NULLs in required columns | none |
| INFO | NULLs in optional columns | review_comment_title=1,174, review_comment_message=794 |
| PASS | missing key ['review_id', 'order_id'] | 0 violations |
| PASS | duplicate key ['review_id', 'order_id'] | 0 violations |
| PASS | data types parse (dates/numbers/ints) | 3 typed columns OK |
| PASS | review_score in 1..5 | 0 violations |
| PASS | answer before creation | 0 violations |
| INFO | orders with multiple reviews | 0 orders (allowed; key is review_id+order_id) |
| INFO | review_id reused across orders | 1 review_ids (not duplicates) |
| INFO | missing comments | title NULL=1,174, message NULL=794 (optional free text) |
| PASS | order_id exists in orders.order_id | 0 violations |
| PASS | Silver matches local Data/cleaned | rows 1,930 vs 1,930; content hash equal |

## items

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 2,371 rows |
| PASS | column count | 7 columns (expected 7) |
| PASS | NULLs in required columns | none |
| PASS | missing key ['order_id', 'order_item_id'] | 0 violations |
| PASS | duplicate key ['order_id', 'order_item_id'] | 0 violations |
| PASS | data types parse (dates/numbers/ints) | 4 typed columns OK |
| PASS | price > 0 | 0 violations |
| PASS | freight_value >= 0 | 0 violations |
| PASS | order_item_id >= 1 | 0 violations |
| PASS | order_id exists in orders.order_id | 0 violations |
| PASS | product_id exists in products.product_id | 0 violations |
| PASS | seller_id exists in sellers.seller_id | 0 violations |

## customers

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 2,000 rows |
| PASS | column count | 5 columns (expected 5) |
| PASS | NULLs in required columns | none |
| PASS | missing key ['customer_id'] | 0 violations |
| PASS | duplicate key ['customer_id'] | 0 violations |
| PASS | customer_state is 2-letter code | 0 violations |

## sellers

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 66 rows |
| PASS | column count | 4 columns (expected 4) |
| PASS | NULLs in required columns | none |
| PASS | missing key ['seller_id'] | 0 violations |
| PASS | duplicate key ['seller_id'] | 0 violations |
| PASS | seller_state is 2-letter code | 0 violations |

## products

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 666 rows |
| PASS | column count | 9 columns (expected 9) |
| PASS | NULLs in required columns | none |
| INFO | NULLs in optional columns | product_category_name=4, product_name_lenght=4, product_description_lenght=4, product_photos_qty=4 |
| PASS | missing key ['product_id'] | 0 violations |
| PASS | duplicate key ['product_id'] | 0 violations |
| PASS | data types parse (dates/numbers/ints) | 7 typed columns OK |
| PASS | dimensions/weight > 0 | 0 violations |
| WARNING | category present | 4 products without category (reported as 'unknown' in Gold) |
| WARNING | category found in translation table | 2 categories without English translation (Portuguese name kept) |

## translation

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 17 rows |
| PASS | column count | 2 columns (expected 2) |
| PASS | NULLs in required columns | none |
| PASS | missing key ['product_category_name'] | 0 violations |
| PASS | duplicate key ['product_category_name'] | 0 violations |

## geolocation

| Status | Check | Detail |
|---|---|---|
| PASS | row count | 309 rows |
| PASS | column count | 5 columns (expected 5) |
| PASS | NULLs in required columns | none |
| PASS | data types parse (dates/numbers/ints) | 2 typed columns OK |
| PASS | lat/lng in Brazil bounds | 0 violations |
| INFO | exact duplicate rows | 0 (zip prefixes have many coordinates by design) |

