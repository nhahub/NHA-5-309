# Power BI – semantic model and report specification

**Source:** Snowflake `SUPPLY_CHAIN_DWH.DWH` (star schema built by the Spark batch pipeline). Import mode (data refreshes after each load).

> **Verification status.** The semantic model, relationships, DAX and Power Query below are *generated from the same
> model registry as the warehouse DDL* (`scripts/gen_powerbi_model.py`) and are checked for consistency by
> `tests/test_powerbi.py` (every relationship, column and measure reference exists in the warehouse schema).
> They were **not opened in Power BI Desktop** (not available in the build environment) and the report canvas
> (`.pbix` visuals) was **not authored** – the pages below are a precise visual specification that maps 1:1 to measures in this model.

## Open the model (what works without a ready-made .pbix)
There is **no .pbix in the project**: it has to be built once in Power BI Desktop (free, Windows). Everything needed to do it in ~30 minutes is generated here:

1. **Data.** Either
   * **Snowflake** (intended): run the batch + load first (`docker compose --profile batch run --rm batch-dwh`, then `load-snowflake`). Edit `SupplyChainDWH.pbids` (`YOUR_ACCOUNT` -> your account, e.g. `xy12345.eu-west-1.snowflakecomputing.com`), double-click it, sign in, tick the 11 tables of schema `DWH` (not `STAGING`, not `ETL_*`), **Load** (Import); or
   * **No Snowflake yet:** run only `batch-dwh`, then load the Spark Parquet with the queries in `local_parquet_queries.pq` (instructions at the top of that file). Query names must equal the table names.
2. **Relationships:** follow `RELATIONSHIPS.md` (24 rows, 9 of them inactive), mark `DIM_DATE` as the date table.
3. **Measures:** `measures.dax` - for each block: Modeling > New measure > paste (`Name = expression`), set the format from the header.
4. **Theme:** View > Themes > Browse for themes > `theme.json`.
5. **Pages:** build the 4 pages described below.

`SupplyChain.SemanticModel/` (TMDL) is the same model in Power BI Project format, for Tabular Editor / PBIP workflows. It has not been opened in Desktop.

## Model
| Relationship (many → one) | Active |
|---|---|
| FACT_* → DIM_DATE on purchase date (reviews: creation date) | yes |
| FACT_SHIPMENTS / FACT_ORDER_ITEMS → DIM_GEOGRAPHY (customer) | yes |
| other date keys (approved, carrier, delivered, estimated, shipping limit, answer) and seller geography | no – used with `USERELATIONSHIP` in measures (`Revenue by Delivery Date`, `Revenue by Seller State`) |
| FACT_* → DIM_CUSTOMER, DIM_PRODUCT, DIM_SELLER, DIM_ORDER_STATUS, DIM_PAYMENT_TYPE | yes |

Fact grains: **FACT_SHIPMENTS** = order, **FACT_ORDER_ITEMS** = order line, **FACT_PAYMENTS** = payment, **FACT_REVIEWS** = review.
`DIM_DATE` is marked as the date table (`FULL_DATE`). Implicit measures are discouraged: use the named measures.

## Report pages
**1. Executive overview** – cards: Revenue, Orders, Avg Order Value, On-Time Delivery %, Avg Review Score · line: Revenue + Revenue PM by `DIM_DATE[YEAR_MONTH]` · bar: Revenue by `DIM_PRODUCT[CATEGORY_NAME_EN]` (top 10) · filled map / bar: Revenue by `DIM_GEOGRAPHY[STATE]` · slicers: Year, State, Order status.

**2. Delivery performance** – cards: Late Delivery %, Avg Delivery Days, Avg Delay Days (late orders), Cancellation Rate · column: Late Delivery % by `DIM_DATE[YEAR_MONTH]` · bar: Late Delivery % by customer state · stacked columns: Avg Approval Hours / Avg Transit Days by month · table: worst 10 states with Orders, Late Orders.

**3. Sellers & products** – bar: top 10 sellers by Revenue (`DIM_SELLER[SELLER_ID]`) · bar: Revenue by Seller State (`Revenue by Seller State`) · scatter: Avg Item Price vs Items Sold by category · matrix: category × `DIM_PRODUCT[SIZE_CLASS]` with Revenue · KPI: Late Delivery % by seller state.

**4. Customers & payments** – donut: Payment Value by `DIM_PAYMENT_TYPE[PAYMENT_TYPE]` · column: Reviews by `REVIEW_SCORE` · cards: Avg Review Score, Detractor %, Avg Installments · line: Avg Review Score by month · table: customers by state with Orders and Payment Value.

Tip: filter KPI visuals with `DIM_ORDER_STATUS[ORDER_STATUS] = "delivered"` where noted; `Late Delivery %` is already restricted to delivered orders.
