# Power BI – semantic model and report specification

**Source:** Snowflake `SUPPLY_CHAIN_DWH.DWH` (star schema built by the Spark batch pipeline). Import mode (data refreshes after each load).

> **Verification status.** The semantic model, relationships, DAX and Power Query below are *generated from the same
> model registry as the warehouse DDL* (`scripts/gen_powerbi_model.py`) and are checked for consistency by
> `tests/test_powerbi.py` (every relationship, column and measure reference exists in the warehouse schema).
> They were **not opened in Power BI Desktop** (not available in the build environment) and the report canvas
> (`.pbix` visuals) was **not authored** – the pages below are a precise visual specification that maps 1:1 to measures in this model.

## Open the model
1. **Quick start:** double-click `SupplyChainDWH.pbids` (edit the server first), sign in with your Snowflake user, tick the 11 `DWH` tables, *Load*; Desktop auto-detects most relationships from the `*_KEY` columns.
2. **Full model (recommended):** open the folder `SupplyChain.SemanticModel/definition` with *Tabular Editor* (File → Open → From Folder) or place it in a PBIP project (`<name>.SemanticModel/`) and open with Power BI Desktop (enable *Power BI Project (.pbip)* preview). Then edit the three parameters in `expressions.tmdl` (`SnowflakeServer`, `SnowflakeWarehouse`, `SnowflakeDatabase`) and refresh.
3. Apply `theme.json` (View → Themes → Browse for themes).

Measures live in `measures.dax` (and inside the model, grouped in display folders Sales / Orders / Delivery / Payments / Customer).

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
