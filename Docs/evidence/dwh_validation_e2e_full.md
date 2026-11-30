# DWH validation - batch full1

Result: **81 PASS / 0 WARN / 0 FAIL**

| Status | Check | Detail |
|---|---|---|
| PASS | schema DIM_DATE | matches registry |
| PASS | schema DIM_GEOGRAPHY | matches registry |
| PASS | schema DIM_CUSTOMER | matches registry |
| PASS | schema DIM_SELLER | matches registry |
| PASS | schema DIM_PRODUCT | matches registry |
| PASS | schema DIM_PAYMENT_TYPE | matches registry |
| PASS | schema DIM_ORDER_STATUS | matches registry |
| PASS | schema FACT_SHIPMENTS | matches registry |
| PASS | schema FACT_ORDER_ITEMS | matches registry |
| PASS | schema FACT_PAYMENTS | matches registry |
| PASS | schema FACT_REVIEWS | matches registry |
| PASS | PK not null DIM_DATE | 0 violations |
| PASS | PK unique DIM_DATE | 0 violations |
| PASS | PK not null DIM_GEOGRAPHY | 0 violations |
| PASS | PK unique DIM_GEOGRAPHY | 0 violations |
| PASS | PK not null DIM_CUSTOMER | 0 violations |
| PASS | PK unique DIM_CUSTOMER | 0 violations |
| PASS | PK not null DIM_SELLER | 0 violations |
| PASS | PK unique DIM_SELLER | 0 violations |
| PASS | PK not null DIM_PRODUCT | 0 violations |
| PASS | PK unique DIM_PRODUCT | 0 violations |
| PASS | PK not null DIM_PAYMENT_TYPE | 0 violations |
| PASS | PK unique DIM_PAYMENT_TYPE | 0 violations |
| PASS | PK not null DIM_ORDER_STATUS | 0 violations |
| PASS | PK unique DIM_ORDER_STATUS | 0 violations |
| PASS | PK not null FACT_SHIPMENTS | 0 violations |
| PASS | PK unique FACT_SHIPMENTS | 0 violations |
| PASS | PK not null FACT_ORDER_ITEMS | 0 violations |
| PASS | PK unique FACT_ORDER_ITEMS | 0 violations |
| PASS | PK not null FACT_PAYMENTS | 0 violations |
| PASS | PK unique FACT_PAYMENTS | 0 violations |
| PASS | PK not null FACT_REVIEWS | 0 violations |
| PASS | PK unique FACT_REVIEWS | 0 violations |
| PASS | FK DIM_CUSTOMER.GEOGRAPHY_KEY -> DIM_GEOGRAPHY.GEOGRAPHY_KEY | 0 violations |
| PASS | FK DIM_SELLER.GEOGRAPHY_KEY -> DIM_GEOGRAPHY.GEOGRAPHY_KEY | 0 violations |
| PASS | FK FACT_SHIPMENTS.CUSTOMER_KEY -> DIM_CUSTOMER.CUSTOMER_KEY | 0 violations |
| PASS | FK FACT_SHIPMENTS.CUSTOMER_GEOGRAPHY_KEY -> DIM_GEOGRAPHY.GEOGRAPHY_KEY | 0 violations |
| PASS | FK FACT_SHIPMENTS.ORDER_STATUS_KEY -> DIM_ORDER_STATUS.ORDER_STATUS_KEY | 0 violations |
| PASS | FK FACT_SHIPMENTS.PURCHASE_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_SHIPMENTS.APPROVED_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_SHIPMENTS.CARRIER_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_SHIPMENTS.DELIVERED_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_SHIPMENTS.ESTIMATED_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.SHIPMENT_KEY -> FACT_SHIPMENTS.SHIPMENT_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.CUSTOMER_KEY -> DIM_CUSTOMER.CUSTOMER_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.PRODUCT_KEY -> DIM_PRODUCT.PRODUCT_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.SELLER_KEY -> DIM_SELLER.SELLER_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.SELLER_GEOGRAPHY_KEY -> DIM_GEOGRAPHY.GEOGRAPHY_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.CUSTOMER_GEOGRAPHY_KEY -> DIM_GEOGRAPHY.GEOGRAPHY_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.ORDER_STATUS_KEY -> DIM_ORDER_STATUS.ORDER_STATUS_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.PURCHASE_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.SHIPPING_LIMIT_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.DELIVERED_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_ORDER_ITEMS.ESTIMATED_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_PAYMENTS.SHIPMENT_KEY -> FACT_SHIPMENTS.SHIPMENT_KEY | 0 violations |
| PASS | FK FACT_PAYMENTS.CUSTOMER_KEY -> DIM_CUSTOMER.CUSTOMER_KEY | 0 violations |
| PASS | FK FACT_PAYMENTS.PAYMENT_TYPE_KEY -> DIM_PAYMENT_TYPE.PAYMENT_TYPE_KEY | 0 violations |
| PASS | FK FACT_PAYMENTS.PURCHASE_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_REVIEWS.SHIPMENT_KEY -> FACT_SHIPMENTS.SHIPMENT_KEY | 0 violations |
| PASS | FK FACT_REVIEWS.CUSTOMER_KEY -> DIM_CUSTOMER.CUSTOMER_KEY | 0 violations |
| PASS | FK FACT_REVIEWS.CREATION_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | FK FACT_REVIEWS.ANSWER_DATE_KEY -> DIM_DATE.DATE_KEY | 0 violations |
| PASS | reconcile rows orders: kept == fact | fact=1,500 kept=1,500 |
| PASS | reconcile rows orders: read == kept + rejected | read=1,500 kept=1,500 rejected=0 |
| PASS | reconcile rows items: kept == fact | fact=1,787 kept=1,787 |
| PASS | reconcile rows items: read == kept + rejected | read=1,793 kept=1,787 rejected=6 |
| PASS | reconcile rows payments: kept == fact | fact=1,547 kept=1,547 |
| PASS | reconcile rows payments: read == kept + rejected | read=1,547 kept=1,547 rejected=0 |
| PASS | reconcile rows reviews: kept == fact | fact=1,453 kept=1,453 |
| PASS | reconcile rows reviews: read == kept + rejected | read=1,453 kept=1,453 rejected=0 |
| PASS | reconcile sum items_price | fact=198,838.95 clean=198,838.95 |
| PASS | reconcile sum items_freight | fact=35,843.73 clean=35,843.73 |
| PASS | reconcile sum payments_value | fact=235,430.94 clean=235,430.94 |
| PASS | shipments.ITEMS_VALUE == order_items.PRICE | 198,838.95 vs 198,838.95 |
| PASS | shipments.ITEM_COUNT == #order_items | 1,787 vs 1,787 |
| PASS | order_items.ITEM_TOTAL = PRICE + FREIGHT | 0 violations |
| PASS | IS_LATE implies IS_DELIVERED | 0 violations |
| PASS | DELIVERY_DAYS >= 0 | 0 violations |
| PASS | review score within 1..5 | 0 violations |
| PASS | price > 0 | 0 violations |
| PASS | delivered date not before purchase date | 0 violations |
