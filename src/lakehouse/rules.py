silver_config = {
    "orders": {
        "bronze": "bronze_orders", "silver": "silver_orders",
        "keys": ["order_id"],
        "casts": {
            "order_purchase_timestamp": "timestamp",
            "order_approved_at": "timestamp",
            "order_delivered_carrier_date": "timestamp",
            "order_delivered_customer_date": "timestamp",
            "order_estimated_delivery_date": "timestamp",
        },
        "transforms": {"order_status": "lower(order_status)"},
        "rules": {
            "order_id_not_null": "order_id IS NOT NULL",
            "customer_id_not_null": "customer_id IS NOT NULL",
            "purchase_ts_valid": "order_purchase_timestamp IS NOT NULL",
            "status_is_known": "order_status IN ('delivered','shipped','canceled','unavailable','invoiced','processing','created','approved')",
            "delivered_has_delivery_date": "order_status != 'delivered' OR order_delivered_customer_date IS NOT NULL",
            "delivery_after_purchase": "order_delivered_customer_date IS NULL OR order_delivered_customer_date >= order_purchase_timestamp",
        },
    },
    "customers": {
        "bronze": "bronze_customers", "silver": "silver_customers",
        "keys": ["customer_id"],
        "casts": {},
        "transforms": {
            "customer_state": "upper(customer_state)",
            "customer_city": "lower(customer_city)",
        },
        "rules": {
            "customer_id_not_null": "customer_id IS NOT NULL",
            "unique_id_not_null": "customer_unique_id IS NOT NULL",
            "state_is_two_letters": "length(customer_state) = 2",
        },
    },
    "order_items": {
        "bronze": "bronze_order_items", "silver": "silver_order_items",
        "keys": ["order_id", "order_item_id"],
        "casts": {
            "order_item_id": "int",
            "shipping_limit_date": "timestamp",
            "price": "decimal(10,2)",
            "freight_value": "decimal(10,2)",
        },
        "transforms": {},
        "rules": {
            "order_id_not_null": "order_id IS NOT NULL",
            "item_id_valid": "order_item_id IS NOT NULL AND order_item_id > 0",
            "price_non_negative": "price IS NOT NULL AND price >= 0",
            "freight_non_negative": "freight_value IS NOT NULL AND freight_value >= 0",
        },
    },
}
