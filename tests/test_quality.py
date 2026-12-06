from pyspark.sql import functions as F

from lakehouse.quality import dedupe_latest, validate
from lakehouse.rules import silver_config

ORDER_COLS = ["order_id", "customer_id", "order_status",
              "order_purchase_timestamp", "order_approved_at",
              "order_delivered_carrier_date", "order_delivered_customer_date",
              "order_estimated_delivery_date"]


def order_row(status="delivered", purchase="2018-01-01 10:00:00",
              delivered="2018-01-05 10:00:00"):
    return ("o1", "c1", status, purchase, "2018-01-01 11:00:00",
            "2018-01-02 10:00:00", delivered, "2018-01-10 00:00:00")


def failed_rules(spark, rows, cols, cfg):
    schema = ", ".join(f"{c} string" for c in cols)   # Bronze is all strings
    df = spark.createDataFrame(rows, schema)
    return validate(df, cfg).collect()[0]["_failed_rules"]


def test_valid_delivered_order_passes(spark):
    result = failed_rules(spark, [order_row()], ORDER_COLS, silver_config["orders"])
    assert result == []


def test_delivered_without_delivery_date_fails(spark):
    result = failed_rules(spark, [order_row(delivered=None)], ORDER_COLS, silver_config["orders"])
    assert result == ["delivered_has_delivery_date"]


def test_canceled_without_delivery_date_passes(spark):
    result = failed_rules(spark, [order_row(status="canceled", delivered=None)],
                          ORDER_COLS, silver_config["orders"])
    assert result == []


def test_delivery_before_purchase_fails(spark):
    result = failed_rules(spark, [order_row(delivered="2017-12-01 10:00:00")],
                          ORDER_COLS, silver_config["orders"])
    assert "delivery_after_purchase" in result


def test_unknown_status_fails(spark):
    result = failed_rules(spark, [order_row(status="weird")], ORDER_COLS, silver_config["orders"])
    assert "status_is_known" in result


def test_unparseable_purchase_date_fails(spark):
    result = failed_rules(spark, [order_row(purchase="not-a-date")],
                          ORDER_COLS, silver_config["orders"])
    assert "purchase_ts_valid" in result


def test_negative_price_fails(spark):
    cols = ["order_id", "order_item_id", "product_id", "seller_id",
            "shipping_limit_date", "price", "freight_value"]
    rows = [("o1", "1", "p1", "s1", "2018-01-01 10:00:00", "-5.00", "2.00")]
    result = failed_rules(spark, rows, cols, silver_config["order_items"])
    assert "price_non_negative" in result


def test_state_is_trimmed_and_uppercased(spark):
    cols = ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
            "customer_city", "customer_state"]
    df = spark.createDataFrame([("c1", "u1", "01000", " Sao Paulo ", " sp ")], cols)
    row = validate(df, silver_config["customers"]).collect()[0]
    assert row["customer_state"] == "SP"
    assert row["customer_city"] == "sao paulo"
    assert row["_failed_rules"] == []


def test_dedupe_keeps_latest_ingested_row(spark):
    df = (spark.createDataFrame(
            [("o1", "created", "2026-01-01 00:00:00"),
             ("o1", "canceled", "2026-02-01 00:00:00")],
            ["order_id", "order_status", "_ingested_at"])
          .withColumn("_ingested_at", F.to_timestamp("_ingested_at")))
    rows = dedupe_latest(df, ["order_id"]).collect()
    assert len(rows) == 1
    assert rows[0]["order_status"] == "canceled"
