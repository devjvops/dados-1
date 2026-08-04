from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


COMMON_ORDER_FIELDS = [
    StructField("event_id", StringType(), False),
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DecimalType(12, 2), True),
    StructField("total_amount", DecimalType(12, 2), True),
    StructField("currency", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("status", StringType(), True),
    StructField("order_created_at", TimestampType(), True),
    StructField("order_updated_at", TimestampType(), True),
    StructField("ingestion_at", TimestampType(), True),
    StructField("source_system", StringType(), True),
    StructField("customer_city", StringType(), True),
    StructField("customer_state", StringType(), True),
    StructField("postal_code", StringType(), True),
    StructField("event_version", IntegerType(), True),
]


ORDERS_SCHEMA_24 = StructType(
    COMMON_ORDER_FIELDS
)


ORDERS_SCHEMA_26 = StructType(
    [
        *COMMON_ORDER_FIELDS,
        StructField(
            "discount_percent",
            DecimalType(5, 2),
            True,
        ),
        StructField(
            "coupon_code",
            StringType(),
            True,
        ),
        StructField(
            "sales_channel",
            StringType(),
            True,
        ),
    ]
)