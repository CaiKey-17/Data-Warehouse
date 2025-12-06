import os
import shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, get_json_object, to_date, from_unixtime, current_timestamp
from pyspark.sql.types import StructType, StructField, LongType, DoubleType, StringType
import psycopg2
from psycopg2.extras import execute_values

# -----------------------------
# Spark session
# -----------------------------
spark = SparkSession.builder \
    .appName("KafkaToParquetAndPostgres") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# -----------------------------
# Config
# -----------------------------
KAFKA_BOOTSTRAP = "localhost:9092"
POSTGRES_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": "dwhdb",
    "user": "dwh",
    "password": "dwhpass"
}

os.makedirs("checkpoint", exist_ok=True)
os.makedirs("parquet_data", exist_ok=True)

# -----------------------------
# Helper: upsert into Postgres
# -----------------------------
def upsert_postgres(df, table, cols, conflict_col):
    if df.count() == 0:
        return

    conn = psycopg2.connect(**POSTGRES_CONFIG)
    cur = conn.cursor()

    records = df.select(*cols).collect()
    tuples = [tuple(r[c] for c in cols) for r in records]

    set_clause = ", ".join([f"{c}=EXCLUDED.{c}" for c in cols if c != conflict_col])
    sql = f"""
        INSERT INTO {table} ({', '.join(cols)})
        VALUES %s
        ON CONFLICT ({conflict_col}) DO UPDATE
        SET {set_clause}
    """
    if tuples:
        execute_values(cur, sql, tuples)
        conn.commit()

    cur.close()
    conn.close()

# -----------------------------
# Write to Parquet & Postgres
# -----------------------------
def write_to_parquet_and_postgres(df, epoch_id, parquet_path, table, cols, conflict_col, mapping=None):
    print(f"\n--- Batch {epoch_id} ---")
    row_count = df.count()
    print(f"Rows in this batch: {row_count}")
    if row_count == 0:
        return

    df.show(5, truncate=False)

    # Xoá parquet cũ trước khi ghi
    if os.path.exists(parquet_path):
        shutil.rmtree(parquet_path)

    # Write Parquet
    df.write.mode("append").parquet(parquet_path)

    # Rename columns
    if mapping:
        for src, tgt in mapping.items():
            if src in df.columns:
                df = df.withColumnRenamed(src, tgt)

    # Add load_ts if missing
    if "load_ts" not in df.columns:
        df = df.withColumn("load_ts", current_timestamp())

    # Keep only required columns
    df = df.select(*cols)

    # Upsert to Postgres
    upsert_postgres(df, table, cols, conflict_col)

# -----------------------------
# Stream creation
# -----------------------------
def create_stream(topic, schema, parquet_path, table, cols, conflict_col, timestamp_col=None, mapping=None):
    df_raw = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .load()

    # Lấy đúng object "after"
    df_after = df_raw.select(get_json_object(col("value").cast("string"), "$.payload.after").alias("after_json"))

    df_after = df_after.filter(col("after_json").isNotNull())

    # Parse JSON với schema chuẩn
    df_parsed = df_after.select(from_json(col("after_json"), schema).alias("data")).select("data.*")

    # Convert timestamp columns
    if timestamp_col and timestamp_col in df_parsed.columns:
        df_parsed = df_parsed.withColumn(
            timestamp_col,
            from_unixtime(col(timestamp_col).cast("double") / 1_000_000).cast("timestamp")
        )
        df_parsed = df_parsed.withColumn("dt", to_date(col(timestamp_col)))

    query = df_parsed.writeStream \
        .foreachBatch(lambda df, eid: write_to_parquet_and_postgres(
            df, eid, parquet_path, table, cols, conflict_col, mapping=mapping
        )) \
        .outputMode("append") \
        .option("checkpointLocation", f"checkpoint/{topic.replace('.', '_')}") \
        .start()

    return query

# -----------------------------
# Schemas
# -----------------------------
schema_customers = StructType([
    StructField("id", LongType()),
    StructField("email", StringType()),
    StructField("name", StringType()),
    StructField("created_at", LongType())
])

schema_products = StructType([
    StructField("id", LongType()),
    StructField("sku", StringType()),
    StructField("name", StringType()),
    StructField("price", DoubleType()),
    StructField("created_at", LongType())
])

# -----------------------------
# Postgres columns
# -----------------------------
DIM_CUSTOMER_COLS = ["customer_id", "name", "email", "load_ts"]
DIM_PRODUCT_COLS = ["product_id", "sku", "name", "price", "load_ts"]

# -----------------------------
# Start streams
# -----------------------------
queries = [
    create_stream(
        topic="shop_postgres.public.customers",
        schema=schema_customers,
        parquet_path="parquet_data/customers",
        table="dim_customer",
        cols=DIM_CUSTOMER_COLS,
        conflict_col="customer_id",
        timestamp_col="created_at",
        mapping={"id": "customer_id"}
    ),
    create_stream(
        topic="shop_postgres.public.products",
        schema=schema_products,
        parquet_path="parquet_data/products",
        table="dim_product",
        cols=DIM_PRODUCT_COLS,
        conflict_col="product_id",
        timestamp_col="created_at",
        mapping={"id": "product_id"}
    )
]

# -----------------------------
# Await termination
# -----------------------------
for q in queries:
    q.awaitTermination()
