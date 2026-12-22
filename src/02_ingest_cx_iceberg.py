import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. Muat konfigurasi dari .env
load_dotenv()

pg_host = os.getenv("POSTGRES_HOST", "localhost")
pg_port = os.getenv("POSTGRES_PORT", "5432")
pg_user = os.getenv("POSTGRES_USER")
pg_pass = os.getenv("POSTGRES_PASSWORD")
catalog_db = os.getenv("ICEBERG_CATALOG_DB", "iceberg_catalog")

s3_endpoint = os.getenv("S3_ENDPOINT", "http://localhost:8333")
s3_access = os.getenv("S3_ACCESS_KEY", "any_key")
s3_secret = os.getenv("S3_SECRET_KEY", "any_secret")
warehouse_path = os.getenv("S3_WAREHOUSE_PATH", "s3a://lakehouse/warehouse")

packages = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
    "org.postgresql:postgresql:42.7.3",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])

spark = (
    SparkSession.builder
    .appName("IcebergV2CXIngestion")
    .master("local[1]")
    .config("spark.jars.packages", packages)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
    .config("spark.sql.catalog.local.uri", f"jdbc:postgresql://{pg_host}:{pg_port}/{catalog_db}")
    .config("spark.sql.catalog.local.jdbc.user", pg_user)
    .config("spark.sql.catalog.local.jdbc.password", pg_pass)
    .config("spark.sql.catalog.local.warehouse", warehouse_path)
    .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
    .config("spark.hadoop.fs.s3a.access.key", s3_access)
    .config("spark.hadoop.fs.s3a.secret.key", s3_secret)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.driver.memory", "2g")
    .config("spark.driver.extraJavaOptions", "-XX:+UseParallelGC -Xshare:off -XX:TieredStopAtLevel=1")
    .config("spark.executor.extraJavaOptions", "-XX:+UseParallelGC -Xshare:off -XX:TieredStopAtLevel=1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n=== 1. BACA & BERSIHKAN CSV CUSTOMER SUPPORT TICKETS ===")
raw_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("multiLine", "true")
    .option("escape", '"')
    .csv("data/customer_support_tickets.csv")
)

# Normalisasi nama kolom menjadi snake_case agar rapi di Iceberg & SQL
clean_df = (
    raw_df.select(
        F.col("Ticket ID").cast("int").alias("ticket_id"),
        F.col("Customer Name").alias("customer_name"),
        F.col("Customer Email").alias("customer_email"),
        F.col("Customer Age").cast("int").alias("customer_age"),
        F.col("Customer Gender").alias("customer_gender"),
        F.col("Product Purchased").alias("product_purchased"),
        F.to_date(F.col("Date of Purchase")).alias("date_of_purchase"),
        F.col("Ticket Type").alias("ticket_type"),
        F.col("Ticket Subject").alias("ticket_subject"),
        F.col("Ticket Status").alias("ticket_status"),
        F.col("Ticket Priority").alias("ticket_priority"),
        F.col("Ticket Channel").alias("ticket_channel"),
        F.col("First Response Time").alias("first_response_time"),
        F.col("Time to Resolution").alias("time_to_resolution"),
        F.col("Customer Satisfaction Rating").cast("double").alias("csat_rating"),
    )
    .filter(F.col("ticket_id").isNotNull())
    .withColumn("updated_at", F.current_timestamp())
)

total_rows = clean_df.count()
print(f"Total baris valid dari CSV: {total_rows}")

# Bagi menjadi 80% Batch 1 (initial load) dan 20% Batch 2 (tiket baru)
batch1_df, batch2_new_df = clean_df.randomSplit([0.8, 0.2], seed=42)

print("\n=== 2. SNAPSHOT 1: INITIAL LOAD (80% DATA) KE ICEBERG ===")
spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")
spark.sql("DROP TABLE IF EXISTS local.silver.cx_tickets")

batch1_df.writeTo("local.silver.cx_tickets").using("iceberg").create()

print("Distribusi Status - Snapshot 1 (Initial Load):")
spark.sql("""
    SELECT ticket_status, COUNT(*) AS total
    FROM local.silver.cx_tickets
    GROUP BY ticket_status
    ORDER BY total DESC
""").show()

print("\n=== 3. SIAPKAN BATCH 2 (TIKET BARU + SIMULASI UPDATE STATUS) ===")
# Ambil maksimal 500 tiket lama yang belum 'Closed', lalu ubah menjadi 'Closed' + CSAT 5.0
updated_old_tickets_df = (
    batch1_df
    .filter(F.col("ticket_status") != "Closed")
    .limit(500)
    .withColumn("ticket_status", F.lit("Closed"))
    .withColumn("csat_rating", F.lit(5.0))
    .withColumn("updated_at", F.current_timestamp())
)

# Gabungkan tiket baru + tiket lama yang statusnya di-update
batch2_upsert_df = batch2_new_df.unionByName(updated_old_tickets_df)
batch2_upsert_df.createOrReplaceTempView("staging_batch2")

print(f"Jumlah baris Batch 2 (Upsert): {batch2_upsert_df.count()} "
      f"(Tiket baru: {batch2_new_df.count()}, Update status: {updated_old_tickets_df.count()})")

print("\n=== 4. SNAPSHOT 2: UPSERT BATCH 2 (ICEBERG OVERWRITE SNAPSHOT) ===")
# Ambil tiket lama dari Snapshot 1 yang TIDAK ada di batch2_upsert_df
unchanged_df = batch1_df.join(
    batch2_upsert_df.select("ticket_id"),
    on="ticket_id",
    how="left_anti"
)

# Gabungkan tiket lama yang tidak berubah + batch2 (tiket baru & tiket yang di-update)
final_df = unchanged_df.unionByName(batch2_upsert_df)

# Tulis sebagai Snapshot 2 ke tabel Iceberg
final_df.writeTo("local.silver.cx_tickets").overwritePartitions()

print("Distribusi Status - Snapshot 2 (Setelah MERGE INTO):")
spark.sql("""
    SELECT ticket_status, COUNT(*) AS total
    FROM local.silver.cx_tickets
    GROUP BY ticket_status
    ORDER BY total DESC
""").show()

print("\n=== 5. RIWAYAT SNAPSHOT & TIME TRAVEL COMPARISON ===")
snapshots_df = spark.sql("""
    SELECT committed_at, snapshot_id, operation
    FROM local.silver.cx_tickets.snapshots
    ORDER BY committed_at ASC
""")
snapshots_df.show(truncate=False)

first_snap = snapshots_df.collect()[0]["snapshot_id"]
latest_snap = snapshots_df.collect()[-1]["snapshot_id"]

count_s1 = spark.read.option("snapshot-id", first_snap).table("local.silver.cx_tickets").count()
count_s2 = spark.read.option("snapshot-id", latest_snap).table("local.silver.cx_tickets").count()

print(f"Total tiket pada Snapshot 1 ({first_snap}): {count_s1}")
print(f"Total tiket pada Snapshot 2 ({latest_snap}): {count_s2}")

spark.stop()
print("\nSELESAI! Dataset CX berhasil masuk ke Apache Iceberg dengan MERGE INTO & Time Travel.")