import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession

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
    .appName("IcebergV2GoldCXKPI")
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
    .config("spark.driver.extraJavaOptions", "-XX:+UseParallelGC")
    .config("spark.executor.extraJavaOptions", "-XX:+UseParallelGC")
    .config("spark.driver.extraClassPath", "/jars/org.postgresql_postgresql-42.7.3.jar")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n=== 1. BACA SILVER LAYER (ICEBERG) KE PANDAS ===")
pdf = (
    spark.table("local.silver.cx_tickets")
    .select("ticket_status", "ticket_priority", "ticket_channel", "csat_rating")
    .toPandas()
)
print(f"Total tiket dibaca dari Silver Layer: {len(pdf)}")

spark.sql("CREATE NAMESPACE IF NOT EXISTS local.gold")

print("\n=== 2. BUAT GOLD TABLE: KPI BY STATUS & PRIORITY ===")
kpi_sp_pdf = (
    pdf.groupby(["ticket_status", "ticket_priority"], as_index=False)
    .agg(
        total_tickets=("csat_rating", "size"),
        avg_csat=("csat_rating", "mean"),
    )
)
kpi_sp_pdf["avg_csat"] = kpi_sp_pdf["avg_csat"].round(2)
kpi_sp_pdf = kpi_sp_pdf.sort_values(["ticket_status", "ticket_priority"])

spark.sql("DROP TABLE IF EXISTS local.gold.cx_kpi_by_status_priority")
spark.createDataFrame(kpi_sp_pdf).writeTo("local.gold.cx_kpi_by_status_priority").using("iceberg").create()
print(kpi_sp_pdf.to_string(index=False))

print("\n=== 3. BUAT GOLD TABLE: KPI BY CHANNEL ===")
pdf["is_closed"] = (pdf["ticket_status"] == "Closed").astype(int)
kpi_ch_pdf = (
    pdf.groupby("ticket_channel", as_index=False)
    .agg(
        total_tickets=("csat_rating", "size"),
        closed_tickets=("is_closed", "sum"),
        avg_csat=("csat_rating", "mean"),
    )
)
kpi_ch_pdf["avg_csat"] = kpi_ch_pdf["avg_csat"].round(2)
kpi_ch_pdf["resolution_rate_pct"] = ((kpi_ch_pdf["closed_tickets"] / kpi_ch_pdf["total_tickets"]) * 100).round(2)
kpi_ch_pdf = kpi_ch_pdf.sort_values("total_tickets", ascending=False)

spark.sql("DROP TABLE IF EXISTS local.gold.cx_kpi_by_channel")
spark.createDataFrame(kpi_ch_pdf).writeTo("local.gold.cx_kpi_by_channel").using("iceberg").create()
print(kpi_ch_pdf.to_string(index=False))

spark.stop()
print("\nSELESAI! Gold Layer KPI CX berhasil dibuat di Apache Iceberg.")