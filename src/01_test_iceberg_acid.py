import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# Muat variabel dari .env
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
    .appName("IcebergV2AcidTimeTravel")
    .config("spark.jars.packages", packages)
    # Aktifkan ekstensi SQL Apache Iceberg
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    # Catalog "local" pakai JDBC Catalog (PostgreSQL)
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
    .config("spark.sql.catalog.local.uri", f"jdbc:postgresql://{pg_host}:{pg_port}/{catalog_db}")
    .config("spark.sql.catalog.local.jdbc.user", pg_user)
    .config("spark.sql.catalog.local.jdbc.password", pg_pass)
    .config("spark.sql.catalog.local.warehouse", warehouse_path)
    # Koneksi S3A ke SeaweedFS
    .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
    .config("spark.hadoop.fs.s3a.access.key", s3_access)
    .config("spark.hadoop.fs.s3a.secret.key", s3_secret)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("\n=== 1. MEMBUAT NAMESPACE & TABEL ICEBERG ===")
spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")
spark.sql("DROP TABLE IF EXISTS local.silver.orders_demo")
spark.sql("""
    CREATE TABLE local.silver.orders_demo (
        order_id STRING,
        customer_state STRING,
        order_status STRING,
        total_amount DOUBLE
    )
    USING iceberg
""")

print("\n=== 2. SNAPSHOT 1: INSERT AWAL ===")
spark.sql("""
    INSERT INTO local.silver.orders_demo VALUES
    ('ORD-001', 'SP', 'processing', 150.00),
    ('ORD-002', 'RJ', 'processing', 200.50),
    ('ORD-003', 'MG', 'shipped',    99.90)
""")
spark.sql("SELECT * FROM local.silver.orders_demo ORDER BY order_id").show()

print("\n=== 3. SNAPSHOT 2: ACID UPDATE ===")
spark.sql("""
    UPDATE local.silver.orders_demo
    SET order_status = 'delivered', total_amount = 165.00
    WHERE order_id = 'ORD-001'
""")
spark.sql("SELECT * FROM local.silver.orders_demo ORDER BY order_id").show()

print("\n=== 4. SNAPSHOT 3: ACID DELETE ===")
spark.sql("""
    DELETE FROM local.silver.orders_demo
    WHERE order_id = 'ORD-002'
""")
spark.sql("SELECT * FROM local.silver.orders_demo ORDER BY order_id").show()

print("\n=== 5. LIHAT RIWAYAT SNAPSHOT (TIME TRAVEL HISTORY) ===")
snapshots_df = spark.sql("""
    SELECT committed_at, snapshot_id, operation
    FROM local.silver.orders_demo.snapshots
    ORDER BY committed_at ASC
""")
snapshots_df.show(truncate=False)

# Ambil snapshot_id pertama (saat 3 baris masih utuh)
first_snapshot_id = snapshots_df.collect()[0]["snapshot_id"]
print(f"\n=== 6. TIME TRAVEL: BACA DATA DI SNAPSHOT PERTAMA ({first_snapshot_id}) ===")
spark.read.option("snapshot-id", first_snapshot_id).table("local.silver.orders_demo").orderBy("order_id").show()

print(f"\n=== 7. ROLLBACK TABEL KE SNAPSHOT PERTAMA ({first_snapshot_id}) ===")
spark.sql(f"CALL local.system.rollback_to_snapshot('local.silver.orders_demo', {first_snapshot_id})")
spark.sql("SELECT * FROM local.silver.orders_demo ORDER BY order_id").show()

spark.stop()
print("\nSELESAI! ACID Transactions & Time Travel berhasil dijalankan.")