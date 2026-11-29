# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — นำ CSV ดิบเข้าเป็นตาราง Delta
# MAGIC
# MAGIC | ต้นทาง (Volume) | ปลายทาง (Delta) |
# MAGIC |---|---|
# MAGIC | `/Volumes/rossmann/landing/raw/train.csv` | `rossmann.bronze.sales_daily` |
# MAGIC | `/Volumes/rossmann/landing/raw/store.csv` | `rossmann.bronze.stores` |
# MAGIC
# MAGIC หลักของ Bronze: **เก็บตามจริง ไม่แก้ค่า** — ทุกคอลัมน์เป็น string และเพิ่ม metadata 2 คอลัมน์
# MAGIC - `_ingested_at` เวลาที่นำเข้า · `_source_file` ไฟล์ต้นทาง → ย้อนดูได้ว่าแถวไหนมาจากไหน เมื่อไร
# MAGIC
# MAGIC การแก้/แปลงชนิดข้อมูลทั้งหมดทำใน Silver · รันบน Databricks (ตัวแปร `spark` และ `display()` มีให้อยู่แล้ว)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports & Config

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

RAW_DIR = "/Volumes/rossmann/landing/raw"  # Volume ที่อัปโหลด CSV ไว้ (สร้างจาก sql/00_setup.sql)
BRONZE_SCHEMA = "rossmann.bronze"          # schema ปลายทาง

# ไฟล์ต้นทาง → ชื่อตาราง Bronze (ใช้ชื่อที่สื่อความหมายแทนชื่อไฟล์จาก Kaggle)
SOURCES = {
    "train.csv": "sales_daily",
    "store.csv": "stores",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. ฟังก์ชันอ่าน / เขียน

# COMMAND ----------

def read_raw_csv(path: str) -> DataFrame:
    """อ่าน CSV แบบไม่ตีความชนิดข้อมูล
    รับ: path ไฟล์ใน Volume | คืน: DataFrame ทุกคอลัมน์เป็น string + _ingested_at, _source_file"""
    return (
        spark.read
        .option("header", True)
        # False = ทุกคอลัมน์เป็น string → เก็บค่าดิบตามจริง (เช่น StateHoliday ที่มี 0 กับ "0" ปน)
        # ถ้า True Spark จะเดาชนิดเอง → อาจแปลงผิดเงียบ ๆ และต้องอ่านไฟล์ 2 รอบ (ช้ากว่า)
        .option("inferSchema", False)
        .csv(path)
        .withColumn("_ingested_at", F.current_timestamp())
        # _metadata.file_path = path จริงของไฟล์ที่แถวนั้นมา (input_file_name() ใช้ไม่ได้ใน Unity Catalog)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def write_bronze(df: DataFrame, table_name: str) -> None:
    """เขียน df ทับตาราง Delta ทั้งตาราง (full load)
    overwrite = รันซ้ำกี่รอบก็ได้ผลเท่าเดิม (idempotent) ไม่เกิดแถวซ้ำ
    overwriteSchema = ถ้าไฟล์ต้นทางเพิ่ม/ลดคอลัมน์ ให้ schema ตารางเปลี่ยนตาม แทนที่จะ error"""
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(table_name)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. ลองอ่านไฟล์ก่อนเขียน 

# COMMAND ----------

preview_df = read_raw_csv(f"{RAW_DIR}/train.csv")
print(f"[3] train.csv: {preview_df.count():,} แถว  {len(preview_df.columns)} คอลัมน์")
preview_df.printSchema()
display(preview_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. นำเข้าทุกไฟล์เป็นตาราง Bronze

# COMMAND ----------

results = []
for step, (file_name, table_short_name) in enumerate(SOURCES.items(), start=1):
    source_path = f"{RAW_DIR}/{file_name}"
    table_name = f"{BRONZE_SCHEMA}.{table_short_name}"

    raw_df = read_raw_csv(source_path)
    n_source_rows = raw_df.count()
    print(f"[4.{step}a] อ่าน {file_name:<10}: {n_source_rows:>9,} แถว  {len(raw_df.columns)} คอลัมน์")

    write_bronze(raw_df, table_name)
    n_table_rows = spark.table(table_name).count()
    print(f"[4.{step}b] เขียน {table_name:<26}: {n_table_rows:>9,} แถว")

    # จำนวนแถวต้องเท่ากัน — Bronze ห้ามทำแถวหาย
    assert n_table_rows == n_source_rows, f"{table_name}: แถวไม่ตรง ({n_source_rows} → {n_table_rows})"
    results.append((file_name, table_name, n_table_rows))

print()
print("✅ Bronze เสร็จ")
for file_name, table_name, n_rows in results:
    print(f"   {file_name:<10} → {table_name:<26} {n_rows:>9,} แถว")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. ตรวจผล
# MAGIC ทุกคอลัมน์ต้องเป็น `string` ยกเว้น `_ingested_at` (timestamp)

# COMMAND ----------

display(spark.table(f"{BRONZE_SCHEMA}.sales_daily").limit(5))
display(spark.table(f"{BRONZE_SCHEMA}.stores").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. ประวัติเวอร์ชันของตาราง (`_delta_log`)
# MAGIC รันซ้ำแต่ละครั้งจะเพิ่ม 1 เวอร์ชัน

# COMMAND ----------

display(
    spark.sql(f"DESCRIBE HISTORY {BRONZE_SCHEMA}.sales_daily")
    .select("version", "timestamp", "operation", "operationMetrics.numOutputRows")
)