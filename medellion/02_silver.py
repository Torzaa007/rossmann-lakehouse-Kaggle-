# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — clean · cast · dedup · DQ
# MAGIC
# MAGIC | ต้นทาง (Bronze) | ปลายทาง (Silver) | แถวที่ไม่ผ่าน DQ |
# MAGIC |---|---|---|
# MAGIC | `rossmann.bronze.stores` | `rossmann.silver.stores` | `rossmann.silver.stores_quarantine` |
# MAGIC | `rossmann.bronze.sales_daily` | `rossmann.silver.sales_daily` | `rossmann.silver.sales_daily_quarantine` |
# MAGIC
# MAGIC **ลำดับต่อตาราง:** แปลงชนิด/ทำความสะอาด → ลบแถวซ้ำ → ตรวจ DQ → แยก "ผ่าน" ไป Silver / "ไม่ผ่าน" ไป quarantine
# MAGIC ทำ `stores` ก่อน เพราะ `sales_daily` ต้องใช้ตรวจว่าทุกสาขามีอยู่จริง (referential integrity)
# MAGIC
# MAGIC **การตัดสินใจจาก data review** (`scripts/00_data_review.ipynb`)
# MAGIC
# MAGIC **stores** (`store.csv`)
# MAGIC
# MAGIC | เรื่อง | จัดการ |
# MAGIC |---|---|
# MAGIC | ปีคู่แข่งเปิด = 1900 (สาขา 815) | quarantine ทั้งสาขา |
# MAGIC | `PromoInterval` ใช้ `Sept` | → `Sep` แล้วแตกเป็น array |
# MAGIC
# MAGIC **sales_daily** (`train.csv`)
# MAGIC
# MAGIC | เรื่อง | จัดการ |
# MAGIC |---|---|
# MAGIC | 180 สาขาหาย 2014-07 → 2014-12 | ไม่เติมค่า เก็บตามจริง (Gold จะแสดงจำนวนสาขาที่มีข้อมูล) |
# MAGIC | เปิดร้านแต่ยอดขาย 0 (54 แถว) | ผ่าน — เป็นไปได้ (ไม่มีคนซื้อ) และต้นทางไม่ได้นิยามวิธีนับลูกค้า |
# MAGIC | ยอดขายของสาขา 815 (758 แถว) | quarantine ตาม — สาขานี้ไม่อยู่ใน `silver.stores` จึงไม่ผ่าน `store_exists` |
# MAGIC | `StateHoliday` 0/a/b/c | → `none / public / easter / christmas` |
# MAGIC | `DayOfWeek` | ตัดออก (คำนวณได้จาก `date`) |
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports & Config

# COMMAND ----------

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

BRONZE = "rossmann.bronze"
SILVER = "rossmann.silver"

MAX_QUARANTINE_RATIO = 0.01  # สัดส่วนแถวที่ยอมให้ไม่ผ่าน DQ ต่อตาราง ก่อนสั่งหยุด pipeline
                             # เพิ่ม = ทนข้อมูลเสียได้มากขึ้น แต่เสี่ยงข้อมูลหายเงียบ ๆ | ลด = เข้มขึ้น หยุดง่ายขึ้น
                             # ตอนนี้คาดว่าจะไม่ผ่าน ~0.005% (54 / 1M แถว) → 1% เผื่อไว้กว้างพอ

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. ฟังก์ชันช่วย
# MAGIC
# MAGIC - `clean_str` — ตัดช่องว่าง และเปลี่ยน `""` เป็น null (CSV บางไฟล์เก็บค่าว่างเป็น `""`)
# MAGIC - `try_cast` — แปลงชนิด ถ้าแปลงไม่ได้ได้ null แทนการ error (Databricks เปิด ANSI mode ซึ่ง `cast` ธรรมดาจะทำให้ทั้ง job พัง)
# MAGIC - `to_bool_01` — `"1"` → true, `"0"` → false, อย่างอื่น → null (ให้ DQ จับ)
# MAGIC - `dedup_latest` — เก็บแถวที่นำเข้าล่าสุดต่อ key
# MAGIC - `apply_dq` — ตรวจทุกกฎ แล้วใส่ชื่อกฎที่ไม่ผ่านไว้ในคอลัมน์ `dq_errors` (array) — แถวที่ array ว่าง = ผ่าน

# COMMAND ----------

def clean_str(col_name: str) -> F.Column:
    """trim + เปลี่ยน string ว่างเป็น null"""
    return F.nullif(F.trim(F.col(col_name)), F.lit(""))


def try_cast(col_name: str, data_type: str) -> F.Column:
    """แปลงชนิดแบบไม่ error: แปลงไม่ได้ → null"""
    return F.expr(f"try_cast(nullif(trim(`{col_name}`), '') AS {data_type})")


def to_bool_01(col_name: str) -> F.Column:
    """'1' → True, '0' → False, ค่าอื่น → null"""
    value = clean_str(col_name)
    return F.when(value == "1", True).when(value == "0", False)


def dedup_latest(df: DataFrame, keys: list[str]) -> DataFrame:
    """เก็บ 1 แถวต่อ key โดยเลือกแถวที่ _ingested_at ล่าสุด
    แถวที่ key เป็น null จะไม่ถูกรวมกัน (ปล่อยให้ DQ จับต่อ)"""
    latest_first = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc())
    return (
        df.withColumn("_row_number", F.row_number().over(latest_first))
        .filter("_row_number = 1")
        .drop("_row_number")
    )


def apply_dq(df: DataFrame, rules: dict[str, F.Column]) -> DataFrame:
    """rules = {ชื่อกฎ: เงื่อนไขที่ "ถูกต้อง"} → เพิ่มคอลัมน์ dq_errors = รายชื่อกฎที่ไม่ผ่าน
    เงื่อนไขที่ได้ null (เช่น เทียบกับค่า null) นับว่า "ไม่ผ่าน" """
    failed_rules = [F.when(~F.coalesce(condition, F.lit(False)), F.lit(name)) for name, condition in rules.items()]
    return df.withColumn("dq_errors", F.array_compact(F.array(*failed_rules)))


def split_and_write(checked_df: DataFrame, table_short_name: str, step: str) -> int:
    """แยกแถวผ่าน/ไม่ผ่าน DQ → ตรวจสัดส่วน → เขียน Silver + quarantine (overwrite)
    คืน: จำนวนแถวที่เขียนลง Silver"""
    passed = checked_df.filter(F.size("dq_errors") == 0).drop("dq_errors", "_raw")
    failed = checked_df.filter(F.size("dq_errors") > 0).withColumn("_quarantined_at", F.current_timestamp())

    n_total = checked_df.count()
    n_failed = failed.count()
    ratio = n_failed / n_total if n_total else 0
    print(f"[{step}] DQ: ผ่าน {n_total - n_failed:,} | ไม่ผ่าน {n_failed:,} ({ratio:.4%}) จาก {n_total:,} แถว")

    if n_failed:
        rule_counts = (failed.select(F.explode("dq_errors").alias("rule")).groupBy("rule").count().orderBy("rule").collect())
        for row in rule_counts:
            print(f"      ✗ {row['rule']:<28}: {row['count']:,}")

    # หยุดก่อนเขียน ถ้าข้อมูลเสียเยอะผิดปกติ → Gold จะไม่ถูกสร้างจากข้อมูลแย่ ๆ
    assert ratio <= MAX_QUARANTINE_RATIO, f"{table_short_name}: ไม่ผ่าน DQ {ratio:.2%} เกินเกณฑ์ {MAX_QUARANTINE_RATIO:.2%}"

    for df, name in [(passed, table_short_name), (failed, f"{table_short_name}_quarantine")]:
        df.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{SILVER}.{name}")

    n_written = spark.table(f"{SILVER}.{table_short_name}").count()
    print(f"[{step}] เขียน {SILVER}.{table_short_name}: {n_written:,} แถว | quarantine: {n_failed:,} แถว")
    return n_written

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. stores — แปลงชนิด / ทำความสะอาด
# MAGIC
# MAGIC | Bronze | Silver | หมายเหตุ |
# MAGIC |---|---|---|
# MAGIC | `Store` | `store_id` int | |
# MAGIC | `StoreType` | `store_type` | a / b / c / d |
# MAGIC | `Assortment` | `assortment` | a → basic, b → extra, c → extended |
# MAGIC | `CompetitionDistance` | `competition_distance_m` int | null = ไม่มีข้อมูลคู่แข่ง |
# MAGIC | `CompetitionOpenSinceMonth/Year` | `competition_open_date` date | วันที่ 1 ของเดือน · ปี ≤ 1900 ไม่ผ่าน DQ |
# MAGIC | `Promo2` | `promo2_active` boolean | |
# MAGIC | `Promo2SinceWeek/Year` | `promo2_start_date` date | วันจันทร์ของสัปดาห์ ISO นั้น |
# MAGIC | `PromoInterval` | `promo2_months` array | `Sept` → `Sep` |

# COMMAND ----------

bronze_stores = spark.table(f"{BRONZE}.stores")
print(f"[3.1] Bronze stores: {bronze_stores.count():,} แถว  {len(bronze_stores.columns)} คอลัมน์")

comp_year = try_cast("CompetitionOpenSinceYear", "int")
comp_month = try_cast("CompetitionOpenSinceMonth", "int")
promo2_year = try_cast("Promo2SinceYear", "int")
promo2_week = try_cast("Promo2SinceWeek", "int")

# วันจันทร์ของสัปดาห์ ISO ที่ 1 = สัปดาห์ที่มีวันที่ 4 ม.ค. → ถอยจาก 4 ม.ค. กลับไปหาวันจันทร์
# dayofweek: อาทิตย์=1 … เสาร์=7 → (dayofweek + 5) % 7 = จำนวนวันที่ต้องถอยไปถึงวันจันทร์
jan_4 = F.make_date(promo2_year, F.lit(1), F.lit(4))
iso_week1_monday = F.date_sub(jan_4, (F.dayofweek(jan_4) + 5) % 7)

promo_interval = F.regexp_replace(clean_str("PromoInterval"), "Sept", "Sep")

stores_typed = bronze_stores.select(
    try_cast("Store", "int").alias("store_id"),
    F.lower(clean_str("StoreType")).alias("store_type"),
    F.lower(clean_str("Assortment")).alias("assortment_code"),
    try_cast("CompetitionDistance", "int").alias("competition_distance_m"),
    # เดือนต้องอยู่ 1–12 ไม่อย่างนั้น make_date จะ error (ปี 1900 ยังแปลงได้ ให้กฎ DQ เป็นคนจับ)
    F.when(comp_year.isNotNull() & comp_month.between(1, 12), F.make_date(comp_year, comp_month, F.lit(1)))
     .alias("competition_open_date"),
    to_bool_01("Promo2").alias("promo2_active"),
    F.when(promo2_week.between(1, 53), F.date_add(iso_week1_monday, (promo2_week - 1) * 7)).alias("promo2_start_date"),
    F.split(promo_interval, ",").alias("promo2_months"),
    "_ingested_at",
    F.struct(*[F.col(c) for c in bronze_stores.columns if not c.startswith("_")]).alias("_raw"),  # ค่าดิบ เก็บไว้ใน quarantine
).withColumn(
    "assortment",
    F.when(F.col("assortment_code") == "a", "basic")
     .when(F.col("assortment_code") == "b", "extra")
     .when(F.col("assortment_code") == "c", "extended"),
)

print(f"[3.2] หลังแปลงชนิด: {len(stores_typed.columns)} คอลัมน์")
stores_typed.printSchema()
display(stores_typed.drop("_raw").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. stores — คัดข้อมูลดี/เสีย แล้วบันทึก

# COMMAND ----------

stores_dedup = dedup_latest(stores_typed, ["store_id"])
print(f"[4.1] หลังลบแถวซ้ำ: {stores_dedup.count():,} แถว (ตัดออก {stores_typed.count() - stores_dedup.count():,})")

stores_checked = apply_dq(stores_dedup, {
    "store_id_not_null":          F.col("store_id").isNotNull(),
    "store_type_valid":           F.col("store_type").isin("a", "b", "c", "d"),
    "assortment_valid":           F.col("assortment").isNotNull(),
    "competition_distance_pos":   F.col("competition_distance_m").isNull() | (F.col("competition_distance_m") > 0),
    # ปี 1900 = ค่าที่น่าจะใส่แทน "ไม่ทราบ" (ห่างจากปีถัดไป 61 ปี) → quarantine ทั้งสาขา
    "competition_year_plausible": F.col("competition_open_date").isNull() | (F.year("competition_open_date") > 1900),
    "promo2_active_not_null":     F.col("promo2_active").isNotNull(),
    # ร่วม Promo2 ⇔ มีวันเริ่ม — ถ้าไม่ตรงกันแปลว่าข้อมูลขัดกันเอง
    "promo2_start_consistent":    F.col("promo2_active") == F.col("promo2_start_date").isNotNull(),
})

n_stores = split_and_write(stores_checked.drop("assortment_code"), "stores", "4.2")
display(spark.table(f"{SILVER}.stores").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. sales_daily — แปลงชนิด / ทำความสะอาด
# MAGIC
# MAGIC | Bronze | Silver |
# MAGIC |---|---|
# MAGIC | `Store` | `store_id` int |
# MAGIC | `Date` | `date` date |
# MAGIC | `Sales` / `Customers` | `sales` / `customers` int |
# MAGIC | `Open` / `Promo` / `SchoolHoliday` | `is_open` / `has_promo` / `is_school_holiday` boolean |
# MAGIC | `StateHoliday` | `state_holiday` (none / public / easter / christmas) |
# MAGIC | `DayOfWeek` | ตัดออก |

# COMMAND ----------

bronze_sales = spark.table(f"{BRONZE}.sales_daily")
print(f"[5.1] Bronze sales_daily: {bronze_sales.count():,} แถว  {len(bronze_sales.columns)} คอลัมน์")

state_holiday_raw = clean_str("StateHoliday")
sales_typed = bronze_sales.select(
    try_cast("Store", "int").alias("store_id"),
    try_cast("Date", "date").alias("date"),           # รูปแบบ yyyy-MM-dd ตรงกับ data review ทุกแถว
    try_cast("Sales", "int").alias("sales"),
    try_cast("Customers", "int").alias("customers"),
    to_bool_01("Open").alias("is_open"),
    to_bool_01("Promo").alias("has_promo"),
    F.when(state_holiday_raw == "0", "none")
     .when(state_holiday_raw == "a", "public")
     .when(state_holiday_raw == "b", "easter")
     .when(state_holiday_raw == "c", "christmas")
     .alias("state_holiday"),
    to_bool_01("SchoolHoliday").alias("is_school_holiday"),
    "_ingested_at",
    F.struct(*[F.col(c) for c in bronze_sales.columns if not c.startswith("_")]).alias("_raw"),
)

print(f"[5.2] หลังแปลงชนิด: {len(sales_typed.columns)} คอลัมน์")
sales_typed.printSchema()
display(sales_typed.drop("_raw").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. sales_daily — คัดข้อมูลดี/เสีย แล้วบันทึก

# COMMAND ----------

sales_dedup = dedup_latest(sales_typed, ["store_id", "date"])
n_before, n_after = sales_typed.count(), sales_dedup.count()
print(f"[6.1] หลังลบแถวซ้ำ: {n_after:,} แถว (ตัดออก {n_before - n_after:,})")

# referential integrity: ติดธง _store_found ให้แถวที่ store_id มีใน silver.stores
known_stores = spark.table(f"{SILVER}.stores").select("store_id").withColumn("_store_found", F.lit(True))
sales_with_store = sales_dedup.join(known_stores, on="store_id", how="left")

sales_checked = apply_dq(sales_with_store, {
    "store_id_not_null":       F.col("store_id").isNotNull(),
    "date_valid":              F.col("date").isNotNull(),
    "sales_non_negative":      F.col("sales") >= 0,
    "customers_non_negative":  F.col("customers") >= 0,
    "flags_not_null":          F.col("is_open").isNotNull() & F.col("has_promo").isNotNull() & F.col("is_school_holiday").isNotNull(),
    "state_holiday_valid":     F.col("state_holiday").isNotNull(),
    "store_exists":            F.col("_store_found").isNotNull(),
    "closed_has_no_sales":     F.col("is_open") | (F.col("sales") == 0),   # ปิดร้าน ⇒ ยอดต้อง 0
    # ไม่มีกฎ "เปิดร้าน ⇒ ยอด > 0": เปิดแต่ยอด 0 เป็นไปได้ (ไม่มีลูกค้า/ไม่มีคนซื้อ)
    # และต้นทางไม่ได้นิยามว่านับลูกค้าตอนเข้าร้านหรือตอนจ่ายเงิน → ให้ผ่านทั้ง 54 แถว
}).drop("_store_found")

n_sales = split_and_write(sales_checked, "sales_daily", "6.2")
display(spark.table(f"{SILVER}.sales_daily").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. สรุป & ดูแถวที่ถูกกักไว้

# COMMAND ----------

print("✅ Silver เสร็จ")
for name in ["stores", "stores_quarantine", "sales_daily", "sales_daily_quarantine"]:
    print(f"   {SILVER}.{name:<24}: {spark.table(f'{SILVER}.{name}').count():>9,} แถว")

# ค่าดิบ (_raw) ช่วยดูว่าทำไมไม่ผ่าน โดยไม่ต้องกลับไปค้นใน Bronze
display(spark.table(f"{SILVER}.sales_daily_quarantine").select("store_id", "date", "sales", "customers", "is_open", "dq_errors", "_raw").limit(10))