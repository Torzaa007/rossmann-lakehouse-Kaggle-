# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold — star schema + ตารางสรุป
# MAGIC
# MAGIC | ต้นทาง | ปลายทาง |
# MAGIC |---|---|
# MAGIC | `rossmann.silver.stores` | `rossmann.gold.dim_store` |
# MAGIC | `rossmann.silver.sales_daily` | `rossmann.gold.dim_date`, `rossmann.gold.fact_sales` |
# MAGIC | `rossmann.gold.fact_sales` | `rossmann.gold.agg_store_monthly` |
# MAGIC
# MAGIC Schema, grain และเหตุผลการออกแบบ: [`docs/gold_data_model.md`](../docs/gold_data_model.md)
# MAGIC
# MAGIC ทุกตารางผ่านการตรวจก่อนเขียน — ถ้ามีบรรทัด ✗ notebook จะหยุดและไม่เขียนตารางนั้น

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports & Config

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SILVER = "rossmann.silver"
GOLD = "rossmann.gold"

COMPETITION_DISTANCE_BINS_M = (1_000, 5_000)  # จุดตัดกลุ่มระยะคู่แข่ง (เมตร) → "<1 km" / "1-5 km" / ">5 km"
                                              # เพิ่มค่า = กลุ่ม "ใกล้" ใหญ่ขึ้น | ลดค่า = แยกเฉพาะสาขาที่คู่แข่งติดกันจริง ๆ
                                              # data review: ค่ากลาง ~2.3 km → 1 / 5 km แบ่งสาขาได้ไม่เทไปกลุ่มเดียว

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. ฟังก์ชันช่วย

# COMMAND ----------

def print_null_counts(df: DataFrame, step: str) -> None:
    """พิมพ์จำนวน null ของทุกคอลัมน์ (เฉพาะคอลัมน์ที่มี null)"""
    null_counts = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
    with_nulls = {name: n for name, n in null_counts.items() if n}
    print(f"[{step}] null ต่อคอลัมน์: {'ไม่มี null' if not with_nulls else ''}")
    for name, n_null in with_nulls.items():
        print(f"      {name:<28}: {n_null:>9,}")


def print_value_counts(df: DataFrame, col_name: str, step: str) -> None:
    """พิมพ์จำนวนแถวต่อค่าของคอลัมน์ (เรียงตามค่า)"""
    print(f"[{step}] การกระจายของ {col_name}:")
    for row in df.groupBy(col_name).count().orderBy(col_name).collect():
        print(f"      {str(row[col_name]):<12}: {row['count']:>9,}")


def print_flag_stats(df: DataFrame, flags: list[str], step: str) -> None:
    """ธง boolean แต่ละตัว: สัดส่วน true (จากแถวที่ไม่ null) + จำนวนแถว null"""
    stats_exprs = []
    for flag in flags:
        stats_exprs.append(F.avg(F.col(flag).cast("int")).alias(f"{flag}__true"))
        stats_exprs.append(F.sum(F.col(flag).isNull().cast("int")).alias(f"{flag}__null"))
    stats = df.agg(*stats_exprs).first()
    print(f"[{step}] สถิติธง:")
    for flag in flags:
        print(f"      {flag:<20}: true {stats[f'{flag}__true']:>7.2%} | null {stats[f'{flag}__null']:>9,} แถว")


def run_checks(checks: dict[str, tuple[bool, str]], step: str) -> None:
    """checks = {ชื่อ: (ผ่านไหม, รายละเอียด)} → พิมพ์ทุกข้อ แล้ว assert ว่าผ่านทั้งหมด"""
    for name, (passed, detail) in checks.items():
        print(f"[{step}] {'✓' if passed else '✗'} {name:<22}: {detail}")
    failed = [name for name, (passed, _) in checks.items() if not passed]
    assert not failed, f"ไม่ผ่าน: {failed} — ดูบรรทัด ✗ ด้านบน (ยังไม่ได้เขียนตาราง)"


def write_gold(df: DataFrame, table_short_name: str, step: str) -> None:
    """เขียน DataFrame เป็นตาราง Gold (overwrite) แล้วพิมพ์จำนวนแถวที่อยู่ในตารางจริง"""
    table_name = f"{GOLD}.{table_short_name}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(table_name)
    n_rows = spark.table(table_name).count()
    print(f"[{step}] เขียน {table_name}: {n_rows:,} แถว  {len(df.columns)} คอลัมน์")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. dim_store
# MAGIC 1 แถว = 1 สาขา

# COMMAND ----------

silver_stores = spark.table(f"{SILVER}.stores")
print(f"[3.1] อ่าน Silver stores: {silver_stores.count():,} แถว  {len(silver_stores.columns)} คอลัมน์")
print(f"      คอลัมน์: {silver_stores.columns}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 สร้างคอลัมน์

# COMMAND ----------

near_m, far_m = COMPETITION_DISTANCE_BINS_M
near_km, far_km = near_m / 1000, far_m / 1000

dim_store = silver_stores.select(
    "store_id",
    "store_type",
    "assortment",
    "competition_distance_m",
    F.when(F.col("competition_distance_m").isNull(), "unknown")
     .when(F.col("competition_distance_m") < near_m, f"<{near_km:g} km")
     .when(F.col("competition_distance_m") <= far_m, f"{near_km:g}-{far_km:g} km")
     .otherwise(f">{far_km:g} km")
     .alias("competition_distance_group"),
    F.col("competition_distance_m").isNotNull().alias("has_competition_info"),
    "competition_open_date",
    "promo2_active",
    "promo2_start_date",
    F.array_join("promo2_months", ",").alias("promo2_interval"),
)

print(f"[3.2] หลังออกแบบคอลัมน์: {len(silver_stores.columns)} → {len(dim_store.columns)} คอลัมน์")
print(f"      เพิ่ม: {sorted(set(dim_store.columns) - set(silver_stores.columns))}")
print(f"      ตัด : {sorted(set(silver_stores.columns) - set(dim_store.columns))}")
dim_store.printSchema()
print_null_counts(dim_store, "3.3")
print_value_counts(dim_store, "competition_distance_group", "3.4")
print_value_counts(dim_store, "promo2_interval", "3.5")
display(dim_store.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.6 ตรวจ → เขียน

# COMMAND ----------

n_dim_store = dim_store.count()
n_unique_store = dim_store.select("store_id").distinct().count()
n_null_store = dim_store.filter(F.col("store_id").isNull()).count()

run_checks({
    "row_count_match":  (n_dim_store == silver_stores.count(), f"dim {n_dim_store:,} vs Silver {silver_stores.count():,}"),
    "store_id_unique":  (n_unique_store == n_dim_store, f"{n_unique_store:,} ค่าไม่ซ้ำ จาก {n_dim_store:,} แถว"),
    "store_id_not_null": (n_null_store == 0, f"{n_null_store:,} แถว"),
}, "3.6")
write_gold(dim_store, "dim_store", "3.7")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. dim_date
# MAGIC 1 แถว = 1 วัน ครบทุกวันตั้งแต่วันแรกถึงวันสุดท้ายของยอดขาย · `date_key` = int `yyyyMMdd`

# COMMAND ----------

silver_sales = spark.table(f"{SILVER}.sales_daily")
date_range = silver_sales.agg(F.min("date").alias("start"), F.max("date").alias("end")).first()
n_expected_days = (date_range["end"] - date_range["start"]).days + 1
print(f"[4.1] ช่วงวันที่ยอดขาย: {date_range['start']} → {date_range['end']} ({n_expected_days:,} วัน)")

dim_date = (
    spark.sql(f"SELECT explode(sequence(DATE'{date_range['start']}', DATE'{date_range['end']}')) AS date")
    .select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.date_format("date", "MMM").alias("month_abbr"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.weekofyear("date").alias("iso_week"),
        # dayofweek ของ Spark: อาทิตย์=1 … เสาร์=7 → เลื่อนให้ จันทร์=1 … อาทิตย์=7
        ((F.dayofweek("date") + 5) % 7 + 1).alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
    )
    .withColumn("is_weekend", F.col("day_of_week") >= 6)
)

print(f"[4.2] สร้าง dim_date: {len(dim_date.columns)} คอลัมน์ {dim_date.columns}")
print_value_counts(dim_date, "year", "4.3")
day_mapping = dim_date.select("day_of_week", "day_name").distinct().orderBy("day_of_week").collect()
print(f"[4.4] day_of_week → day_name (ต้องเป็น 1 = Monday … 7 = Sunday): {[(r[0], r[1]) for r in day_mapping]}")
display(dim_date.limit(7))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.5 ตรวจ → เขียน

# COMMAND ----------

n_dim_date = dim_date.count()
n_unique_date = dim_date.select("date_key").distinct().count()

run_checks({
    "all_days_present": (n_dim_date == n_expected_days, f"{n_dim_date:,} วัน (ควรได้ {n_expected_days:,})"),
    "date_key_unique":  (n_unique_date == n_dim_date, f"{n_unique_date:,} ค่าไม่ซ้ำ จาก {n_dim_date:,} แถว"),
}, "4.5")
write_gold(dim_date, "dim_date", "4.6")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. fact_sales
# MAGIC 1 แถว = 1 สาขา × 1 วัน รวมวันปิดร้าน

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 Keys, measures, ธง

# COMMAND ----------

print(f"[5.1] อ่าน Silver sales_daily: {silver_sales.count():,} แถว  {len(silver_sales.columns)} คอลัมน์")

fact_base = silver_sales.select(
    F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
    "store_id",
    "date",
    "sales",
    "customers",
    "is_open",
    "has_promo",
    "state_holiday",
    "is_school_holiday",
)
print(f"      → {len(fact_base.columns)} คอลัมน์ {fact_base.columns}")
print_value_counts(fact_base, "state_holiday", "5.1")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.2 Derived boolean จาก dim_store

# COMMAND ----------

store_attrs = spark.table(f"{GOLD}.dim_store").select(
    "store_id", "promo2_active", "promo2_start_date", "promo2_interval",
    "has_competition_info", "competition_open_date",
)

month_abbr = F.date_format("date", "MMM")
promo2_running = (
    F.col("promo2_active")
    & (F.col("date") >= F.col("promo2_start_date"))
    & F.array_contains(F.split("promo2_interval", ","), month_abbr)
)
competitor_open = (
    F.when(~F.col("has_competition_info"), False)            # ไม่มีคู่แข่ง → false
     .otherwise(F.col("date") >= F.col("competition_open_date"))  # มีคู่แข่งแต่ไม่ทราบวันเปิด → null
)

# inner join ได้ เพราะ Silver ตรวจ store_exists แล้ว — 5.3 ตรวจซ้ำว่าจำนวนแถวไม่หาย
fact_sales = (
    fact_base.join(store_attrs, on="store_id", how="inner")
    # ไม่ร่วม Promo2 → วันเริ่ม/รอบเป็น null → นิพจน์ได้ null → ถือว่าไม่ได้จัด (false)
    .withColumn("promo2_running", F.coalesce(promo2_running, F.lit(False)))
    .withColumn("competitor_open", competitor_open)
    .select(*fact_base.columns, "promo2_running", "competitor_open")
)

print(f"[5.2] เพิ่ม derived boolean : {len(fact_base.columns)} → {len(fact_sales.columns)} คอลัมน์")
print_flag_stats(fact_sales, ["is_open", "has_promo", "is_school_holiday", "promo2_running", "competitor_open"], "5.2")
display(fact_sales.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.3 ตรวจ → เขียน

# COMMAND ----------

n_silver = silver_sales.count()
n_fact = fact_sales.count()
n_unique_keys = fact_sales.select("store_id", "date_key").distinct().count()
n_orphan_dates = fact_sales.join(dim_date.select("date_key"), on="date_key", how="left_anti").count()
silver_sums = silver_sales.agg(F.sum("sales").alias("sales"), F.sum("customers").alias("customers")).first()
fact_sums = fact_sales.agg(F.sum("sales").alias("sales"), F.sum("customers").alias("customers")).first()

run_checks({
    "grain_unique":       (n_unique_keys == n_fact, f"{n_unique_keys:,} key ไม่ซ้ำ จาก {n_fact:,} แถว"),
    "row_count_match":    (n_fact == n_silver, f"fact {n_fact:,} vs Silver {n_silver:,}"),
    "sales_sum_match":    (fact_sums["sales"] == silver_sums["sales"], f"fact {fact_sums['sales']:,} vs Silver {silver_sums['sales']:,}"),
    "customers_sum_match": (fact_sums["customers"] == silver_sums["customers"], f"fact {fact_sums['customers']:,} vs Silver {silver_sums['customers']:,}"),
    "no_orphan_dates":    (n_orphan_dates == 0, f"{n_orphan_dates:,} แถวที่ date_key ไม่มีใน dim_date"),
}, "5.3")
write_gold(fact_sales, "fact_sales", "5.4")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. agg_store_monthly
# MAGIC 1 แถว = 1 สาขา × 1 เดือน เฉพาะวันเปิดร้าน · อัตราส่วนคำนวณจากผลรวม

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.1 กรองเฉพาะวันเปิด

# COMMAND ----------

fact_table = spark.table(f"{GOLD}.fact_sales")
open_days_df = fact_table.filter("is_open")
n_fact_rows, n_open_rows = fact_table.count(), open_days_df.count()
print(f"[6.1] fact_sales {n_fact_rows:,} แถว → เฉพาะวันเปิด {n_open_rows:,} แถว (ตัดวันปิด {n_fact_rows - n_open_rows:,})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2 สรุปรายเดือน + ratio

# COMMAND ----------

agg_store_monthly = (
    open_days_df
    .groupBy("store_id", F.year("date").alias("year"), F.month("date").alias("month"))
    .agg(
        F.count("*").alias("open_days"),
        F.sum("sales").alias("total_sales"),
        F.sum("customers").alias("total_customers"),
        F.sum(F.col("has_promo").cast("int")).alias("promo_days"),
    )
    .withColumn("month_start", F.make_date("year", "month", F.lit(1)))
    .withColumn("avg_sales_per_day", F.round(F.col("total_sales") / F.col("open_days"), 2))
    .withColumn("avg_basket", F.round(F.col("total_sales") / F.nullif("total_customers", F.lit(0)), 2))
    .withColumn("promo_day_share", F.round(F.col("promo_days") / F.col("open_days"), 3))
)

n_agg = agg_store_monthly.count()
print(f"[6.2] สรุปแล้ว: {n_open_rows:,} → {n_agg:,} แถว  {len(agg_store_monthly.columns)} คอลัมน์")
print("[6.2] ช่วงค่า ratio (ดูว่าไม่มีค่าเพี้ยน เช่น ติดลบ / ใหญ่ผิดปกติ):")
display(agg_store_monthly.select("open_days", "avg_sales_per_day", "avg_basket", "promo_day_share").summary("min", "50%", "max"))
display(agg_store_monthly.orderBy("store_id", "month_start").limit(12))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.3 ตรวจกับ fact → เขียน

# COMMAND ----------

fact_total_sales = fact_table.agg(F.sum("sales")).first()[0]
agg_sums = agg_store_monthly.agg(F.sum("total_sales").alias("sales"), F.sum("open_days").alias("days")).first()
n_unique_agg = agg_store_monthly.select("store_id", "year", "month").distinct().count()

run_checks({
    "grain_unique":    (n_unique_agg == n_agg, f"{n_unique_agg:,} key ไม่ซ้ำ จาก {n_agg:,} แถว"),
    "open_days_match": (agg_sums["days"] == n_open_rows, f"agg {agg_sums['days']:,} vs fact เปิด {n_open_rows:,}"),
    # วันปิดยอด = 0 (กฎ DQ ใน Silver) → ตัดวันปิดแล้วยอดรวมต้องเท่า fact ทั้งตาราง
    "sales_sum_match": (agg_sums["sales"] == fact_total_sales, f"agg {agg_sums['sales']:,} vs fact {fact_total_sales:,}"),
}, "6.3")
write_gold(agg_store_monthly, "agg_store_monthly", "6.4")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. สรุป

# COMMAND ----------

print("✅ Gold เสร็จ")
for name in ["dim_store", "dim_date", "fact_sales", "agg_store_monthly"]:
    table = spark.table(f"{GOLD}.{name}")
    print(f"   {GOLD}.{name:<18}: {table.count():>9,} แถว  {len(table.columns):>2} คอลัมน์")