# Gold Data Model

Star schema สำหรับวิเคราะห์ยอดขายรายวันของ Rossmann 1,115 สาขา
สร้างโดย [`src/03_gold.ipynb`](../src/03_gold.ipynb) จากตาราง Silver

## Lineage

```mermaid
flowchart LR
    S1[silver.stores] --> D1[gold.dim_store]
    S2[silver.sales_daily] --> D2[gold.dim_date]
    S2 --> F[gold.fact_sales]
    D1 -->|derived flags| F
    F -->|open days only| A[gold.agg_store_monthly]
```

## Schema

```mermaid
erDiagram
    dim_store ||--o{ fact_sales : store_id
    dim_date  ||--o{ fact_sales : date_key

    dim_store {
        int     store_id PK
        string  store_type
        string  assortment
        int     competition_distance_m
        string  competition_distance_group
        boolean has_competition_info
        date    competition_open_date
        boolean promo2_active
        date    promo2_start_date
        string  promo2_interval
    }
    dim_date {
        int     date_key PK "yyyyMMdd"
        date    date
        int     year
        int     quarter
        int     month
        string  month_name
        string  month_abbr
        string  year_month
        int     iso_week
        int     day_of_week "1=Mon..7=Sun"
        string  day_name
        boolean is_weekend
    }
    fact_sales {
        int     date_key FK
        int     store_id FK
        date    date
        int     sales
        int     customers
        boolean is_open
        boolean has_promo
        string  state_holiday
        boolean is_school_holiday
        boolean promo2_running
        boolean competitor_open
    }
```

`agg_store_monthly` เป็นตารางสรุปที่สร้างจาก `fact_sales` (ดู Lineage) จึงไม่ได้อยู่ใน ER diagram

## ตาราง

| ตาราง | grain (1 แถว =) | จำนวนแถวโดยประมาณ | วิธีโหลด |
|---|---|---|---|
| `dim_store` | 1 สาขา | 1,115 | overwrite ทั้งตาราง |
| `dim_date` | 1 วัน (ครบทุกวัน) | ~940 | overwrite ทั้งตาราง |
| `fact_sales` | 1 สาขา × 1 วัน รวมวันปิดร้าน | ~1.0M | overwrite ทั้งตาราง |
| `agg_store_monthly` | 1 สาขา × 1 เดือน เฉพาะวันเปิด | ~35K | overwrite หลัง `fact_sales` |

## หมายเหตุคอลัมน์

**dim_store**
- `store_type` คงรหัส a–d เพราะต้นทางไม่ได้บอกความหมาย
- `competition_distance_m` เป็น null = ไม่มีข้อมูลคู่แข่ง (3 สาขา) · `competition_distance_group` = `<1 km` / `1-5 km` / `>5 km` / `unknown`
- `competition_open_date` เป็น null = ไม่ทราบวันที่คู่แข่งเปิด
- `promo2_interval` เก็บเป็น string คั่นด้วยจุลภาค (เช่น `Jan,Apr,Jul,Oct`) เพราะ BI tool filter array ไม่ได้
- key = `store_id` (natural key) · SCD Type 1 เพราะต้นทางเป็น snapshot ครั้งเดียว

**fact_sales**
- measure `sales`, `customers` เป็น additive
- `promo2_running` = สาขาร่วม Promo2 + ถึงวันเริ่มแล้ว + เดือนนั้นอยู่ใน `promo2_interval`
- `competitor_open` = false ถ้าไม่มีคู่แข่ง · null ถ้ามีคู่แข่งแต่ไม่ทราบวันเปิด
- `state_holiday` (none / public / easter / christmas) อยู่ใน fact ไม่ใช่ `dim_date` เพราะวันหยุดต่างกันตามรัฐในเยอรมนี
- ไม่เก็บอัตราส่วน เช่น ยอดต่อลูกค้า ให้คำนวณจากผลรวมตอน query

**agg_store_monthly**
- measure: `open_days`, `total_sales`, `total_customers`, `promo_days`
- `avg_sales_per_day`, `avg_basket`, `promo_day_share` คำนวณจากผลรวม ห้ามนำไป sum หรือเฉลี่ยต่อ ถ้าจะสรุประดับที่หยาบขึ้นให้คำนวณใหม่จาก measure

## การตรวจคุณภาพข้อมูล

notebook จะหยุดก่อนเขียนตารางถ้ามีข้อใดไม่ผ่าน

| ตาราง | ตรวจ |
|---|---|
| `dim_store` | จำนวนแถว = Silver · `store_id` ไม่ซ้ำและไม่เป็น null |
| `dim_date` | มีครบทุกวันในช่วง · `date_key` ไม่ซ้ำ |
| `fact_sales` | (`store_id`, `date_key`) ไม่ซ้ำ · จำนวนแถวและผลรวม `sales`, `customers` = Silver · ทุก `date_key` มีใน `dim_date` |
| `agg_store_monthly` | (`store_id`, `year`, `month`) ไม่ซ้ำ · ผลรวม `open_days` = จำนวนแถววันเปิดใน fact · ผลรวม `total_sales` = fact |
