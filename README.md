# Rossmann Sales Lakehouse

Lakehouse แบบ medallion (Bronze → Silver → Gold) บน **Databricks Free Edition** ด้วย PySpark + Delta Lake
ใช้ข้อมูลยอดขายรายวันของร้าน Rossmann 1,115 สาขา (~1M แถว, ม.ค. 2013 – ก.ค. 2015)

![dashboard](docs/images/dashboard.png)

## สถาปัตยกรรม

```mermaid
flowchart LR
    A[Kaggle CSV<br/>train / store] -->|upload| B[UC Volume]
    B --> C[Bronze<br/>Delta ดิบ]
    C --> D[Silver<br/>clean · cast · dedup · DQ]
    D --> E[Gold<br/>fact_sales + dims + agg]
    E --> F[SQL / AI/BI Dashboard]
```

| ชั้น | ทำอะไร |
|---|---|
| Bronze | อ่าน CSV เข้า Delta ตามต้นฉบับ + คอลัมน์ metadata |
| Silver | cast ชนิดข้อมูล · ตัดแถวซ้ำ · ตรวจคุณภาพ แถวที่ไม่ผ่านแยกไปตาราง quarantine |
| Gold | star schema `fact_sales` + `dim_store` + `dim_date` และตารางสรุป `agg_store_monthly` ตรวจ reconcile กับ Silver ก่อนเขียน · รายละเอียด: [docs/gold_data_model.md](docs/gold_data_model.md) |

ทุกชั้นเขียนแบบ overwrite จึงรันซ้ำได้ผลเดิม และหยุดทันทีถ้าการตรวจข้อใดไม่ผ่าน

## โครงสร้างโปรเจกต์

| ไฟล์ / โฟลเดอร์ | เก็บอะไร |
|---|---|
| `src/` | notebook PySpark แต่ละชั้น (bronze / silver / gold) |
| `sql/` | `00` setup · `01–06` คำถามธุรกิจ · `07` dataset ของ dashboard |
| `jobs/`, `databricks.yml` | นิยาม Databricks Job (Asset Bundle) |
| `Rossmann Sales Overview.lvdash.json` | AI/BI Dashboard (import เข้า Databricks ได้) |
| `scripts/` | notebook ตรวจข้อมูลในเครื่องก่อนอัปโหลด |
| `docs/` | data model · ออกแบบ dashboard ([docs/dashboard.md](docs/dashboard.md)) · ภาพหน้าจอ |
| `data/raw/` | ไฟล์ CSV (ไม่อยู่ใน Git) |

## ข้อมูล

**ที่มา:** Kaggle competition [Rossmann Store Sales](https://www.kaggle.com/competitions/rossmann-store-sales)
**คืออะไร:** ยอดขายรายวันของ Rossmann เครือร้านขายยาและของใช้ในบ้านในเยอรมนี 1,115 สาขา ช่วง 1 ม.ค. 2013 – 31 ก.ค. 2015

| ไฟล์ | 1 แถว = | ขนาด | คอลัมน์หลัก |
|---|---|---|---|
| `train.csv` | 1 สาขา × 1 วัน | ~1.02M แถว | ยอดขาย, จำนวนลูกค้า, เปิด/ปิดร้าน, promo, วันหยุดราชการ, ปิดเทอม |
| `store.csv` | 1 สาขา | 1,115 แถว | ประเภทร้าน, ระดับสินค้า, ระยะห่างคู่แข่งและวันที่คู่แข่งเปิด, promo ต่อเนื่อง (Promo2) |

ไม่ใช้ `test.csv` เพราะไม่มียอดขาย (เป็นไฟล์สำหรับส่งคำทำนายใน competition)

**วิธีได้ข้อมูล:** ล็อกอิน Kaggle → กดยอมรับกติกาของ competition → ดาวน์โหลด แล้ววาง `train.csv` และ `store.csv` ไว้ที่ `data/raw/`
ไม่แจกจ่ายไฟล์ข้อมูลใน repo นี้ตามกติกาของ competition

## รัน pipeline

1. ใน Databricks: **Workspace → Create → Git folder** → ใส่ URL ของ repo นี้
2. รัน [`sql/00_setup.sql`](sql/00_setup.sql) และอัปโหลด `train.csv`, `store.csv` ไปที่ `/Volumes/rossmann/landing/raw/`
3. สร้าง Job `rossmann_pipeline` ตาม [`jobs/rossmann_pipeline.job.yml`](jobs/rossmann_pipeline.job.yml): 3 task ชี้ไปที่ `src/01_bronze`, `src/02_silver`, `src/03_gold` ใน Git folder (compute = Serverless) → Run now

```
bronze → silver → gold      ถ้า task ไหนไม่ผ่านการตรวจ task ถัดไปจะไม่รัน
```

![job run](docs/images/job_run_graph.png)

หรือใช้ Databricks CLI: แก้ `host` ใน [`databricks.yml`](databricks.yml) แล้ว

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run rossmann_pipeline
```

## Dashboard

**Rossmann Sales Overview** (Databricks AI/BI) · ไฟล์ [`Rossmann Sales Overview.lvdash.json`](Rossmann%20Sales%20Overview.lvdash.json)
import: **Dashboards → Create → Import dashboard from file** · การออกแบบ: [docs/dashboard.md](docs/dashboard.md)

![dashboard detail](docs/images/dashboard_2.png)

ตัวเลขเฉลี่ยคิด **ต่อสาขาต่อวันที่เปิดร้าน** เพราะจำนวนสาขาไม่คงที่ (ก.ค.–ธ.ค. 2014 ต้นทางมีแค่ 935 สาขา)

## ผลที่พบ

| เรื่อง | ผล |
|---|---|
| ภาพรวม | ยอดขายรวม 5.87B · เฉลี่ย 6,954 ต่อสาขาต่อวัน · 9.12 ต่อการเข้าร้าน 1 ครั้ง · 1,114 สาขา |
| ฤดูกาล | ธ.ค. สูงสุดทุกปี (~8,600 ต่อสาขาต่อวัน) แล้วลดลงทันทีใน ม.ค. |
| Promo | วันที่มี promo ขายได้สูงกว่าวันไม่มี promo ทุกวันจันทร์–ศุกร์ · เสาร์–อาทิตย์ไม่มี promo |
| ประเภทร้าน | store type `b` ขายต่อวันสูงกว่าประเภทอื่นชัดเจน |
| คู่แข่ง | สาขาที่มีคู่แข่งใกล้ (<1 km) ขายได้มากกว่ากลุ่มอื่นเล็กน้อย น่าจะเพราะอยู่ในย่านคนหนาแน่น (เป็นความสัมพันธ์ ไม่ใช่เหตุและผล) |
| วันหยุด | วันหยุดราชการเปิดร้านเพียง 1–4% แต่ร้านที่เปิดขายต่อวันได้สูงกว่าปกติ · ช่วงปิดเทอมเปิดร้าน 98% เทียบกับ 83% ในช่วงเปิดเทอม |

## ข้อจำกัด

- รันบน Databricks Free Edition (serverless, มีโควตารายวัน, ใช้เพื่อการเรียนรู้เท่านั้น)
- ข้อมูลเป็น snapshot ครั้งเดียว จึงโหลดแบบ full overwrite ถ้าเป็นข้อมูลรายวันจริงควรเปลี่ยนเป็น incremental (Auto Loader / MERGE)
- `store_type` และ `assortment` เป็นรหัสจากต้นทาง ไม่ทราบความหมายจริง
- store 815 ถูก quarantine ใน Silver (ปีที่คู่แข่งเปิดผิดปกติ)
