# Rossmann Sales Lakehouse

Lakehouse แบบ medallion (Bronze → Silver → Gold) บน **Databricks Free Edition** ด้วย PySpark + Delta Lake
ใช้ข้อมูลยอดขายรายวันของร้าน Rossmann 1,115 สาขา (~1M แถว)

> 🚧 กำลังพัฒนา

## สถาปัตยกรรม

```mermaid
flowchart LR
    A[Kaggle CSV<br/>train / store] -->|upload| B[UC Volume]
    B --> C[Bronze<br/>Delta ดิบ]
    C --> D[Silver<br/>clean · cast · dedup · DQ]
    D --> E[Gold<br/>fact_sales + dims + agg]
    E --> F[SQL / Dashboard]
```

## โครงสร้างโปรเจกต์

| โฟลเดอร์ | เก็บอะไร |
|---|---|
| `src/` | โค้ด PySpark แต่ละชั้น (bronze / silver / gold) รันบน Databricks |
| `sql/` | SQL ตอบคำถามธุรกิจ |
| `jobs/` | นิยาม Databricks Job (Asset Bundle) |
| `scripts/` | สคริปต์รันในเครื่อง เช่น ตรวจข้อมูลก่อนอัปโหลด |
| `docs/` | เอกสาร + ภาพหน้าจอ · โมเดลข้อมูล Gold: [docs/gold_data_model.md](docs/gold_data_model.md) |
| `data/raw/` | ไฟล์ CSV (ไม่อยู่ใน Git) |

## ข้อมูล

ดาวน์โหลดเองจาก Kaggle competition **Rossmann Store Sales** (ต้องกดยอมรับกติกาก่อน)
แล้ววาง `train.csv` และ `store.csv` ไว้ที่ `data/raw/` — ไม่แจกจ่ายไฟล์ข้อมูลใน repo นี้ตามกติกาของ competition

## รัน pipeline

ครั้งแรกรัน [`sql/00_setup.sql`](sql/00_setup.sql) และอัปโหลด `train.csv`, `store.csv` ไปที่ `/Volumes/rossmann/landing/raw/`

Job `rossmann_pipeline` ([`jobs/rossmann_pipeline.job.yml`](jobs/rossmann_pipeline.job.yml)) รัน 3 task ต่อกัน ถ้า task ไหนไม่ผ่านการตรวจ task ถัดไปจะไม่รัน

```
bronze → silver → gold
```

**วิธี A — สร้างใน UI:** Jobs & Pipelines → Create → Job → เพิ่ม task แบบ Notebook ตามไฟล์ YAML (compute = Serverless) → Run now

**วิธี B — Databricks CLI:** แก้ `host` ใน [`databricks.yml`](databricks.yml) แล้ว

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run rossmann_pipeline
```

## ข้อจำกัด

- รันบน Databricks Free Edition (serverless, มีโควตารายวัน, ใช้เพื่อการเรียนรู้เท่านั้น)
