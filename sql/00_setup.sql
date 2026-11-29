-- ตั้งค่าครั้งแรก: catalog ของโปรเจกต์ + schema ของแต่ละชั้น + Volume สำหรับไฟล์ดิบ
-- รันใน Databricks SQL Editor | IF NOT EXISTS = รันซ้ำได้ไม่พัง
-- แยก catalog `rossmann` ออกจาก `workspace` เพื่อไม่ให้ปนกับงานอื่น

CREATE CATALOG IF NOT EXISTS rossmann COMMENT 'Rossmann sales lakehouse';

CREATE SCHEMA IF NOT EXISTS rossmann.landing COMMENT 'ไฟล์ดิบที่อัปโหลดเข้ามา (CSV)';
CREATE SCHEMA IF NOT EXISTS rossmann.bronze  COMMENT 'Delta ดิบ ตามไฟล์ต้นทาง + metadata';
CREATE SCHEMA IF NOT EXISTS rossmann.silver  COMMENT 'clean / cast / dedup / ผ่าน DQ';
CREATE SCHEMA IF NOT EXISTS rossmann.gold    COMMENT 'star schema + ตารางสรุป';

-- Volume = โฟลเดอร์เก็บไฟล์ใน Unity Catalog → path: /Volumes/rossmann/landing/raw/
CREATE VOLUME IF NOT EXISTS rossmann.landing.raw COMMENT 'Kaggle Rossmann: train.csv, store.csv';
