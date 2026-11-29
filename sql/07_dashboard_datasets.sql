-- Dataset สำหรับ AI/BI Dashboard "Rossmann Sales Overview" (ดู docs/dashboard.md)
-- 1 dataset = 1 query ด้านล่าง → copy ไปวางในแท็บ Data ของ dashboard ทีละอัน
-- เก็บเป็นผลรวม (sum) เสมอ แล้วคำนวณอัตราส่วนใน widget ด้วย custom calculation
--   → filter year / store_type แล้วตัวเลขยังถูกต้อง (ถ้าเก็บค่าเฉลี่ยไว้ก่อน จะเฉลี่ยซ้อนเฉลี่ยผิด)
-- ทุก dataset มีคอลัมน์ year และ store_type ชื่อเดียวกัน → filter ตัวเดียวคุมได้ทุก widget


-- ============ ds_store_month: 1 แถว = 1 สาขา × 1 เดือน (วันเปิดร้าน) ============
-- ใช้กับ: KPI, เทรนด์รายเดือน, store type, ระยะคู่แข่ง
SELECT
  a.year,
  a.month_start,
  a.store_id,
  s.store_type,
  s.assortment,
  s.competition_distance_group,
  a.open_days,
  a.total_sales,
  a.total_customers,
  a.promo_days
FROM rossmann.gold.agg_store_monthly AS a
JOIN rossmann.gold.dim_store AS s USING (store_id);


-- ============ ds_promo_dow: 1 แถว = ปี × store_type × วันในสัปดาห์ × มี/ไม่มี promo ============
-- ใช้กับ: กราฟผลของ promo แยกวันในสัปดาห์ (เฉพาะวันเปิดร้าน)
SELECT
  d.year,
  s.store_type,
  d.day_of_week,
  d.day_name,
  CASE WHEN f.has_promo THEN 'Promo' ELSE 'No promo' END AS promo,
  COUNT(*)          AS open_days,
  SUM(f.sales)      AS total_sales
FROM rossmann.gold.fact_sales AS f
JOIN rossmann.gold.dim_date  AS d USING (date_key)
JOIN rossmann.gold.dim_store AS s USING (store_id)
WHERE f.is_open
GROUP BY ALL;


-- ============ ds_holiday: 1 แถว = ปี × store_type × ประเภทวันหยุด × ปิดเทอม ============
-- ใช้กับ: ตารางวันหยุด (นับทุกวัน รวมวันปิดร้าน เพื่อหา % เปิดร้าน)
SELECT
  d.year,
  s.store_type,
  f.state_holiday,
  CASE WHEN f.is_school_holiday THEN 'School holiday' ELSE 'School day' END AS school,
  COUNT(*)                                   AS store_days,
  COUNT_IF(f.is_open)                        AS open_days,
  SUM(CASE WHEN f.is_open THEN f.sales END)  AS total_sales
FROM rossmann.gold.fact_sales AS f
JOIN rossmann.gold.dim_date  AS d USING (date_key)
JOIN rossmann.gold.dim_store AS s USING (store_id)
GROUP BY ALL;
