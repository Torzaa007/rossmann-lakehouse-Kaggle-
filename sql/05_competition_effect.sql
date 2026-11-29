-- คำถาม: คู่แข่งมีผลต่อยอดขายไหม

-- 1) ตามระยะคู่แข่ง (เทียบระหว่างสาขา)
--    ระวัง: สาขาที่คู่แข่งอยู่ใกล้มักอยู่ในเมือง (คนเยอะ) → ยอดอาจสูงกว่า ไม่ได้แปลว่าคู่แข่งช่วยเพิ่มยอด
SELECT
    s.competition_distance_group,
    COUNT(DISTINCT f.store_id)                           AS n_stores,
    ROUND(AVG(f.sales), 0)                               AS avg_sales_per_store_day,
    ROUND(SUM(f.sales) / NULLIF(SUM(f.customers), 0), 2) AS avg_basket
FROM rossmann.gold.fact_sales AS f
JOIN rossmann.gold.dim_store  AS s USING (store_id)
WHERE f.is_open
GROUP BY s.competition_distance_group
ORDER BY s.competition_distance_group;

-- 2) ก่อน vs หลังคู่แข่งเปิด (เทียบสาขาเดียวกัน → ตัดผลของทำเลออก)
--    เลือกสาขาที่คู่แข่งเปิดระหว่างช่วงข้อมูล แล้วเทียบ 90 วันก่อน vs 90 วันหลังวันเปิด
--    90 วัน: เพิ่ม = ค่าเฉลี่ยนิ่งขึ้นแต่สาขาที่เข้าเกณฑ์น้อยลง + ปนฤดูกาลมากขึ้น | ลด = ไวต่อวันพิเศษ (เช่น ช่วงคริสต์มาส)
--    ข้อจำกัด: วันเปิดคู่แข่งรู้แค่ระดับเดือน (ใช้วันที่ 1) และช่วงก่อน/หลังอยู่คนละเดือน → ยังปนฤดูกาลอยู่บ้าง
WITH bounds AS (
    SELECT MIN(date) AS first_date, MAX(date) AS last_date
    FROM rossmann.gold.dim_date
),
openings AS (
    SELECT s.store_id, s.competition_open_date
    FROM rossmann.gold.dim_store AS s
    CROSS JOIN bounds AS b
    WHERE s.competition_open_date >= date_add(b.first_date, 90)
      AND s.competition_open_date <= date_sub(b.last_date, 90)
),
per_store AS (
    SELECT
        o.store_id,
        AVG(CASE WHEN f.date <  o.competition_open_date THEN f.sales END) AS avg_before,
        AVG(CASE WHEN f.date >= o.competition_open_date THEN f.sales END) AS avg_after
    FROM openings AS o
    JOIN rossmann.gold.fact_sales AS f
      ON f.store_id = o.store_id
     AND f.date BETWEEN date_sub(o.competition_open_date, 90) AND date_add(o.competition_open_date, 89)
    WHERE f.is_open
    GROUP BY o.store_id
)
SELECT
    COUNT(*)                                                          AS n_stores,
    ROUND(AVG(avg_before), 0)                                         AS avg_sales_before,
    ROUND(AVG(avg_after), 0)                                          AS avg_sales_after,
    ROUND(100 * AVG(avg_after / avg_before - 1), 1)                   AS avg_change_pct,
    ROUND(100 * AVG(CASE WHEN avg_after < avg_before THEN 1 ELSE 0 END), 1) AS pct_stores_dropped
FROM per_store
WHERE avg_before IS NOT NULL
  AND avg_after  IS NOT NULL;
