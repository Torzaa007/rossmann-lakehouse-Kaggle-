-- คำถาม: โปรโมชันช่วยเพิ่มยอดขายไหม เพิ่มกี่ %

-- 1) โปรรายวัน (has_promo) แยกตามวันในสัปดาห์
--    ต้องแยกวัน เพราะโปรจัดเฉพาะจันทร์–ศุกร์ ถ้าเทียบรวมจะปนผลของ "วันธรรมดา vs เสาร์อาทิตย์"
--    เสาร์–อาทิตย์ไม่มีโปร → uplift_pct เป็น null
SELECT
    d.day_of_week,
    d.day_name,
    ROUND(AVG(CASE WHEN NOT f.has_promo THEN f.sales END), 0) AS avg_sales_no_promo,
    ROUND(AVG(CASE WHEN f.has_promo     THEN f.sales END), 0) AS avg_sales_promo,
    ROUND(100 * (AVG(CASE WHEN f.has_promo THEN f.sales END)
               / AVG(CASE WHEN NOT f.has_promo THEN f.sales END) - 1), 1) AS uplift_pct
FROM rossmann.gold.fact_sales AS f
JOIN rossmann.gold.dim_date   AS d USING (date_key)
WHERE f.is_open
GROUP BY d.day_of_week, d.day_name
ORDER BY d.day_of_week;

-- 2) Promo2 (โปรต่อเนื่องเป็นรอบเดือน) — เทียบเฉพาะสาขาที่ร่วม Promo2
--    เดือนที่อยู่ในรอบ vs นอกรอบ ของสาขาเดียวกัน → ไม่ปนกับความต่างระหว่างสาขา
SELECT
    f.promo2_running,
    COUNT(*)                                             AS open_store_days,
    ROUND(AVG(f.sales), 0)                               AS avg_sales_per_store_day,
    ROUND(AVG(f.customers), 0)                           AS avg_customers_per_store_day,
    ROUND(SUM(f.sales) / NULLIF(SUM(f.customers), 0), 2) AS avg_basket
FROM rossmann.gold.fact_sales AS f
JOIN rossmann.gold.dim_store  AS s USING (store_id)
WHERE f.is_open
  AND s.promo2_active
  AND f.date >= s.promo2_start_date
GROUP BY f.promo2_running
ORDER BY f.promo2_running;
