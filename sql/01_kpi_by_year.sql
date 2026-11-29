-- คำถาม: ภาพรวมยอดขายแต่ละปี
-- ตัวชี้วัดหลัก = ยอดเฉลี่ยต่อสาขาต่อวันที่เปิด → เทียบข้ามปีได้ แม้จำนวนวัน/สาขาที่มีข้อมูลแต่ละปีไม่เท่ากัน
-- หมายเหตุ: ปี 2015 มีข้อมูลถึง ก.ค. เท่านั้น → ห้ามเทียบ total_sales ข้ามปีตรง ๆ

SELECT
    d.year,
    COUNT(DISTINCT f.store_id)                           AS n_stores,
    COUNT(*)                                             AS open_store_days,
    SUM(f.sales)                                         AS total_sales,
    ROUND(AVG(f.sales), 0)                               AS avg_sales_per_store_day,
    ROUND(AVG(f.customers), 0)                           AS avg_customers_per_store_day,
    ROUND(SUM(f.sales) / NULLIF(SUM(f.customers), 0), 2) AS avg_basket
FROM rossmann.gold.fact_sales AS f
JOIN rossmann.gold.dim_date   AS d USING (date_key)
WHERE f.is_open
GROUP BY d.year
ORDER BY d.year;
