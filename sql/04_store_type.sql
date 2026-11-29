-- คำถาม: ประเภทร้าน / ระดับสินค้า (assortment) แบบไหนขายดีที่สุด
-- ดู n_stores ประกอบ: กลุ่มที่มีไม่กี่สาขา ค่าเฉลี่ยแกว่งง่าย อย่าสรุปจากกลุ่มเล็ก

SELECT
    s.store_type,
    s.assortment,
    COUNT(DISTINCT f.store_id)                           AS n_stores,
    ROUND(AVG(f.sales), 0)                               AS avg_sales_per_store_day,
    ROUND(AVG(f.customers), 0)                           AS avg_customers_per_store_day,
    ROUND(SUM(f.sales) / NULLIF(SUM(f.customers), 0), 2) AS avg_basket
FROM rossmann.gold.fact_sales AS f
JOIN rossmann.gold.dim_store  AS s USING (store_id)
WHERE f.is_open
GROUP BY s.store_type, s.assortment
ORDER BY avg_sales_per_store_day DESC;
