-- คำถาม: ยอดขายเปลี่ยนไปอย่างไรในแต่ละเดือน (ฤดูกาล)
-- ใช้ agg_store_monthly (สรุปไว้แล้ว) แทน fact 1M แถว
-- ดู n_stores ด้วย: ถ้าเดือนไหนสาขาที่มีข้อมูลลดลง total_sales จะลดตาม → ใช้ avg_sales_per_store_day เป็นเส้นหลัก

SELECT
    month_start,
    COUNT(DISTINCT store_id)                                     AS n_stores,
    SUM(total_sales)                                             AS total_sales,
    ROUND(SUM(total_sales) / SUM(open_days), 0)                  AS avg_sales_per_store_day,
    ROUND(SUM(total_sales) / NULLIF(SUM(total_customers), 0), 2) AS avg_basket
FROM rossmann.gold.agg_store_monthly
GROUP BY month_start
ORDER BY month_start;
