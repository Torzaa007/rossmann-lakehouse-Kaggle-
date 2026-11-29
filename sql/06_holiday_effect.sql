-- คำถาม: วันหยุดมีผลอย่างไร — ร้านเปิดกี่ % และถ้าเปิด ขายได้เท่าไร
-- ใช้ทุกแถว (รวมวันปิด) เพื่อคำนวณ % วันที่เปิด → เหตุผลที่ fact_sales เก็บวันปิดไว้

SELECT
    f.state_holiday,
    f.is_school_holiday,
    COUNT(*)                                                 AS store_days,
    ROUND(100 * AVG(CAST(f.is_open AS INT)), 1)              AS pct_open,
    ROUND(AVG(CASE WHEN f.is_open THEN f.sales END), 0)      AS avg_sales_when_open,
    ROUND(AVG(CASE WHEN f.is_open THEN f.customers END), 0)  AS avg_customers_when_open
FROM rossmann.gold.fact_sales AS f
GROUP BY f.state_holiday, f.is_school_holiday
ORDER BY f.state_holiday, f.is_school_holiday;
