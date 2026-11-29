# Dashboard: Rossmann Sales Overview

Databricks AI/BI Dashboard ที่สร้างบน Gold layer · dataset อยู่ใน [`sql/07_dashboard_datasets.sql`](../sql/07_dashboard_datasets.sql)

![dashboard](images/dashboard.png)

## ผู้ใช้และคำถามที่ตอบ

ผู้ใช้คือทีมขาย/ทีมการตลาดระดับภูมิภาค

| ส่วน | คำถาม |
|---|---|
| KPI | ภาพรวมยอดขายเป็นอย่างไร |
| เทรนด์ | ยอดขายต่อวันเปลี่ยนไปตามฤดูกาลอย่างไร |
| Promo | promo ช่วยเพิ่มยอดขายวันไหนมากที่สุด |
| สาขา | ประเภทร้านและระยะห่างคู่แข่งมีผลต่อยอดขายไหม |
| วันหยุด | วันหยุดแต่ละแบบมีร้านเปิดกี่ % และขายได้เท่าไร |

## Custom calculations (สร้างใน dataset)

ใช้ค่าเฉลี่ยต่อ "สาขา-วันที่เปิด" แทนยอดรวม เพราะจำนวนสาขาไม่คงที่ (ก.ค.–ธ.ค. 2014 มีแค่ 935 สาขา และปี 2015 มีข้อมูลถึงแค่ ก.ค.)

| dataset | ชื่อ | สูตร |
|---|---|---|
| ds_store_month | `sales_per_day` | `SUM(total_sales) / SUM(open_days)` |
| ds_store_month | `avg_basket` | `SUM(total_sales) / SUM(total_customers)` |
| ds_store_month | `promo_share` | `SUM(promo_days) / SUM(open_days)` |
| ds_store_month | `n_stores` | `COUNT(DISTINCT store_id)` |
| ds_promo_dow | `sales_per_day` | `SUM(total_sales) / SUM(open_days)` |
| ds_holiday | `pct_open` | `SUM(open_days) / SUM(store_days)` |
| ds_holiday | `sales_per_open_day` | `SUM(total_sales) / SUM(open_days)` |

## Layout (1 หน้า, 6 คอลัมน์)

```
┌────────────────────────────────────────────────────────────┐
│ Filter: year  ·  store_type                                │
├──────────────┬──────────────┬──────────────┬───────────────┤
│ Total sales  │ Sales / day  │ Avg basket   │ Stores        │  counters
├──────────────┴──────────────┴──────────────┴───────────────┤
│ Sales per store-day by month (line)                        │
├─────────────────────────────┬──────────────────────────────┤
│ Promo vs no promo by weekday│ Sales/day by store type      │
│ (grouped bar)               │ × assortment (grouped bar)   │
├─────────────────────────────┼──────────────────────────────┤
│ Sales/day by competitor     │ Holidays: % open, sales/day  │
│ distance (bar)              │ (table)                      │
├─────────────────────────────┴──────────────────────────────┤
│ หมายเหตุข้อมูล (text)                                      │
└────────────────────────────────────────────────────────────┘
```

| widget | dataset | X / แถว | Y / ค่า | แยกสี |
|---|---|---|---|---|
| Total sales | ds_store_month | – | `SUM(total_sales)` | – |
| Sales / day | ds_store_month | – | `sales_per_day` | – |
| Avg basket | ds_store_month | – | `avg_basket` | – |
| Stores | ds_store_month | – | `n_stores` | – |
| เทรนด์รายเดือน | ds_store_month | `month_start` (monthly) | `sales_per_day` | – |
| Promo × weekday | ds_promo_dow | `day_name` เรียงตาม `day_of_week` | `sales_per_day` | `promo` |
| Store type | ds_store_month | `store_type` | `sales_per_day` | `assortment` |
| ระยะคู่แข่ง | ds_store_month | `competition_distance_group` | `sales_per_day` | – |
| วันหยุด | ds_holiday | `state_holiday`, `school` | `pct_open`, `sales_per_open_day` | – |

Filter `year` และ `store_type` ผูกกับทุก dataset (ชื่อคอลัมน์ตรงกันทั้ง 3 ตัว)

ข้อความในกล่องหมายเหตุ:
> ก.ค.–ธ.ค. 2014 ข้อมูลต้นทางมีแค่ 935 สาขา · ปี 2015 มีถึง ก.ค. · ตัวเลขเฉลี่ยคิดต่อสาขาต่อวันที่เปิด จึงเทียบข้ามช่วงได้ · store 815 ถูก quarantine ใน Silver · store_type a–d เป็นรหัสจากต้นทาง ไม่ทราบความหมาย
