E-Commerce Retail Transactions Dataset (Raw / Messy) — 2026

Orders designed to feel like a real, unclean export straight from a production database — perfect for practicing data
cleaning, ETL pipelines, and SQL transformations.
Columns (13 attributes)

"Order_ID", "Customer_ID" – unique identifiers
"Order_Date" – ⚠️ mixed formats (YYYY-MM-DD, DD/MM/YYYY, MM-DD-YYYY, etc.)
"Product_Category", "Product_Name"
"Quantity" – includes a few invalid entries (0 / negative) to simulate data-entry errors
"Unit_Price_USD"
"Discount_Percent" – contains missing values
"Payment_Method" – ⚠️ inconsistent casing/format ("UPI", "upi", "U.P.I")
"Shipping_City" – contains missing values
"Country"– ⚠️ inconsistent formats ("USA", "U.S.A", "usa", "United States")
"Order_Status" – Delivered / Cancelled / Returned / Pending / Shipped
"Customer_Rating" – missing for non-delivered orders + some random gaps
✔ Inconsistent date formats
✔ Inconsistent text casing/spelling across categorical fields
✔ Missing values (discount, city, rating)
✔ ~180 exact duplicate rows
✔ Invalid quantity entries (negative/zero)

Data cleaning with pandas / PySpark
Standardizing dates & categorical values
Handling missing data (imputation strategies)
Building an ETL pipeline (raw → clean → warehouse)
SQL: dedup, GROUP BY, window functions on messy data
Data quality/validation scripting
This dataset is synthetically generated with realistic e-commerce patterns
and intentionally injected data-quality issues, built specifically to simulate
a raw production export for data engineering and cleaning practice.

12,180 rows × 13 columns
~735 missing discount values, ~502 missing cities, ~6,150 missing ratings
180 duplicate rows