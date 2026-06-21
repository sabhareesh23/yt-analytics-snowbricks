# Databricks Pipeline — Step-by-Step Guide (Partner)

🍽️ Think of this like building the SAME two dishes (business objectives) that your partner
already built in Snowflake — just using a different kitchen (Databricks) and different tools
(Spark/PySpark instead of plain SQL).

---

## ✅ Business Objectives (same as Snowflake side)

| # | Objective | Tables you'll need |
|---|-----------|---------------------|
| 1 | Restaurant Revenue & Cuisine Trends | orders, order_details, meals, restaurants, restaurant_types, cities (from **Postgres**) |
| 2 | Customer Spending & Budget Behavior | members, monthly_member_totals (from **S3**) |

---

## 🪜 Step 1: Get access

1. Accept the GitHub collaborator invite from your partner
2. Clone the repo:
```bash
git clone https://github.com/sabhareesh23/restaurant-analytics-snowflake-databricks.git
cd restaurant-analytics-snowflake-databricks
```

## 🪜 Step 2: Get credentials

Ask your partner (privately, not over chat/screenshots) for:
- **Postgres (Neon)**: host, port (5432), database name, username, password
- **S3**: bucket name, region, access key ID, secret access key

## 🪜 Step 3: Create a Databricks account

1. Go to **https://www.databricks.com/try-databricks**
2. Sign up for the free **Community Edition** (or a free trial if Community Edition isn't offered in your region)
3. Verify your email, log in

## 🪜 Step 4: Create a compute cluster

1. Left sidebar → **Compute** → **Create compute**
2. Name it anything (e.g. `final-project-cluster`)
3. Pick the smallest/cheapest node type available
4. Click **Create compute** and wait ~3-5 minutes for it to start (green dot = running)

## 🪜 Step 5: Create a new notebook

1. Left sidebar → **Workspace** → **+ Create** → **Notebook**
2. Name it `01_bronze_ingest`
3. Language: **Python**
4. Attach it to the cluster you just created (dropdown at top)

## 🪜 Step 6: BRONZE layer — load raw data from both sources

Paste this into the notebook (replace the placeholder credentials with the real ones):

```python
# ===== Connect to Postgres (Neon) =====
pg_host = "YOUR_NEON_HOST"
pg_db = "neondb"
pg_user = "YOUR_NEON_USER"
pg_password = "YOUR_NEON_PASSWORD"

pg_url = f"jdbc:postgresql://{pg_host}:5432/{pg_db}?sslmode=require"
pg_props = {
    "user": pg_user,
    "password": pg_password,
    "driver": "org.postgresql.Driver"
}

# Create the "bronze" database/schema if it doesn't exist
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

tables = ["cities", "meal_types", "serve_types", "restaurant_types",
          "restaurants", "meals", "orders", "order_details"]

for t in tables:
    df = spark.read.jdbc(url=pg_url, table=t, properties=pg_props)
    df.write.format("delta").mode("overwrite").saveAsTable(f"bronze.{t}")
    print(f"✅ Loaded bronze.{t}: {df.count()} rows")
```

```python
# ===== Connect to S3 =====
aws_access_key = "YOUR_ACCESS_KEY_ID"
aws_secret_key = "YOUR_SECRET_ACCESS_KEY"
bucket = "restaurant-v2-2026"  # use your partner's real bucket name

spark.conf.set("fs.s3a.access.key", aws_access_key)
spark.conf.set("fs.s3a.secret.key", aws_secret_key)

members_df = spark.read.option("header", True).csv(f"s3a://{bucket}/raw/members/")
totals_df = spark.read.option("header", True).csv(f"s3a://{bucket}/raw/monthly_member_totals/")

members_df.write.format("delta").mode("overwrite").saveAsTable("bronze.members")
totals_df.write.format("delta").mode("overwrite").saveAsTable("bronze.monthly_member_totals")

print(f"✅ Loaded bronze.members: {members_df.count()} rows")
print(f"✅ Loaded bronze.monthly_member_totals: {totals_df.count()} rows")
```

Run it (Shift+Enter on each cell). You should see row counts matching: cities 5, restaurants 30,
orders 12000, order_details 15000, meals 350, members 200, monthly_member_totals 1200.

## 🪜 Step 7: SILVER layer — clean + join

New notebook: `02_silver_clean`

```python
from pyspark.sql.functions import col

orders = spark.table("bronze.orders")
restaurants = spark.table("bronze.restaurants")
restaurant_types = spark.table("bronze.restaurant_types")
cities = spark.table("bronze.cities")
order_details = spark.table("bronze.order_details")
meals = spark.table("bronze.meals")
meal_types = spark.table("bronze.meal_types")
serve_types = spark.table("bronze.serve_types")
members = spark.table("bronze.members")

# Orders enriched with restaurant + city + cuisine info
orders_enriched = (orders
    .join(restaurants, orders.restaurant_id == restaurants.id, "left")
    .join(restaurant_types, restaurants.restaurant_type_id == restaurant_types.id, "left")
    .join(cities, restaurants.city_id == cities.id, "left")
    .select(
        orders["id"].alias("order_id"), "order_date", "order_hour", "member_id", "total_order",
        restaurants["id"].alias("restaurant_id"), "restaurant_name", "restaurant_type",
        cities["city"].alias("restaurant_city")
    )
)
orders_enriched.write.format("delta").mode("overwrite").saveAsTable("silver.orders_enriched")

# Order details enriched with meal info
order_details_enriched = (order_details
    .join(meals, order_details.meal_id == meals.id, "left")
    .join(meal_types, meals.meal_type_id == meal_types.id, "left")
    .join(serve_types, meals.serve_type_id == serve_types.id, "left")
    .select(
        order_details["id"].alias("order_detail_id"), "order_id",
        meals["id"].alias("meal_id"), "meal_name", "price", "hot_cold", "meal_type", "serve_type"
    )
)
order_details_enriched.write.format("delta").mode("overwrite").saveAsTable("silver.order_details_enriched")

# Members enriched with city
members_enriched = (members
    .join(cities, members.city_id == cities.id, "left")
    .select(members["id"].alias("member_id"), "first_name", "surname", "sex", "email",
            "monthly_budget", cities["city"].alias("member_city"))
)
members_enriched.write.format("delta").mode("overwrite").saveAsTable("silver.members_enriched")

print("✅ Silver tables built:",
      orders_enriched.count(), order_details_enriched.count(), members_enriched.count())
```

## 🪜 Step 8: GOLD layer — business-ready aggregates

New notebook: `03_gold_aggregates`

```python
from pyspark.sql.functions import sum as _sum, count, avg, countDistinct, col, when, round as _round

orders_enriched = spark.table("silver.orders_enriched")
order_details_enriched = spark.table("silver.order_details_enriched")
monthly_totals = spark.table("bronze.monthly_member_totals")

# ===== Objective 1: Restaurant Revenue & Cuisine Trends =====

revenue_by_restaurant = (orders_enriched
    .groupBy("restaurant_name", "restaurant_type", "restaurant_city")
    .agg(countDistinct("order_id").alias("total_orders"),
         _sum("total_order").alias("total_revenue"),
         avg("total_order").alias("avg_order_value"))
    .orderBy(col("total_revenue").desc())
)
revenue_by_restaurant.write.format("delta").mode("overwrite").saveAsTable("gold.revenue_by_restaurant")

revenue_by_cuisine = (orders_enriched
    .groupBy("restaurant_type")
    .agg(countDistinct("order_id").alias("total_orders"),
         _sum("total_order").alias("total_revenue"))
    .orderBy(col("total_revenue").desc())
)
revenue_by_cuisine.write.format("delta").mode("overwrite").saveAsTable("gold.revenue_by_cuisine")

revenue_by_meal_type = (order_details_enriched
    .groupBy("meal_type", "serve_type")
    .agg(count("*").alias("times_ordered"), _sum("price").alias("total_revenue"))
    .orderBy(col("total_revenue").desc())
)
revenue_by_meal_type.write.format("delta").mode("overwrite").saveAsTable("gold.revenue_by_meal_type")

# ===== Objective 2: Customer Spending & Budget Behavior =====

member_budget_status = (monthly_totals
    .withColumn("is_overspending", col("total_expense") > col("monthly_budget"))
    .withColumn("pct_of_budget_used", _round((col("total_expense") / col("monthly_budget")) * 100, 1))
)
member_budget_status.write.format("delta").mode("overwrite").saveAsTable("gold.member_budget_status")

top_spenders = (monthly_totals
    .groupBy("member_id", "first_name", "surname", "city")
    .agg(_sum("total_expense").alias("lifetime_expense"),
         avg("monthly_budget").alias("avg_monthly_budget"),
         _sum(when(col("total_expense") > col("monthly_budget"), 1).otherwise(0)).alias("months_overspent"))
    .orderBy(col("lifetime_expense").desc())
)
top_spenders.write.format("delta").mode("overwrite").saveAsTable("gold.top_spenders")

print("✅ Gold tables built — ready for the dashboard!")
```

## 🪜 Step 9: Build the dashboard

1. Left sidebar → **Dashboards** → **Create dashboard**
2. Add data sources by writing simple `SELECT * FROM gold.revenue_by_restaurant` etc. queries
3. Add charts for each — bar charts, tables — organized into two sections:
   - **Section 1: Restaurant Revenue & Cuisine Trends** (from `gold.revenue_by_restaurant`, `gold.revenue_by_cuisine`, `gold.revenue_by_meal_type`)
   - **Section 2: Customer Spending & Budget Behavior** (from `gold.top_spenders`, `gold.member_budget_status`)
4. Save and publish the dashboard

## 🪜 Step 10: Export notebooks and commit

1. In each notebook: **File** → **Export** → **Source file** (downloads a `.py` file)
2. Move those into the repo:
```bash
mkdir -p databricks/notebooks
mv ~/Downloads/01_bronze_ingest.py databricks/notebooks/
mv ~/Downloads/02_silver_clean.py databricks/notebooks/
mv ~/Downloads/03_gold_aggregates.py databricks/notebooks/
```
3. Commit and push:
```bash
git add databricks/
git commit -m "Add Databricks bronze/silver/gold pipeline"
git push origin main
```

🎉 Done! Both pipelines (Snowflake + Databricks) now independently prove the same two business
objectives, using the same two data sources, with two different architectures.
