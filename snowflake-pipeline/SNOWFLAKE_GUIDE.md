# 🐤 Sabby's Snowflake Pipeline — Step-by-Step Guide
**Goal:** Combine Neon (DB) + S3 (Object Store) → Snowflake → Dashboard for 2 objectives
**Due:** Monday 22.06.2026, 23:59:59 ⏰

---

## 🏗️ The Big Picture

Think of it like a restaurant 🍽️:
- **Neon (Postgres)** = the walk-in fridge → stable info that doesn't change much (channel names, subscriber counts)
- **S3** = the loading dock → big boxes of raw video records dropped off
- **Snowflake** = the kitchen → pulls from both, preps (cleans/joins) the ingredients, plates the final dish (dashboard)

```
Neon Postgres                          S3 Bucket
(channels_dim.csv)                     (videos_fact.csv)
      │                                       │
      │ (Python script: psycopg2)             │ (Stage + COPY INTO)
      ▼                                       ▼
RAW.CHANNELS_RAW  ◄────────────────────►  RAW.VIDEOS_RAW
      │                                       │
      └───────────────┬───────────────────────┘
                       ▼
            CURATED.VIDEOS_ENRICHED (joined)
                       │
        ┌──────────────┴──────────────┐
        ▼                             ▼
ANALYTICS.ENGAGEMENT_METRICS   ANALYTICS.VIRALITY_FEATURES
        │                             │
        └──────────────┬──────────────┘
                        ▼
              Streamlit-in-Snowflake Dashboard
```

---

## 📁 Step 0: GitHub repo structure

In your shared repo, make this layout:

```
project-repo/
├── README.md                  # citation + architecture diagram
├── prompts.txt                # AI prompts you used (required by professor!)
├── snowflake-pipeline/         <- YOUR part
│   ├── split_data.py
│   ├── load_channels_to_snowflake.py
│   ├── sql/
│   │   ├── 01_setup.sql
│   │   ├── 02_stage_and_copy.sql
│   │   ├── 03_curated.sql
│   │   └── 04_analytics.sql
│   ├── streamlit_app.py
│   └── screenshots/
└── databricks-pipeline/        <- PARTNER's part
    ├── notebooks/
    └── screenshots/
```

```bash
git clone <your-repo-url>
cd project-repo
mkdir -p snowflake-pipeline/sql snowflake-pipeline/screenshots
mkdir -p databricks-pipeline/notebooks databricks-pipeline/screenshots
```

---

## 🐍 Step 1: Split your dataset (already tested ✅)

Save this as `snowflake-pipeline/split_data.py`:

```python
"""
Splits 40000_yt_videos.csv into TWO sources:
  - channels_dim.csv -> Neon (the DB source)         [one row per channel]
  - videos_fact.csv  -> S3   (the Object Store source) [one row per video]
"""
import pandas as pd

df = pd.read_csv('40000_yt_videos.csv', encoding='utf-8')

# 🗄️ DB SOURCE: one row per unique channel
channels_dim = (
    df[['channel_id', 'channel_name', 'subscriber_count']]
    .drop_duplicates(subset='channel_id')
    .reset_index(drop=True)
)
channels_dim.to_csv('channels_dim.csv', index=False)
print(f"channels_dim.csv -> {len(channels_dim)} unique channels")

# 📦 OBJECT STORE SOURCE: every video, channel_id stays as a foreign key
videos_fact = df.drop(columns=['channel_name', 'subscriber_count'])
videos_fact.to_csv('videos_fact.csv', index=False)
print(f"videos_fact.csv -> {len(videos_fact)} video rows")
```

Run it:
```bash
python3 split_data.py
# channels_dim.csv -> 11155 unique channels
# videos_fact.csv -> 39997 video rows
```

✅ **You now have your 2 real, separate data sources.**

---

## 🗄️ Step 2: Load channels_dim.csv into Neon

1. Go to your Neon dashboard → copy your **connection string** (looks like `postgresql://user:pass@host/dbname`)
2. Create the table — open Neon's SQL editor and run:

```sql
CREATE TABLE channels (
    channel_id        VARCHAR PRIMARY KEY,
    channel_name       VARCHAR,
    subscriber_count   BIGINT
);
```

3. Load the CSV. Easiest way — a tiny Python script (`snowflake-pipeline/load_neon.py`):

```python
import psycopg2
import csv

conn = psycopg2.connect("YOUR_NEON_CONNECTION_STRING")
cur = conn.cursor()

with open('channels_dim.csv', 'r', encoding='utf-8') as f:
    reader = csv.reader(f)
    next(reader)  # skip header
    rows = [tuple(r) for r in reader]

cur.executemany(
    "INSERT INTO channels (channel_id, channel_name, subscriber_count) VALUES (%s, %s, %s) "
    "ON CONFLICT (channel_id) DO NOTHING",
    rows
)
conn.commit()
print(f"Loaded {cur.rowcount} rows into Neon")
cur.close()
conn.close()
```

```bash
pip install psycopg2-binary
python3 load_neon.py
```

✅ **Your DB source is live in Neon.**

---

## 📦 Step 3: Upload videos_fact.csv to S3

```bash
pip install boto3 awscli
aws configure   # paste your AWS access key + secret (one-time)

aws s3 cp videos_fact.csv s3://YOUR-BUCKET-NAME/raw/videos/videos_fact.csv
```

✅ **Your Object Store source is live in S3.**

---

## ❄️ Step 4: Snowflake setup (warehouse, database, schemas)

In a Snowflake worksheet, run `sql/01_setup.sql`:

```sql
CREATE WAREHOUSE IF NOT EXISTS YT_WH WITH WAREHOUSE_SIZE='XSMALL' AUTO_SUSPEND=60;
CREATE DATABASE IF NOT EXISTS YT_ANALYTICS;
USE DATABASE YT_ANALYTICS;

CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS CURATED;
CREATE SCHEMA IF NOT EXISTS ANALYTICS;

USE WAREHOUSE YT_WH;
```

📸 **Screenshot this** — professor wants proof of project configuration.

---

## 🔌 Step 5: Connect Snowflake to S3 + load videos

Run `sql/02_stage_and_copy.sql`:

```sql
USE SCHEMA RAW;

-- File format definition (matches your CSV)
CREATE OR REPLACE FILE FORMAT CSV_FF
  TYPE = 'CSV'
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  SKIP_HEADER = 1
  NULL_IF = ('', 'NULL');

-- External stage pointing at your S3 bucket
CREATE OR REPLACE STAGE YT_S3_STAGE
  URL = 's3://YOUR-BUCKET-NAME/raw/videos/'
  CREDENTIALS = (AWS_KEY_ID = 'YOUR_KEY' AWS_SECRET_KEY = 'YOUR_SECRET')
  FILE_FORMAT = CSV_FF;

-- Quick peek before loading (good for a screenshot!)
LIST @YT_S3_STAGE;

-- Raw landing table
CREATE OR REPLACE TABLE VIDEOS_RAW (
    video_id          STRING,
    title              STRING,
    description        STRING,
    category_id        INT,
    views              BIGINT,
    likes              BIGINT,
    comments           BIGINT,
    duration_sec       FLOAT,
    publish_date       STRING,
    channel_id         STRING
);

COPY INTO VIDEOS_RAW
  FROM @YT_S3_STAGE
  FILE_FORMAT = (FORMAT_NAME = CSV_FF)
  ON_ERROR = 'CONTINUE';

SELECT COUNT(*) FROM VIDEOS_RAW;   -- should be ~39,997
```

> 🔒 Note for your README: using raw AWS keys in a stage works for a class project but isn't best practice in real production (you'd use a Storage Integration + IAM role instead). Worth one sentence in your write-up — professors love when you flag the trade-off.

📸 **Screenshot the row count result.**

---

## 🐍 Step 6: Pull the DB source (Neon) into Snowflake

This script is the proof that you're combining **both** sources — keep it in your repo!

`snowflake-pipeline/load_channels_to_snowflake.py`:

```python
import psycopg2
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

# 1. Pull from Neon (DB source)
conn = psycopg2.connect("YOUR_NEON_CONNECTION_STRING")
channels_df = pd.read_sql("SELECT * FROM channels", conn)
conn.close()
print(f"Pulled {len(channels_df)} channels from Neon")

# 2. Push into Snowflake
sf_conn = snowflake.connector.connect(
    user='YOUR_USER',
    password='YOUR_PASSWORD',
    account='YOUR_ACCOUNT_ID',   # e.g. xy12345.eu-west-1
    warehouse='YT_WH',
    database='YT_ANALYTICS',
    schema='RAW'
)

# Snowflake wants uppercase column names by default
channels_df.columns = [c.upper() for c in channels_df.columns]

success, nchunks, nrows, _ = write_pandas(
    sf_conn, channels_df, 'CHANNELS_RAW', auto_create_table=True, overwrite=True
)
print(f"Loaded {nrows} rows into Snowflake RAW.CHANNELS_RAW")
sf_conn.close()
```

```bash
pip install snowflake-connector-python pandas
python3 load_channels_to_snowflake.py
```

✅ **Both sources are now inside Snowflake.**

---

## 🔧 Step 7: Build the CURATED layer (join the 2 sources)

Run `sql/03_curated.sql`:

```sql
USE SCHEMA CURATED;

CREATE OR REPLACE TABLE VIDEOS_ENRICHED AS
SELECT
    v.video_id,
    v.title,
    v.category_id,
    v.views,
    v.likes,
    v.comments,
    v.duration_sec,
    TRY_TO_TIMESTAMP_NTZ(v.publish_date) AS publish_ts,
    v.channel_id,
    c.channel_name,
    c.subscriber_count,
    DATEDIFF('day', TRY_TO_TIMESTAMP_NTZ(v.publish_date), CURRENT_TIMESTAMP()) AS days_since_publish
FROM RAW.VIDEOS_RAW v
LEFT JOIN RAW.CHANNELS_RAW c
    ON v.channel_id = c.channel_id;

SELECT * FROM VIDEOS_ENRICHED LIMIT 10;
```

📸 **Screenshot the joined output** — this is your "two sources combined" proof shot.

---

## 🎯 Step 8: Build the ANALYTICS tables (your 2 objectives)

Run `sql/04_analytics.sql`:

```sql
USE SCHEMA ANALYTICS;

-- 🎯 OBJECTIVE 1: Maximize Viewer Engagement
CREATE OR REPLACE TABLE ENGAGEMENT_METRICS AS
SELECT
    video_id,
    title,
    category_id,
    channel_name,
    views,
    likes,
    comments,
    ROUND((likes + comments) / NULLIF(views, 0), 5) AS engagement_rate,
    ROUND(comments / NULLIF(views, 0), 5)            AS comment_engagement_index
FROM CURATED.VIDEOS_ENRICHED;

-- 🚀 OBJECTIVE 2: Predict Viral Content Early
CREATE OR REPLACE TABLE VIRALITY_FEATURES AS
SELECT
    video_id,
    title,
    category_id,
    channel_name,
    views,
    days_since_publish,
    ROUND(views / NULLIF(days_since_publish, 0), 2) AS view_velocity,
    LENGTH(title) AS title_length,
    CASE WHEN LOWER(title) LIKE '%official%'
        OR LOWER(title) LIKE '%trailer%'
        OR LOWER(title) LIKE '%live%' THEN 1 ELSE 0 END AS has_viral_keyword,
    -- viral = top 10% of view_velocity WITHIN its own category
    CASE WHEN PERCENT_RANK() OVER (
            PARTITION BY category_id ORDER BY views / NULLIF(days_since_publish, 0)
         ) >= 0.9 THEN 1 ELSE 0 END AS is_viral
FROM CURATED.VIDEOS_ENRICHED;

SELECT * FROM ENGAGEMENT_METRICS ORDER BY engagement_rate DESC LIMIT 10;
SELECT * FROM VIRALITY_FEATURES WHERE is_viral = 1 LIMIT 10;
```

📸 **Screenshot both result sets.**

---

## 📊 Step 9: Build the Dashboard (Streamlit in Snowflake)

In Snowflake → **Projects → Streamlit → + Streamlit App**. Paste this as `streamlit_app.py`:

```python
import streamlit as st
import pandas as pd
from snowflake.snowpark.context import get_active_session

st.set_page_config(layout="wide")
session = get_active_session()

st.title("📺 YouTube Analytics — Engagement & Virality")

eng_df = session.table("ANALYTICS.ENGAGEMENT_METRICS").to_pandas()
vir_df = session.table("ANALYTICS.VIRALITY_FEATURES").to_pandas()

tab1, tab2 = st.tabs(["🎯 Engagement", "🚀 Virality"])

with tab1:
    st.subheader("Top Engaging Videos")
    st.dataframe(eng_df.sort_values("ENGAGEMENT_RATE", ascending=False).head(15))

    st.subheader("Engagement by Category")
    cat_eng = eng_df.groupby("CATEGORY_ID")["ENGAGEMENT_RATE"].mean().reset_index()
    st.bar_chart(cat_eng, x="CATEGORY_ID", y="ENGAGEMENT_RATE")

    st.subheader("Engagement vs Views")
    st.scatter_chart(eng_df, x="VIEWS", y="ENGAGEMENT_RATE")

with tab2:
    st.subheader("Predicted Viral Videos (next-tier breakout)")
    st.dataframe(vir_df[vir_df["IS_VIRAL"] == 1].sort_values("VIEW_VELOCITY", ascending=False).head(15))

    st.subheader("Viral vs Non-Viral — View Velocity")
    st.bar_chart(vir_df.groupby("IS_VIRAL")["VIEW_VELOCITY"].mean())

    st.subheader("Category Virality Heatmap (count of viral videos)")
    cat_vir = vir_df.groupby("CATEGORY_ID")["IS_VIRAL"].sum().reset_index()
    st.bar_chart(cat_vir, x="CATEGORY_ID", y="IS_VIRAL")
```

📸 **Screenshot the live dashboard** — this is your main "outcome" deliverable.

---

## 🔄 Step 10: Prove the "auto-update" requirement

The professor will test: *add new data → dashboard updates automatically.* Demo it like this:

1. **Add to S3:** drop one new row video CSV into the same S3 folder, then re-run the `COPY INTO` from Step 5 (Snowflake's `COPY INTO` automatically skips already-loaded files, so it's safe to re-run anytime).
2. **Add to Neon:** `INSERT INTO channels VALUES (...)` one new row, then re-run `load_channels_to_snowflake.py`.
3. Re-run `03_curated.sql` and `04_analytics.sql` (or wrap them in a stored procedure — see bonus below).
4. **Refresh the Streamlit app** — since it queries the live tables, the new row appears immediately. Screenshot before vs. after counts.

**🌟 Bonus (only if time allows tonight):** wrap steps 1–3 above into a single Snowflake **Task** that runs on a schedule, so it's *truly* automatic rather than manually re-run. Ask me and I'll write that for you — but a clean manual re-run + screenshot is enough to satisfy the requirement if you're short on time.

---

## ✅ Step 11: Final submission checklist

- [ ] `split_data.py`, `load_neon.py`, `load_channels_to_snowflake.py` in repo
- [ ] All 4 SQL files in `sql/`
- [ ] `streamlit_app.py` in repo
- [ ] Screenshots: warehouse/db setup, S3 stage `LIST`, COPY INTO row count, joined CURATED table, both ANALYTICS tables, live dashboard, before/after auto-update test
- [ ] `README.md` with: project title, architecture diagram, **data source citation**, how to run
- [ ] `prompts.txt` — paste the prompts you used with me/ChatGPT (required!)
- [ ] Pushed to GitHub, partner's Databricks folder also in
- [ ] Submitted on Campusweb before Mon 22.06.2026, 23:59:59

---

## 🤝 For your partner — Databricks side (parallel track)

Same 2 sources (Neon channels + S3 videos), same 2 objectives, but using **Databricks + PySpark + Medallion architecture**:

```python
# Bronze: raw ingestion
videos_bronze = spark.read.csv("s3://YOUR-BUCKET/raw/videos/videos_fact.csv", header=True, inferSchema=True)
channels_bronze = spark.read.format("jdbc") \
    .option("url", "jdbc:postgresql://YOUR_NEON_HOST/dbname") \
    .option("dbtable", "channels") \
    .option("user", "...").option("password", "...") \
    .load()

videos_bronze.write.format("delta").mode("overwrite").saveAsTable("bronze.videos")
channels_bronze.write.format("delta").mode("overwrite").saveAsTable("bronze.channels")

# Silver: clean + join
from pyspark.sql.functions import col, to_timestamp, datediff, current_timestamp
silver = videos_bronze.join(channels_bronze, "channel_id", "left") \
    .withColumn("publish_ts", to_timestamp(col("publish_date"))) \
    .withColumn("days_since_publish", datediff(current_timestamp(), col("publish_ts")))
silver.write.format("delta").mode("overwrite").saveAsTable("silver.videos_enriched")

# Gold: same 2 objective tables (engagement_metrics, virality_features) — same formulas as the Snowflake SQL above, just in PySpark
```

Tell your partner to ping me directly (or paste me their notebook) once they're ready for the Gold layer + dashboard (Databricks SQL dashboard or a Plotly/Streamlit notebook) — happy to walk through that with the same step-by-step style.
