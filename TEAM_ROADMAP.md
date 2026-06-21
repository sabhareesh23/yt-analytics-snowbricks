# 🗺️ Team Roadmap — Who Does What, Where

**Due: Mon 22.06.2026, 23:59:59** ⏰

🧠 **Big picture**: same 2 data sources (Neon DB + S3 Object Store), same 2 business objectives
(Engagement + Virality) — but YOU build it in **Snowflake**, your PARTNER builds it in **Databricks**.
Two parallel kitchens 🍳🍳 cooking the same dish with different tools.

| # | Step | WHO | WHERE | Status |
|---|------|-----|-------|--------|
| 0 | Create GitHub repo, add collaborator, folder structure | Both (you set up) | GitHub | ✅ Done |
| 1 | Split dataset → `channels_dim.csv` + `videos_fact.csv` | You | Local machine | ✅ Done |
| 2 | Load `channels_dim.csv` into Neon | **Both need this** (shared source) | Neon dashboard | ⬜ |
| 3 | Upload `videos_fact.csv` to S3 | **Both need this** (shared source) | AWS S3 | ⬜ |
| 4 | Snowflake: create warehouse/db/schemas | You | Snowflake worksheet | ⬜ |
| 5 | Snowflake: stage S3 + COPY INTO raw table | You | Snowflake worksheet | ⬜ |
| 6 | Snowflake: pull Neon channels via Python script | You | Local machine → Snowflake | ⬜ |
| 7 | Snowflake: build CURATED join table | You | Snowflake worksheet | ⬜ |
| 8 | Snowflake: build ANALYTICS tables (2 objectives) | You | Snowflake worksheet | ⬜ |
| 9 | Snowflake: Streamlit dashboard | You | Snowflake → Streamlit | ⬜ |
| 10 | Databricks: create cluster, mount/read S3 | Partner | Databricks workspace | ⬜ |
| 11 | Databricks: JDBC connect to Neon, read channels | Partner | Databricks notebook | ⬜ |
| 12 | Databricks: Bronze layer (raw Delta tables) | Partner | Databricks notebook | ⬜ |
| 13 | Databricks: Silver layer (clean + join) | Partner | Databricks notebook | ⬜ |
| 14 | Databricks: Gold layer (2 objective tables) | Partner | Databricks notebook | ⬜ |
| 15 | Databricks: dashboard (SQL Dashboard or notebook charts) | Partner | Databricks SQL | ⬜ |
| 16 | Both: test "add new data → auto update" | Both, separately | Neon + S3 + each platform | ⬜ |
| 17 | Both: screenshots of config + outcomes | Both | Save to `*/screenshots/` | ⬜ |
| 18 | Both: commit + push everything | Both, own folders | Git | ⬜ |
| 19 | Write README.md (architecture + citation) | You (or split it) | Repo root | ⬜ |
| 20 | Write prompts.txt (AI prompts used) | Both, combine | Repo root | ⬜ |
| 21 | Submit on Campusweb | You or partner | Campusweb | ⬜ |

---

## 📌 Important: Step 2 + 3 need to happen ONCE, shared

Both of you read from the **same** Neon table and **same** S3 file — you don't each upload your own copy.
Whoever's faster, do it first and just share the credentials (or better: give partner **read-only**
access to the same Neon table + S3 bucket so there's no confusion about "whose data is current").

- **Neon:** Dashboard → your project → **Settings → Roles** → you can share the connection string,
  or create a second read-only role for your partner.
- **S3:** AWS Console → bucket → **Permissions** → add your partner's AWS account/IAM user with
  read access, or just share the bucket name + region if you're both using the same AWS account.

---

## 📂 Detailed step-by-step guides

- **Your full Snowflake guide** → `snowflake-pipeline/SNOWFLAKE_GUIDE.md` (already in your repo)
- **Partner's full Databricks guide** → `databricks-pipeline/DATABRICKS_GUIDE.md` (new — see below)

Send your partner the `DATABRICKS_GUIDE.md` file directly, or have them pull the repo and read it there.
