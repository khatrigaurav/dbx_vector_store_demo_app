# Databricks notebook source

# MAGIC %md
# MAGIC # 🔄 ETL: Delta Lake ↔ Lakebase (Synced Tables)
# MAGIC
# MAGIC **Demo Scenario**: Analytical insights computed in the lakehouse need to be served to
# MAGIC the HR application with low-latency reads.
# MAGIC
# MAGIC This notebook demonstrates **Reverse ETL** — pushing data FROM the lakehouse INTO Lakebase
# MAGIC for operational use via **Synced Tables**.
# MAGIC
# MAGIC **Pattern**: Delta Table → Synced Table → Lakebase (Postgres) → Application reads
# MAGIC
# MAGIC **Key Message**: No custom ETL pipelines. Synced Tables handle it automatically.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# Configuration — should match 00_Setup_Lakebase
CATALOG = "workday_hr"
SCHEMA = "workforce"
DELTA_CATALOG = "main"              # Where Delta analytics tables live
DELTA_SCHEMA = "hr_analytics"       # Schema for computed analytics
LAKEBASE_PROJECT = "workday-hr-demo"
LAKEBASE_BRANCH = "main"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create Analytics Tables in Delta Lake
# MAGIC
# MAGIC These represent computed insights from the lakehouse — aggregations, ML predictions,
# MAGIC and business metrics that need to be served to the HR application.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS main.hr_analytics

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Department health scorecard — aggregated analytics
# MAGIC CREATE OR REPLACE TABLE main.hr_analytics.department_scorecard
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true)  -- Required for Synced Tables
# MAGIC AS
# MAGIC SELECT
# MAGIC     d.department_id,
# MAGIC     d.name AS department_name,
# MAGIC     d.cost_center,
# MAGIC     d.head_count_budget,
# MAGIC     COUNT(CASE WHEN e.status = 'Active' THEN 1 END) AS current_headcount,
# MAGIC     d.head_count_budget - COUNT(CASE WHEN e.status = 'Active' THEN 1 END) AS open_positions,
# MAGIC     ROUND(AVG(e.salary), 0) AS avg_salary,
# MAGIC     ROUND(AVG(pr.rating), 2) AS avg_performance_rating,
# MAGIC     COUNT(CASE WHEN e.hire_date > DATE_SUB(CURRENT_DATE(), 90) THEN 1 END) AS recent_hires_90d,
# MAGIC     COUNT(CASE WHEN e.status = 'Terminated' THEN 1 END) AS terminations,
# MAGIC     ROUND(
# MAGIC         COUNT(CASE WHEN e.status = 'Terminated' THEN 1 END) * 100.0 / NULLIF(COUNT(*), 0), 1
# MAGIC     ) AS attrition_rate_pct,
# MAGIC     CURRENT_TIMESTAMP() AS computed_at
# MAGIC FROM workday_hr.workforce.departments d
# MAGIC LEFT JOIN workday_hr.workforce.employees e ON d.department_id = e.department_id
# MAGIC LEFT JOIN workday_hr.workforce.performance_reviews pr
# MAGIC     ON e.employee_id = pr.employee_id AND pr.review_period = 'H1 2025'
# MAGIC GROUP BY d.department_id, d.name, d.cost_center, d.head_count_budget

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Employee risk scores — ML-driven attrition predictions (simulated)
# MAGIC CREATE OR REPLACE TABLE main.hr_analytics.employee_risk_scores
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true)
# MAGIC AS
# MAGIC SELECT
# MAGIC     e.employee_id,
# MAGIC     e.first_name || ' ' || e.last_name AS employee_name,
# MAGIC     e.department_id,
# MAGIC     d.name AS department_name,
# MAGIC     e.job_title,
# MAGIC     e.hire_date,
# MAGIC     e.salary,
# MAGIC     COALESCE(pr.rating, 3) AS latest_rating,
# MAGIC     DATEDIFF(CURRENT_DATE(), e.hire_date) AS tenure_days,
# MAGIC     -- Simulated risk score based on heuristics (in production, this would be ML)
# MAGIC     ROUND(
# MAGIC         CASE
# MAGIC             WHEN COALESCE(pr.rating, 3) <= 2 THEN 0.7
# MAGIC             WHEN COALESCE(pr.rating, 3) = 3 AND DATEDIFF(CURRENT_DATE(), e.hire_date) > 1000 THEN 0.5
# MAGIC             WHEN cc.change_reason = 'Retention' THEN 0.6
# MAGIC             WHEN DATEDIFF(CURRENT_DATE(), e.hire_date) < 180 THEN 0.3
# MAGIC             ELSE 0.2
# MAGIC         END + (RAND() * 0.15), 2
# MAGIC     ) AS flight_risk_score,
# MAGIC     CASE
# MAGIC         WHEN COALESCE(pr.rating, 3) <= 2 THEN 'Low performance'
# MAGIC         WHEN cc.change_reason = 'Retention' THEN 'Previously flagged for retention'
# MAGIC         WHEN DATEDIFF(CURRENT_DATE(), e.hire_date) > 1500 AND COALESCE(pr.rating, 3) >= 4 THEN 'High performer, long tenure — may seek growth'
# MAGIC         ELSE 'Standard risk'
# MAGIC     END AS risk_reason,
# MAGIC     CURRENT_TIMESTAMP() AS scored_at
# MAGIC FROM workday_hr.workforce.employees e
# MAGIC JOIN workday_hr.workforce.departments d ON e.department_id = d.department_id
# MAGIC LEFT JOIN workday_hr.workforce.performance_reviews pr
# MAGIC     ON e.employee_id = pr.employee_id AND pr.review_period = 'H1 2025'
# MAGIC LEFT JOIN workday_hr.workforce.compensation_changes cc
# MAGIC     ON e.employee_id = cc.employee_id
# MAGIC WHERE e.status = 'Active'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compensation benchmarks by role
# MAGIC CREATE OR REPLACE TABLE main.hr_analytics.compensation_benchmarks
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true)
# MAGIC AS
# MAGIC SELECT
# MAGIC     d.name AS department_name,
# MAGIC     e.job_title,
# MAGIC     COUNT(*) AS employee_count,
# MAGIC     ROUND(MIN(e.salary), 0) AS min_salary,
# MAGIC     ROUND(PERCENTILE_APPROX(e.salary, 0.25), 0) AS p25_salary,
# MAGIC     ROUND(PERCENTILE_APPROX(e.salary, 0.50), 0) AS median_salary,
# MAGIC     ROUND(PERCENTILE_APPROX(e.salary, 0.75), 0) AS p75_salary,
# MAGIC     ROUND(MAX(e.salary), 0) AS max_salary,
# MAGIC     ROUND(AVG(e.salary), 0) AS avg_salary,
# MAGIC     CURRENT_TIMESTAMP() AS computed_at
# MAGIC FROM workday_hr.workforce.employees e
# MAGIC JOIN workday_hr.workforce.departments d ON e.department_id = d.department_id
# MAGIC WHERE e.status = 'Active'
# MAGIC GROUP BY d.name, e.job_title
# MAGIC HAVING COUNT(*) >= 2

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM main.hr_analytics.department_scorecard ORDER BY attrition_rate_pct DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Create Synced Tables (Delta → Lakebase)
# MAGIC
# MAGIC **Synced Tables** automatically replicate Delta tables into Lakebase. No pipelines, no code.
# MAGIC
# MAGIC Three modes available:
# MAGIC - **Snapshot**: One-time copy
# MAGIC - **Triggered**: Sync on demand
# MAGIC - **Continuous**: Real-time CDC replication
# MAGIC
# MAGIC Source tables must have Change Data Feed (CDF) enabled for incremental sync.

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# Sync department_scorecard to Lakebase
try:
    w.database.create_synced_database_table(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        table_name="department_scorecard",
        source_catalog_name=DELTA_CATALOG,
        source_schema_name=DELTA_SCHEMA,
        source_table_name="department_scorecard",
    )
    print("✅ Synced Table created: department_scorecard (Delta → Lakebase)")
except Exception as e:
    if "already exists" in str(e).lower():
        print("✅ Synced Table already exists: department_scorecard")
    else:
        print(f"⚠️ {e}")

# COMMAND ----------

# Sync employee_risk_scores to Lakebase
try:
    w.database.create_synced_database_table(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        table_name="employee_risk_scores",
        source_catalog_name=DELTA_CATALOG,
        source_schema_name=DELTA_SCHEMA,
        source_table_name="employee_risk_scores",
    )
    print("✅ Synced Table created: employee_risk_scores (Delta → Lakebase)")
except Exception as e:
    if "already exists" in str(e).lower():
        print("✅ Synced Table already exists: employee_risk_scores")
    else:
        print(f"⚠️ {e}")

# COMMAND ----------

# Sync compensation_benchmarks to Lakebase
try:
    w.database.create_synced_database_table(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        table_name="compensation_benchmarks",
        source_catalog_name=DELTA_CATALOG,
        source_schema_name=DELTA_SCHEMA,
        source_table_name="compensation_benchmarks",
    )
    print("✅ Synced Table created: compensation_benchmarks (Delta → Lakebase)")
except Exception as e:
    if "already exists" in str(e).lower():
        print("✅ Synced Table already exists: compensation_benchmarks")
    else:
        print(f"⚠️ {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Verify Data in Lakebase
# MAGIC
# MAGIC The synced data is now available in Lakebase with sub-10ms read latency.
# MAGIC Applications can query it directly via Postgres without touching the lakehouse.

# COMMAND ----------

import psycopg2

w = WorkspaceClient()

# Reconnect to Lakebase
projects = list(w.postgres.list_projects())
project = next(p for p in projects if p.name == LAKEBASE_PROJECT)
branches = list(w.postgres.list_branches(project_id=project.project_id))
main_branch = next(b for b in branches if b.name == LAKEBASE_BRANCH)
endpoints = list(w.postgres.list_endpoints(project_id=project.project_id))
endpoint = next(e for e in endpoints if e.branch_id == main_branch.branch_id)
cred = w.postgres.generate_database_credential(endpoint=endpoint.name)

conn = psycopg2.connect(
    host=endpoint.host, port=endpoint.port,
    dbname="databricks_postgres", user=cred.username,
    password=cred.password, sslmode="require",
)
cursor = conn.cursor()

# Check synced tables are available
cursor.execute(f"""
    SELECT department_name, current_headcount, open_positions,
           avg_salary, avg_performance_rating, attrition_rate_pct
    FROM {SCHEMA}.department_scorecard
    ORDER BY attrition_rate_pct DESC
    LIMIT 5
""")
rows = cursor.fetchall()
print("Top departments by attrition rate (served from Lakebase):")
print(f"{'Department':<20} {'HC':>5} {'Open':>6} {'Avg Sal':>10} {'Rating':>7} {'Attrition':>10}")
print("-" * 65)
for r in rows:
    print(f"{r[0]:<20} {r[1]:>5} {r[2]:>6} ${r[3]:>8,} {r[4]:>7} {r[5]:>9}%")

# COMMAND ----------

cursor.close()
conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Show the Power — Cross-Source Joins
# MAGIC
# MAGIC Because both Lakebase and Delta are in Unity Catalog, you can join them in a single query.
# MAGIC This is impossible with traditional managed Postgres.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Join Lakebase operational data with Delta analytics — one query, one governance model
# MAGIC SELECT
# MAGIC     e.first_name || ' ' || e.last_name AS employee_name,
# MAGIC     e.job_title,
# MAGIC     d.name AS department,
# MAGIC     e.salary AS current_salary,
# MAGIC     rs.flight_risk_score,
# MAGIC     rs.risk_reason,
# MAGIC     cb.median_salary AS role_median,
# MAGIC     ROUND(e.salary - cb.median_salary, 0) AS vs_median
# MAGIC FROM workday_hr.workforce.employees e              -- Lakebase (operational)
# MAGIC JOIN workday_hr.workforce.departments d ON e.department_id = d.department_id  -- Lakebase
# MAGIC JOIN main.hr_analytics.employee_risk_scores rs ON e.employee_id = rs.employee_id  -- Delta (or synced)
# MAGIC LEFT JOIN main.hr_analytics.compensation_benchmarks cb
# MAGIC     ON d.name = cb.department_name AND e.job_title = cb.job_title  -- Delta
# MAGIC WHERE rs.flight_risk_score > 0.5
# MAGIC ORDER BY rs.flight_risk_score DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ What We Just Showed
# MAGIC
# MAGIC | Capability | What Happened |
# MAGIC |---|---|
# MAGIC | **Reverse ETL (Synced Tables)** | Delta analytics tables automatically replicated to Lakebase |
# MAGIC | **No Custom Pipelines** | Zero code — Synced Tables handle replication automatically |
# MAGIC | **Low-Latency Serving** | Applications read from Lakebase with sub-10ms latency |
# MAGIC | **Cross-Source Queries** | Joined Lakebase + Delta in one SQL statement via Unity Catalog |
# MAGIC | **CDF-Based Sync** | Change Data Feed enables incremental, efficient replication |
# MAGIC
# MAGIC **Key Differentiator**: AWS/Snowflake "Zero-ETL" only moves data OUT to their warehouse.
# MAGIC Databricks Lakebase gives you **bidirectional** data flow — Lakehouse ↔ Operational DB — on one platform.
# MAGIC
# MAGIC **Next**: Run `02_Agentic_Memory` to see AI agent memory powered by Lakebase.
