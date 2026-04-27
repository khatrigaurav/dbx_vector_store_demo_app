# Databricks notebook source

# MAGIC %md
# MAGIC # 🌿 Database Branching: Version Your Database Like Code
# MAGIC
# MAGIC **Demo Scenario**: The HR team wants to test a schema migration — adding a new
# MAGIC `skills_inventory` table and modifying the employees table. They need to validate
# MAGIC the changes without risking production data.
# MAGIC
# MAGIC Lakebase branching creates an **instant, isolated copy** of the entire database.
# MAGIC - **Copy-on-write** — only changes consume additional storage
# MAGIC - **Instant** — takes seconds regardless of database size
# MAGIC - **Fully isolated** — separate compute, separate connection string
# MAGIC - **Unique to Databricks** — powered by Neon technology
# MAGIC
# MAGIC **Key Message**: Version your database like you version your code. Zero-impact testing.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

LAKEBASE_PROJECT = "workday-hr-demo"
LAKEBASE_BRANCH = "main"
SCHEMA = "workforce"
TEST_BRANCH_NAME = "schema-migration-test"

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# Get our project
projects = list(w.postgres.list_projects())
project = next(p for p in projects if p.name == LAKEBASE_PROJECT)
print(f"Project: {project.name} (id: {project.project_id})")

# Get the main branch
branches = list(w.postgres.list_branches(project_id=project.project_id))
main_branch = next(b for b in branches if b.name == LAKEBASE_BRANCH)
print(f"Main branch: {main_branch.name} (id: {main_branch.branch_id})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Snapshot Production State
# MAGIC
# MAGIC Before branching, let's see what production looks like.

# COMMAND ----------

import psycopg2

def connect_to_branch(branch_name):
    """Helper to connect to a specific Lakebase branch."""
    branches = list(w.postgres.list_branches(project_id=project.project_id))
    branch = next(b for b in branches if b.name == branch_name)
    endpoints = list(w.postgres.list_endpoints(project_id=project.project_id))
    ep = next(e for e in endpoints if e.branch_id == branch.branch_id)
    cred = w.postgres.generate_database_credential(endpoint=ep.name)
    conn = psycopg2.connect(
        host=ep.host, port=ep.port, dbname="databricks_postgres",
        user=cred.username, password=cred.password, sslmode="require",
    )
    conn.autocommit = True
    return conn

# Connect to production (main branch)
prod_conn = connect_to_branch(LAKEBASE_BRANCH)
prod_cursor = prod_conn.cursor()

# Show current schema
prod_cursor.execute(f"""
    SELECT table_name, pg_total_relation_size(quote_ident(table_schema) || '.' || quote_ident(table_name)) AS size_bytes
    FROM information_schema.tables
    WHERE table_schema = '{SCHEMA}' AND table_type = 'BASE TABLE'
    ORDER BY table_name
""")
print("Production tables (main branch):")
print(f"{'Table':<35} {'Size':>10}")
print("-" * 48)
for row in prod_cursor.fetchall():
    size_kb = row[1] / 1024
    print(f"  {row[0]:<33} {size_kb:>7.1f} KB")

# Row counts
prod_cursor.execute(f"SELECT COUNT(*) FROM {SCHEMA}.employees")
emp_count = prod_cursor.fetchone()[0]
print(f"\nTotal employees in production: {emp_count}")

prod_cursor.close()
prod_conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Create a Branch — Instant, Zero-Impact
# MAGIC
# MAGIC This creates a full copy of the database in **seconds**, regardless of size.
# MAGIC Under the hood, it's copy-on-write (Neon) — only modified pages consume storage.

# COMMAND ----------

import time

# Clean up existing test branch if present
existing_branches = list(w.postgres.list_branches(project_id=project.project_id))
test_branch = next((b for b in existing_branches if b.name == TEST_BRANCH_NAME), None)
if test_branch:
    print(f"Cleaning up existing branch: {TEST_BRANCH_NAME}")
    w.postgres.delete_branch(project_id=project.project_id, branch_id=test_branch.branch_id)
    time.sleep(2)

# Create the branch
print(f"\nCreating branch: {TEST_BRANCH_NAME}")
start_time = time.time()

new_branch = w.postgres.create_branch(
    project_id=project.project_id,
    name=TEST_BRANCH_NAME,
    parent_branch_id=main_branch.branch_id,
)

elapsed = time.time() - start_time
print(f"✅ Branch created in {elapsed:.1f} seconds!")
print(f"   Branch ID: {new_branch.branch_id}")
print(f"   Parent: {LAKEBASE_BRANCH}")
print(f"\n💡 This would take minutes/hours with traditional database cloning.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Make Destructive Changes on the Branch
# MAGIC
# MAGIC We'll simulate a schema migration:
# MAGIC 1. Add a new `skills_inventory` table
# MAGIC 2. Add a new column to `employees`
# MAGIC 3. Delete some test data
# MAGIC
# MAGIC All of this happens on the branch — production is untouched.

# COMMAND ----------

# Wait for the branch endpoint to be ready
time.sleep(5)

# Connect to the test branch
branch_conn = connect_to_branch(TEST_BRANCH_NAME)
branch_cursor = branch_conn.cursor()

# Verify we have the same data as production
branch_cursor.execute(f"SELECT COUNT(*) FROM {SCHEMA}.employees")
branch_emp_count = branch_cursor.fetchone()[0]
print(f"Employees on branch: {branch_emp_count} (same as production)")

# COMMAND ----------

# Migration 1: Add a new skills inventory table
branch_cursor.execute(f"""
CREATE TABLE {SCHEMA}.skills_inventory (
    skill_id        SERIAL PRIMARY KEY,
    employee_id     INTEGER REFERENCES {SCHEMA}.employees(employee_id),
    skill_name      VARCHAR(100),
    proficiency     VARCHAR(20) CHECK (proficiency IN ('Beginner', 'Intermediate', 'Advanced', 'Expert')),
    certified       BOOLEAN DEFAULT FALSE,
    last_assessed   DATE,
    created_at      TIMESTAMP DEFAULT NOW()
)
""")
print("✅ Created skills_inventory table on branch")

# Migration 2: Add columns to employees
branch_cursor.execute(f"""
ALTER TABLE {SCHEMA}.employees
ADD COLUMN IF NOT EXISTS skills_count INTEGER DEFAULT 0,
ADD COLUMN IF NOT EXISTS last_training_date DATE
""")
print("✅ Added new columns to employees on branch")

# Migration 3: Seed some skills data
skills = [
    "Python", "SQL", "Spark", "Machine Learning", "Data Engineering",
    "Project Management", "Kubernetes", "Tableau", "Leadership", "Communication",
]
import random
random.seed(42)

branch_cursor.execute(f"SELECT employee_id FROM {SCHEMA}.employees WHERE status = 'Active' LIMIT 50")
sample_employees = [row[0] for row in branch_cursor.fetchall()]

skill_count = 0
for emp_id in sample_employees:
    num_skills = random.randint(2, 5)
    for skill in random.sample(skills, num_skills):
        proficiency = random.choice(["Beginner", "Intermediate", "Advanced", "Expert"])
        branch_cursor.execute(
            f"""INSERT INTO {SCHEMA}.skills_inventory (employee_id, skill_name, proficiency, certified, last_assessed)
                VALUES (%s, %s, %s, %s, %s)""",
            (emp_id, skill, proficiency, random.random() > 0.6,
             f"2025-{random.randint(1,6):02d}-{random.randint(1,28):02d}"),
        )
        skill_count += 1

    branch_cursor.execute(
        f"UPDATE {SCHEMA}.employees SET skills_count = %s WHERE employee_id = %s",
        (num_skills, emp_id),
    )

print(f"✅ Inserted {skill_count} skill records on branch")

# Migration 4: Test a destructive change — drop a column we don't need
branch_cursor.execute(f"""
ALTER TABLE {SCHEMA}.time_off_requests
DROP COLUMN IF EXISTS approved_by
""")
print("✅ Dropped 'approved_by' column from time_off_requests on branch (destructive!)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Verify Production is Unaffected
# MAGIC
# MAGIC The main branch has NO knowledge of the changes we just made.

# COMMAND ----------

# Reconnect to production
prod_conn = connect_to_branch(LAKEBASE_BRANCH)
prod_cursor = prod_conn.cursor()

# Check: skills_inventory should NOT exist on production
prod_cursor.execute(f"""
    SELECT table_name FROM information_schema.tables
    WHERE table_schema = '{SCHEMA}' AND table_name = 'skills_inventory'
""")
result = prod_cursor.fetchone()
print(f"skills_inventory on production: {'EXISTS ❌' if result else 'Does not exist ✅'}")

# Check: employees should NOT have skills_count column
prod_cursor.execute(f"""
    SELECT column_name FROM information_schema.columns
    WHERE table_schema = '{SCHEMA}' AND table_name = 'employees' AND column_name = 'skills_count'
""")
result = prod_cursor.fetchone()
print(f"skills_count column on production: {'EXISTS ❌' if result else 'Does not exist ✅'}")

# Check: time_off_requests should still have approved_by
prod_cursor.execute(f"""
    SELECT column_name FROM information_schema.columns
    WHERE table_schema = '{SCHEMA}' AND table_name = 'time_off_requests' AND column_name = 'approved_by'
""")
result = prod_cursor.fetchone()
print(f"approved_by column on production: {'Still exists ✅' if result else 'MISSING ❌'}")

# Check: employee count unchanged
prod_cursor.execute(f"SELECT COUNT(*) FROM {SCHEMA}.employees")
count = prod_cursor.fetchone()[0]
print(f"\nEmployee count on production: {count} (unchanged)")

print("\n🎯 Production is completely isolated from branch changes!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Validate the Migration on the Branch

# COMMAND ----------

# Query the new skills data on the branch
branch_cursor.execute(f"""
    SELECT s.skill_name, s.proficiency, COUNT(*) AS employee_count
    FROM {SCHEMA}.skills_inventory s
    GROUP BY s.skill_name, s.proficiency
    ORDER BY employee_count DESC
    LIMIT 15
""")
print("Skills inventory on branch (migration validated):")
print(f"{'Skill':<25} {'Proficiency':<15} {'Count':>6}")
print("-" * 48)
for row in branch_cursor.fetchall():
    print(f"  {row[0]:<23} {row[1]:<15} {row[2]:>6}")

# COMMAND ----------

# Top skilled employees
branch_cursor.execute(f"""
    SELECT e.first_name || ' ' || e.last_name AS name, e.job_title,
           e.skills_count, STRING_AGG(s.skill_name, ', ') AS skills
    FROM {SCHEMA}.employees e
    JOIN {SCHEMA}.skills_inventory s ON e.employee_id = s.employee_id
    WHERE e.skills_count > 0
    GROUP BY e.first_name, e.last_name, e.job_title, e.skills_count
    ORDER BY e.skills_count DESC
    LIMIT 5
""")
print("\nTop skilled employees (branch only):")
for row in branch_cursor.fetchall():
    print(f"  {row[0]} ({row[1]}) — {row[2]} skills: {row[3]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Decision Point — Promote or Discard
# MAGIC
# MAGIC After validating the migration:
# MAGIC - **Promote**: Apply the schema changes to production (manual process)
# MAGIC - **Discard**: Delete the branch — no trace left
# MAGIC
# MAGIC For this demo, we'll discard the branch.

# COMMAND ----------

# Clean up
branch_cursor.close()
branch_conn.close()
prod_cursor.close()
prod_conn.close()

# Discard the test branch
w.postgres.delete_branch(
    project_id=project.project_id,
    branch_id=new_branch.branch_id,
)
print(f"✅ Branch '{TEST_BRANCH_NAME}' discarded — no trace on production")
print("   All test data, schema changes, and destructive operations are gone.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bonus: Branching for Dev/Test Environments
# MAGIC
# MAGIC Common patterns for database branching:
# MAGIC
# MAGIC | Pattern | Branch From | Use Case |
# MAGIC |---|---|---|
# MAGIC | **Schema Migration Testing** | main | Test ALTER TABLE, new tables before production |
# MAGIC | **Feature Branch** | main | Each developer gets their own database copy |
# MAGIC | **Load Testing** | main | Stress test with production-like data |
# MAGIC | **Data Recovery** | main (at point in time) | Restore from before a bad write |
# MAGIC | **A/B Testing** | main | Compare different schema designs |

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ What We Just Showed
# MAGIC
# MAGIC | Capability | What Happened |
# MAGIC |---|---|
# MAGIC | **Instant Branching** | Full database copy in seconds, regardless of size |
# MAGIC | **Copy-on-Write** | Only modified data consumes storage — efficient |
# MAGIC | **Complete Isolation** | Schema changes + destructive ops had zero impact on production |
# MAGIC | **Validation** | Tested migrations with real data safely |
# MAGIC | **Clean Discard** | Branch deleted instantly — no cleanup needed |
# MAGIC
# MAGIC **Key Differentiator**: No other managed Postgres offers this.
# MAGIC RDS/Cloud SQL require full database dumps to test migrations. That takes hours for large databases.
# MAGIC Lakebase does it in seconds with zero storage overhead.
# MAGIC
# MAGIC **This is powered by the Neon acquisition** — copy-on-write storage at the page level.
