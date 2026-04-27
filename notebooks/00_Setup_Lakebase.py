# Databricks notebook source

# MAGIC %md
# MAGIC # 🏗️ Lakebase Setup: HR Workforce Database
# MAGIC
# MAGIC **Demo Scenario**: Workday-like HR Intelligence Platform powered by Databricks Lakebase
# MAGIC
# MAGIC This notebook sets up the foundation:
# MAGIC 1. Create a Lakebase (Postgres) instance — serverless, scales-to-zero
# MAGIC 2. Create HR tables (employees, departments, compensation, performance reviews)
# MAGIC 3. Seed with realistic workforce data
# MAGIC 4. Register as a Unity Catalog catalog for governance
# MAGIC
# MAGIC **Key Message**: Lakebase is just Postgres 17 — no capacity planning, no connection pool tuning. Pay only for what you use.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration
# MAGIC Update these variables for your workspace.

# COMMAND ----------

# Configuration - UPDATE THESE FOR YOUR WORKSPACE
CATALOG = "workday_hr"               # UC catalog name for the Lakebase database
SCHEMA = "workforce"                  # Schema for HR tables
LAKEBASE_PROJECT = "workday-hr-demo"  # Lakebase project name (Autoscaling)
LAKEBASE_BRANCH = "main"             # Lakebase branch name

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create a Lakebase Instance
# MAGIC
# MAGIC Lakebase is a serverless Postgres 17 database built on Neon technology.
# MAGIC - **Scales to zero** when idle (no costs when not in use)
# MAGIC - **Instant provisioning** — ready in seconds
# MAGIC - **Standard Postgres** — works with psql, DBeaver, SQLAlchemy, any Postgres client

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# List existing Lakebase projects (Autoscaling)
projects = list(w.postgres.list_projects())
print(f"Existing Lakebase projects: {len(projects)}")
for p in projects:
    print(f"  - {p.name} (id: {p.project_id})")

# COMMAND ----------

# Create a new Lakebase project (Autoscaling) if it doesn't exist
project_exists = any(p.name == LAKEBASE_PROJECT for p in projects)

if not project_exists:
    print(f"Creating Lakebase project: {LAKEBASE_PROJECT}")
    project = w.postgres.create_project(name=LAKEBASE_PROJECT)
    print(f"✅ Project created: {project.name} (id: {project.project_id})")
else:
    project = next(p for p in projects if p.name == LAKEBASE_PROJECT)
    print(f"✅ Project already exists: {project.name} (id: {project.project_id})")

# COMMAND ----------

# List branches for the project
branches = list(w.postgres.list_branches(project_id=project.project_id))
print(f"Branches for {LAKEBASE_PROJECT}:")
for b in branches:
    print(f"  - {b.name} (id: {b.branch_id})")

main_branch = next((b for b in branches if b.name == LAKEBASE_BRANCH), branches[0] if branches else None)
print(f"\nUsing branch: {main_branch.name}")

# COMMAND ----------

# Get the connection endpoint for this branch
endpoints = list(w.postgres.list_endpoints(project_id=project.project_id))
branch_endpoint = next((e for e in endpoints if e.branch_id == main_branch.branch_id), None)

if branch_endpoint:
    print(f"✅ Endpoint: {branch_endpoint.host}:{branch_endpoint.port}")
    print(f"   Endpoint name: {branch_endpoint.name}")
    LAKEBASE_ENDPOINT = branch_endpoint.name
else:
    print("⚠️ No endpoint found for this branch")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Connect to Lakebase and Create HR Tables
# MAGIC
# MAGIC We connect using standard Postgres drivers — **it's just Postgres**.
# MAGIC Authentication uses Databricks OAuth tokens (no passwords to manage).

# COMMAND ----------

import psycopg2

# Generate a short-lived credential for the Lakebase endpoint
cred = w.postgres.generate_database_credential(endpoint=LAKEBASE_ENDPOINT)

conn = psycopg2.connect(
    host=branch_endpoint.host,
    port=branch_endpoint.port,
    dbname="databricks_postgres",
    user=cred.username,
    password=cred.password,
    sslmode="require",
)
conn.autocommit = True
cursor = conn.cursor()
print("✅ Connected to Lakebase via standard Postgres driver")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create HR Schema and Tables
# MAGIC These tables simulate a Workday HRIS data model.

# COMMAND ----------

# Create schema
cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
print(f"✅ Schema '{SCHEMA}' created")

# Departments table
cursor.execute(f"""
CREATE TABLE IF NOT EXISTS {SCHEMA}.departments (
    department_id   SERIAL PRIMARY KEY,
    name            VARCHAR(100) NOT NULL,
    cost_center     VARCHAR(20),
    head_count_budget INTEGER,
    manager_name    VARCHAR(100),
    created_at      TIMESTAMP DEFAULT NOW()
)
""")

# Employees table
cursor.execute(f"""
CREATE TABLE IF NOT EXISTS {SCHEMA}.employees (
    employee_id     SERIAL PRIMARY KEY,
    first_name      VARCHAR(50) NOT NULL,
    last_name       VARCHAR(50) NOT NULL,
    email           VARCHAR(100) UNIQUE,
    department_id   INTEGER REFERENCES {SCHEMA}.departments(department_id),
    job_title       VARCHAR(100),
    hire_date       DATE,
    salary          NUMERIC(12, 2),
    manager_id      INTEGER,
    location        VARCHAR(100),
    status          VARCHAR(20) DEFAULT 'Active',
    created_at      TIMESTAMP DEFAULT NOW()
)
""")

# Performance reviews table
cursor.execute(f"""
CREATE TABLE IF NOT EXISTS {SCHEMA}.performance_reviews (
    review_id       SERIAL PRIMARY KEY,
    employee_id     INTEGER REFERENCES {SCHEMA}.employees(employee_id),
    review_period   VARCHAR(20),
    rating          INTEGER CHECK (rating BETWEEN 1 AND 5),
    reviewer_name   VARCHAR(100),
    strengths       TEXT,
    areas_for_growth TEXT,
    comments        TEXT,
    review_date     DATE,
    created_at      TIMESTAMP DEFAULT NOW()
)
""")

# Compensation changes table
cursor.execute(f"""
CREATE TABLE IF NOT EXISTS {SCHEMA}.compensation_changes (
    change_id       SERIAL PRIMARY KEY,
    employee_id     INTEGER REFERENCES {SCHEMA}.employees(employee_id),
    effective_date  DATE,
    old_salary      NUMERIC(12, 2),
    new_salary      NUMERIC(12, 2),
    change_reason   VARCHAR(100),
    approved_by     VARCHAR(100),
    created_at      TIMESTAMP DEFAULT NOW()
)
""")

# Time-off requests table
cursor.execute(f"""
CREATE TABLE IF NOT EXISTS {SCHEMA}.time_off_requests (
    request_id      SERIAL PRIMARY KEY,
    employee_id     INTEGER REFERENCES {SCHEMA}.employees(employee_id),
    start_date      DATE,
    end_date        DATE,
    leave_type      VARCHAR(50),
    status          VARCHAR(20) DEFAULT 'Pending',
    approved_by     VARCHAR(100),
    created_at      TIMESTAMP DEFAULT NOW()
)
""")

print("✅ All HR tables created successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Seed with Realistic Workforce Data
# MAGIC
# MAGIC We populate the tables with realistic HR data simulating a mid-size company.

# COMMAND ----------

# Seed departments
departments = [
    ("Engineering", "CC-1001", 150, "Sarah Chen"),
    ("Product", "CC-1002", 40, "Michael Torres"),
    ("Sales", "CC-2001", 200, "Jennifer Park"),
    ("Marketing", "CC-2002", 60, "David Kim"),
    ("Human Resources", "CC-3001", 30, "Lisa Johnson"),
    ("Finance", "CC-3002", 25, "Robert Williams"),
    ("Data Science", "CC-1003", 45, "Priya Sharma"),
    ("Customer Success", "CC-2003", 80, "James Anderson"),
    ("Legal", "CC-3003", 15, "Maria Garcia"),
    ("Operations", "CC-3004", 35, "Chris Brown"),
]

cursor.execute(f"DELETE FROM {SCHEMA}.departments WHERE TRUE")
for name, cc, hc, mgr in departments:
    cursor.execute(
        f"INSERT INTO {SCHEMA}.departments (name, cost_center, head_count_budget, manager_name) VALUES (%s, %s, %s, %s)",
        (name, cc, hc, mgr),
    )
print(f"✅ Inserted {len(departments)} departments")

# COMMAND ----------

# Seed employees
import random
from datetime import date, timedelta

random.seed(42)

first_names = ["Emma", "Liam", "Olivia", "Noah", "Ava", "Ethan", "Sophia", "Mason",
               "Isabella", "William", "Mia", "James", "Charlotte", "Benjamin", "Amelia",
               "Lucas", "Harper", "Henry", "Evelyn", "Alexander", "Abigail", "Daniel",
               "Emily", "Matthew", "Elizabeth", "Aiden", "Sofia", "Jackson", "Avery", "Sebastian",
               "Ella", "Jack", "Scarlett", "Owen", "Grace", "Samuel", "Chloe", "Ryan",
               "Victoria", "Nathan", "Riley", "Leo", "Aria", "Caleb", "Lily", "Isaac",
               "Aubrey", "Dylan", "Zoey", "Elijah"]

last_names = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller",
              "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez",
              "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin",
              "Lee", "Perez", "Thompson", "White", "Harris", "Sanchez", "Clark",
              "Ramirez", "Lewis", "Robinson", "Walker", "Young", "Allen", "King",
              "Wright", "Scott", "Torres", "Nguyen", "Hill", "Flores", "Green",
              "Adams", "Nelson", "Baker", "Hall", "Rivera", "Campbell", "Mitchell",
              "Carter", "Roberts"]

titles_by_dept = {
    1: ["Software Engineer", "Senior Software Engineer", "Staff Engineer", "Engineering Manager", "Principal Engineer"],
    2: ["Product Manager", "Senior PM", "Group PM", "Product Analyst"],
    3: ["Account Executive", "Senior AE", "Sales Manager", "Sales Director", "BDR"],
    4: ["Marketing Manager", "Content Strategist", "Growth Lead", "Brand Manager"],
    5: ["HR Business Partner", "Recruiter", "Senior Recruiter", "HR Manager", "Compensation Analyst"],
    6: ["Financial Analyst", "Senior Accountant", "FP&A Manager", "Controller"],
    7: ["Data Scientist", "Senior Data Scientist", "ML Engineer", "Analytics Engineer", "Data Engineer"],
    8: ["Customer Success Manager", "Senior CSM", "CS Director", "Solutions Engineer"],
    9: ["Corporate Counsel", "Paralegal", "Legal Operations Manager"],
    10: ["Operations Manager", "Program Manager", "Business Analyst", "IT Admin"],
}

locations = ["San Francisco, CA", "New York, NY", "Seattle, WA", "Austin, TX",
             "Chicago, IL", "Denver, CO", "Boston, MA", "Remote"]

salary_ranges = {
    1: (120000, 250000), 2: (110000, 220000), 3: (80000, 200000),
    4: (85000, 180000), 5: (75000, 160000), 6: (90000, 190000),
    7: (115000, 240000), 8: (70000, 150000), 9: (100000, 220000),
    10: (80000, 170000),
}

cursor.execute(f"DELETE FROM {SCHEMA}.time_off_requests WHERE TRUE")
cursor.execute(f"DELETE FROM {SCHEMA}.compensation_changes WHERE TRUE")
cursor.execute(f"DELETE FROM {SCHEMA}.performance_reviews WHERE TRUE")
cursor.execute(f"DELETE FROM {SCHEMA}.employees WHERE TRUE")

employees = []
for i in range(200):
    dept_id = random.randint(1, 10)
    fn = random.choice(first_names)
    ln = random.choice(last_names)
    email = f"{fn.lower()}.{ln.lower()}{i}@company.com"
    title = random.choice(titles_by_dept[dept_id])
    hire_date = date(2018, 1, 1) + timedelta(days=random.randint(0, 2200))
    sal_min, sal_max = salary_ranges[dept_id]
    salary = round(random.uniform(sal_min, sal_max), 2)
    location = random.choice(locations)
    status = random.choices(["Active", "On Leave", "Terminated"], weights=[85, 10, 5])[0]

    cursor.execute(
        f"""INSERT INTO {SCHEMA}.employees
            (first_name, last_name, email, department_id, job_title, hire_date, salary, location, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING employee_id""",
        (fn, ln, email, dept_id, title, hire_date, salary, location, status),
    )
    emp_id = cursor.fetchone()[0]
    employees.append((emp_id, dept_id, salary))

print(f"✅ Inserted {len(employees)} employees")

# COMMAND ----------

# Seed performance reviews
review_count = 0
for emp_id, dept_id, salary in employees:
    for period in ["H1 2025", "H2 2024"]:
        if random.random() < 0.8:  # 80% have reviews
            rating = random.choices([1, 2, 3, 4, 5], weights=[2, 8, 30, 40, 20])[0]
            strengths_pool = [
                "Strong technical skills and problem-solving ability",
                "Excellent communication and collaboration",
                "Consistently delivers high-quality work on time",
                "Takes initiative and drives projects forward",
                "Great mentor to junior team members",
                "Strong analytical thinking and data-driven decision making",
                "Exceptional customer-facing skills",
            ]
            growth_pool = [
                "Could improve time management and prioritization",
                "Should seek more cross-functional collaboration",
                "Would benefit from presenting more in team meetings",
                "Could take on more leadership responsibilities",
                "Should focus on long-term strategic thinking",
            ]
            cursor.execute(
                f"""INSERT INTO {SCHEMA}.performance_reviews
                    (employee_id, review_period, rating, reviewer_name, strengths, areas_for_growth, review_date)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                (emp_id, period, rating, random.choice(first_names) + " " + random.choice(last_names),
                 random.choice(strengths_pool), random.choice(growth_pool),
                 date(2025, 6, 15) if period == "H1 2025" else date(2024, 12, 15)),
            )
            review_count += 1

print(f"✅ Inserted {review_count} performance reviews")

# COMMAND ----------

# Seed compensation changes
change_count = 0
for emp_id, dept_id, salary in employees:
    if random.random() < 0.4:  # 40% had a comp change
        old_sal = round(salary * random.uniform(0.85, 0.95), 2)
        reasons = ["Annual Merit Increase", "Promotion", "Market Adjustment", "Role Change", "Retention"]
        cursor.execute(
            f"""INSERT INTO {SCHEMA}.compensation_changes
                (employee_id, effective_date, old_salary, new_salary, change_reason, approved_by)
                VALUES (%s, %s, %s, %s, %s, %s)""",
            (emp_id, date(2025, 1, 1) + timedelta(days=random.randint(0, 100)),
             old_sal, salary, random.choice(reasons),
             random.choice(first_names) + " " + random.choice(last_names)),
        )
        change_count += 1

print(f"✅ Inserted {change_count} compensation changes")

# COMMAND ----------

# Seed time-off requests
pto_count = 0
for emp_id, dept_id, salary in employees:
    num_requests = random.randint(0, 4)
    for _ in range(num_requests):
        start = date(2025, 1, 1) + timedelta(days=random.randint(0, 200))
        duration = random.randint(1, 10)
        leave_types = ["PTO", "Sick Leave", "Personal", "Parental Leave", "Bereavement"]
        statuses = random.choices(["Approved", "Pending", "Denied"], weights=[70, 20, 10])[0]
        cursor.execute(
            f"""INSERT INTO {SCHEMA}.time_off_requests
                (employee_id, start_date, end_date, leave_type, status, approved_by)
                VALUES (%s, %s, %s, %s, %s, %s)""",
            (emp_id, start, start + timedelta(days=duration),
             random.choice(leave_types), statuses,
             random.choice(first_names) + " " + random.choice(last_names) if statuses != "Pending" else None),
        )
        pto_count += 1

print(f"✅ Inserted {pto_count} time-off requests")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Verify the Data

# COMMAND ----------

tables = ["departments", "employees", "performance_reviews", "compensation_changes", "time_off_requests"]
print("=" * 50)
print("HR Database Summary")
print("=" * 50)
for table in tables:
    cursor.execute(f"SELECT COUNT(*) FROM {SCHEMA}.{table}")
    count = cursor.fetchone()[0]
    print(f"  {table:30s} {count:>6,} rows")
print("=" * 50)

# COMMAND ----------

# Quick data quality check
cursor.execute(f"""
    SELECT d.name AS department, COUNT(e.employee_id) AS headcount,
           ROUND(AVG(e.salary)::numeric, 0) AS avg_salary,
           d.head_count_budget
    FROM {SCHEMA}.employees e
    JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
    WHERE e.status = 'Active'
    GROUP BY d.name, d.head_count_budget
    ORDER BY headcount DESC
""")
rows = cursor.fetchall()
print(f"{'Department':<25} {'Headcount':>10} {'Avg Salary':>12} {'Budget':>8}")
print("-" * 60)
for row in rows:
    print(f"{row[0]:<25} {row[1]:>10} ${row[2]:>10,} {row[3]:>8}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Register as Unity Catalog Catalog
# MAGIC
# MAGIC This is a key differentiator: Lakebase tables are governed by Unity Catalog alongside your Delta tables.
# MAGIC One governance model for ALL data — operational and analytical.

# COMMAND ----------

# Register the Lakebase database as a UC catalog
try:
    w.postgres.create_catalog(
        project_id=project.project_id,
        branch_id=main_branch.branch_id,
        catalog_name=CATALOG,
    )
    print(f"✅ Registered Lakebase as UC catalog: {CATALOG}")
except Exception as e:
    if "already exists" in str(e).lower():
        print(f"✅ UC catalog '{CATALOG}' already registered")
    else:
        print(f"⚠️ Could not register catalog: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Verify UC Integration — Cross-Source Queries
# MAGIC
# MAGIC Now we can query Lakebase tables using Spark SQL, just like Delta tables!

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Query Lakebase through Unity Catalog — same SQL, same governance
# MAGIC SELECT d.name AS department,
# MAGIC        COUNT(*) AS active_employees,
# MAGIC        ROUND(AVG(e.salary), 0) AS avg_salary,
# MAGIC        MIN(e.hire_date) AS earliest_hire,
# MAGIC        MAX(e.hire_date) AS latest_hire
# MAGIC FROM workday_hr.workforce.employees e
# MAGIC JOIN workday_hr.workforce.departments d ON e.department_id = d.department_id
# MAGIC WHERE e.status = 'Active'
# MAGIC GROUP BY d.name
# MAGIC ORDER BY active_employees DESC

# COMMAND ----------

cursor.close()
conn.close()
print("✅ Setup complete! Your Lakebase HR database is ready.")
print(f"\n📋 Summary:")
print(f"   Lakebase Project:  {LAKEBASE_PROJECT}")
print(f"   Branch:            {LAKEBASE_BRANCH}")
print(f"   UC Catalog:        {CATALOG}")
print(f"   Schema:            {SCHEMA}")
print(f"   Endpoint:          {LAKEBASE_ENDPOINT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ What We Just Showed
# MAGIC
# MAGIC | Capability | What Happened |
# MAGIC |---|---|
# MAGIC | **Serverless Postgres** | Created a database in seconds, no capacity planning |
# MAGIC | **Standard Postgres** | Used psycopg2 — any Postgres tool works |
# MAGIC | **Unity Catalog** | Registered as a UC catalog, queryable via Spark SQL |
# MAGIC | **Governance** | Same ACLs, lineage, and discoverability as Delta tables |
# MAGIC
# MAGIC **Next**: Run `01_ETL_Delta_to_Lakebase` to see data flowing between the lakehouse and Lakebase.
