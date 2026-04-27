"""HR data query tools backed by Lakebase."""

import json
import logging
import os

import psycopg2
from databricks.sdk import WorkspaceClient
from langchain_core.tools import tool

logger = logging.getLogger(__name__)

SCHEMA = os.getenv("HR_SCHEMA", "workforce")


def _get_lakebase_connection():
    """Create a Postgres connection to the Lakebase endpoint."""
    w = WorkspaceClient()
    endpoint_name = os.getenv("LAKEBASE_AUTOSCALING_ENDPOINT")

    if not endpoint_name:
        raise ValueError("LAKEBASE_AUTOSCALING_ENDPOINT not set")

    # For Databricks Apps, the endpoint env var resolves to the hostname
    # We need to find the endpoint name from the hostname
    endpoints_by_host = {}
    for proj in w.postgres.list_projects():
        for ep in w.postgres.list_endpoints(project_id=proj.project_id):
            endpoints_by_host[ep.host] = ep

    # Try direct match first (endpoint name), then hostname match
    ep = None
    for proj in w.postgres.list_projects():
        for endpoint in w.postgres.list_endpoints(project_id=proj.project_id):
            if endpoint.name == endpoint_name or endpoint.host == endpoint_name:
                ep = endpoint
                break
        if ep:
            break

    if not ep:
        raise ValueError(f"Could not find endpoint: {endpoint_name}")

    cred = w.postgres.generate_database_credential(endpoint=ep.name)
    return psycopg2.connect(
        host=ep.host,
        port=ep.port,
        dbname="databricks_postgres",
        user=cred.username,
        password=cred.password,
        sslmode="require",
    )


def _run_query(sql: str) -> str:
    """Execute a query against Lakebase and return JSON results."""
    conn = _get_lakebase_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        cols = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        cursor.close()
        return json.dumps([dict(zip(cols, row)) for row in rows], default=str)
    finally:
        conn.close()


@tool
def query_headcount(department: str = "") -> str:
    """Get headcount summary by department. Optionally filter by department name."""
    where = f"AND LOWER(d.name) LIKE LOWER('%{department}%')" if department else ""
    return _run_query(f"""
        SELECT d.name AS department, COUNT(*) AS active_headcount,
               d.head_count_budget, d.head_count_budget - COUNT(*) AS open_positions
        FROM {SCHEMA}.employees e
        JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
        WHERE e.status = 'Active' {where}
        GROUP BY d.name, d.head_count_budget ORDER BY active_headcount DESC
    """)


@tool
def query_top_performers(department: str = "", min_rating: int = 4) -> str:
    """Get top-performing employees. Optionally filter by department and minimum rating."""
    where = f"AND LOWER(d.name) LIKE LOWER('%{department}%')" if department else ""
    return _run_query(f"""
        SELECT e.first_name || ' ' || e.last_name AS name, e.job_title,
               d.name AS department, pr.rating, pr.strengths
        FROM {SCHEMA}.performance_reviews pr
        JOIN {SCHEMA}.employees e ON pr.employee_id = e.employee_id
        JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
        WHERE pr.rating >= {min_rating} AND pr.review_period = 'H1 2025' {where}
        ORDER BY pr.rating DESC, e.last_name LIMIT 15
    """)


@tool
def query_compensation(department: str = "", job_title: str = "") -> str:
    """Get compensation data by department and/or job title."""
    wheres = []
    if department:
        wheres.append(f"LOWER(d.name) LIKE LOWER('%{department}%')")
    if job_title:
        wheres.append(f"LOWER(e.job_title) LIKE LOWER('%{job_title}%')")
    where = "AND " + " AND ".join(wheres) if wheres else ""
    return _run_query(f"""
        SELECT d.name AS department, e.job_title, COUNT(*) AS count,
               ROUND(MIN(e.salary)::numeric, 0) AS min_salary,
               ROUND(AVG(e.salary)::numeric, 0) AS avg_salary,
               ROUND(MAX(e.salary)::numeric, 0) AS max_salary
        FROM {SCHEMA}.employees e
        JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
        WHERE e.status = 'Active' {where}
        GROUP BY d.name, e.job_title HAVING COUNT(*) >= 1
        ORDER BY avg_salary DESC LIMIT 20
    """)


@tool
def query_flight_risks(department: str = "") -> str:
    """Identify employees at risk of leaving based on performance and tenure signals."""
    where = f"AND LOWER(d.name) LIKE LOWER('%{department}%')" if department else ""
    return _run_query(f"""
        SELECT e.first_name || ' ' || e.last_name AS name, e.job_title,
               d.name AS department, e.salary, e.hire_date,
               COALESCE(pr.rating, 0) AS latest_rating,
               CASE
                   WHEN COALESCE(pr.rating, 3) <= 2 THEN 'Low performance — engagement risk'
                   WHEN e.hire_date < NOW() - INTERVAL '4 years' AND COALESCE(pr.rating, 3) >= 4
                       THEN 'High performer, long tenure — may seek growth elsewhere'
                   WHEN cc.change_reason = 'Retention'
                       THEN 'Previously flagged for retention'
                   ELSE 'Monitor'
               END AS risk_reason
        FROM {SCHEMA}.employees e
        JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
        LEFT JOIN {SCHEMA}.performance_reviews pr ON e.employee_id = pr.employee_id
            AND pr.review_period = 'H1 2025'
        LEFT JOIN {SCHEMA}.compensation_changes cc ON e.employee_id = cc.employee_id
        WHERE e.status = 'Active'
            AND (COALESCE(pr.rating, 3) <= 2
                 OR (e.hire_date < NOW() - INTERVAL '4 years' AND COALESCE(pr.rating, 3) >= 4)
                 OR cc.change_reason = 'Retention')
            {where}
        ORDER BY COALESCE(pr.rating, 3) ASC LIMIT 15
    """)


@tool
def query_time_off(department: str = "", status: str = "") -> str:
    """Get time-off request summary. Filter by department and/or status (Approved/Pending/Denied)."""
    wheres = []
    if department:
        wheres.append(f"LOWER(d.name) LIKE LOWER('%{department}%')")
    if status:
        wheres.append(f"LOWER(t.status) = LOWER('{status}')")
    where = "AND " + " AND ".join(wheres) if wheres else ""
    return _run_query(f"""
        SELECT d.name AS department, t.leave_type, t.status, COUNT(*) AS count
        FROM {SCHEMA}.time_off_requests t
        JOIN {SCHEMA}.employees e ON t.employee_id = e.employee_id
        JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
        WHERE TRUE {where}
        GROUP BY d.name, t.leave_type, t.status
        ORDER BY count DESC LIMIT 20
    """)


@tool
def write_recommendation(employee_id: int, recommendation_type: str, priority: str,
                         title: str, details: str, suggested_action: str) -> str:
    """Write an HR recommendation to Lakebase. This data will auto-sync to Delta via Lakehouse Sync.
    recommendation_type: retention, compensation, development, onboarding, time_off
    priority: High, Medium, Low"""
    conn = _get_lakebase_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(f"""
            INSERT INTO {SCHEMA}.agent_recommendations
                (employee_id, recommendation_type, priority, title, details, suggested_action)
            VALUES (%s, %s, %s, %s, %s, %s) RETURNING recommendation_id
        """, (employee_id, recommendation_type, priority, title, details, suggested_action))
        conn.commit()
        rec_id = cursor.fetchone()[0]
        cursor.close()
        return f"Recommendation #{rec_id} saved to Lakebase. It will auto-sync to Delta via Lakehouse Sync."
    finally:
        conn.close()


def get_all_tools():
    """Return all HR tools."""
    return [
        query_headcount,
        query_top_performers,
        query_compensation,
        query_flight_risks,
        query_time_off,
        write_recommendation,
    ]
