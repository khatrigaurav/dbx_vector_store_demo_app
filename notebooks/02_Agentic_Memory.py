# Databricks notebook source

# MAGIC %md
# MAGIC # 🧠 Agentic Memory: Short-Term & Long-Term with Lakebase
# MAGIC
# MAGIC **Demo Scenario**: An HR Intelligence Agent that remembers conversation context (short-term)
# MAGIC and user preferences (long-term) across sessions — all backed by Lakebase.
# MAGIC
# MAGIC This notebook demonstrates:
# MAGIC 1. **Short-term memory** — LangGraph checkpointing persisted to Lakebase
# MAGIC 2. **Long-term memory** — User preferences & knowledge stored with pgvector embeddings
# MAGIC 3. **Cross-session recall** — Agent "remembers" you across conversations
# MAGIC
# MAGIC **Key Message**: Lakebase gives AI agents persistent, governed, searchable memory.
# MAGIC ACID-guaranteed, sub-10ms latency, fully integrated with Unity Catalog.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# Configuration
CATALOG = "workday_hr"
SCHEMA = "workforce"
LAKEBASE_PROJECT = "workday-hr-demo"
LAKEBASE_BRANCH = "main"
LLM_ENDPOINT = "databricks-claude-sonnet-4-5"  # Or "databricks-meta-llama-3-3-70b-instruct"
EMBEDDING_ENDPOINT = "databricks-gte-large-en"

# COMMAND ----------

# MAGIC %pip install databricks-langchain langgraph langchain-core psycopg psycopg-binary
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Set Up Memory Infrastructure
# MAGIC
# MAGIC We use the `databricks-langchain` library which provides:
# MAGIC - `AsyncCheckpointSaver` — Short-term memory (conversation state within a thread)
# MAGIC - `AsyncDatabricksStore` — Long-term memory (user facts with semantic search via pgvector)

# COMMAND ----------

import os

# Re-set after restartPython
LAKEBASE_PROJECT = "workday-hr-demo"
LAKEBASE_BRANCH = "main"
LLM_ENDPOINT = "databricks-claude-sonnet-4-5"
EMBEDDING_ENDPOINT = "databricks-gte-large-en"
CATALOG = "workday_hr"
SCHEMA = "workforce"

# COMMAND ----------

from databricks_langchain import AsyncCheckpointSaver, AsyncDatabricksStore
import asyncio

async def setup_memory():
    """Initialize and set up the memory tables in Lakebase."""
    async with AsyncCheckpointSaver(
        autoscaling_project=LAKEBASE_PROJECT,
        autoscaling_branch=LAKEBASE_BRANCH,
    ) as checkpointer:
        await checkpointer.setup()
        print("✅ Short-term memory tables created (checkpoints)")

    async with AsyncDatabricksStore(
        autoscaling_project=LAKEBASE_PROJECT,
        autoscaling_branch=LAKEBASE_BRANCH,
        embedding_endpoint=EMBEDDING_ENDPOINT,
        embedding_dims=1024,
    ) as store:
        await store.setup()
        print("✅ Long-term memory tables created (store with pgvector)")

asyncio.run(setup_memory())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Build the HR Agent with Memory
# MAGIC
# MAGIC The agent can:
# MAGIC - Query HR data from Lakebase
# MAGIC - Remember conversation context (short-term)
# MAGIC - Save/recall user preferences and insights (long-term)

# COMMAND ----------

import json
from datetime import datetime
from typing import Any, Sequence, TypedDict

from databricks_langchain import ChatDatabricks
from langchain_core.messages import AnyMessage, HumanMessage, SystemMessage
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import tool
from langgraph.graph.message import add_messages
from langgraph.store.base import BaseStore
from typing_extensions import Annotated

# --- HR Data Tools ---

@tool
def query_employee_data(query_type: str, filters: str = "") -> str:
    """Query HR employee data from Lakebase.
    query_type: one of 'headcount', 'department_summary', 'top_performers', 'flight_risks', 'compensation', 'time_off'
    filters: optional SQL WHERE clause additions (e.g., "department_id = 1")
    """
    import psycopg2
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    projects = list(w.postgres.list_projects())
    project = next(p for p in projects if p.name == LAKEBASE_PROJECT)
    branches = list(w.postgres.list_branches(project_id=project.project_id))
    branch = next(b for b in branches if b.name == LAKEBASE_BRANCH)
    endpoints = list(w.postgres.list_endpoints(project_id=project.project_id))
    ep = next(e for e in endpoints if e.branch_id == branch.branch_id)
    cred = w.postgres.generate_database_credential(endpoint=ep.name)

    conn = psycopg2.connect(
        host=ep.host, port=ep.port, dbname="databricks_postgres",
        user=cred.username, password=cred.password, sslmode="require",
    )
    cursor = conn.cursor()
    where_clause = f"AND {filters}" if filters else ""

    queries = {
        "headcount": f"""
            SELECT d.name, COUNT(*) AS active_count, d.head_count_budget
            FROM {SCHEMA}.employees e JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
            WHERE e.status = 'Active' {where_clause}
            GROUP BY d.name, d.head_count_budget ORDER BY active_count DESC
        """,
        "department_summary": f"""
            SELECT d.name, COUNT(*) AS headcount, ROUND(AVG(e.salary)::numeric, 0) AS avg_salary,
                   COUNT(CASE WHEN e.status = 'On Leave' THEN 1 END) AS on_leave
            FROM {SCHEMA}.employees e JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
            WHERE e.status != 'Terminated' {where_clause}
            GROUP BY d.name ORDER BY headcount DESC
        """,
        "top_performers": f"""
            SELECT e.first_name || ' ' || e.last_name AS name, e.job_title, d.name AS dept,
                   pr.rating, pr.strengths
            FROM {SCHEMA}.performance_reviews pr
            JOIN {SCHEMA}.employees e ON pr.employee_id = e.employee_id
            JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
            WHERE pr.rating >= 4 AND pr.review_period = 'H1 2025' {where_clause}
            ORDER BY pr.rating DESC LIMIT 10
        """,
        "flight_risks": f"""
            SELECT e.first_name || ' ' || e.last_name AS name, e.job_title, d.name AS dept,
                   e.salary, pr.rating,
                   CASE WHEN pr.rating <= 2 THEN 'Low performance'
                        WHEN e.hire_date < NOW() - INTERVAL '4 years' AND pr.rating >= 4
                        THEN 'High performer, long tenure'
                        ELSE 'Standard' END AS risk_reason
            FROM {SCHEMA}.employees e
            JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
            LEFT JOIN {SCHEMA}.performance_reviews pr ON e.employee_id = pr.employee_id
                AND pr.review_period = 'H1 2025'
            WHERE e.status = 'Active' {where_clause}
            ORDER BY COALESCE(pr.rating, 3) ASC LIMIT 10
        """,
        "compensation": f"""
            SELECT e.job_title, d.name AS dept, COUNT(*) AS count,
                   ROUND(MIN(e.salary)::numeric, 0) AS min_sal,
                   ROUND(AVG(e.salary)::numeric, 0) AS avg_sal,
                   ROUND(MAX(e.salary)::numeric, 0) AS max_sal
            FROM {SCHEMA}.employees e
            JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
            WHERE e.status = 'Active' {where_clause}
            GROUP BY e.job_title, d.name HAVING COUNT(*) >= 2
            ORDER BY avg_sal DESC LIMIT 15
        """,
        "time_off": f"""
            SELECT d.name AS dept, t.leave_type, COUNT(*) AS requests,
                   COUNT(CASE WHEN t.status = 'Approved' THEN 1 END) AS approved,
                   COUNT(CASE WHEN t.status = 'Pending' THEN 1 END) AS pending
            FROM {SCHEMA}.time_off_requests t
            JOIN {SCHEMA}.employees e ON t.employee_id = e.employee_id
            JOIN {SCHEMA}.departments d ON e.department_id = d.department_id
            WHERE TRUE {where_clause}
            GROUP BY d.name, t.leave_type ORDER BY requests DESC LIMIT 15
        """,
    }

    sql = queries.get(query_type, queries["department_summary"])
    cursor.execute(sql)
    cols = [desc[0] for desc in cursor.description]
    rows = cursor.fetchall()
    cursor.close()
    conn.close()

    result = [dict(zip(cols, row)) for row in rows]
    return json.dumps(result, default=str)


@tool
def get_current_time() -> str:
    """Get the current date and time."""
    return datetime.now().isoformat()


# --- Long-Term Memory Tools ---

@tool
async def get_user_memory(query: str, config: RunnableConfig) -> str:
    """Search for relevant information about the user from long-term memory.
    Use this to recall user preferences, past insights, or important context."""
    user_id = config.get("configurable", {}).get("user_id", "unknown")
    store = config.get("configurable", {}).get("store")
    if not store:
        return "Memory not available."

    namespace = ("user_memories", user_id.replace(".", "-"))
    results = await store.asearch(namespace, query=query, limit=5)

    if not results:
        return "No memories found for this user."

    items = [f"- [{item.key}]: {json.dumps(item.value)}" for item in results]
    return f"Found {len(results)} relevant memories:\n" + "\n".join(items)


@tool
async def save_user_memory(memory_key: str, memory_data_json: str, config: RunnableConfig) -> str:
    """Save information about the user to long-term memory.
    Use this to remember preferences, important facts, or insights the user shares.
    memory_key: short descriptive key (e.g., 'preferred_department', 'role')
    memory_data_json: JSON string with the data to store"""
    user_id = config.get("configurable", {}).get("user_id", "unknown")
    store = config.get("configurable", {}).get("store")
    if not store:
        return "Cannot save — store not configured."

    namespace = ("user_memories", user_id.replace(".", "-"))
    try:
        data = json.loads(memory_data_json)
        await store.aput(namespace, memory_key, data)
        return f"✅ Saved memory '{memory_key}' for user."
    except json.JSONDecodeError as e:
        return f"Failed: Invalid JSON — {e}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Define the Agent with LangGraph

# COMMAND ----------

from langchain.agents import create_agent
from langgraph.graph.message import add_messages

SYSTEM_PROMPT = """You are an HR Intelligence Assistant powered by Databricks Lakebase.
You help HR analysts and managers understand their workforce data.

You have access to these tools:
- query_employee_data: Query live HR data from Lakebase (headcount, performance, compensation, etc.)
- get_user_memory: Recall information about this user from past conversations
- save_user_memory: Remember important facts about this user for future conversations
- get_current_time: Get the current date/time

**Memory Guidelines:**
- At the START of each conversation, use get_user_memory to check for relevant context about this user
- Save preferences when the user expresses them (e.g., "I manage the Engineering team")
- Save important insights discovered during analysis
- Never save trivial or sensitive information

**Response Style:**
- Be concise and data-driven
- Present numbers in tables when appropriate
- Highlight actionable insights
- Reference specific employees/departments when relevant
"""


class AgentState(TypedDict, total=False):
    messages: Annotated[Sequence[AnyMessage], add_messages]


tools = [query_employee_data, get_current_time, get_user_memory, save_user_memory]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Demo — Short-Term Memory (Within a Session)
# MAGIC
# MAGIC The agent remembers everything said within a conversation thread.
# MAGIC State is checkpointed to Lakebase after every turn.

# COMMAND ----------

from databricks_langchain import AsyncCheckpointSaver, AsyncDatabricksStore
import uuid

async def chat_with_memory(messages: list[str], thread_id: str = None, user_id: str = "demo-user"):
    """Run a multi-turn conversation with the HR agent."""
    thread_id = thread_id or str(uuid.uuid4())
    print(f"📧 Thread: {thread_id} | User: {user_id}\n")

    async with AsyncCheckpointSaver(
        autoscaling_project=LAKEBASE_PROJECT,
        autoscaling_branch=LAKEBASE_BRANCH,
    ) as checkpointer, AsyncDatabricksStore(
        autoscaling_project=LAKEBASE_PROJECT,
        autoscaling_branch=LAKEBASE_BRANCH,
        embedding_endpoint=EMBEDDING_ENDPOINT,
        embedding_dims=1024,
    ) as store:
        model = ChatDatabricks(endpoint=LLM_ENDPOINT)
        agent = create_agent(
            model=model,
            tools=tools,
            system_prompt=SYSTEM_PROMPT,
            checkpointer=checkpointer,
            store=store,
            state_schema=AgentState,
        )

        config = {
            "configurable": {
                "thread_id": thread_id,
                "user_id": user_id,
                "store": store,
            }
        }

        for msg in messages:
            print(f"👤 User: {msg}")
            result = await agent.ainvoke(
                {"messages": [HumanMessage(content=msg)]},
                config,
            )
            response = result["messages"][-1].content
            print(f"🤖 Agent: {response}\n")
            print("-" * 80)

    return thread_id

# COMMAND ----------

# Demo: Multi-turn conversation (short-term memory)
thread = asyncio.run(chat_with_memory([
    "I'm the VP of Engineering. Give me a headcount summary for my department.",
    "How does our average salary compare to Data Science?",
    "Who are the top performers on my team?",  # Agent remembers "my team" = Engineering
]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Demo — Long-Term Memory (Across Sessions)
# MAGIC
# MAGIC Start a NEW conversation — the agent recalls that this user is the VP of Engineering
# MAGIC because it saved that fact to long-term memory in the previous session.

# COMMAND ----------

# New session — different thread_id, same user_id
asyncio.run(chat_with_memory(
    [
        "What's the latest on my team?",  # Agent should recall: user is VP of Engineering
        "Show me any flight risks.",
    ],
    thread_id=None,  # New thread!
    user_id="demo-user",  # Same user
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Inspect Memory Tables in Lakebase
# MAGIC
# MAGIC Let's look at what the agent stored — this data is in Postgres, governed by Unity Catalog.

# COMMAND ----------

import psycopg2
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
projects = list(w.postgres.list_projects())
project = next(p for p in projects if p.name == LAKEBASE_PROJECT)
branches = list(w.postgres.list_branches(project_id=project.project_id))
branch = next(b for b in branches if b.name == LAKEBASE_BRANCH)
endpoints = list(w.postgres.list_endpoints(project_id=project.project_id))
ep = next(e for e in endpoints if e.branch_id == branch.branch_id)
cred = w.postgres.generate_database_credential(endpoint=ep.name)

conn = psycopg2.connect(
    host=ep.host, port=ep.port, dbname="databricks_postgres",
    user=cred.username, password=cred.password, sslmode="require",
)
cursor = conn.cursor()

# Show checkpoint tables (short-term memory)
cursor.execute("""
    SELECT table_name FROM information_schema.tables
    WHERE table_schema = 'public'
    AND table_name LIKE '%checkpoint%' OR table_name LIKE '%store%'
    ORDER BY table_name
""")
print("Memory tables in Lakebase:")
for row in cursor.fetchall():
    print(f"  - {row[0]}")

# COMMAND ----------

# Show stored long-term memories
cursor.execute("""
    SELECT key, value, created_at, updated_at
    FROM store
    WHERE namespace LIKE '%demo-user%'
    ORDER BY updated_at DESC
    LIMIT 10
""")
print("\nLong-term memories for 'demo-user':")
print("-" * 60)
for row in cursor.fetchall():
    print(f"  Key: {row[0]}")
    print(f"  Value: {row[1]}")
    print(f"  Updated: {row[3]}")
    print()

# COMMAND ----------

cursor.close()
conn.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ What We Just Showed
# MAGIC
# MAGIC | Capability | What Happened |
# MAGIC |---|---|
# MAGIC | **Short-Term Memory** | Agent remembered context within a conversation (VP of Engineering → "my team") |
# MAGIC | **Long-Term Memory** | Agent recalled user identity across sessions (new thread, same user) |
# MAGIC | **pgvector Semantic Search** | Long-term memories retrieved via semantic similarity, not just key lookup |
# MAGIC | **ACID Guarantees** | All memory writes are transactional — no data loss |
# MAGIC | **Sub-10ms Latency** | Memory reads are instant — Lakebase is Postgres, not a data warehouse |
# MAGIC | **Governed** | Memory tables are in Unity Catalog — same ACLs, lineage, audit as everything else |
# MAGIC
# MAGIC **Key Differentiator**: Other platforms store agent memory in Redis/DynamoDB (no governance)
# MAGIC or in the data warehouse (too slow for real-time). Lakebase gives you **both** — fast AND governed.
# MAGIC
# MAGIC **Next**: Run `03_Reverse_ETL` to see agent interaction data flow back to the lakehouse.
