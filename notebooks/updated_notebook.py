# Databricks notebook source
# MAGIC %md
# MAGIC # Web Content Extraction via AI Gateway
# MAGIC
# MAGIC **Flow:** Live URL Fetch → AI Gateway (LLM) → Raw Table → AI Functions (classify, summarize, extract)
# MAGIC
# MAGIC ### Why AI Gateway?
# MAGIC | Raw API (`pip install anthropic`) | AI Gateway |
# MAGIC |---|---|
# MAGIC | No logging | Every call logged: tokens, latency, cost, caller |
# MAGIC | No cost controls | Rate limits (TPM/RPM) + budget caps |
# MAGIC | Locked to one vendor | Swap models — zero code changes |
# MAGIC | No audit trail | Full lineage in system tables |
# MAGIC | API keys in `.env` files | Workspace IAM — no secrets in code |

# COMMAND ----------

# MAGIC %pip install requests --quiet
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

CATALOG = "serverless_stable_7n3jad_catalog"
SCHEMA  = "ai_gateway_logs"

# AI Gateway
AI_GATEWAY_HOST  = "7474646638753942.ai-gateway.cloud.databricks.com"
AI_GATEWAY_MODEL = "workday_demo_endpoint"

PAGES = {
    "podcast_ai_adoption": "https://blog.workday.com/en-us/fy26-ct-podcast-fow-blueprint-for-ai-adoption-enus.html",
    "ebook_platform_toc":  "https://knowledge.workday.com/en-us-ebook/workday-platform-technology/table-of-contents",
    "article_ai_agents":   "https://www.workday.com/en-us/perspectives/ai/ai-agents-enterprise-how-will-they-change-way-we-work.html",
}

# Auth
WS_TOKEN = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

print(f"Gateway:  {AI_GATEWAY_HOST}")
print(f"Model:    {AI_GATEWAY_MODEL}")
print(f"Target:   {CATALOG}.{SCHEMA}")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.extracted_json")

VOLUME_JSON = f"/Volumes/{CATALOG}/{SCHEMA}/extracted_json"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Verify AI Gateway connectivity

# COMMAND ----------

import requests, json

resp = requests.post(
    f"https://{AI_GATEWAY_HOST}/mlflow/v1/chat/completions",
    headers={"Authorization": f"Bearer {WS_TOKEN}", "Content-Type": "application/json"},
    json={
        "model": AI_GATEWAY_MODEL,
        "messages": [{"role": "user", "content": "Say: gateway test OK"}],
        "max_tokens": 10,
    },
    timeout=15,
)
resp.raise_for_status()
result = resp.json()
print(f"Response: {result['choices'][0]['message']['content']}")
print(f"Tokens:   in={result['usage']['prompt_tokens']} out={result['usage']['completion_tokens']}")
print(f"\nGateway is working.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Live Fetch — pull HTML in this session

# COMMAND ----------

def fetch_page(url):
    resp = requests.get(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "en-US,en;q=0.9",
        },
        timeout=30,
    )
    resp.raise_for_status()
    return resp.text

raw_html = {}
for name, url in PAGES.items():
    print(f"Fetching: {url}")
    raw_html[name] = fetch_page(url)
    print(f"  {len(raw_html[name]):,} chars")

print(f"\nAll {len(raw_html)} pages fetched.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Extract via AI Gateway
# MAGIC
# MAGIC Every call goes through the AI Gateway — logged, governed, auditable.

# COMMAND ----------

import datetime

EXTRACTION_PROMPT = """You are a structured data extraction engine. Given raw HTML, extract ALL information into the JSON schema below.

Rules:
1. Extract text EXACTLY as shown — do NOT translate or summarize
2. null for missing fields, [] for missing arrays
3. Return ONLY valid JSON — no markdown fencing, no explanation
4. Detect content_type from page structure

{
  "page_metadata": {
    "source_url": "string",
    "title": "string",
    "language": "string",
    "meta_description": "string|null",
    "publish_date": "YYYY-MM-DD|null",
    "read_time": "string|null",
    "content_type": "blog_post|ebook_toc|article|podcast|report",
    "categories": ["string"],
    "tags": ["string"]
  },
  "authors": [{"name":"string","title":"string|null","organization":"string|null","bio":"string|null"}],
  "content_body": {
    "headline": "string",
    "subheadline": "string|null",
    "sections": [{"heading":"string","body_text":"string","key_points":["string"]}],
    "quotes": [{"text":"string","speaker":"string","speaker_title":"string|null"}]
  },
  "ebook_structure": {
    "ebook_title": "string|null",
    "chapters": [{"chapter_number":"int","chapter_title":"string","sections":["string"]}]
  },
  "calls_to_action": [{"cta_text":"string","cta_url":"string|null","cta_context":"string"}],
  "related_content": [{"title":"string","url":"string|null","description":"string|null","content_type":"string"}],
  "embedded_media": [{"media_type":"string","platform":"string|null","title":"string|null","embed_url":"string|null"}],
  "compliance": {"privacy_policy_url":"string|null","cookie_consent_required":"boolean","third_party_services":["string"]}
}"""


def call_ai_gateway(messages):
    """Call through AI Gateway — all calls are logged, governed, and auditable."""
    resp = requests.post(
        f"https://{AI_GATEWAY_HOST}/mlflow/v1/chat/completions",
        headers={"Authorization": f"Bearer {WS_TOKEN}", "Content-Type": "application/json"},
        json={"model": AI_GATEWAY_MODEL, "messages": messages, "temperature": 0.0, "max_tokens": 8192},
        timeout=180,
    )
    resp.raise_for_status()
    result = resp.json()
    usage = result.get("usage", {})
    print(f"    Tokens: in={usage.get('prompt_tokens',0)} out={usage.get('completion_tokens',0)}")
    return result["choices"][0]["message"]["content"]


def extract_page(html_content, source_url):
    messages = [
        {"role": "system", "content": EXTRACTION_PROMPT},
        {"role": "user", "content": f"Source URL: {source_url}\n\nHTML:\n{html_content}"},
    ]
    raw = call_ai_gateway(messages)
    if raw.startswith("```"):
        raw = raw.split("\n", 1)[1].rsplit("```", 1)[0]
    return json.loads(raw)

# COMMAND ----------

# DBTITLE 1,Run extraction on all 3 pages
results = []

for name, url in PAGES.items():
    print(f"Extracting: {name}")
    extracted = extract_page(raw_html[name], url)
    extracted["_pipeline"] = {
        "source_key": name,
        "extraction_timestamp": datetime.datetime.utcnow().isoformat(),
        "model_endpoint": AI_GATEWAY_MODEL,
    }
    results.append(extracted)

    output_path = f"{VOLUME_JSON}/{name}.json"
    with open(output_path, "w") as f:
        json.dump(extracted, f, indent=2)
    print(f"    Saved -> {output_path}")

print(f"\nExtracted {len(results)} pages via AI Gateway")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create raw extracted content table
# MAGIC
# MAGIC One table with all extracted content — the full JSON is preserved as a string column
# MAGIC alongside the key parsed fields.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import json as json_lib

# Build rows from results
rows = []
for r in results:
    # Flatten sections into one text block
    sections_text = "\n\n".join(
        f"## {s.get('heading','')}\n{s.get('body_text','')}"
        for s in r.get("content_body", {}).get("sections", [])
        if s.get("body_text")
    )

    # Flatten quotes
    quotes_text = "\n".join(
        f'"{q.get("text","")}" — {q.get("speaker","Unknown")}'
        for q in r.get("content_body", {}).get("quotes", [])
        if q.get("text")
    )

    # Flatten authors
    authors_text = ", ".join(
        a.get("name", "") for a in r.get("authors", []) if a.get("name")
    )

    rows.append({
        "source_key": r["_pipeline"]["source_key"],
        "source_url": r["page_metadata"]["source_url"],
        "title": r["page_metadata"].get("title"),
        "content_type": r["page_metadata"].get("content_type"),
        "language": r["page_metadata"].get("language"),
        "publish_date": r["page_metadata"].get("publish_date"),
        "authors": authors_text or None,
        "headline": r.get("content_body", {}).get("headline"),
        "full_text": sections_text or None,
        "quotes": quotes_text or None,
        "extracted_json": json_lib.dumps(r, ensure_ascii=False),
        "extracted_at": r["_pipeline"]["extraction_timestamp"],
        "model_endpoint": r["_pipeline"]["model_endpoint"],
    })

df_raw = spark.createDataFrame(rows)
df_raw = df_raw.withColumn("extracted_at", F.col("extracted_at").cast("timestamp"))
df_raw = df_raw.withColumn("publish_date", F.col("publish_date").cast("date"))

df_raw.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.web_content_raw")
display(df_raw)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. AI-Enriched Table using SQL AI Functions
# MAGIC
# MAGIC Run `ai_classify`, `ai_summarize`, `ai_extract`, and `ai_query` on top of the raw table.
# MAGIC These functions also go through AI Gateway — more logged, governed calls.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE serverless_stable_7n3jad_catalog.ai_gateway_logs.web_content_enriched AS
# MAGIC SELECT
# MAGIC   source_key,
# MAGIC   source_url,
# MAGIC   title,
# MAGIC   content_type,
# MAGIC   authors,
# MAGIC   publish_date,
# MAGIC
# MAGIC   -- AI Classify: what domain does this content belong to?
# MAGIC   ai_classify(
# MAGIC     full_text,
# MAGIC     ARRAY('AI Strategy', 'Platform Architecture', 'Enterprise AI Agents', 'AI Adoption', 'Security & Compliance', 'Product Marketing')
# MAGIC   ) AS ai_topic_classification,
# MAGIC
# MAGIC   -- AI Summarize: generate a concise summary
# MAGIC   ai_summarize(full_text, 100) AS ai_summary,
# MAGIC
# MAGIC   -- AI Extract: pull out named entities
# MAGIC   ai_extract(full_text, ARRAY('person', 'organization', 'product', 'technology')) AS ai_entities,
# MAGIC
# MAGIC   -- AI Query: custom analysis — extract the key business value proposition
# MAGIC   ai_query(
# MAGIC     'databricks-claude-sonnet-4',
# MAGIC     CONCAT(
# MAGIC       'Based on this content, what is the single most compelling business value proposition for a CIO? Answer in one sentence.\n\nContent:\n',
# MAGIC       LEFT(full_text, 4000)
# MAGIC     )
# MAGIC   ) AS ai_value_proposition,
# MAGIC
# MAGIC   -- AI Query: extract competitive positioning
# MAGIC   ai_query(
# MAGIC     'databricks-claude-sonnet-4',
# MAGIC     CONCAT(
# MAGIC       'What competitors or alternative approaches are mentioned or implied in this content? List them. If none, say "None mentioned".\n\nContent:\n',
# MAGIC       LEFT(full_text, 4000)
# MAGIC     )
# MAGIC   ) AS ai_competitive_mentions,
# MAGIC
# MAGIC   -- Keep the raw columns for reference
# MAGIC   headline,
# MAGIC   full_text,
# MAGIC   quotes,
# MAGIC   extracted_json,
# MAGIC   extracted_at,
# MAGIC   model_endpoint
# MAGIC
# MAGIC FROM serverless_stable_7n3jad_catalog.ai_gateway_logs.web_content_raw
# MAGIC WHERE full_text IS NOT NULL

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Query the enriched data

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Topic classification across all pages
# MAGIC SELECT title, content_type, ai_topic_classification, ai_summary
# MAGIC FROM serverless_stable_7n3jad_catalog.ai_gateway_logs.web_content_enriched

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Extracted entities
# MAGIC SELECT title, ai_entities
# MAGIC FROM serverless_stable_7n3jad_catalog.ai_gateway_logs.web_content_enriched

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Value propositions and competitive intel
# MAGIC SELECT
# MAGIC   title,
# MAGIC   ai_value_proposition,
# MAGIC   ai_competitive_mentions
# MAGIC FROM serverless_stable_7n3jad_catalog.ai_gateway_logs.web_content_enriched

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Check AI Gateway Logs
# MAGIC
# MAGIC All the calls above — extraction + AI functions — are logged.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   request_time,
# MAGIC   destination_name,
# MAGIC   request_user,
# MAGIC   input_token_count,
# MAGIC   output_token_count,
# MAGIC   request_status
# MAGIC FROM system.ai_gateway.usage
# MAGIC ORDER BY request_time DESC
# MAGIC LIMIT 30

# COMMAND ----------

# MAGIC %md
# MAGIC ## Architecture Summary
# MAGIC
# MAGIC | Step | What | Databricks Feature |
# MAGIC |---|---|---|
# MAGIC | Fetch HTML | Live URL fetch in session | Notebooks |
# MAGIC | LLM extraction | One prompt, 3 page types | AI Gateway |
# MAGIC | Raw table | `web_content_raw` — full extracted JSON + parsed fields | UC Tables |
# MAGIC | AI enrichment | `web_content_enriched` — classify, summarize, extract, custom queries | SQL AI Functions |
# MAGIC | Governance | Every LLM call logged with tokens, latency, caller | AI Gateway + System Tables |
# MAGIC
# MAGIC **Total LLM calls:** 3 (extraction) + ~15 (AI functions: classify + summarize + extract + 2 queries per row) = ~18 governed calls
