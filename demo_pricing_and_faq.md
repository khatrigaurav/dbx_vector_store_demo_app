# Demo Pricing & Anticipated Customer Questions

## Pricing Components in This Demo

### What the customer pays for — broken down by demo step

| Demo Step | Databricks Feature | Pricing Model | What Gets Billed |
|---|---|---|---|
| Fetch HTML | Notebook compute | DBU/hour (serverless or classic) | Cluster runtime while fetching URLs |
| LLM Extraction (3 calls) | Foundation Model API (FMAPI) via AI Gateway | **Pay-per-token** (DBUs) | Input tokens (HTML) + output tokens (JSON) per call |
| Store JSON to Volume | Unity Catalog Volumes | Cloud storage cost | Bytes stored in ADLS/S3/GCS |
| Write raw UC table | Delta Lake + UC | Cloud storage cost | Delta table storage |
| SQL AI Functions (ai_classify, ai_summarize, etc.) | FMAPI tokens + SQL Warehouse | **Two costs**: SQL warehouse DBU/hr + FMAPI token DBUs | Warehouse compute time + LLM tokens per function call |
| AI Gateway logging | System tables + Inference tables | Cloud storage cost | Storage for logged payloads |

---

### Detailed Pricing Breakdown

#### 1. Foundation Model APIs (FMAPI) — Pay-Per-Token
- **No upfront license** — purely consumption-based, metered in DBUs
- Billed per million tokens (input and output separately)
- Rates vary by model:
  - Open models (Llama, DBRX) — cheapest
  - Databricks-hosted proprietary (Claude, GPT) — provider pass-through + Databricks margin
- **Input tokens are cheaper than output tokens** (typically 3-5x cheaper)
- Compare to calling Anthropic/OpenAI directly: similar per-token cost, but you get governance (logging, rate limits, audit) included
- **No minimum commitment** — scales to zero when not in use

#### 2. AI Gateway — No Separate Charge
- AI Gateway is a **governance layer**, not a billable SKU
- Included with Model Serving / FMAPI
- What costs money:
  - The LLM tokens flowing through it (FMAPI pricing)
  - Inference table storage for payload logging (cloud storage)
  - System table storage for usage tracking (cloud storage)
- **Key message to customer:** "Governance is free — you're already paying for the model calls"

#### 3. SQL AI Functions — Two Cost Components
- **SQL Warehouse compute**: DBUs/hour while the query runs
  - Serverless SQL scales to zero when idle
  - Approximate: $0.22-$0.70 per DBU depending on commitment tier
- **FMAPI tokens**: each function call (ai_classify, ai_summarize, etc.) makes an LLM call under the hood
  - ai_classify on a short text = ~200-500 tokens
  - ai_summarize on a paragraph = ~500-2000 tokens
  - ai_query with custom prompt = depends on prompt + context length
- **No separate license for AI functions** — included with SQL Warehouse Pro/Serverless

#### 4. Unity Catalog — Included
- Metadata layer: **no per-table or per-object charge**
- System tables (audit, billing, ai_gateway.usage): included with Premium/Enterprise tier
- Storage: standard cloud storage costs for Delta tables and Volumes
- **No separate UC license fee**

#### 5. Serverless SQL Warehouse
- **DBU/hour**, auto-scales, scales to zero
- Only runs when queries are executing
- Required for SQL AI Functions
- Approximate cost: depends on cluster size and query duration

---

## Cost Estimate for This Demo

| Component | Tokens / Compute | Approximate Cost |
|---|---|---|
| 3 LLM extraction calls | ~150K input + ~15K output tokens | ~$0.50-2.00 |
| 5 SQL AI functions x 3 rows | ~15 function calls, ~30K tokens total | ~$0.10-0.50 |
| SQL Warehouse (5 min runtime) | ~0.5-1 DBU | ~$0.15-0.50 |
| Storage (tables + volumes) | < 10 MB | negligible |
| **Total demo cost** | | **~$1-3** |

---

## Anticipated Customer Questions

### Pricing & Licensing

**Q: "Do we need a separate license for AI Gateway?"**
> No. AI Gateway is included — it's a governance layer on top of Model Serving. You pay for the LLM tokens flowing through it, not for the gateway itself.

**Q: "How does FMAPI pricing compare to calling Anthropic/OpenAI directly?"**
> Per-token costs are comparable. The difference is you get governance (logging, rate limits, audit trail, model portability) included at no extra cost. Without it, you'd build and maintain that infrastructure yourself.

**Q: "Do SQL AI Functions cost extra on top of the warehouse?"**
> You pay two things: the SQL Warehouse compute time (DBU/hour) and the FMAPI token consumption for each AI function call. There's no separate AI function license.

**Q: "Can we use our own API keys (BYOK) instead of FMAPI?"**
> Yes. Create an External Model endpoint in Model Serving, provide your Anthropic/OpenAI API key. AI Gateway governance still applies. You pay the provider directly for tokens + Databricks DBUs for the serving layer.

**Q: "What commitment level do we need?"**
> FMAPI is pay-per-token with no minimum. You can start with on-demand pricing. For predictable high-volume workloads, Provisioned Throughput offers lower per-token costs with reserved capacity.

---

### AI Gateway & Governance

**Q: "What exactly gets logged in the system tables?"**
> `system.ai_gateway.usage`: timestamp, caller identity, model name, input/output token counts, latency, status code. Inference tables (optional): full request and response payloads.

**Q: "Who can see the AI Gateway logs?"**
> Access is controlled by Unity Catalog permissions. Only users with SELECT on the system tables or inference tables can query them. You can restrict to platform admins, compliance teams, etc.

**Q: "Can we set rate limits per team or per user?"**
> Yes. Rate limits can be configured per endpoint with TPM (tokens per minute) and RPM (requests per minute) caps. Combined with service principals per team, you get per-team cost controls.

**Q: "Can we block certain types of content from going to the LLM?"**
> Yes. AI Gateway supports guardrails — PII detection/redaction and content filtering — applied at the endpoint level. All consumers (notebooks, apps, SQL) get the same guardrails without code changes.

**Q: "What happens if the model provider goes down?"**
> AI Gateway supports fallback routes. Configure a primary model (e.g., Claude) with a fallback (e.g., Llama). If the primary fails, requests automatically route to the fallback. Zero code changes in consuming applications.

**Q: "How do we prevent developers from calling LLMs directly and bypassing governance?"**
> AI Gateway is the only path that provides workspace IAM authentication. Block direct API calls at the network level (no outbound to api.anthropic.com). All LLM access goes through Databricks endpoints, which means all calls are governed.

---

### SQL AI Functions

**Q: "Do AI functions work on any SQL warehouse?"**
> They require Serverless SQL Warehouse or SQL Warehouse Pro. Classic SQL warehouses do not support AI functions.

**Q: "Can we use AI functions in production ETL pipelines?"**
> Yes. Use them in scheduled SQL queries, Delta Live Tables, or Databricks Workflows. Each call is a standard SQL function — it works anywhere SQL runs.

**Q: "What model do ai_classify/ai_summarize use under the hood?"**
> They use a default FMAPI model selected by Databricks (typically a capable but cost-efficient model). `ai_query()` lets you specify any model explicitly.

**Q: "Can we fine-tune the classification categories?"**
> `ai_classify()` takes an array of categories as input — you define them at query time. No training or fine-tuning needed. For more control, use `ai_query()` with a custom prompt.

**Q: "What about latency for SQL AI functions?"**
> Each function call makes an LLM roundtrip (~1-5 seconds depending on model and input size). For batch processing (large tables), parallelize with higher warehouse concurrency. Not recommended for sub-second interactive queries.

---

### Data & Security

**Q: "Does our data leave Databricks when using FMAPI?"**
> For Databricks-hosted models (Llama, DBRX): no, data stays within the Databricks control plane. For external models (Claude, GPT): data is sent to the provider's API, governed by their data processing terms. Databricks does not retain or train on your data.

**Q: "Is the data in transit encrypted?"**
> Yes. All API calls use TLS encryption. Data at rest in UC tables and Volumes is encrypted with cloud-native encryption (SSE-S3, Azure Storage encryption, etc.).

**Q: "Can we keep everything on-prem / in our VPC?"**
> Databricks-hosted open models (Llama, DBRX) run within the Databricks control plane. For maximum isolation, deploy custom models on your own Model Serving endpoints within your VPC. External model calls (Claude, GPT) always go to the provider's cloud.

**Q: "What about PII in the web content we're extracting?"**
> AI Gateway guardrails can detect and redact PII before it reaches the model. Additionally, the payload logging gives you a full audit trail of what data was processed — useful for compliance reviews.

---

### Competitive / Alternatives

**Q: "Why not just use LangChain + a vector DB?"**
> You can — but you'd need to build governance (logging, rate limits, cost tracking, audit) yourself. Databricks provides this out of the box. Plus, SQL AI Functions let analysts use AI without Python/LangChain knowledge.

**Q: "How is this different from Snowflake Cortex?"**
> Similar concept (AI functions in SQL), but Databricks adds: AI Gateway for centralized governance across ALL AI consumers (notebooks, apps, SQL), model portability (swap providers without code changes), open format (Delta Lake), and deeper ML/AI integration (MLflow, Feature Store, Model Serving).

**Q: "Can we use this with Azure OpenAI instead of FMAPI?"**
> Yes. Create an External Model endpoint pointing to your Azure OpenAI deployment. AI Gateway governance applies to it just like FMAPI endpoints. You manage the Azure OpenAI resource, Databricks provides the governance layer.
