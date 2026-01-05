# X-Ray SDK and API: Architecture

This document outlines the architecture for the X-Ray SDK and API, a system designed to provide deep visibility into multi-step, non-deterministic processes.

---

## 1. System Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           YOUR APPLICATION                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                        X-Ray SDK (Embedded)                          │   │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐            │   │
│  │  │  run()   │─▶│  step()  │─▶│  step()  │─▶│  step()  │            │   │
│  │  │ context  │  │ Generate │  │  Filter  │  │   Rank   │            │   │
│  │  └──────────┘  │ Keywords │  │Candidates│  │ & Select │            │   │
│  │                └──────────┘  └──────────┘  └──────────┘            │   │
│  │                         │          │            │                   │   │
│  │                    set_outputs  set_summary  set_outputs            │   │
│  │                    add_context  add_context  set_reasoning          │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      │ Async POST (fail-open)
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                              X-RAY API                                       │
│  ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐         │
│  │  POST /ingest   │    │  GET /runs      │    │ GET /steps/search│         │
│  │  (receive data) │    │  (list/filter)  │    │ (cross-run query)│         │
│  └────────┬────────┘    └────────┬────────┘    └────────┬────────┘         │
│           │                      │                      │                   │
│           └──────────────────────┼──────────────────────┘                   │
│                                  ▼                                          │
│                     ┌─────────────────────┐                                 │
│                     │     Data Store      │                                 │
│                     │    (In-Memory)      │                                 │
│                     └─────────────────────┘                                 │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      │ Query via UI/CLI
                                      ▼
                            ┌─────────────────┐
                            │   Developer     │
                            │   Debugging     │
                            └─────────────────┘
```

### Core Concepts

- **Run**: A single end-to-end execution of a pipeline (e.g., one competitor selection for one product). Has `pipeline_type: "main"`.
- **Step**: A distinct logical unit within a run (e.g., "Generate Keywords", "Filter Candidates")
- **Sub-pipeline**: A nested pipeline within a step, used when a function call has its own multi-step decision logic. Has `pipeline_type: "sub"`.
- **Context**: Detailed decision data captured at each step (the "why" behind decisions)
- **Summary**: Aggregated metrics for quick analysis (counts, ratios, breakdowns)

---

## 2. Data Model

### Entity Relationship Diagram

```
┌──────────────────────────────────────┐
│                 RUN                   │
├──────────────────────────────────────┤
│ run_id          UUID (PK)            │
│ pipeline_name   VARCHAR              │──────┐
│ pipeline_type   VARCHAR ("main")     │      │
│ start_time      TIMESTAMP            │      │  1
│ end_time        TIMESTAMP            │      │
│ duration_ms     INT                  │      │
│ status          ENUM                 │      │
│ initial_inputs  JSONB                │      │
│ final_output    JSONB                │      │
│ metadata        JSONB                │      │
│ error           JSONB                │      │
└──────────────────────────────────────┘      │
                                              │
                                              │  *
┌──────────────────────────────────────┐      │
│                STEP                   │◀─────┘
├──────────────────────────────────────┤
│ step_id         UUID (PK)            │
│ run_id          UUID (FK)            │──────┐
│ parent_step_id  UUID (FK, nullable)  │      │  (self-ref for nesting)
│ step_name       VARCHAR              │      │
│ step_type       VARCHAR (indexed)    │◀─────┘
│ start_time      TIMESTAMP            │
│ end_time        TIMESTAMP            │
│ duration_ms     INT                  │
│ status          ENUM                 │
│ inputs          JSONB                │
│ outputs         JSONB                │
│ summary         JSONB     ◀── Key for queryability
│ context         JSONB[]   ◀── Detailed decision data
│ reasoning       TEXT      ◀── LLM reasoning capture
│ subpipelines    JSONB[]   ◀── Nested sub-pipelines
│ error           JSONB                │
└──────────────────────────────────────┘
        │
        │ (steps can contain sub-pipelines)
        ▼
┌──────────────────────────────────────┐
│            SUB-PIPELINE               │
├──────────────────────────────────────┤
│ subpipeline_id  UUID (PK)            │
│ name            VARCHAR              │
│ pipeline_type   VARCHAR ("sub")      │
│ parent_run_id   UUID (FK to Run)     │
│ start_time      TIMESTAMP            │
│ end_time        TIMESTAMP            │
│ duration_ms     INT                  │
│ status          ENUM                 │
│ inputs          JSONB                │
│ output          JSONB                │
│ steps           JSONB[]   ◀── Steps within sub-pipeline
│ error           JSONB                │
└──────────────────────────────────────┘
```

### Schema Details

#### `Run` Table

| Column | Type | Description |
|:-------|:-----|:------------|
| `run_id` | UUID | Primary key. Unique identifier for this execution |
| `pipeline_name` | VARCHAR | Pipeline identifier (e.g., "competitor-selection") |
| `pipeline_type` | VARCHAR | `"main"` for top-level runs |
| `start_time` | TIMESTAMP | When the run began |
| `end_time` | TIMESTAMP | When the run finished |
| `duration_ms` | INT | Total execution time |
| `status` | ENUM | 'success', 'failure', 'in_progress' |
| `initial_inputs` | JSONB | Data that triggered the run |
| `final_output` | JSONB | The pipeline's final result |
| `metadata` | JSONB | Arbitrary data (user_id, session_id, environment) |

#### `Step` Table

| Column | Type | Description |
|:-------|:-----|:------------|
| `step_id` | UUID | Primary key |
| `run_id` | UUID | Foreign key to Run |
| `step_name` | VARCHAR | Human-readable name (e.g., "Filter by Price") |
| `step_type` | VARCHAR | **Critical for querying**: 'llm', 'filter', 'api', 'rank' |
| `summary` | JSONB | **Aggregated metrics** (counts, ratios) |
| `context` | JSONB[] | **Detailed decision data** (rejection reasons, samples) |
| `reasoning` | TEXT | LLM reasoning/rationale |
| `subpipelines` | JSONB[] | Nested sub-pipelines (for function calls with their own logic) |

#### `SubPipeline` (embedded in Step)

| Column | Type | Description |
|:-------|:-----|:------------|
| `subpipeline_id` | UUID | Unique identifier |
| `name` | VARCHAR | Sub-pipeline name (e.g., "score-candidate") |
| `pipeline_type` | VARCHAR | Always `"sub"` |
| `parent_run_id` | UUID | Reference to the main run |
| `inputs` | JSONB | Input data to the sub-pipeline |
| `output` | JSONB | Result of the sub-pipeline |
| `steps` | JSONB[] | Steps within this sub-pipeline |

### Data Model Rationale

**Why a relational schema with JSON fields?**

We considered three approaches:

1. **Pure relational** (rigid columns for every field)
   - Pro: Fast queries, strong typing
   - Con: Impossible to support arbitrary pipelines; schema changes for every new step type
   
2. **Pure document store** (MongoDB-style)
   - Pro: Maximum flexibility
   - Con: Cross-run queries are expensive; no joins; hard to enforce conventions
   
3. **Hybrid approach** (chosen)
   - Relational structure for `Run` and `Step` tables (enables efficient JOINs and indexing)
   - JSONB fields for `inputs`, `outputs`, `context` (flexibility for arbitrary data shapes)
   - `step_type` as a queryable string (enables cross-pipeline analysis)

**What would break with different choices?**

- Without `step_type`: Queries like "find all filter steps with >90% elimination" would require parsing `step_name` strings with regex—slow and error-prone.
- Without `summary`: Analyzing 5,000-item filter steps would require loading all `context` data—expensive at scale.
- Without JSONB flexibility: Every new pipeline would need schema migrations.

---

## 3. API Specification

### Ingest Endpoint

```
POST /api/v1/ingest
Content-Type: application/json

{
  "run_id": "550e8400-e29b-41d4-a716-446655440000",
  "pipeline_name": "competitor-selection",
  "start_time": "2024-01-15T10:30:00Z",
  "end_time": "2024-01-15T10:30:05Z",
  "duration_ms": 5000,
  "status": "success",
  "initial_inputs": {"product_id": "PROD-123", "category": "electronics"},
  "final_output": {"selected_competitor": "COMP-456"},
  "metadata": {"user_id": "user-789", "environment": "production"},
  "steps": [
    {
      "step_id": "...",
      "step_name": "Generate Keywords",
      "step_type": "llm",
      "outputs": {"keywords": ["laptop", "stand", "desk"]},
      "reasoning": "Extracted product category and key attributes..."
    },
    {
      "step_id": "...",
      "step_name": "Filter Candidates",
      "step_type": "filter",
      "summary": {"input_count": 5000, "output_count": 30},
      "context": [
        {"candidate_id": "X", "outcome": "rejected", "reason": "price > $100"}
      ]
    }
  ]
}

Response: 202 Accepted
{"message": "Run data accepted", "run_id": "..."}
```

### Query Endpoints

#### List Runs

```
GET /api/v1/runs?pipeline_name=competitor-selection&status=failure&limit=50

Response: 200 OK
[
  {
    "run_id": "...",
    "pipeline_name": "competitor-selection",
    "start_time": "...",
    "status": "failure",
    "step_count": 4,
    "duration_ms": 3500
  }
]
```

#### Get Run Details

```
GET /api/v1/runs/{run_id}

Response: 200 OK
{
  "run_id": "...",
  "pipeline_name": "...",
  "steps": [/* full step details */]
}
```

#### Search Steps (Cross-Pipeline)

```
GET /api/v1/steps/search?step_type=filter&min_elimination_rate=0.9

Response: 200 OK
[
  {
    "run_id": "...",
    "pipeline_name": "competitor-selection",
    "step": {
      "step_name": "Filter by Price",
      "summary": {"input_count": 5000, "output_count": 30}
    }
  }
]
```

---

## 4. Answering Key Questions

### Debugging Walkthrough: Phone Case vs. Laptop Stand

A competitor selection run incorrectly matches a "laptop stand" to a "phone case". Here's how to debug:

**1. Fetch the failed run:**
```bash
curl http://localhost:8000/api/v1/runs/RUN-ID
```

**2. Inspect steps sequentially:**

| Step | What to Check | Possible Finding |
|:-----|:--------------|:-----------------|
| **Generate Keywords** | `outputs.keywords` | Keywords include "phone" or "accessories" instead of "laptop", "stand", "desk" |
| **Retrieve Candidates** | `summary.candidate_count` | Retrieved 500 products, but many are phone accessories |
| **Filter Candidates** | `summary`, `context` | Good laptop stands were rejected: `{"item": "Good Stand", "reason": "price > threshold"}` |
| **LLM Ranking** | `context`, `reasoning` | LLM prompt was ambiguous; reasoning shows: "Both are desk accessories, marking as relevant" |

**3. Root cause identification:**

The `context` field in the LLM step would contain:
```json
{
  "candidate": "Phone Case XYZ",
  "prompt": "Is this product a good competitor for 'Laptop Stand'?",
  "response": "Yes, both are desk/office accessories",
  "confidence": 0.7
}
```

This reveals the LLM made a faulty categorization. The fix: improve the prompt to emphasize product function, not location.

### Queryability

**"Show me all runs where filtering eliminated >90% of candidates"**

This works because we enforce a convention: steps with `step_type: 'filter'` must include `input_count` and `output_count` in `summary`.

**SQL Implementation:**
```sql
SELECT DISTINCT r.run_id, r.pipeline_name, s.step_name,
       s.summary->>'input_count' as input_count,
       s.summary->>'output_count' as output_count
FROM runs r
JOIN steps s ON r.run_id = s.run_id
WHERE s.step_type = 'filter'
  AND (s.summary->>'input_count')::int > 0
  AND (1.0 - (s.summary->>'output_count')::float / 
             (s.summary->>'input_count')::float) > 0.90;
```

**API Endpoint:**
```
GET /api/v1/steps/search?step_type=filter&min_elimination_rate=0.9
```

**Conventions enforced by SDK documentation:**
- `step_type` should be one of: `llm`, `filter`, `api`, `rank`, `transform`
- Filter steps should always set `summary.input_count` and `summary.output_count`
- LLM steps should use `reasoning` for chain-of-thought capture

### Performance & Scale

The 5000 -> 30 Filtering Problem

```
┌─────────────────────────────────────────────────────────────┐
│                    STORAGE STRATEGY                          │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  summary (always stored, ~100 bytes):                        │
│  {                                                           │
│    "input_count": 5000,                                      │
│    "output_count": 30,                                       │
│    "rejection_breakdown": {                                  │
│      "price_too_high": 3000,                                │
│      "rating_too_low": 1500,                                │
│      "category_mismatch": 470                               │
│    }                                                         │
│  }                                                           │
│                                                              │
│  context (developer-controlled, ~10KB):                      │
│  {                                                           │
│    "_sampled": true,                                         │
│    "_total_count": 4970,                                     │
│    "first": [/* first 3 rejections */],                     │
│    "sampled": [/* 10 random rejections */],                 │
│    "last": [/* last 2 rejections */]                        │
│  }                                                           │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

**Who decides?** The developer controls the trade-off:

```python
# Option 1: Summary only (cheapest)
step.set_summary({"input_count": 5000, "output_count": 30})

# Option 2: Summary + sampled context (balanced)
step.set_summary({...})
step.add_to_context(rejected_items[:10])  # Just first 10
```

The SDK intentionally does not auto-sample—developers explicitly choose what to capture, maintaining full control over storage costs and debugging granularity.

### Developer Experience

#### (a) Minimal Instrumentation

```python
from xray_sdk import run, set_final_output

with run("my-pipeline", initial_inputs={"query": "laptop stand"}):
    result = my_existing_pipeline()
    set_final_output(result)
```

**What you get:** Basic run timing, status (success/failure), I/O capture.

#### (b) Full Instrumentation

```python
from xray_sdk import run, step, subpipeline, set_final_output

with run("competitor-selection", initial_inputs=product, metadata={"user": user_id}):
    
    with step("Generate Keywords", step_type="llm") as s:
        keywords = generate_keywords(product)
        s.set_outputs({"keywords": keywords})
        s.set_reasoning(llm_chain_of_thought)
    
    with step("Filter Candidates", step_type="filter") as s:
        filtered, rejected = filter_candidates(candidates, keywords)
        s.set_summary({
            "input_count": len(candidates),
            "output_count": len(filtered),
            "rejection_breakdown": count_by_reason(rejected)
        })
        s.add_to_context({"sample_rejections": rejected[:5]})
    
    with step("Score Candidates", step_type="rank") as s:
        for candidate in filtered[:5]:
            # Sub-pipeline for complex scoring logic
            with subpipeline("score-candidate", inputs={"id": candidate["id"]}) as sub:
                with step("Price Score", step_type="transform") as ps:
                    price_score = compute_price_score(candidate)
                    ps.set_outputs({"score": price_score})
                with step("Category Match", step_type="transform") as cs:
                    cat_score = compute_category_match(candidate, product)
                    cs.set_outputs({"score": cat_score})
                    cs.set_reasoning(f"Matched {candidate['category']} vs {product['category']}")
                sub.set_output({"final_score": price_score * 0.5 + cat_score * 0.5})
    
    best = ranked[0]
    set_final_output({"selected": best})
```

**When to use `subpipeline()`:**
- A step calls a function that has its own multi-step decision logic
- You want to debug inside a helper function without flattening all steps
- The function is reusable across different pipelines (e.g., "score-candidate" used in multiple contexts)

#### (c) Backend Unavailability

The SDK is **fail-open** by design:

```python
# SDK internals:
# 1. Data is sent on background thread (non-blocking)
# 2. 5-second timeout on HTTP request
# 3. If request fails: silently drop data, continue execution
# 4. Pipeline NEVER crashes due to X-Ray issues
```

The pipeline continues regardless of X-Ray backend status. Data loss is acceptable for observability—correctness of the host application is paramount.

---

## 5. Real-World Application

### Case Study: FinSight Investment Recommendation System

I worked on a financial advisory system that recommends asset allocations (stocks, FDs, SIPs, mutual funds, ETFs) based on user profiles. The pipeline:

```
User Profile → Feature Engineering → Model Comparison → Asset Allocation → Investment Breakdown
     │               │                     │                  │                  │
     ▼               ▼                     ▼                  ▼                  ▼
  30+ raw       Compute 6          Compare 3 models      Predict %         Map to 5
  features      composite          (RF, XGBoost, GB)     for 4 asset       investment
                scores             per asset class       classes           categories
```

**Debugging Nightmare Without X-Ray:**

When a user received a recommendation of 70% in stocks despite having low risk tolerance (`J2=2`), debugging required:
1. Manually logging intermediate DataFrames
2. Adding print statements in 4 different model evaluation loops
3. Tracing through feature engineering to find that `risk_adj` was incorrectly calculated
4. No visibility into *why* the model chose certain weights

**With X-Ray Instrumentation:**

```python
from xray_sdk import run, step, set_final_output

def generate_recommendations(user_data):
    with run("investment-recommendation", 
             initial_inputs=user_data,
             metadata={"user_id": user_data.get("id")}):
        
        with step("Feature Engineering", step_type="transform") as s:
            X, feature_names = prepare_features(user_data)
            s.set_outputs({
                "features": dict(zip(feature_names, X.values[0].tolist())),
                "derived": {
                    "age_risk_interaction": X["age_risk_interaction"].values[0],
                    "debt_emergency_ratio": X["debt_emergency_ratio"].values[0]
                }
            })
        
        with step("Model Comparison", step_type="ml") as s:
            results = {}
            for asset in ["equity", "debt", "gold", "liquid"]:
                for model_name, model in models.items():
                    pred = model.predict(X_scaled)
                    results[f"{asset}_{model_name}"] = {
                        "prediction": pred[0],
                        "model_type": type(model).__name__
                    }
            s.set_outputs(results)
            s.set_summary({
                "models_evaluated": len(models) * 4,
                "best_r2_model": best_model_name
            })
        
        with step("Allocation Rules", step_type="transform") as s:
            # The core rule-based logic
            s.set_inputs({
                "age_group": user_data.get("A3Ar_w"),
                "risk_tolerance": user_data.get("J2"),
                "composite_score": user_data.get("composite_score")
            })
            allocations = compute_allocations(...)
            s.set_outputs(allocations)
            s.set_reasoning(f"""
                Base equity from age: {base_equity}%
                Risk adjustment: {risk_adj}% (tolerance={risk_tolerance})
                Health adjustment: {health_adj}% (score={composite_score})
                Final equity: {final_equity}%
            """)
        
        final = breakdown_allocation(allocations, user_data)
        set_final_output(final)
        return final
```


## 6. What's Next?

If shipping this SDK for production use, I would prioritize:

- Graph/flowchart implementation: showing full flow of data through the pipeline
