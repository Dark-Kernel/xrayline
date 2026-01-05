# X-Ray SDK and API

Debug multi-step decision pipelines by capturing the "why" behind each decision.

## Quick Start

```bash
# 1. Start API
cd xray-api && pip install -r requirements.txt
uvicorn app.main:app --reload

# 2. Install SDK  
cd xray-sdk && pip install -e .

# 3. Run example
python example.py
```

## Usage

```python
from xray_sdk import run, step, subpipeline, set_final_output

with run("competitor-selection", initial_inputs={"product": product}):
    
    with step("Generate Keywords", step_type="llm") as s:
        keywords = generate_keywords(product)
        s.set_outputs({"keywords": keywords})
        s.set_reasoning("Chain of thought...")
    
    with step("Filter Candidates", step_type="filter") as s:
        filtered = filter_candidates(candidates)
        s.set_summary({"input_count": 500, "output_count": 30})
        s.add_to_context({"sample_rejections": rejections[:5]})
    
    # Sub-pipeline for complex function calls
    with step("Score Candidates", step_type="rank") as s:
        for candidate in filtered[:5]:
            with subpipeline("score-candidate", inputs={"id": candidate["id"]}) as sub:
                with step("Price Score") as ps:
                    ps.set_outputs({"score": 0.8})
                sub.set_output({"final_score": 0.85})
    
    set_final_output({"selected": best})
```

## API Endpoints

- `POST /api/v1/ingest` - Receives run payload, returns `{"message": "accepted", "run_id": "..."}`
- `GET /api/v1/runs` - Lists runs with optional filters (`?pipeline_name=`, `?status=`)
- `GET /api/v1/runs/{id}` - Returns full run details including steps and sub-pipelines
- `GET /api/v1/steps/search` - Searches steps by `step_type` or `min_elimination_rate`
- `GET /api/v1/stats` - Returns aggregate stats

## Project Structure

```
├── ARCHITECTURE.md    # Design doc
├── example.py         # Demo with sub-pipelines
├── xray-sdk/          # Python SDK
└── xray-api/          # FastAPI backend
```

## Limitations

- In-memory storage (not persistent)
- No authentication
- Python SDK only

See [ARCHITECTURE.md](./ARCHITECTURE.md) for design details.
