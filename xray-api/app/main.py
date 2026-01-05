"""
X-Ray API - Backend for ingesting and querying pipeline debug data.
"""

from datetime import datetime
from typing import Dict, List, Any, Optional
from collections import defaultdict
from threading import Lock

from fastapi import FastAPI, Query, HTTPException, status
from pydantic import BaseModel


# =============================================================================
# Models
# =============================================================================

class SubPipelineModel(BaseModel):
    subpipeline_id: str
    name: str
    pipeline_type: str = "sub"
    parent_run_id: Optional[str] = None
    start_time: datetime
    end_time: Optional[datetime] = None
    duration_ms: Optional[int] = None
    status: str = "in_progress"
    inputs: Optional[Any] = None
    output: Optional[Any] = None
    error: Optional[Dict[str, Any]] = None
    steps: List["StepModel"] = []

class StepModel(BaseModel):
    step_id: str
    step_name: str
    step_type: Optional[str] = None
    start_time: datetime
    end_time: Optional[datetime] = None
    duration_ms: Optional[int] = None
    status: str = "in_progress"
    inputs: Optional[Any] = None
    outputs: Optional[Any] = None
    summary: Optional[Dict[str, Any]] = None
    context: Optional[List[Any]] = None
    reasoning: Optional[str] = None
    error: Optional[Dict[str, Any]] = None
    steps: List["StepModel"] = []
    subpipelines: Optional[List[SubPipelineModel]] = None

class RunModel(BaseModel):
    run_id: str
    pipeline_name: str
    pipeline_type: str = "main"
    start_time: datetime
    end_time: Optional[datetime] = None
    duration_ms: Optional[int] = None
    status: str = "in_progress"
    initial_inputs: Optional[Dict[str, Any]] = None
    final_output: Optional[Any] = None
    metadata: Optional[Dict[str, Any]] = None
    error: Optional[Dict[str, Any]] = None
    steps: List[StepModel] = []
    subpipelines: Optional[List[SubPipelineModel]] = None

StepModel.model_rebuild()
SubPipelineModel.model_rebuild()


# =============================================================================
# Storage
# =============================================================================

class Store:
    def __init__(self):
        self._lock = Lock()
        self._runs: Dict[str, dict] = {}
    
    def save(self, run: RunModel) -> None:
        with self._lock:
            self._runs[run.run_id] = run.model_dump()
    
    def get(self, run_id: str) -> Optional[dict]:
        with self._lock:
            return self._runs.get(run_id)
    
    def list(self, pipeline: Optional[str] = None, 
             status: Optional[str] = None, limit: int = 100) -> List[dict]:
        with self._lock:
            runs = list(self._runs.values())
            if pipeline:
                runs = [r for r in runs if r["pipeline_name"] == pipeline]
            if status:
                runs = [r for r in runs if r["status"] == status]
            runs.sort(key=lambda r: r.get("start_time", ""), reverse=True)
            return runs[:limit]
    
    def search_steps(self, step_type: Optional[str] = None,
                     min_elimination: Optional[float] = None,
                     limit: int = 100) -> List[dict]:
        """Search steps across runs. Key for queryability requirement."""
        with self._lock:
            results = []
            for run_id, run in self._runs.items():
                self._search_recursive(
                    run.get("steps", []),
                    {"run_id": run_id, "pipeline_name": run["pipeline_name"]},
                    step_type, min_elimination, results
                )
                if len(results) >= limit:
                    break
            return results[:limit]
    
    def _search_recursive(self, steps, run_info, step_type, min_elim, results):
        for step in steps:
            match = True
            if step_type and step.get("step_type") != step_type:
                match = False
            if min_elim is not None:
                summary = step.get("summary") or {}
                inp = summary.get("input_count", 0)
                out = summary.get("output_count", 0)
                if inp > 0:
                    rate = 1 - (out / inp)
                    if rate < min_elim:
                        match = False
                else:
                    match = False
            if match:
                results.append({**run_info, "step": step})
            if step.get("steps"):
                self._search_recursive(step["steps"], run_info, step_type, min_elim, results)
    
    def stats(self) -> dict:
        with self._lock:
            by_pipeline = defaultdict(int)
            by_status = defaultdict(int)
            by_type = defaultdict(int)
            total_steps = 0
            
            for run in self._runs.values():
                by_pipeline[run["pipeline_name"]] += 1
                by_status[run["status"]] += 1
                
                def count(steps):
                    nonlocal total_steps
                    for s in steps:
                        total_steps += 1
                        by_type[s.get("step_type") or "unknown"] += 1
                        if s.get("steps"):
                            count(s["steps"])
                count(run.get("steps", []))
            
            return {
                "total_runs": len(self._runs),
                "runs_by_pipeline": dict(by_pipeline),
                "runs_by_status": dict(by_status),
                "total_steps": total_steps,
                "steps_by_type": dict(by_type)
            }


# =============================================================================
# API
# =============================================================================

app = FastAPI(title="X-Ray API", version="0.1.0")
store = Store()


@app.post("/api/v1/ingest", status_code=status.HTTP_202_ACCEPTED)
async def ingest(run: RunModel):
    store.save(run)
    return {"message": "accepted", "run_id": run.run_id}


@app.get("/api/v1/runs")
async def list_runs(
    pipeline_name: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = Query(100, le=1000)
):
    runs = store.list(pipeline_name, status, limit)
    return [
        {
            "run_id": r["run_id"],
            "pipeline_name": r["pipeline_name"],
            "status": r["status"],
            "duration_ms": r.get("duration_ms"),
            "step_count": sum(1 for _ in _iter_steps(r.get("steps", [])))
        }
        for r in runs
    ]


@app.get("/api/v1/runs/{run_id}")
async def get_run(run_id: str):
    run = store.get(run_id)
    if not run:
        raise HTTPException(404, f"Run {run_id} not found")
    return run


@app.get("/api/v1/steps/search")
async def search_steps(
    step_type: Optional[str] = None,
    min_elimination_rate: Optional[float] = Query(None, ge=0, le=1),
    limit: int = Query(100, le=1000)
):
    """Search steps. Use min_elimination_rate for filter analysis."""
    return store.search_steps(step_type, min_elimination_rate, limit)


@app.get("/api/v1/stats")
async def get_stats():
    return store.stats()


@app.get("/")
async def health():
    return {"service": "X-Ray API", "status": "ok"}


def _iter_steps(steps):
    for s in steps:
        yield s
        if s.get("steps"):
            yield from _iter_steps(s["steps"])
