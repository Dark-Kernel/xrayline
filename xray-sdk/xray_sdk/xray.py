"""
X-Ray SDK - Lightweight instrumentation for debugging multi-step decision pipelines.
"""

import requests
import json
import uuid
from datetime import datetime
from threading import Thread, local
from contextlib import contextmanager
from typing import Any, Optional

_thread_local = local()


def _get_context_stack() -> list:
    if not hasattr(_thread_local, "context_stack"):
        _thread_local.context_stack = []
    return _thread_local.context_stack


class StepContext:
    """Handle for recording step details."""
    
    def __init__(self, step_data: dict):
        self._step = step_data

    def set_inputs(self, inputs: Any) -> "StepContext":
        self._step["inputs"] = inputs
        return self

    def set_outputs(self, outputs: Any) -> "StepContext":
        self._step["outputs"] = outputs
        return self

    def set_summary(self, summary: dict) -> "StepContext":
        """Set aggregated metrics (input_count, output_count, etc.)."""
        self._step["summary"] = summary
        return self

    def add_to_context(self, context_item: Any) -> "StepContext":
        """Add detailed debugging context."""
        if self._step.get("context") is None:
            self._step["context"] = []
        self._step["context"].append(context_item)
        return self

    def set_reasoning(self, reasoning: str) -> "StepContext":
        """Capture LLM reasoning/chain-of-thought."""
        self._step["reasoning"] = reasoning
        return self


class SubPipelineContext:
    """Handle for recording sub-pipeline details."""
    
    def __init__(self, subpipeline_data: dict):
        self._sub = subpipeline_data

    def set_output(self, output: Any) -> "SubPipelineContext":
        self._sub["output"] = output
        return self


class XRay:
    """
    X-Ray SDK for instrumenting decision pipelines.
    
    Usage:
        xray = XRay()
        with xray.run("my-pipeline", initial_inputs={...}):
            with xray.step("Step 1", step_type="filter") as s:
                s.set_outputs({...})
            
            # Sub-pipeline within the main run
            with xray.subpipeline("helper-function", inputs={...}) as sub:
                with xray.step("Sub Step 1") as s:
                    s.set_outputs({...})
    """
    
    def __init__(self, api_endpoint: str = "http://127.0.0.1:8000/api/v1/ingest"):
        self.api_endpoint = api_endpoint
        self._session = requests.Session()

    @contextmanager
    def run(self, pipeline_name: str, initial_inputs: Optional[dict] = None, 
            metadata: Optional[dict] = None):
        """Start a main pipeline run context."""
        if _get_context_stack():
            raise RuntimeError("Cannot nest runs. Use subpipeline() for nested pipelines.")

        run_obj = {
            "run_id": str(uuid.uuid4()),
            "pipeline_name": pipeline_name,
            "pipeline_type": "main",
            "start_time": datetime.utcnow(),
            "status": "in_progress",
            "initial_inputs": initial_inputs,
            "final_output": None,
            "metadata": metadata or {},
            "steps": [],
        }
        
        _get_context_stack().append(run_obj)
        
        try:
            yield self
        except Exception as e:
            run_obj["status"] = "failure"
            run_obj["error"] = {"type": type(e).__name__, "message": str(e)}
            raise
        finally:
            run_obj["end_time"] = datetime.utcnow()
            run_obj["duration_ms"] = int(
                (run_obj["end_time"] - run_obj["start_time"]).total_seconds() * 1000
            )
            if run_obj["status"] == "in_progress":
                run_obj["status"] = "success"
            
            self._send_async(run_obj)
            _get_context_stack().pop()

    @contextmanager
    def subpipeline(self, name: str, inputs: Optional[Any] = None):
        """
        Create a sub-pipeline within the current run/step.
        
        Use this when a step calls a function that has its own decision logic
        worth instrumenting separately.
        
        Example:
            with run("main-pipeline"):
                with step("Call Helper") as s:
                    with subpipeline("helper-logic", inputs=data) as sub:
                        with step("Helper Step 1"):
                            ...
                        sub.set_output(result)
        """
        stack = _get_context_stack()
        if not stack:
            raise RuntimeError("subpipeline() must be inside a run context.")
        
        subpipeline_obj = {
            "subpipeline_id": str(uuid.uuid4()),
            "name": name,
            "pipeline_type": "sub",
            "parent_run_id": stack[0].get("run_id"),
            "start_time": datetime.utcnow(),
            "status": "in_progress",
            "inputs": inputs,
            "output": None,
            "steps": [],
        }
        
        # Attach to current step or run
        parent = stack[-1]
        if "subpipelines" not in parent:
            parent["subpipelines"] = []
        parent["subpipelines"].append(subpipeline_obj)
        
        stack.append(subpipeline_obj)
        
        try:
            yield SubPipelineContext(subpipeline_obj)
        except Exception as e:
            subpipeline_obj["status"] = "failure"
            subpipeline_obj["error"] = {"type": type(e).__name__, "message": str(e)}
            raise
        finally:
            subpipeline_obj["end_time"] = datetime.utcnow()
            subpipeline_obj["duration_ms"] = int(
                (subpipeline_obj["end_time"] - subpipeline_obj["start_time"]).total_seconds() * 1000
            )
            if subpipeline_obj["status"] == "in_progress":
                subpipeline_obj["status"] = "success"
            stack.pop()

    @contextmanager
    def step(self, step_name: str, step_type: Optional[str] = None, 
             inputs: Optional[Any] = None):
        """Create a step within the current run."""
        stack = _get_context_stack()
        if not stack:
            raise RuntimeError("Must be inside a run context.")

        step_obj = {
            "step_id": str(uuid.uuid4()),
            "step_name": step_name,
            "step_type": step_type,
            "start_time": datetime.utcnow(),
            "status": "in_progress",
            "inputs": inputs,
            "outputs": None,
            "summary": None,
            "context": [],
            "reasoning": None,
            "steps": [],
        }
        
        stack[-1]["steps"].append(step_obj)
        stack.append(step_obj)

        try:
            yield StepContext(step_obj)
        except Exception as e:
            step_obj["status"] = "failure"
            step_obj["error"] = {"type": type(e).__name__, "message": str(e)}
            raise
        finally:
            step_obj["end_time"] = datetime.utcnow()
            step_obj["duration_ms"] = int(
                (step_obj["end_time"] - step_obj["start_time"]).total_seconds() * 1000
            )
            if step_obj["status"] == "in_progress":
                step_obj["status"] = "success"
            stack.pop()

    def set_final_output(self, output: Any) -> None:
        """Set the final output of the current run."""
        stack = _get_context_stack()
        if not stack:
            raise RuntimeError("Must be inside a run context.")
        stack[0]["final_output"] = output

    def _send_async(self, data: dict) -> None:
        """Send data in background thread (fail-open)."""
        def send():
            try:
                self._session.post(
                    self.api_endpoint,
                    data=json.dumps(data, default=str),
                    headers={"Content-Type": "application/json"},
                    timeout=5.0
                )
            except Exception:
                pass  # Fail silently - don't affect pipeline
        
        Thread(target=send, daemon=True).start()


# Default instance
_default = XRay()

def run(pipeline_name: str, initial_inputs: Optional[dict] = None, 
        metadata: Optional[dict] = None):
    return _default.run(pipeline_name, initial_inputs, metadata)

def step(step_name: str, step_type: Optional[str] = None, inputs: Optional[Any] = None):
    return _default.step(step_name, step_type, inputs)

def subpipeline(name: str, inputs: Optional[Any] = None):
    return _default.subpipeline(name, inputs)

def set_final_output(output: Any) -> None:
    _default.set_final_output(output)

# Legacy compat
xray = _default
