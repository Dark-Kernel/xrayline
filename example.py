"""
X-Ray SDK Example: Competitor Selection Pipeline

Run:
    1. Start API:    cd xray-api && uvicorn app.main:app --reload
    2. Install SDK:  cd xray-sdk && pip install -e .
    3. Run:          python example.py
"""

import sys
import time
import random
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "xray-sdk"))

from xray_sdk import run, step, subpipeline, set_final_output


def generate_keywords(product: dict) -> dict:
    """Simulate LLM keyword generation."""
    time.sleep(0.1)
    keywords = product["name"].lower().split()
    keywords.extend(["best", "alternative", product.get("category", "general")])
    
    reasoning = f"Extracted from '{product['name']}': {keywords}"
    return {"keywords": keywords, "reasoning": reasoning}


def retrieve_candidates(count: int = 200) -> list:
    """Simulate catalog API."""
    time.sleep(0.1)
    return [
        {
            "id": f"PROD-{i:04d}",
            "price": random.randint(20, 200),
            "rating": round(random.uniform(3.0, 5.0), 1),
            "category": random.choice(["electronics", "office", "accessories"]),
        }
        for i in range(count)
    ]


def filter_candidates(candidates: list, price_max: int = 100, 
                      rating_min: float = 4.0, category: str = "electronics"):
    """Filter with rejection tracking."""
    time.sleep(0.05)
    
    filtered = []
    rejections = {"price": 0, "rating": 0, "category": 0}
    samples = []
    
    for c in candidates:
        if c["price"] > price_max:
            rejections["price"] += 1
            reason = "price"
        elif c["rating"] < rating_min:
            rejections["rating"] += 1
            reason = "rating"
        elif c["category"] != category:
            rejections["category"] += 1
            reason = "category"
        else:
            filtered.append(c)
            continue
        
        if len(samples) < 5:
            samples.append({"id": c["id"], "reason": reason})
    
    return filtered, rejections, samples


def rank_candidates(candidates: list) -> list:
    """Simple ranking by rating."""
    return sorted(candidates, key=lambda c: c["rating"], reverse=True)


def score_candidate(candidate: dict, product: dict) -> dict:
    """
    Sub-pipeline: Score a single candidate with multiple criteria.
    This demonstrates how a function with its own decision logic 
    can be instrumented as a sub-pipeline.
    """
    with subpipeline("score-candidate", inputs={"candidate_id": candidate["id"]}) as sub:
        
        with step("Price Score", step_type="transform") as s:
            # Lower price = higher score
            price_score = max(0, 100 - candidate["price"]) / 100
            s.set_outputs({"price_score": price_score})
        
        with step("Rating Score", step_type="transform") as s:
            rating_score = candidate["rating"] / 5.0
            s.set_outputs({"rating_score": rating_score})
        
        with step("Category Match", step_type="transform") as s:
            cat_match = 1.0 if candidate["category"] == product.get("category") else 0.3
            s.set_outputs({"category_match": cat_match})
            s.set_reasoning(f"Candidate category '{candidate['category']}' vs product '{product.get('category')}'")
        
        final_score = (price_score * 0.3) + (rating_score * 0.5) + (cat_match * 0.2)
        sub.set_output({"final_score": round(final_score, 3)})
        
        return {"candidate": candidate, "score": final_score}


def find_competitor(product: dict):
    """Main pipeline with X-Ray instrumentation."""
    
    with run("competitor-selection", 
             initial_inputs={"product": product},
             metadata={"user": "demo"}):
        
        # Step 1: Generate keywords
        with step("Generate Keywords", step_type="llm") as s:
            result = generate_keywords(product)
            s.set_outputs({"keywords": result["keywords"]})
            s.set_reasoning(result["reasoning"])
        
        # Step 2: Retrieve candidates  
        with step("Retrieve Candidates", step_type="api") as s:
            candidates = retrieve_candidates(200)
            s.set_summary({"count": len(candidates)})
        
        # Step 3: Filter
        with step("Filter Candidates", step_type="filter") as s:
            filtered, rejections, samples = filter_candidates(
                candidates, 
                category=product.get("category", "electronics")
            )
            s.set_summary({
                "input_count": len(candidates),
                "output_count": len(filtered),
                "rejections": rejections
            })
            s.add_to_context({"sample_rejections": samples})
        
        # Step 4: Score top candidates (uses sub-pipeline)
        if filtered:
            with step("Score Top Candidates", step_type="rank") as s:
                # Only score top 5 by rating to demonstrate sub-pipelines
                top_candidates = rank_candidates(filtered)[:5]
                scored = []
                
                for candidate in top_candidates:
                    # Each scoring call is a sub-pipeline
                    result = score_candidate(candidate, product)
                    scored.append(result)
                
                # Sort by score
                scored.sort(key=lambda x: x["score"], reverse=True)
                best = scored[0]["candidate"]
                
                s.set_summary({"candidates_scored": len(scored)})
                s.set_outputs({"top_3": [x["candidate"]["id"] for x in scored[:3]]})
        else:
            best = None
        
        set_final_output({"competitor": best})
        return best


if __name__ == "__main__":
    print("X-Ray Demo: Competitor Selection with Sub-Pipelines")
    print("=" * 50)
    
    product = {"id": "P001", "name": "Laptop Stand", "category": "electronics"}
    
    result = find_competitor(product)
    
    if result:
        print(f"Found: {result['id']} (rating: {result['rating']})")
    else:
        print("No match found")
    
    # Wait for async send
    time.sleep(1)
    
    print("\nCheck API:")
    print("  curl http://localhost:8000/api/v1/runs")
    print("  curl http://localhost:8000/api/v1/stats")
