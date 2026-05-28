import random
from datetime import timedelta
from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash

# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

@task(
    name="Fetch Customer IDs",
    retries=3,
    retry_delay_seconds=10,
    cache_key_fn=task_input_hash,
    cache_expiration=timedelta(hours=1),
)

def get_customer_ids() -> list[str]:
    logger = get_run_logger()
    logger.info("Fetching customer IDs...")

    # Simulate occasional failures
    if random.random() < 0.1:
        raise RuntimeError("Simulated DB connection failure")

    ids = [f"customer_{n:03d}" for n in random.choices(range(1000), k=20)]
    logger.info(f"Fetched {len(ids)} customer IDs.")
    return ids


@task(
    name="Process Customer",
    retries=2,
    retry_delay_seconds=5,
    tags=["processing"],
)
def process_customer(customer_id: str) -> dict:
    logger = get_run_logger()

    # Simulate occasional per-customer failures
    if random.random() < 0.05:
        raise ValueError(f"Failed to process {customer_id}")

    result = {
        "customer_id": customer_id,
        "status": "success",
        "score": round(random.uniform(0, 100), 2),
    }
    logger.debug(f"Processed: {result}")
    return result


@task(name="Aggregate Results")
def aggregate_results(results: list[dict]) -> dict:
    logger = get_run_logger()

    successful = [r for r in results if r.get("status") == "success"]
    failed = [r for r in results if r.get("status") != "success"]
    avg_score = (
        sum(r["score"] for r in successful) / len(successful) if successful else 0.0
    )

    summary = {
        "total": len(results),
        "successful": len(successful),
        "failed": len(failed),
        "average_score": round(avg_score, 2),
    }
    logger.info(f"Aggregation summary: {summary}")
    return summary


@task(name="Save Results")
def save_results(summary: dict) -> None:
    logger = get_run_logger()
    output_path = "results_summary.json"

    import json
    with open(output_path, "w") as f:
        json.dump(summary, f, indent=2)

    logger.info(f"Results saved to {output_path}")


# ---------------------------------------------------------------------------
# Flow
# ---------------------------------------------------------------------------

@flow(
    name="Customer Processing Pipeline",
    description="Autonomously fetches, processes, aggregates, and saves customer data.",
    retries=1,
    retry_delay_seconds=30,
)
def customer_pipeline() -> dict:
    logger = get_run_logger()
    logger.info("Pipeline started.")

    # Step 1: Fetch
    customer_ids = get_customer_ids()

    # Step 2: Process in parallel
    results = process_customer.map(customer_ids)

    # Step 3: Aggregate
    summary = aggregate_results(results)

    # Step 4: Persist
    save_results(summary)

    logger.info("Pipeline completed successfully.")
    return summary


# ---------------------------------------------------------------------------
# Entry point  —  schedule via `prefect deployment` or run directly
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    customer_pipeline()
