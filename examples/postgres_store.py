"""Production PostgreSQL WAL backend setup with `PostgresWALStore` and `Saga`.

Install the optional PostgreSQL extra (uses the permissive BSD-3-Clause `pg8000` driver):

    pip install "txunwind[postgres]"
    # or: uv add "txunwind[postgres]"

Run against a local or managed PostgreSQL database:

    export TXUNWIND_POSTGRES_DSN="postgresql://postgres:postgres@127.0.0.1:5432/txunwind"
    python examples/postgres_store.py

The store automatically initializes and migrates its schema (`schema_migrations`),
uses PostgreSQL transactions + `SAVEPOINT` for nested blocks, and supports either:
  - `PostgresWALStore(dsn=...)` (built-in `pg8000` connection), or
  - `PostgresWALStore(connection=...)` / `PostgresWALStore(connection_factory=...)`
    to integrate with any DB-API 2.0 connection or pool (e.g. SQLAlchemy).
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

from txunwind import DeadLetterItem, PostgresWALStore, Saga, TransactionLimits, saga_tool

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("txunwind.examples.postgres")


# ---------------------------------------------------------------------------
# 1. Production DLQ alert hook (e.g. emit structured JSON to Datadog / PagerDuty)
# ---------------------------------------------------------------------------


def on_dlq_alert(item: DeadLetterItem) -> None:
    """Structured alert callback fired if a compensation exhausts all retries."""
    payload = {
        "event": "txunwind.dlq.enqueued",
        "dlq_id": item.dlq_id,
        "tx_id": item.tx_id,
        "step_index": item.step_index,
        "original_tool": item.original_tool,
        "compensation_tool": item.compensation_tool,
        "attempts": item.attempts,
        "last_error": item.last_error,
    }
    log.error("DLQ ALERT: %s", json.dumps(payload))


# ---------------------------------------------------------------------------
# 2. Example Saga tools (replace bodies with real API calls)
# ---------------------------------------------------------------------------


def delete_subscription(subscription_id: str) -> dict[str, Any]:
    log.info("Compensating: cancelling subscription %s", subscription_id)
    return {"subscription_id": subscription_id, "status": "canceled"}


@saga_tool(
    name="billing.create_subscription",
    tier="reversible",
    compensate_with=delete_subscription,
    arg_mapping={"subscription_id": "$.output.subscription_id"},
    dedupe_within_tx="return_cached",
)
def create_subscription(customer_id: str, plan: str) -> dict[str, Any]:
    log.info("Creating subscription for %s on plan %s", customer_id, plan)
    return {"subscription_id": f"sub_{customer_id}_{plan}", "status": "active"}


@saga_tool(name="email.send_welcome", tier="irreversible")
def send_welcome_email(to: str, plan: str) -> dict[str, Any]:
    # Deferred to the PostgreSQL Outbox until tx.commit() succeeds.
    log.info("Delivering welcome email to %s for plan %s", to, plan)
    return {"delivered": True, "to": to, "plan": plan}


# ---------------------------------------------------------------------------
# 3. Run a durable transaction backed by PostgreSQL
# ---------------------------------------------------------------------------


def main() -> None:
    dsn = os.environ.get(
        "TXUNWIND_POSTGRES_DSN",
        os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:5432/txunwind"),
    )

    limits = TransactionLimits(
        max_steps=20,
        max_mutations=10,
        max_staged_outbox=5,
        timeout_seconds=120,
    )

    # Tip: to plug in an existing DB-API 2.0 pool instead of a DSN:
    #   store = PostgresWALStore(connection_factory=engine.raw_connection)
    with (
        PostgresWALStore(dsn=dsn) as store,
        Saga(store=store, alert_handler=on_dlq_alert) as saga,
    ):
        with saga.transaction(
            label="provision-enterprise-customer",
            dry_run=True,
            limits=limits,
            metadata={"tenant_id": "acme-corp", "env": "production"},
        ) as tx:
            sub = create_subscription(customer_id="cus_acme", plan="enterprise")
            receipt = send_welcome_email(to="ops@acme.example", plan="enterprise")
            log.info("Created subscription=%s, staged email receipt=%s", sub, receipt)

        diff = tx.diff()
        log.info(
            "Awaiting approval for %s: %d mutation(s), %d staged Outbox item(s)",
            tx.tx_id,
            len(diff.mutations),
            len(diff.staged_outbox),
        )

        # Approve and flush the PostgreSQL Outbox (or call tx.rollback() to unwind)
        commit_res = tx.commit()
        log.info(
            "Committed %s: status=%s, dispatched=%d",
            tx.tx_id,
            commit_res.transaction.status.value,
            len(commit_res.dispatched),
        )


if __name__ == "__main__":
    main()
