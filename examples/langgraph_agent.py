"""LangGraph-style agent tools wrapped in txunwind Saga transactions.

Runs with ZERO API keys and ZERO extra dependencies (only `txunwind`):

    .venv/bin/python examples/langgraph_agent.py
    # or: uv run python examples/langgraph_agent.py

It simulates the classic LangGraph `agent -> tools -> agent` loop with a scripted
"planner" standing in for the LLM, so you can see exactly what txunwind does:

  Scenario 1 - Automatic rollback:
      the agent updates a CRM deal, creates an invoice, opens a ticket, "sends" an
      email (staged in the Outbox, never sent), then hallucinates a payment account.
      txunwind discards the email and unwinds steps 3 -> 2 -> 1 in LIFO order.

  Scenario 2 - Dry-run staging + human approval:
      the same plan without the bad step runs inside `dry_run=True`; we inspect the
      diff and only then commit, which flushes the staged email exactly once.

At the bottom of this file there is a commented ~10-line drop-in snippet showing how
to use the very same `@saga_tool` functions with a real LangGraph `StateGraph` +
`ToolNode`.
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from txunwind import Saga, ToolExecutionError, saga_tool

# ---------------------------------------------------------------------------
# 1. Fake "external services" (in-memory) so the example is fully self-contained.
# ---------------------------------------------------------------------------


@dataclass
class World:
    deals: dict[str, dict[str, Any]] = field(default_factory=dict)
    invoices: dict[str, dict[str, Any]] = field(default_factory=dict)
    tickets: dict[str, dict[str, Any]] = field(default_factory=dict)
    sent_emails: list[dict[str, Any]] = field(default_factory=list)
    invoice_seq: int = 0
    ticket_seq: int = 100

    def reset(self) -> None:
        self.deals = {"deal_acme_42": {"deal_id": "deal_acme_42", "stage": "proposal"}}
        self.invoices, self.tickets, self.sent_emails = {}, {}, []
        self.invoice_seq, self.ticket_seq = 0, 100

    def snapshot(self) -> dict[str, Any]:
        return {
            "deal_stage": self.deals["deal_acme_42"]["stage"],
            "active_invoices": sum(1 for i in self.invoices.values() if i["status"] != "void"),
            "open_tickets": len(self.tickets),
            "emails_sent": len(self.sent_emails),
        }


WORLD = World()


# ---------------------------------------------------------------------------
# 2. Plain compensation / pre-fetch helpers (rollback calls these, agents don't).
# ---------------------------------------------------------------------------


def get_deal(deal_id: str) -> dict[str, Any]:
    return dict(WORLD.deals[deal_id])


def void_invoice(invoice_id: str) -> dict[str, Any]:
    WORLD.invoices[invoice_id]["status"] = "void"
    return {"invoice_id": invoice_id, "status": "void"}


def delete_ticket(ticket_id: str) -> dict[str, Any]:
    WORLD.tickets.pop(ticket_id)
    return {"deleted": ticket_id}


def refund_payment(payment_id: str) -> dict[str, Any]:
    return {"payment_id": payment_id, "status": "refunded"}


# ---------------------------------------------------------------------------
# 3. Agent tools. These are exactly the functions you would hand to LangGraph.
#    Outside a transaction they behave like plain functions.
# ---------------------------------------------------------------------------


@saga_tool(
    name="crm.update_deal",
    tier="reversible",
    pre_fetch=get_deal,
    pre_fetch_mapping={"deal_id": "$.input.deal_id"},
    compensate_with="crm.update_deal",
    arg_mapping={"deal_id": "$.input.deal_id", "stage": "$.pre_state.stage"},
)
def update_deal(deal_id: str, stage: str) -> dict[str, Any]:
    """Move a CRM deal to a new pipeline stage."""
    WORLD.deals[deal_id]["stage"] = stage
    return {"deal_id": deal_id, "stage": stage}


@saga_tool(
    name="billing.create_invoice",
    tier="compensatable",
    compensate_with=void_invoice,
    arg_mapping={"invoice_id": "$.output.invoice_id"},
)
def create_invoice(deal_id: str, amount_usd: int) -> dict[str, Any]:
    """Create a customer invoice for a deal."""
    WORLD.invoice_seq += 1
    invoice_id = f"inv_{WORLD.invoice_seq:04d}"
    WORLD.invoices[invoice_id] = {"deal_id": deal_id, "amount_usd": amount_usd, "status": "open"}
    return {"invoice_id": invoice_id, "amount_usd": amount_usd}


@saga_tool(
    name="tickets.create_issue",
    tier="reversible",
    compensate_with=delete_ticket,
    arg_mapping={"ticket_id": "$.output.id"},
)
def create_ticket(project: str, title: str) -> dict[str, Any]:
    """Open an onboarding ticket."""
    WORLD.ticket_seq += 1
    ticket_id = f"{project}-{WORLD.ticket_seq}"
    WORLD.tickets[ticket_id] = {"title": title}
    return {"id": ticket_id, "title": title}


@saga_tool(name="email.send_email", tier="irreversible")
def send_email(to: str, subject: str) -> dict[str, Any]:
    """Send an email to a customer (deferred to the Outbox until commit)."""
    WORLD.sent_emails.append({"to": to, "subject": subject})
    return {"sent_to": to, "subject": subject}


@saga_tool(
    name="billing.capture_payment",
    tier="compensatable",
    compensate_with=refund_payment,
    arg_mapping={"payment_id": "$.output.payment_id"},
)
def capture_payment(invoice_id: str, account_id: str) -> dict[str, Any]:
    """Capture payment for an invoice."""
    if not account_id.startswith("acct_") or "INVALID" in account_id:
        raise ValueError(f"No such payment account: {account_id!r}")
    return {"payment_id": "pay_0001", "invoice_id": invoice_id}


TOOLS = {
    fn.__name__: fn
    for fn in (update_deal, create_invoice, create_ticket, send_email, capture_payment)
}


# ---------------------------------------------------------------------------
# 4. A tiny LangGraph-shaped loop: the "agent" node plans, the "tools" node executes.
# ---------------------------------------------------------------------------

ToolCall = tuple[str, dict[str, Any]]

HAPPY_PLAN: list[ToolCall] = [
    ("update_deal", {"deal_id": "deal_acme_42", "stage": "closed_won"}),
    ("create_invoice", {"deal_id": "deal_acme_42", "amount_usd": 24000}),
    ("create_ticket", {"project": "ONBOARD", "title": "Provision Acme workspace"}),
    ("send_email", {"to": "cfo@acme.example", "subject": "Welcome to Acme Enterprise"}),
]
HALLUCINATED_STEP: ToolCall = (
    "capture_payment",
    {"invoice_id": "inv_0001", "account_id": "acct_INVALID_999"},
)


def tools_node(call: ToolCall) -> dict[str, Any]:
    """Equivalent of LangGraph's ToolNode with handle_tool_errors=False."""
    name, args = call
    result: dict[str, Any] = TOOLS[name](**args)
    return result


def run_agent(plan: list[ToolCall]) -> None:
    """Equivalent of a compiled `agent -> tools -> agent` graph."""
    for step, call in enumerate(plan, start=1):
        output = tools_node(call)
        if output.get("deferred"):  # irreversible tool -> synthetic Outbox receipt
            print(f"    step {step}: {call[0]:<16} -> STAGED in Outbox ({output['receipt_id']})")
        else:
            print(f"    step {step}: {call[0]:<16} -> {output}")


# ---------------------------------------------------------------------------
# 5. Scenarios.
# ---------------------------------------------------------------------------


def scenario_rollback(db_path: Path) -> None:
    print("\n=== Scenario 1: hallucinated step 5 -> automatic Outbox discard + LIFO rollback ===")
    WORLD.reset()
    before = WORLD.snapshot()

    with Saga(db_path=db_path) as saga:
        try:
            with saga.transaction(label="langgraph-close-deal") as tx:
                run_agent([*HAPPY_PLAN, HALLUCINATED_STEP])
        except ToolExecutionError as exc:
            print(f"    step 5 FAILED: {exc}")

        rb = tx.rollback_result
        assert rb is not None, "transaction should have rolled back"
        for item in rb.discarded_outbox:
            print(f"    discarded Outbox: {item.tool_name} ({item.receipt_id}) - never sent")
        for comp in rb.compensated_steps:
            print(
                f"    unwound step {comp.step_index}: {comp.compensation_tool}({comp.compensation_args})"
            )
        print(f"    transaction status: {tx.status.value}")

    after = WORLD.snapshot()
    print(f"    before: {before}\n    after:  {after}")
    assert after == before, "external state must be fully restored"
    assert WORLD.invoices["inv_0001"]["status"] == "void"
    print("    OK: zero external damage (deal restored, invoice voided, ticket deleted, 0 emails)")


def scenario_dry_run(db_path: Path) -> None:
    print("\n=== Scenario 2: dry-run staging -> inspect diff -> human-approved commit ===")
    WORLD.reset()

    with Saga(db_path=db_path) as saga:
        with saga.transaction(label="langgraph-dry-run", dry_run=True) as tx:
            run_agent(HAPPY_PLAN)

        diff = tx.diff()
        print(f"    status: {tx.status.value}")
        print(f"    mutations: {[s.tool_name for s in diff.mutations]}")
        print(f"    staged Outbox: {[o.tool_name for o in diff.staged_outbox]}")
        assert len(WORLD.sent_emails) == 0, "nothing irreversible happens before approval"

        # A human (or a policy check) approves -> flush the Outbox exactly once.
        result = tx.commit()
        print(
            f"    committed: status={result.transaction.status.value}, dispatched={len(result.dispatched)}"
        )

    assert len(WORLD.sent_emails) == 1
    print(f"    OK: email delivered only after approval -> {WORLD.sent_emails[0]}")


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="txunwind-langgraph-") as tmp:
        scenario_rollback(Path(tmp) / "rollback.db")
        scenario_dry_run(Path(tmp) / "dry_run.db")
    print("\nAll scenarios passed.")


if __name__ == "__main__":
    main()


# ---------------------------------------------------------------------------
# Drop-in with real LangGraph (pip install langgraph langchain-openai):
# ---------------------------------------------------------------------------
# from langchain_core.tools import tool
# from langchain_openai import ChatOpenAI
# from langgraph.graph import START, MessagesState, StateGraph
# from langgraph.prebuilt import ToolNode, tools_condition
#
# lc_tools = [tool(fn) for fn in (update_deal, create_invoice, create_ticket, send_email)]
# llm = ChatOpenAI(model="gpt-4o-mini").bind_tools(lc_tools)
# graph = StateGraph(MessagesState)
# graph.add_node("agent", lambda s: {"messages": [llm.invoke(s["messages"])]})
# graph.add_node("tools", ToolNode(lc_tools, handle_tool_errors=False))  # let failures unwind
# graph.add_edge(START, "agent")
# graph.add_conditional_edges("agent", tools_condition)
# graph.add_edge("tools", "agent")
# app = graph.compile()
#
# with Saga() as saga, saga.transaction(label="langgraph-run"):
#     app.invoke({"messages": [("user", "Close the Acme deal and onboard them")]})
