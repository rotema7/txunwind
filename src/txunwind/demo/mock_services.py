"""Simulated CRM, Billing, Ticketing, and Email backends for zero-API-key demos and MCP tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

from txunwind.engine.executor import CallableToolExecutor
from txunwind.manifest import load_manifest_from_yaml

if TYPE_CHECKING:
    from txunwind.models import SagaManifest

DEMO_MANIFEST_YAML = """\
version: "1"
unclassified_policy: deny
defaults:
  max_steps: 25
  max_mutations: 15
  max_staged_outbox: 10
  timeout_seconds: 120
retry:
  max_attempts: 3
  base_delay_seconds: 0.05
  max_delay_seconds: 0.5
  jitter: false
tools:
  crm.get_deal:
    tier: read_only
    description: Fetch current CRM deal record.

  crm.update_deal:
    tier: reversible
    description: Update CRM deal stage with automatic pre-state capture.
    pre_fetch:
      tool: crm.get_deal
      arg_mapping:
        deal_id: "$.input.deal_id"
    compensate_with: crm.update_deal
    arg_mapping:
      deal_id: "$.input.deal_id"
      stage: "$.pre_state.stage"

  billing.create_invoice:
    tier: compensatable
    description: Create a customer invoice (compensated by voiding).
    compensate_with: billing.void_invoice
    arg_mapping:
      invoice_id: "$.output.invoice_id"

  billing.void_invoice:
    tier: irreversible
    execution_mode: defer_until_commit
    description: Void an open invoice (deferred if called directly; invoked directly on rollback).

  billing.capture_payment:
    tier: compensatable
    description: Capture payment against an invoice.
    compensate_with: billing.refund_payment
    arg_mapping:
      payment_id: "$.output.payment_id"

  billing.refund_payment:
    tier: irreversible
    execution_mode: defer_until_commit
    description: Refund a captured payment (deferred if called directly; invoked directly on rollback).

  tickets.create_issue:
    tier: reversible
    description: Create an onboarding ticket (reversed by deletion).
    compensate_with: tickets.delete_issue
    arg_mapping:
      issue_id: "$.output.id"

  tickets.delete_issue:
    tier: irreversible
    execution_mode: defer_until_commit
    description: Delete an onboarding ticket (deferred if called directly; invoked directly on rollback).

  email.send_email:
    tier: irreversible
    execution_mode: defer_until_commit
    description: Send an external customer email (staged in Outbox until commit).
"""


def get_demo_manifest() -> SagaManifest:
    """Return the validated SagaManifest for the built-in mock services."""
    return load_manifest_from_yaml(DEMO_MANIFEST_YAML)


class MockWorkspace:
    """Stateful mock CRM, Billing, Ticketing, and Email services with optional JSON persistence."""

    def __init__(self, state_file: str | Path | None = None) -> None:
        self.state_file = Path(state_file).expanduser().resolve() if state_file else None
        self.deals: dict[str, dict[str, Any]] = {}
        self.invoices: dict[str, dict[str, Any]] = {}
        self.payments: dict[str, dict[str, Any]] = {}
        self.tickets: dict[str, dict[str, Any]] = {}
        self.sent_emails: list[dict[str, Any]] = []
        self._invoice_seq = 0
        self._ticket_seq = 100
        self._payment_seq = 0

        if self.state_file is not None and self.state_file.is_file():
            self._load()
        else:
            self.reset()

    def reset(self) -> None:
        """Reset all simulated external services to a clean initial state."""
        self.deals = {
            "deal_acme_42": {
                "deal_id": "deal_acme_42",
                "account": "Acme Corp",
                "stage": "proposal",
                "amount_usd": 24000,
            }
        }
        self.invoices = {}
        self.payments = {}
        self.tickets = {}
        self.sent_emails = []
        self._invoice_seq = 0
        self._ticket_seq = 100
        self._payment_seq = 0
        self._save()

    def snapshot(self) -> dict[str, Any]:
        """Return a concise summary snapshot of current external state."""
        active_invoices = [i for i in self.invoices.values() if i.get("status") != "void"]
        void_invoices = [i for i in self.invoices.values() if i.get("status") == "void"]
        deal = self.deals["deal_acme_42"]
        return {
            "deal_stage": deal["stage"],
            "active_invoices": len(active_invoices),
            "void_invoices": len(void_invoices),
            "open_tickets": len(self.tickets),
            "emails_sent": len(self.sent_emails),
        }

    # --- CRM ---

    def crm_get_deal(self, deal_id: str) -> dict[str, Any]:
        if deal_id not in self.deals:
            raise KeyError(f"Deal '{deal_id}' not found")
        return dict(self.deals[deal_id])

    def crm_update_deal(self, deal_id: str, stage: str) -> dict[str, Any]:
        if deal_id not in self.deals:
            raise KeyError(f"Deal '{deal_id}' not found")
        self.deals[deal_id]["stage"] = stage
        self._save()
        return dict(self.deals[deal_id])

    # --- Billing ---

    def billing_create_invoice(self, deal_id: str, amount_usd: int) -> dict[str, Any]:
        self._invoice_seq += 1
        inv_id = f"inv_{self._invoice_seq:04d}"
        record = {
            "invoice_id": inv_id,
            "deal_id": deal_id,
            "amount_usd": amount_usd,
            "status": "open",
        }
        self.invoices[inv_id] = record
        self._save()
        return dict(record)

    def billing_void_invoice(self, invoice_id: str) -> dict[str, Any]:
        if invoice_id not in self.invoices:
            raise KeyError(f"Invoice '{invoice_id}' not found")
        self.invoices[invoice_id]["status"] = "void"
        self._save()
        return dict(self.invoices[invoice_id])

    def billing_capture_payment(self, invoice_id: str, account_id: str) -> dict[str, Any]:
        if account_id.startswith("acct_INVALID"):
            raise RuntimeError(
                f"422 Unprocessable Entity: payment account '{account_id}' does not exist"
            )
        if invoice_id not in self.invoices:
            raise KeyError(f"Invoice '{invoice_id}' not found")
        self._payment_seq += 1
        pay_id = f"pay_{self._payment_seq:04d}"
        record = {
            "payment_id": pay_id,
            "invoice_id": invoice_id,
            "account_id": account_id,
            "status": "captured",
        }
        self.payments[pay_id] = record
        self.invoices[invoice_id]["status"] = "paid"
        self._save()
        return dict(record)

    def billing_refund_payment(self, payment_id: str) -> dict[str, Any]:
        if payment_id not in self.payments:
            raise KeyError(f"Payment '{payment_id}' not found")
        self.payments[payment_id]["status"] = "refunded"
        self._save()
        return dict(self.payments[payment_id])

    # --- Ticketing ---

    def tickets_create_issue(self, project: str, title: str) -> dict[str, Any]:
        self._ticket_seq += 1
        issue_id = f"{project}-{self._ticket_seq}"
        record = {"id": issue_id, "project": project, "title": title, "status": "open"}
        self.tickets[issue_id] = record
        self._save()
        return dict(record)

    def tickets_delete_issue(self, issue_id: str) -> dict[str, Any]:
        removed = self.tickets.pop(issue_id, None)
        self._save()
        return {"deleted": issue_id, "existed": removed is not None}

    # --- Email (Irreversible) ---

    def email_send_email(self, to: str, subject: str, body: str = "") -> dict[str, Any]:
        msg = {
            "message_id": f"msg_{len(self.sent_emails) + 1:04d}",
            "to": to,
            "subject": subject,
            "body": body,
            "status": "sent",
        }
        self.sent_emails.append(msg)
        self._save()
        return dict(msg)

    def build_executor(self) -> CallableToolExecutor:
        """Create a CallableToolExecutor exposing all simulated tools."""
        return CallableToolExecutor(
            {
                "crm.get_deal": self.crm_get_deal,
                "crm.update_deal": self.crm_update_deal,
                "billing.create_invoice": self.billing_create_invoice,
                "billing.void_invoice": self.billing_void_invoice,
                "billing.capture_payment": self.billing_capture_payment,
                "billing.refund_payment": self.billing_refund_payment,
                "tickets.create_issue": self.tickets_create_issue,
                "tickets.delete_issue": self.tickets_delete_issue,
                "email.send_email": self.email_send_email,
            }
        )

    def tool_definitions(self) -> list[dict[str, Any]]:
        """Return MCP-compatible tool schemas for the mock MCP server."""
        return [
            {
                "name": "crm.get_deal",
                "description": "Get a CRM deal by deal_id.",
                "inputSchema": {
                    "type": "object",
                    "properties": {"deal_id": {"type": "string"}},
                    "required": ["deal_id"],
                },
            },
            {
                "name": "crm.update_deal",
                "description": "Update a CRM deal's stage.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "deal_id": {"type": "string"},
                        "stage": {"type": "string"},
                    },
                    "required": ["deal_id", "stage"],
                },
            },
            {
                "name": "billing.create_invoice",
                "description": "Create a new invoice for a deal.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "deal_id": {"type": "string"},
                        "amount_usd": {"type": "integer"},
                    },
                    "required": ["deal_id", "amount_usd"],
                },
            },
            {
                "name": "billing.void_invoice",
                "description": "Void an existing invoice.",
                "inputSchema": {
                    "type": "object",
                    "properties": {"invoice_id": {"type": "string"}},
                    "required": ["invoice_id"],
                },
            },
            {
                "name": "billing.capture_payment",
                "description": "Capture payment on an open invoice.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "invoice_id": {"type": "string"},
                        "account_id": {"type": "string"},
                    },
                    "required": ["invoice_id", "account_id"],
                },
            },
            {
                "name": "billing.refund_payment",
                "description": "Refund a captured payment.",
                "inputSchema": {
                    "type": "object",
                    "properties": {"payment_id": {"type": "string"}},
                    "required": ["payment_id"],
                },
            },
            {
                "name": "tickets.create_issue",
                "description": "Create an onboarding ticket.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "project": {"type": "string"},
                        "title": {"type": "string"},
                    },
                    "required": ["project", "title"],
                },
            },
            {
                "name": "tickets.delete_issue",
                "description": "Delete an onboarding ticket.",
                "inputSchema": {
                    "type": "object",
                    "properties": {"issue_id": {"type": "string"}},
                    "required": ["issue_id"],
                },
            },
            {
                "name": "email.send_email",
                "description": "Send an external customer email.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "to": {"type": "string"},
                        "subject": {"type": "string"},
                        "body": {"type": "string"},
                    },
                    "required": ["to", "subject"],
                },
            },
        ]

    def _save(self) -> None:
        if self.state_file is None:
            return
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        data = {
            "deals": self.deals,
            "invoices": self.invoices,
            "payments": self.payments,
            "tickets": self.tickets,
            "sent_emails": self.sent_emails,
            "invoice_seq": self._invoice_seq,
            "ticket_seq": self._ticket_seq,
            "payment_seq": self._payment_seq,
        }
        self.state_file.write_text(json.dumps(data, indent=2), encoding="utf-8")

    def _load(self) -> None:
        assert self.state_file is not None
        data = json.loads(self.state_file.read_text(encoding="utf-8"))
        self.deals = dict(data.get("deals", {}))
        self.invoices = dict(data.get("invoices", {}))
        self.payments = dict(data.get("payments", {}))
        self.tickets = dict(data.get("tickets", {}))
        self.sent_emails = list(data.get("sent_emails", []))
        self._invoice_seq = int(data.get("invoice_seq", 0))
        self._ticket_seq = int(data.get("ticket_seq", 100))
        self._payment_seq = int(data.get("payment_seq", 0))
