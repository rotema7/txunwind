"""Unit tests for the Python SDK (@saga_tool, Saga, sync & async transaction contexts)."""

from __future__ import annotations

import pytest

from txunwind import Saga, TransactionStatus, saga_tool


def test_sync_transaction_auto_rollback_and_dry_run_commit() -> None:
    deals: dict[str, dict[str, str]] = {"d1": {"deal_id": "d1", "stage": "qualified"}}
    tickets: dict[str, str] = {}
    sent_emails: list[dict[str, str]] = []

    def get_deal(deal_id: str) -> dict[str, str]:
        return dict(deals[deal_id])

    def delete_ticket(ticket_id: str) -> dict[str, str]:
        tickets.pop(ticket_id, None)
        return {"deleted": ticket_id}

    @saga_tool(
        tier="reversible",
        pre_fetch=get_deal,
        pre_fetch_mapping={"deal_id": "$.input.deal_id"},
        compensate_with="update_deal",
        arg_mapping={"deal_id": "$.input.deal_id", "stage": "$.pre_state.stage"},
    )
    def update_deal(deal_id: str, stage: str) -> dict[str, str]:
        deals[deal_id]["stage"] = stage
        return dict(deals[deal_id])

    @saga_tool(
        tier="reversible",
        compensate_with=delete_ticket,
        arg_mapping={"ticket_id": "$.output.id"},
    )
    def create_ticket(title: str) -> dict[str, str]:
        tid = f"T-{len(tickets) + 1}"
        tickets[tid] = title
        return {"id": tid, "title": title}

    @saga_tool(tier="irreversible")
    def send_email(to: str, subject: str) -> dict[str, str]:
        sent_emails.append({"to": to, "subject": subject})
        return {"delivered": "true"}

    # Calling outside a transaction runs directly
    assert update_deal("d1", "proposal")["stage"] == "proposal"

    with Saga(db_path=":memory:") as saga:
        # Failure mid-transaction triggers automatic Outbox discard + LIFO rollback
        with (
            pytest.raises(RuntimeError, match="agent hallucinated"),
            saga.transaction(label="auto-rollback") as tx,
        ):
            update_deal("d1", "closed_won")
            create_ticket("Kickoff call")
            receipt = send_email("vip@acme.test", "Welcome!")
            assert receipt["status"] == "staged_for_commit"
            assert sent_emails == []
            raise RuntimeError("agent hallucinated")

        assert tx.status == TransactionStatus.ROLLED_BACK
        assert deals["d1"]["stage"] == "proposal"
        assert tickets == {}
        assert sent_emails == []

        # Dry-run pauses for human diff review before flushing Outbox
        with saga.transaction(dry_run=True, label="dry-run-review") as dry_tx:
            update_deal("d1", "closed_won")
            send_email("vip@acme.test", "Confirmed!")

        assert dry_tx.status == TransactionStatus.AWAITING_APPROVAL
        assert sent_emails == []
        diff = dry_tx.diff()
        assert len(diff.mutations) == 1
        assert len(diff.staged_outbox) == 1

        commit_res = dry_tx.commit()
        assert commit_res.transaction.status == TransactionStatus.COMMITTED
        assert sent_emails == [{"to": "vip@acme.test", "subject": "Confirmed!"}]


@pytest.mark.asyncio
async def test_async_transaction_context_manager() -> None:
    created: list[str] = []
    deleted: list[str] = []
    dispatched: list[str] = []

    with Saga(db_path=":memory:") as saga:

        async def undo_item(item_id: str) -> dict[str, str]:
            deleted.append(item_id)
            return {"deleted": item_id}

        @saga.tool(
            tier="reversible",
            compensate_with=undo_item,
            arg_mapping={"item_id": "$.output.id"},
        )
        async def create_item(name: str) -> dict[str, str]:
            item_id = f"itm_{name}"
            created.append(item_id)
            return {"id": item_id}

        @saga.tool(tier="irreversible")
        async def notify(channel: str, text: str) -> dict[str, str]:
            dispatched.append(f"{channel}:{text}")
            return {"ok": "yes"}

        # Happy path commits automatically
        async with saga.atransaction(label="async-happy") as tx1:
            out = await create_item("alpha")
            assert out["id"] == "itm_alpha"
            staged = await notify("#sales", "alpha ready")
            assert staged["status"] == "staged_for_commit"
            assert dispatched == []

        assert tx1.status == TransactionStatus.COMMITTED
        assert dispatched == ["#sales:alpha ready"]

        # Exception rolls back asynchronously
        with pytest.raises(ValueError, match="boom"):
            async with saga.atransaction(label="async-rollback") as tx2:
                await create_item("beta")
                await notify("#sales", "beta ready")
                raise ValueError("boom")

        assert tx2.status == TransactionStatus.ROLLED_BACK
        assert deleted == ["itm_beta"]
        assert dispatched == ["#sales:alpha ready"]
