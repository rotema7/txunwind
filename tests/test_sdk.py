"""Unit tests for the Python SDK (@saga_tool, Saga, sync & async transaction contexts)."""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass

import pytest

from txunwind import (
    RetryPolicy,
    Saga,
    SagaManifest,
    TransactionStateError,
    TransactionStatus,
    saga_tool,
)
from txunwind.sdk import get_active_transaction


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


@pytest.mark.asyncio
async def test_sdk_preserves_non_dict_and_none_return_values() -> None:
    """Non-dict and None return values stay identical inside vs outside sync & async transactions."""

    @dataclass
    class Item:
        code: str

    @saga_tool(tier="read_only")
    def get_count() -> int:
        return 42

    @saga_tool(tier="read_only")
    def list_tags() -> list[str]:
        return ["alpha", "beta"]

    @saga_tool(tier="read_only")
    def noop_sync() -> None:
        return None

    @saga_tool(tier="read_only")
    async def get_item_async() -> Item:
        return Item(code="X1")

    assert get_count() == 42
    assert list_tags() == ["alpha", "beta"]
    assert noop_sync() is None
    assert await get_item_async() == Item(code="X1")

    async with Saga(db_path=":memory:") as saga:
        with saga.transaction() as tx_sync:
            assert get_count() == 42
            assert list_tags() == ["alpha", "beta"]
            assert noop_sync() is None
        assert len(tx_sync.steps) == 3
        assert tx_sync.steps[0].output == {"result": 42}
        assert tx_sync.steps[2].output == {}

        async with saga.atransaction() as tx_async:
            assert await get_item_async() == Item(code="X1")
            assert get_count() == 42
            assert noop_sync() is None
        assert len(tx_async.steps) == 3


def test_sdk_signature_edge_cases_bound_methods_and_callables() -> None:
    """Positional-only, *args, **kwargs, bound methods, callable objects, partials, bare @saga.tool."""

    @saga_tool(tier="read_only")
    def pos_only(x: int, /, y: int = 2) -> int:
        return x + y

    @saga_tool(tier="read_only")
    def var_pos(first: str, *rest: str) -> list[str]:
        return [first, *rest]

    @saga_tool(tier="read_only")
    def var_kw(a: int, **extra: str) -> dict[str, object]:
        return {"a": a, "extra": extra}

    class Mailer:
        def __init__(self, env: str) -> None:
            self.env = env
            self.sent: list[str] = []

        @saga_tool(tier="irreversible")
        def send(self, msg: str) -> dict[str, str]:
            self.sent.append(f"{self.env}:{msg}")
            return {"sent": msg}

    class Adder:
        def __call__(self, a: int, b: int) -> int:
            return a + b

    def mul(a: int, b: int) -> int:
        return a * b

    wrapped_adder = saga_tool(tier="read_only")(Adder())
    wrapped_double = saga_tool(tier="read_only", name="double")(functools.partial(mul, 2))
    mailer = Mailer("PROD")

    with Saga(db_path=":memory:") as saga:

        @saga.tool
        def bare_decorated(v: int) -> int:
            return v * 10

        with saga.transaction() as tx:
            assert pos_only(10, 5) == 15
            assert var_pos("a", "b", "c") == ["a", "b", "c"]
            assert var_kw(1, k="v") == {"a": 1, "extra": {"k": "v"}}
            assert wrapped_adder(3, 4) == 7
            assert wrapped_double(9) == 18
            assert bare_decorated(3) == 30
            receipt = mailer.send("hello")
            assert receipt["status"] == "staged_for_commit"
            assert mailer.sent == []

        assert tx.status == TransactionStatus.COMMITTED
        assert mailer.sent == ["PROD:hello"]
        # Bound `self` is NOT leaked into persisted Outbox args.
        assert tx.outbox[0].args == {"msg": "hello"}


def test_sdk_sync_active_tx_reset_during_rollback_and_commit() -> None:
    """Compensations and Outbox tools calling @saga_tool helpers succeed in sync transactions."""
    state = {"v": 1}

    @saga_tool(tier="read_only")
    def read_state() -> dict[str, int]:
        return {"v": state["v"]}

    def undo_set(old_v: int) -> dict[str, int]:
        _ = read_state()
        state["v"] = old_v
        return {"restored": old_v}

    @saga_tool(tier="reversible", compensate_with=undo_set, arg_mapping={"old_v": "$.input.prev"})
    def set_state(new_v: int, prev: int) -> dict[str, int]:
        state["v"] = new_v
        return {"v": new_v}

    @saga_tool(tier="irreversible")
    def send_final(msg: str) -> dict[str, object]:
        return {"msg": msg, "cur": read_state()}

    manifest = SagaManifest(retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.0, jitter=False))
    with Saga(db_path=":memory:", manifest=manifest) as saga:
        with pytest.raises(RuntimeError, match="boom"), saga.transaction() as tx:
            set_state(new_v=99, prev=1)
            raise RuntimeError("boom")
        assert tx.status == TransactionStatus.ROLLED_BACK
        assert state["v"] == 1
        assert saga.store.list_dlq_items(tx_id=tx.tx_id) == []

        with saga.transaction() as tx2:
            send_final("hi")
        assert tx2.status == TransactionStatus.COMMITTED


@pytest.mark.asyncio
async def test_sdk_async_active_tx_reset_and_cancellation_shield() -> None:
    """Async rollback/commit reset _ACTIVE_TX cleanly and shield rollback against double cancel."""
    state = {"v": 1}

    @saga_tool(tier="read_only")
    async def read_state() -> dict[str, int]:
        return {"v": state["v"]}

    rollback_started = asyncio.Event()

    async def undo_set(old_v: int) -> dict[str, int]:
        rollback_started.set()
        await asyncio.sleep(0.05)
        _ = await read_state()
        state["v"] = old_v
        return {"restored": old_v}

    @saga_tool(tier="reversible", compensate_with=undo_set, arg_mapping={"old_v": "$.input.prev"})
    async def set_state(new_v: int, prev: int) -> dict[str, int]:
        state["v"] = new_v
        return {"v": new_v}

    @saga_tool(tier="irreversible")
    async def send_final(msg: str) -> dict[str, object]:
        return {"msg": msg, "cur": await read_state()}

    manifest = SagaManifest(retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.0, jitter=False))
    async with Saga(db_path=":memory:", manifest=manifest) as saga:
        # 1. Async commit with Outbox tool calling @saga_tool helper
        async with saga.atransaction() as tx_ok:
            await send_final("go")
        assert tx_ok.status == TransactionStatus.COMMITTED

        # 2. Double cancellation during atransaction rollback still finishes ROLLED_BACK
        tx_ids: list[str] = []

        async def worker() -> None:
            async with saga.atransaction() as tx:
                tx_ids.append(tx.tx_id)
                await set_state(new_v=42, prev=1)
                await asyncio.sleep(10)

        task = asyncio.create_task(worker())
        await asyncio.sleep(0.03)
        task.cancel()
        await asyncio.wait_for(rollback_started.wait(), timeout=2.0)
        task.cancel()  # 2nd cancellation while rollback is in-flight
        with pytest.raises(asyncio.CancelledError):
            await task

        assert saga.get_transaction(tx_ids[0]).status == TransactionStatus.ROLLED_BACK
        assert state["v"] == 1


@pytest.mark.asyncio
async def test_sdk_run_sync_preserves_context_for_nested_sync_tool_in_async_loop() -> None:
    """Sync @saga_tool inside async loop preserves _ACTIVE_TX so nested irreversible tools stage."""
    real_sends: list[str] = []

    @saga_tool(tier="irreversible")
    def inner_email(to: str) -> dict[str, str]:
        real_sends.append(to)
        return {"sent": to}

    @saga_tool(tier="read_only")
    def outer_sync_tool(to: str) -> dict[str, str]:
        return inner_email(to)

    async with Saga(db_path=":memory:") as saga:
        with pytest.raises(RuntimeError, match="abort"):
            async with saga.atransaction(dry_run=True) as tx:
                receipt = outer_sync_tool("ceo@acme.test")
                assert receipt["status"] == "staged_for_commit"
                raise RuntimeError("abort")

        assert real_sends == []
        assert len(tx.outbox) == 1
        assert tx.status == TransactionStatus.ROLLED_BACK


@pytest.mark.asyncio
async def test_sdk_nested_transactions_guard_stale_closure_manifest_and_convenience() -> None:
    """Guard nested tx, prevent stale closures & manifest mutation, resolve global string comp, convenience APIs."""
    # 1. Nested transactions rejected by default; allowed with nested="independent"
    async with Saga(db_path=":memory:") as saga:
        with saga.transaction(label="outer") as outer:
            assert get_active_transaction() is outer
            with (
                pytest.raises(TransactionStateError, match="Nested transaction"),
                saga.transaction(),
            ):
                pass
            with saga.transaction(label="inner", nested="independent") as inner:
                assert get_active_transaction() is inner
                assert inner.transaction.metadata["parent_tx_id"] == outer.tx_id
            assert get_active_transaction() is outer
        assert get_active_transaction() is None

        # Async nested guard
        async with saga.atransaction(label="a_outer"):
            with pytest.raises(TransactionStateError, match="Nested transaction"):
                async with saga.atransaction():
                    pass

        # Convenience methods on Saga
        txs = saga.list_transactions()
        assert len(txs) >= 2
        assert saga.get_transaction(outer.tx_id).tx_id == outer.tx_id
        assert saga.diff(outer.tx_id).transaction.tx_id == outer.tx_id

    # 2. Stale closures with same __name__ on one Saga invoke the right closure
    caller_manifest = SagaManifest()
    with Saga(db_path=":memory:", manifest=caller_manifest) as saga:

        def make_fetcher(tag: str) -> object:
            @saga_tool(tier="read_only")
            def fetch() -> str:
                return tag

            return fetch

        f1 = make_fetcher("v1")
        f2 = make_fetcher("v2")
        with saga.transaction():
            assert f1() == "v1"  # type: ignore[operator]
            assert f2() == "v2"  # type: ignore[operator]

    # Caller's SagaManifest was NOT mutated
    assert "fetch" not in caller_manifest.tools

    # 3. Standalone @saga_tool referenced by string compensate_with auto-registers
    undone: list[str] = []

    @saga_tool(tier="read_only")
    def standalone_undo(item_id: str) -> dict[str, str]:
        undone.append(item_id)
        return {"undone": item_id}

    @saga_tool(
        tier="reversible",
        compensate_with="standalone_undo",
        arg_mapping={"item_id": "$.output.id"},
    )
    def standalone_create() -> dict[str, str]:
        return {"id": "item_99"}

    with Saga(
        db_path=":memory:",
        manifest=SagaManifest(retry=RetryPolicy(max_attempts=1, base_delay_seconds=0.0)),
    ) as saga:
        with pytest.raises(RuntimeError, match="fail"), saga.transaction() as tx:
            standalone_create()
            raise RuntimeError("fail")
        assert tx.status == TransactionStatus.ROLLED_BACK
        assert undone == ["item_99"]
        # Ensure standalone_undo stayed referenced until rollback
        assert standalone_undo is not None


def test_top_level_one_line_transaction_and_store_uri() -> None:
    import txunwind

    created: list[str] = []
    deleted: list[str] = []
    sent: list[str] = []

    def undo_doc(doc_id: str) -> dict[str, str]:
        deleted.append(doc_id)
        return {"deleted": doc_id}

    @saga_tool(tier="reversible", compensate_with=undo_doc, arg_mapping={"doc_id": "$.output.id"})
    def create_doc(name: str) -> dict[str, str]:
        created.append(name)
        return {"id": f"doc_{name}"}

    @saga_tool(tier="irreversible")
    def notify(to: str) -> dict[str, bool]:
        sent.append(to)
        return {"sent": True}

    with (
        pytest.raises(RuntimeError, match="step 3 boom"),
        txunwind.transaction(store="sqlite:///:memory:", label="one-line-sync"),
    ):
        create_doc("alpha")
        notify("cfo@acme.test")
        raise RuntimeError("step 3 boom")

    assert created == ["alpha"]
    assert deleted == ["doc_alpha"]
    assert sent == []

    with txunwind.transaction(store="sqlite:///:memory:", label="one-line-commit"):
        create_doc("beta")
        notify("cfo@acme.test")

    assert sent == ["cfo@acme.test"]


@pytest.mark.asyncio
async def test_top_level_one_line_atransaction() -> None:
    import txunwind

    sent: list[str] = []

    @saga_tool(tier="irreversible")
    async def send_async(msg: str) -> dict[str, str]:
        sent.append(msg)
        return {"ok": msg}

    async with txunwind.atransaction(store="sqlite:///:memory:", label="one-line-async"):
        await send_async("hello")

    assert sent == ["hello"]


def test_sugar_decorators_undo_defer_and_read_only() -> None:
    import txunwind

    deleted: list[str] = []
    voided: list[str] = []
    sent: list[str] = []

    def delete_issue(issue_id: str) -> dict[str, str]:
        deleted.append(issue_id)
        return {"deleted": issue_id}

    def void_invoice(invoice_id: str) -> dict[str, str]:
        voided.append(invoice_id)
        return {"voided": invoice_id}

    @txunwind.read_only
    def fetch_customer(cid: str) -> dict[str, str]:
        return {"id": cid, "name": "Acme"}

    @txunwind.undo(delete_issue)
    def create_issue(title: str) -> dict[str, str]:
        return {"id": f"ISS-{title}"}

    @txunwind.undo(void_invoice)
    def create_invoice(amount: int) -> str:
        return f"inv_{amount}"

    @txunwind.defer
    def send_email(to: str, subject: str) -> dict[str, str]:
        sent.append(f"{to}:{subject}")
        return {"sent": "yes"}

    with (
        pytest.raises(RuntimeError, match="step 4 fail"),
        txunwind.transaction(store="sqlite:///:memory:"),
    ):
        assert fetch_customer("c1")["name"] == "Acme"
        assert create_issue("101") == {"id": "ISS-101"}
        assert create_invoice(500) == "inv_500"
        receipt = send_email("cfo@acme.test", "Welcome")
        assert receipt["status"] == "staged_for_commit"
        raise RuntimeError("step 4 fail")

    assert deleted == ["ISS-101"]
    assert voided == ["inv_500"]
    assert sent == []

    with txunwind.transaction(store="sqlite:///:memory:"):
        create_issue("102")
        send_email("cfo@acme.test", "Confirmed")

    assert sent == ["cfo@acme.test:Confirmed"]
