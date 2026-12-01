import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, call, patch
from uuid import uuid4

import pytest

from app.application.outbox.worker import OutboxWorker


def test_worker_run_once() -> None:
    async def scenario() -> None:
        store = SimpleNamespace(
            get_pending=AsyncMock(return_value=[object(), object()])
        )

        worker = OutboxWorker(store=store, batch_size=2)

        result = await worker.run_once()

        assert result == 2
        store.get_pending.assert_awaited_once_with(limit=2)

    asyncio.run(scenario())


def test_worker_start_stop_and_polling() -> None:
    async def scenario() -> None:
        polled_twice = asyncio.Event()
        calls = 0

        async def get_pending(*, limit: int) -> list[object]:
            nonlocal calls
            calls += 1

            if calls >= 2:
                polled_twice.set()

            return []

        store = SimpleNamespace(get_pending=get_pending)
        worker = OutboxWorker(
            store=store,
            poll_interval_seconds=0.01,
        )

        worker.start()

        try:
            await asyncio.wait_for(polled_twice.wait(), timeout=2)
        finally:
            await worker.stop()

        assert calls >= 2

    asyncio.run(scenario())


def test_worker_retries_after_error() -> None:
    async def scenario() -> None:
        retried = asyncio.Event()
        calls = 0

        async def get_pending(*, limit: int) -> list[object]:
            nonlocal calls
            calls += 1

            if calls == 1:
                raise RuntimeError("Temporary database error")

            retried.set()
            return []

        store = SimpleNamespace(get_pending=get_pending)
        worker = OutboxWorker(
            store=store,
            poll_interval_seconds=0.01,
        )

        worker.start()

        try:
            await asyncio.wait_for(retried.wait(), timeout=2)
        finally:
            await worker.stop()

        assert calls >= 2

    asyncio.run(scenario())


def test_worker_sends_notification_and_marks_sent() -> None:
    async def scenario() -> None:
        event_id = uuid4()
        ticket_id = str(uuid4())

        event = SimpleNamespace(
            id=event_id,
            claim_token=uuid4(),
            attempt_count=1,
            event_type="ticket_purchased",
            payload={
                "message": "Билет успешно куплен",
                "ticket_id": ticket_id,
            },
        )

        store = SimpleNamespace(
            claim_next=AsyncMock(side_effect=[event, None]),
            record_failure=AsyncMock(return_value=True),
            mark_sent=AsyncMock(return_value=True),
        )
        sender = SimpleNamespace(send=AsyncMock())

        worker = OutboxWorker(
            store=store,
            sender=sender,
            batch_size=1,
        )

        result = await worker.run_once()

        assert result == 1
        store.record_failure.assert_not_awaited()

        sender.send.assert_awaited_once_with(
            message="Билет успешно куплен",
            reference_id=ticket_id,
            idempotency_key=str(event_id),
        )

        store.mark_sent.assert_awaited_once_with(
            event_id,
            claim_token=event.claim_token,
        )

    asyncio.run(scenario())


def test_worker_retries_notification_with_same_key() -> None:
    async def scenario() -> None:
        event_id = uuid4()
        ticket_id = str(uuid4())

        event = SimpleNamespace(
            id=event_id,
            claim_token=uuid4(),
            attempt_count=1,
            event_type="ticket_purchased",
            payload={
                "message": "Билет успешно куплен",
                "ticket_id": ticket_id,
            },
        )

        recovered = SimpleNamespace(
            **(vars(event) | {"claim_token": uuid4(), "attempt_count": 2})
        )

        store = SimpleNamespace(
            claim_next=AsyncMock(
                side_effect=[event, None, recovered, None],
            ),
            record_failure=AsyncMock(return_value=True),
            mark_sent=AsyncMock(return_value=True),
        )

        sender = SimpleNamespace(
            send=AsyncMock(
                side_effect=[
                    RuntimeError("Capashino unavailable"),
                    None,
                ]
            )
        )

        worker = OutboxWorker(store=store, sender=sender)

        await worker.run_once()

        store.mark_sent.assert_not_awaited()

        store.record_failure.assert_awaited_once_with(
            event_id,
            claim_token=event.claim_token,
            error="notification_send_failed",
            retry_delay_seconds=30,
        )

        await worker.run_once()

        assert store.record_failure.await_count == 1

        expected_call = call(
            message="Билет успешно куплен",
            reference_id=ticket_id,
            idempotency_key=str(event_id),
        )

        assert sender.send.await_args_list == [
            expected_call,
            expected_call,
        ]

        store.mark_sent.assert_awaited_once_with(
            event_id,
            claim_token=recovered.claim_token,
        )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"message": "Test notification"},
        {"ticket_id": "ticket-123"},
        {"message": "", "ticket_id": "ticket-123"},
        {"message": "Test notification", "ticket_id": ""},
        {"message": 123, "ticket_id": "ticket-123"},
        {"message": "Test notification", "ticket_id": 123},
        [],
        None,
        "invalid payload",
    ],
)
def test_worker_skips_invalid_payload(
    payload: object,
) -> None:
    async def scenario() -> None:
        event = SimpleNamespace(
            id=uuid4(),
            claim_token=uuid4(),
            attempt_count=1,
            event_type="ticket_purchased",
            payload=payload,
        )

        store = SimpleNamespace(
            claim_next=AsyncMock(side_effect=[event, None]),
            record_failure=AsyncMock(return_value=True),
            mark_sent=AsyncMock(return_value=True),
        )
        sender = SimpleNamespace(send=AsyncMock())

        worker = OutboxWorker(store=store, sender=sender)

        result = await worker.run_once()

        assert result == 1
        sender.send.assert_not_awaited()
        store.mark_sent.assert_not_awaited()

        store.record_failure.assert_awaited_once_with(
            event.id,
            claim_token=event.claim_token,
            error="invalid_payload",
            retry_delay_seconds=None,
        )

    asyncio.run(scenario())


def test_worker_retries_when_mark_sent_fails() -> None:
    async def scenario() -> None:
        event_id = uuid4()
        ticket_id = str(uuid4())

        event = SimpleNamespace(
            id=event_id,
            claim_token=uuid4(),
            attempt_count=1,
            event_type="ticket_purchased",
            payload={
                "message": "Билет успешно куплен",
                "ticket_id": ticket_id,
            },
        )

        recovered = SimpleNamespace(
            **(vars(event) | {"claim_token": uuid4(), "attempt_count": 2})
        )

        store = SimpleNamespace(
            claim_next=AsyncMock(
                side_effect=[event, None, recovered, None],
            ),
            record_failure=AsyncMock(return_value=True),
            mark_sent=AsyncMock(
                side_effect=[
                    RuntimeError("Database unavailable"),
                    True,
                ]
            ),
        )

        sender = SimpleNamespace(send=AsyncMock())

        worker = OutboxWorker(store=store, sender=sender)

        await worker.run_once()

        assert store.mark_sent.await_count == 1
        store.record_failure.assert_not_awaited()

        await worker.run_once()

        store.record_failure.assert_not_awaited()

        expected_call = call(
            message="Билет успешно куплен",
            reference_id=ticket_id,
            idempotency_key=str(event_id),
        )

        assert sender.send.await_args_list == [
            expected_call,
            expected_call,
        ]

        assert store.mark_sent.await_args_list == [
            call(event_id, claim_token=event.claim_token),
            call(event_id, claim_token=recovered.claim_token),
        ]

    asyncio.run(scenario())


def test_worker_skips_unknown_event_and_processes_next() -> None:
    async def scenario() -> None:
        unknown_event = SimpleNamespace(
            id=uuid4(),
            claim_token=uuid4(),
            attempt_count=1,
            event_type="unknown_event",
            payload={},
        )

        valid_event = SimpleNamespace(
            id=uuid4(),
            claim_token=uuid4(),
            attempt_count=1,
            event_type="ticket_purchased",
            payload={
                "message": "Билет успешно куплен",
                "ticket_id": str(uuid4()),
            },
        )

        store = SimpleNamespace(
            claim_next=AsyncMock(side_effect=[unknown_event, valid_event, None]),
            record_failure=AsyncMock(return_value=True),
            mark_sent=AsyncMock(return_value=True),
        )

        sender = SimpleNamespace(send=AsyncMock())
        worker = OutboxWorker(store=store, sender=sender)

        result = await worker.run_once()

        assert result == 2

        store.record_failure.assert_awaited_once_with(
            unknown_event.id,
            claim_token=unknown_event.claim_token,
            error="unknown_event_type",
            retry_delay_seconds=None,
        )

        sender.send.assert_awaited_once_with(
            message=valid_event.payload["message"],
            reference_id=valid_event.payload["ticket_id"],
            idempotency_key=str(valid_event.id),
        )

        store.mark_sent.assert_awaited_once_with(
            valid_event.id,
            claim_token=valid_event.claim_token,
        )

    asyncio.run(scenario())


def test_worker_notification_timeout() -> None:
    async def scenario() -> None:
        event = SimpleNamespace(
            id=uuid4(),
            claim_token=uuid4(),
            attempt_count=1,
            event_type="ticket_purchased",
            payload={
                "message": "Test notification",
                "ticket_id": str(uuid4()),
            },
        )

        cancelled = asyncio.Event()

        async def send(**kwargs: str) -> None:
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        store = SimpleNamespace(
            claim_next=AsyncMock(side_effect=[event, None]),
            record_failure=AsyncMock(return_value=True),
            mark_sent=AsyncMock(return_value=True),
        )

        sender = SimpleNamespace(
            send=AsyncMock(side_effect=send),
        )

        worker = OutboxWorker(
            store=store,
            sender=sender,
        )

        with patch(
            "app.application.outbox.worker.NOTIFICATION_TIMEOUT_SECONDS",
            0,
        ):
            result = await asyncio.wait_for(
                worker.run_once(),
                timeout=2,
            )

        assert result == 1
        assert cancelled.is_set()
        assert sender.send.await_count == 1
        store.mark_sent.assert_not_awaited()

        store.record_failure.assert_awaited_once_with(
            event.id,
            claim_token=event.claim_token,
            error="notification_send_failed",
            retry_delay_seconds=30,
        )

    asyncio.run(scenario())


def test_worker_stop_during_notification() -> None:
    async def scenario() -> None:
        event = SimpleNamespace(
            id=uuid4(),
            claim_token=uuid4(),
            attempt_count=1,
            event_type="ticket_purchased",
            payload={
                "message": "Test notification",
                "ticket_id": str(uuid4()),
            },
        )

        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def send(**kwargs: str) -> None:
            started.set()

            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        store = SimpleNamespace(
            claim_next=AsyncMock(return_value=event),
            record_failure=AsyncMock(return_value=True),
            mark_sent=AsyncMock(return_value=True),
        )

        sender = SimpleNamespace(
            send=AsyncMock(side_effect=send),
        )

        worker = OutboxWorker(
            store=store,
            sender=sender,
        )

        worker.start()

        try:
            await asyncio.wait_for(
                started.wait(),
                timeout=2,
            )
        finally:
            await asyncio.wait_for(
                worker.stop(),
                timeout=2,
            )

        assert cancelled.is_set()
        assert sender.send.await_count == 1
        assert store.claim_next.await_count == 1
        store.mark_sent.assert_not_awaited()
        store.record_failure.assert_not_awaited()

    asyncio.run(scenario())


def test_worker_logs_lost_claim() -> None:
    async def scenario() -> None:
        event = SimpleNamespace(
            id=uuid4(),
            claim_token=uuid4(),
            attempt_count=1,
            event_type="ticket_purchased",
            payload={
                "message": "Test notification",
                "ticket_id": str(uuid4()),
            },
        )

        store = SimpleNamespace(
            claim_next=AsyncMock(side_effect=[event, None]),
            record_failure=AsyncMock(return_value=True),
            mark_sent=AsyncMock(return_value=False),
        )

        sender = SimpleNamespace(send=AsyncMock())

        worker = OutboxWorker(
            store=store,
            sender=sender,
        )

        with patch(
            "app.application.outbox.worker.logger.warning",
        ) as warning:
            result = await worker.run_once()

        assert result == 1
        assert sender.send.await_count == 1

        store.mark_sent.assert_awaited_once_with(
            event.id,
            claim_token=event.claim_token,
        )

        warning.assert_called_once_with(
            "Outbox claim lost for event %s",
            event.id,
        )

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("attempt_count", "expected_delay"),
    [
        (1, 30),
        (4, 240),
        (5, None),
    ],
)
def test_worker_applies_retry_policy(
    attempt_count: int,
    expected_delay: int | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        event = SimpleNamespace(
            id=uuid4(),
            claim_token=uuid4(),
            event_type="ticket_purchased",
            attempt_count=attempt_count,
            payload={
                "message": "Test notification",
                "ticket_id": str(uuid4()),
            },
        )

        store = SimpleNamespace(
            claim_next=AsyncMock(side_effect=[event, None]),
            mark_sent=AsyncMock(return_value=True),
            record_failure=AsyncMock(return_value=True),
        )

        sender = SimpleNamespace(
            send=AsyncMock(
                side_effect=RuntimeError(
                    "Sensitive exception details",
                ),
            ),
        )

        worker = OutboxWorker(
            store=store,
            sender=sender,
        )

        result = await worker.run_once()

        assert result == 1

        sender.send.assert_awaited_once_with(
            message=event.payload["message"],
            reference_id=event.payload["ticket_id"],
            idempotency_key=str(event.id),
        )

        store.mark_sent.assert_not_awaited()

        store.record_failure.assert_awaited_once_with(
            event.id,
            claim_token=event.claim_token,
            error="notification_send_failed",
            retry_delay_seconds=expected_delay,
        )

    asyncio.run(scenario())

    assert "Outbox notification failed for event" in caplog.text
    assert "Sensitive exception details" not in caplog.text


def test_worker_safe_logging_when_record_failure_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        event = SimpleNamespace(
            id=uuid4(),
            claim_token=uuid4(),
            event_type="ticket_purchased",
            attempt_count=1,
            payload={
                "message": "Test notification",
                "ticket_id": str(uuid4()),
            },
        )

        store = SimpleNamespace(
            claim_next=AsyncMock(side_effect=[event, None]),
            mark_sent=AsyncMock(return_value=True),
            record_failure=AsyncMock(
                side_effect=RuntimeError("Database unavailable"),
            ),
        )

        sender = SimpleNamespace(
            send=AsyncMock(
                side_effect=RuntimeError(
                    "Sensitive sender exception details",
                ),
            ),
        )

        worker = OutboxWorker(
            store=store,
            sender=sender,
        )

        assert await worker.run_once() == 1

        sender.send.assert_awaited_once()
        store.mark_sent.assert_not_awaited()

        store.record_failure.assert_awaited_once_with(
            event.id,
            claim_token=event.claim_token,
            error="notification_send_failed",
            retry_delay_seconds=30,
        )

    asyncio.run(scenario())

    assert "Database unavailable" in caplog.text
    assert "Sensitive sender exception details" not in caplog.text
