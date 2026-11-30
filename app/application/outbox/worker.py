import asyncio
import logging
from collections.abc import Sequence
from contextlib import suppress
from typing import Protocol
from uuid import UUID

from app.application.outbox.retry_policy import (
    MAX_ATTEMPTS,
    retry_delay_seconds,
)
from app.core.enums import OutboxEventType

logger = logging.getLogger(__name__)

CLAIM_LEASE_SECONDS = 60
NOTIFICATION_TIMEOUT_SECONDS = 30.0


class OutboxEvent(Protocol):
    id: UUID
    event_type: OutboxEventType | str
    payload: dict[str, object]
    claim_token: UUID | None
    attempt_count: int


class PendingOutboxStore(Protocol):
    async def get_pending(
        self,
        limit: int = 100,
    ) -> Sequence[OutboxEvent]: ...

    async def claim_next(
        self,
        *,
        lease_seconds: int,
    ) -> OutboxEvent | None: ...

    async def mark_sent(
        self,
        event_id: UUID,
        *,
        claim_token: UUID,
    ) -> bool: ...

    async def record_failure(
        self,
        event_id: UUID,
        *,
        claim_token: UUID,
        error: str,
        retry_delay_seconds: int | None,
    ) -> bool: ...


class NotificationSender(Protocol):
    async def send(
        self,
        *,
        message: str,
        reference_id: str,
        idempotency_key: str,
    ) -> None: ...


class OutboxWorker:
    def __init__(
        self,
        *,
        store: PendingOutboxStore,
        sender: NotificationSender | None = None,
        poll_interval_seconds: float = 30.0,
        batch_size: int = 100,
    ) -> None:
        if poll_interval_seconds <= 0:
            raise ValueError("Poll interval must be positive")

        if batch_size <= 0:
            raise ValueError("Batch size must be positive")

        self._store = store
        self._sender = sender
        self._poll_interval_seconds = poll_interval_seconds
        self._batch_size = batch_size
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return

        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        task = self._task

        if task is None:
            return

        task.cancel()

        with suppress(asyncio.CancelledError):
            await task

        self._task = None

    async def run_once(self) -> int:
        if self._sender is None:
            pending = await self._store.get_pending(
                limit=self._batch_size,
            )
            return len(pending)

        processed = 0

        for _ in range(self._batch_size):
            event = await self._store.claim_next(
                lease_seconds=CLAIM_LEASE_SECONDS,
            )

            if event is None:
                break

            processed += 1

            try:
                claim_token = event.claim_token

                if claim_token is None:
                    raise RuntimeError("Claimed outbox event has no claim token")

                if event.event_type != OutboxEventType.TICKET_PURCHASED:
                    logger.error(
                        "Unsupported outbox event type for event %s",
                        event.id,
                    )

                    recorded = await self._store.record_failure(
                        event.id,
                        claim_token=claim_token,
                        error="unknown_event_type",
                        retry_delay_seconds=None,
                    )

                    if not recorded:
                        logger.warning(
                            "Outbox claim lost for event %s",
                            event.id,
                        )

                    continue

                payload = event.payload

                message = payload.get("message") if isinstance(payload, dict) else None
                ticket_id = (
                    payload.get("ticket_id") if isinstance(payload, dict) else None
                )

                if (
                    not isinstance(message, str)
                    or not message.strip()
                    or not isinstance(ticket_id, str)
                    or not ticket_id.strip()
                ):
                    logger.error(
                        "Invalid outbox payload for event %s",
                        event.id,
                    )

                    recorded = await self._store.record_failure(
                        event.id,
                        claim_token=claim_token,
                        error="invalid_payload",
                        retry_delay_seconds=None,
                    )

                    if not recorded:
                        logger.warning(
                            "Outbox claim lost for event %s",
                            event.id,
                        )

                    continue

                send_failed = False

                try:
                    async with asyncio.timeout(
                        NOTIFICATION_TIMEOUT_SECONDS,
                    ):
                        await self._sender.send(
                            message=message,
                            reference_id=ticket_id,
                            idempotency_key=str(event.id),
                        )
                except asyncio.CancelledError:
                    raise
                # Isolate sender failures and apply bounded retries.
                except Exception:  # noqa: BLE001
                    send_failed = True

                if send_failed:
                    delay = (
                        None
                        if event.attempt_count >= MAX_ATTEMPTS
                        else retry_delay_seconds(event.attempt_count)
                    )

                    logger.error(
                        "Outbox notification failed for event %s",
                        event.id,
                    )

                    recorded = await self._store.record_failure(
                        event.id,
                        claim_token=claim_token,
                        error="notification_send_failed",
                        retry_delay_seconds=delay,
                    )

                    if not recorded:
                        logger.warning(
                            "Outbox claim lost for event %s",
                            event.id,
                        )

                    continue

                marked = await self._store.mark_sent(
                    event.id,
                    claim_token=claim_token,
                )

                if not marked:
                    logger.warning(
                        "Outbox claim lost for event %s",
                        event.id,
                    )

            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Outbox notification failed for event %s",
                    event.id,
                )

        return processed

    async def _run(self) -> None:
        while True:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Outbox worker poll failed")

            await asyncio.sleep(self._poll_interval_seconds)
