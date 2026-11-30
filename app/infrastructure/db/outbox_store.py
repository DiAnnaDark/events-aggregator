from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.application.outbox.retry_policy import MAX_ATTEMPTS
from app.core.enums import OutboxStatus
from app.infrastructure.db.models import Outbox

EXHAUSTED_RECOVERY_BATCH_SIZE = 100


class PostgresOutboxStore:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self._session_factory = session_factory

    async def get_pending(self, limit: int = 100) -> list[Outbox]:
        async with self._session_factory() as session:
            statement = (
                select(Outbox)
                .where(Outbox.status == OutboxStatus.PENDING)
                .order_by(Outbox.created_at, Outbox.id)
                .limit(limit)
            )

            result = await session.scalars(statement)
            return list(result.all())

    async def claim_next(
        self,
        *,
        lease_seconds: int,
    ) -> Outbox | None:
        if lease_seconds <= 0:
            raise ValueError("Lease duration must be positive")

        async with self._session_factory.begin() as session:
            eligible = or_(
                and_(
                    Outbox.status == OutboxStatus.PENDING,
                    or_(
                        Outbox.next_attempt_at.is_(None),
                        Outbox.next_attempt_at <= func.now(),
                    ),
                ),
                and_(
                    Outbox.status == OutboxStatus.PROCESSING,
                    Outbox.locked_until <= func.now(),
                ),
            )

            exhausted_ids = (
                select(Outbox.id)
                .where(
                    eligible,
                    Outbox.attempt_count >= MAX_ATTEMPTS,
                )
                .order_by(Outbox.created_at, Outbox.id)
                .limit(EXHAUSTED_RECOVERY_BATCH_SIZE)
                .with_for_update(
                    of=Outbox,
                    skip_locked=True,
                )
            )

            await session.execute(
                update(Outbox)
                .where(Outbox.id.in_(exhausted_ids))
                .values(
                    status=OutboxStatus.FAILED,
                    last_error="retry_limit_exhausted",
                    next_attempt_at=None,
                    claim_token=None,
                    locked_until=None,
                )
                .execution_options(synchronize_session=False)
            )

            statement = (
                select(Outbox)
                .where(
                    eligible,
                    Outbox.attempt_count < MAX_ATTEMPTS,
                )
                .order_by(Outbox.created_at, Outbox.id)
                .limit(1)
                .with_for_update(
                    of=Outbox,
                    skip_locked=True,
                )
            )

            event = await session.scalar(statement)

            if event is None:
                return None

            now = await session.scalar(select(func.clock_timestamp()))

            event.status = OutboxStatus.PROCESSING
            event.attempt_count += 1
            event.next_attempt_at = None
            event.claim_token = uuid4()
            event.locked_until = now + timedelta(
                seconds=lease_seconds,
            )

            await session.flush()

            return event

    async def mark_sent(
        self,
        event_id: UUID,
        *,
        claim_token: UUID,
    ) -> bool:
        async with self._session_factory.begin() as session:
            statement = (
                update(Outbox)
                .where(
                    Outbox.id == event_id,
                    Outbox.status == OutboxStatus.PROCESSING,
                    Outbox.claim_token == claim_token,
                    Outbox.locked_until > func.clock_timestamp(),
                )
                .values(
                    status=OutboxStatus.SENT,
                    claim_token=None,
                    locked_until=None,
                )
                .returning(Outbox.id)
            )

            result = await session.execute(statement)

            return result.scalar_one_or_none() is not None

    async def record_failure(
        self,
        event_id: UUID,
        *,
        claim_token: UUID,
        error: str,
        retry_delay_seconds: int | None,
    ) -> bool:
        if not error.strip():
            raise ValueError("Failure reason must not be empty")

        if retry_delay_seconds is not None and retry_delay_seconds <= 0:
            raise ValueError("Retry delay must be positive")

        status = (
            OutboxStatus.FAILED if retry_delay_seconds is None else OutboxStatus.PENDING
        )

        next_attempt_at = (
            None
            if retry_delay_seconds is None
            else func.clock_timestamp() + timedelta(seconds=retry_delay_seconds)
        )

        async with self._session_factory.begin() as session:
            statement = (
                update(Outbox)
                .where(
                    Outbox.id == event_id,
                    Outbox.status == OutboxStatus.PROCESSING,
                    Outbox.claim_token == claim_token,
                    Outbox.locked_until > func.clock_timestamp(),
                )
                .values(
                    status=status,
                    next_attempt_at=next_attempt_at,
                    last_error=error,
                    claim_token=None,
                    locked_until=None,
                )
                .returning(Outbox.id)
            )

            result = await session.execute(statement)

            return result.scalar_one_or_none() is not None
