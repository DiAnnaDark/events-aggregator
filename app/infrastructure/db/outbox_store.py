from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums import OutboxStatus
from app.infrastructure.db.models import Outbox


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
            statement = (
                select(Outbox)
                .where(
                    or_(
                        Outbox.status == OutboxStatus.PENDING,
                        and_(
                            Outbox.status == OutboxStatus.PROCESSING,
                            Outbox.locked_until <= func.now(),
                        ),
                    )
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
