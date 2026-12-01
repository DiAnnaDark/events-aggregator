import asyncio
import os
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import event, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.schema import CreateSchema, DropSchema

from app.api.tickets import get_ticket_cancellation_service
from app.application.outbox.worker import OutboxWorker
from app.application.tickets.cancellation_service import TicketCancellationService
from app.application.tickets.registration_service import TicketRegistrationService
from app.application.tickets.schemas import TicketCreate
from app.core.enums import (
    EventStatus,
    OperationStatus,
    OperationType,
    OutboxEventType,
    OutboxStatus,
    SyncStatus,
    TicketStatus,
)
from app.infrastructure.db.base import Base
from app.infrastructure.db.models import (
    Event,
    Outbox,
    Place,
    SyncState,
    Ticket,
    TicketOperation,
)
from app.infrastructure.db.outbox_store import PostgresOutboxStore
from app.infrastructure.db.sync_state_repository import (
    PostgresSyncStateRepository,
)
from app.infrastructure.db.ticket_repository import TicketStateConflict
from app.infrastructure.db.ticket_store import PostgresTicketStore
from app.main import create_app

TEST_DATABASE_URL = os.environ.get("EVENTS_AGGREGATOR_TEST_DATABASE_URL")

pytestmark = pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="Isolated PostgreSQL test database is not configured",
)


def get_safe_test_url() -> str:
    if not TEST_DATABASE_URL:
        raise RuntimeError("Test database URL is required")

    url = make_url(TEST_DATABASE_URL)

    if (
        url.drivername != "postgresql+asyncpg"
        or url.host not in ("127.0.0.1", "localhost")
        or url.port != 55433
        or url.database != "events_aggregator_test"
    ):
        raise RuntimeError("Refusing to use a non-isolated test database")

    return TEST_DATABASE_URL


async def prepare_database() -> tuple[
    AsyncEngine,
    async_sessionmaker[AsyncSession],
    UUID,
]:
    engine = create_async_engine(get_safe_test_url())

    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)

    session_factory = async_sessionmaker(
        engine,
        expire_on_commit=False,
    )

    now = datetime.now(UTC)

    place_id = uuid4()
    event_id = uuid4()

    async with session_factory.begin() as session:
        session.add(
            Place(
                id=place_id,
                name="Integration Test Place",
                city="Test City",
                address="Test Street",
                seats_pattern="A1-100",
                created_at=now,
                changed_at=now,
            )
        )

        await session.flush()

        session.add(
            Event(
                id=event_id,
                place_id=place_id,
                name="Integration Test Event",
                event_time=now + timedelta(days=7),
                registration_deadline=now + timedelta(days=6),
                status="published",
                number_of_visitors=0,
                changed_at=now,
                created_at=now,
                status_changed_at=now,
            )
        )

    return engine, session_factory, event_id


async def try_reserve(
    store: PostgresTicketStore,
    *,
    event_id: UUID,
    seat: str = "A15",
) -> tuple[bool, UUID, UUID]:
    registration_id = uuid4()
    operation_id = uuid4()

    request = TicketCreate(
        event_id=event_id,
        first_name="Anna",
        last_name="Test",
        email="anna@example.com",
        seat=seat,
    )

    reserved = await store.reserve_registration(
        registration_id=registration_id,
        operation_id=operation_id,
        request=request,
        request_fingerprint="integration-test",
        now=datetime.now(UTC),
    )

    return reserved, registration_id, operation_id


def test_postgres_successful_registration() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, registration_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            started = await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert started is True

            provider_ticket_id = uuid4()

            confirmed = await store.finish_registration_success(
                registration_id=registration_id,
                operation_id=operation_id,
                provider_ticket_id=provider_ticket_id,
                now=datetime.now(UTC),
            )

            assert confirmed is True

            async with factory() as session:
                ticket = await session.get(Ticket, registration_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None

                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert ticket.provider_ticket_id == provider_ticket_id
                assert operation.operation_type is OperationType.REGISTER
                assert operation.status == "success"
                assert operation.status is OperationStatus.SUCCESS

                outbox_events = (
                    await session.scalars(
                        select(Outbox).where(
                            Outbox.payload["ticket_id"].astext == str(registration_id)
                        )
                    )
                ).all()

                assert len(outbox_events) == 1

                outbox_event = outbox_events[0]

                assert outbox_event.event_type == "ticket_purchased"
                assert outbox_event.event_type is OutboxEventType.TICKET_PURCHASED
                assert outbox_event.status == "pending"
                assert "Integration Test Event" in outbox_event.payload["message"]

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_failure_rolls_back_registration() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, registration_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            assert await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            def invalidate_outbox_status(
                _mapper: object,
                _connection: object,
                target: Outbox,
            ) -> None:
                if target.payload["ticket_id"] == str(registration_id):
                    target.status = "invalid"

            event.listen(Outbox, "before_insert", invalidate_outbox_status)

            try:
                with pytest.raises(IntegrityError):
                    await store.finish_registration_success(
                        registration_id=registration_id,
                        operation_id=operation_id,
                        provider_ticket_id=uuid4(),
                        now=datetime.now(UTC),
                    )
            finally:
                event.remove(
                    Outbox,
                    "before_insert",
                    invalidate_outbox_status,
                )

            async with factory() as session:
                ticket = await session.get(Ticket, registration_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None

                assert ticket.status == "pending"
                assert ticket.status is TicketStatus.PENDING
                assert ticket.provider_ticket_id is None
                assert operation.status == "in_flight"
                assert operation.status is OperationStatus.IN_FLIGHT

                outbox_count = await session.scalar(
                    select(func.count())
                    .select_from(Outbox)
                    .where(Outbox.payload["ticket_id"].astext == str(registration_id))
                )

                assert outbox_count == 0

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_concurrent_seat_reservation() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            first, second = await asyncio.wait_for(
                asyncio.gather(
                    try_reserve(store, event_id=event_id),
                    try_reserve(store, event_id=event_id),
                ),
                timeout=15.0,
            )

            assert sorted([first[0], second[0]]) == [False, True]

            async with factory() as session:
                count = await session.scalar(
                    select(func.count())
                    .select_from(TicketOperation)
                    .where(TicketOperation.registration_id.in_([first[1], second[1]]))
                )

                assert count == 1

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_failed_registration_releases_seat() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, registration_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            assert await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert await store.record_registration_error(
                registration_id=registration_id,
                operation_id=operation_id,
                outcome="failed",
                provider_http_status=400,
                error_code="provider_rejected",
                now=datetime.now(UTC),
            )

            second, _, _ = await try_reserve(
                store,
                event_id=event_id,
            )

            assert second is True

            async with factory() as session:
                ticket = await session.get(Ticket, registration_id)

                assert ticket is not None
                assert ticket.status == "failed"
                assert ticket.status is TicketStatus.FAILED

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_unknown_registration_keeps_seat() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, registration_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            assert await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert await store.record_registration_error(
                registration_id=registration_id,
                operation_id=operation_id,
                outcome="unknown",
                provider_http_status=500,
                error_code="provider_error",
                now=datetime.now(UTC),
            )

            second, _, _ = await try_reserve(
                store,
                event_id=event_id,
            )

            assert second is False

            async with factory() as session:
                ticket = await session.get(Ticket, registration_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None

                assert ticket.status == "uncertain"
                assert ticket.status is TicketStatus.UNCERTAIN
                assert operation.status == "unknown"
                assert operation.status is OperationStatus.UNKNOWN

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_transaction_rolls_back_on_conflict() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, registration_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            assert await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            async with factory.begin() as session:
                await session.execute(
                    update(Ticket)
                    .where(Ticket.id == registration_id)
                    .values(
                        status="cancelled",
                        updated_at=datetime.now(UTC),
                    )
                )

            with pytest.raises(TicketStateConflict):
                await store.finish_registration_success(
                    registration_id=registration_id,
                    operation_id=operation_id,
                    provider_ticket_id=uuid4(),
                    now=datetime.now(UTC),
                )

            async with factory() as session:
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert operation is not None

                # The first UPDATE must have been rolled back.
                assert operation.status == "in_flight"
                assert operation.status is OperationStatus.IN_FLIGHT

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_stale_prepared_releases_seat() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, registration_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            now = datetime.now(UTC)
            old_time = now - timedelta(hours=2)

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(updated_at=old_time)
                )

            expired = await store.expire_prepared_registration(
                operation_id=operation_id,
                stale_before=now - timedelta(minutes=30),
                now=now,
            )

            assert expired is True

            async with factory() as session:
                ticket = await session.get(Ticket, registration_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None

                assert ticket.status == "failed"
                assert ticket.status is TicketStatus.FAILED
                assert operation.status == "failed"
                assert operation.status is OperationStatus.FAILED
                assert operation.error_code == "stale_prepared"

            second, _, _ = await try_reserve(
                store,
                event_id=event_id,
            )

            assert second is True

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_in_flight_cannot_be_expired() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, registration_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            now = datetime.now(UTC)
            old_time = now - timedelta(hours=2)

            started = await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=old_time,
            )

            assert started is True

            expired = await store.expire_prepared_registration(
                operation_id=operation_id,
                stale_before=now - timedelta(minutes=30),
                now=now,
            )

            assert expired is False

            second, _, _ = await try_reserve(
                store,
                event_id=event_id,
            )

            assert second is False

            async with factory() as session:
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert operation is not None
                assert operation.status == "in_flight"
                assert operation.status is OperationStatus.IN_FLIGHT

        finally:
            await engine.dispose()

    asyncio.run(scenario())


async def create_active_ticket(
    store: PostgresTicketStore,
    event_id: UUID,
) -> UUID:
    reserved, ticket_id, registration_operation_id = await try_reserve(
        store,
        event_id=event_id,
    )

    assert reserved is True

    assert await store.mark_registration_in_flight(
        registration_id=ticket_id,
        operation_id=registration_operation_id,
        now=datetime.now(UTC),
    )

    assert await store.finish_registration_success(
        registration_id=ticket_id,
        operation_id=registration_operation_id,
        provider_ticket_id=uuid4(),
        now=datetime.now(UTC),
    )

    return ticket_id


def test_postgres_prepare_cancellation() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()

            prepared = await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="test-cancellation",
                now=datetime.now(UTC),
            )

            assert prepared is True

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None

                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert ticket.provider_ticket_id is not None

                assert operation.registration_id == ticket_id
                assert operation.operation_type == "cancel"
                assert operation.operation_type is OperationType.CANCEL
                assert operation.status == "prepared"
                assert operation.status is OperationStatus.PREPARED

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_concurrent_cancellation() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)

            async def attempt() -> bool:
                return await store.prepare_cancellation(
                    ticket_id=ticket_id,
                    operation_id=uuid4(),
                    request_fingerprint="test-cancellation",
                    now=datetime.now(UTC),
                )

            first, second = await asyncio.wait_for(
                asyncio.gather(attempt(), attempt()),
                timeout=15.0,
            )

            assert sorted((first, second)) == [False, True]

            async with factory() as session:
                count = await session.scalar(
                    select(func.count())
                    .select_from(TicketOperation)
                    .where(
                        TicketOperation.registration_id == ticket_id,
                        TicketOperation.operation_type == "cancel",
                    )
                )

                assert count == 1

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_pending_ticket_cannot_be_cancelled() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, ticket_id, _ = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            prepared = await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=uuid4(),
                request_fingerprint="test-cancellation",
                now=datetime.now(UTC),
            )

            assert prepared is False

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)

                assert ticket is not None
                assert ticket.status == "pending"
                assert ticket.status is TicketStatus.PENDING

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_past_event_cannot_be_cancelled() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)

            async with factory.begin() as session:
                await session.execute(
                    update(Event)
                    .where(Event.id == event_id)
                    .values(
                        event_time=datetime.now(UTC) - timedelta(days=1),
                    )
                )

            prepared = await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=uuid4(),
                request_fingerprint="test-cancellation",
                now=datetime.now(UTC),
            )

            assert prepared is False

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_cancellation_state_transitions() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()
            now = datetime.now(UTC)

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="test-cancellation",
                now=now,
            )

            assert await store.mark_cancellation_in_flight(
                ticket_id=ticket_id,
                operation_id=operation_id,
                now=now,
            )

            assert await store.finish_cancellation_success(
                ticket_id=ticket_id,
                operation_id=operation_id,
                now=now,
            )

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None

                assert ticket.status == "cancelled"
                assert ticket.status is TicketStatus.CANCELLED
                assert ticket.cancelled_at is not None
                assert operation.status == "success"
                assert operation.status is OperationStatus.SUCCESS
                assert operation.provider_http_status == 200
                assert operation.finished_at is not None

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_cancellation_cannot_finish_before_start() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="test-cancellation",
                now=datetime.now(UTC),
            )

            confirmed = await store.finish_cancellation_success(
                ticket_id=ticket_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert confirmed is False

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert operation.status == "prepared"
                assert operation.status is OperationStatus.PREPARED

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_concurrent_cancellation_start() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="test-cancellation",
                now=datetime.now(UTC),
            )

            first, second = await asyncio.wait_for(
                asyncio.gather(
                    store.mark_cancellation_in_flight(
                        ticket_id=ticket_id,
                        operation_id=operation_id,
                        now=datetime.now(UTC),
                    ),
                    store.mark_cancellation_in_flight(
                        ticket_id=ticket_id,
                        operation_id=operation_id,
                        now=datetime.now(UTC),
                    ),
                ),
                timeout=15.0,
            )

            assert sorted([first, second]) == [False, True]

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_cancellation_start_checks_event_time() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="test-cancellation",
                now=datetime.now(UTC),
            )

            async with factory.begin() as session:
                await session.execute(
                    update(Event)
                    .where(Event.id == event_id)
                    .values(
                        event_time=datetime.now(UTC) - timedelta(days=1),
                    )
                )

            started = await store.mark_cancellation_in_flight(
                ticket_id=ticket_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert started is False

            async with factory() as session:
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert operation.status == "prepared"
                assert operation.status is OperationStatus.PREPARED

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_cancellation_confirmation_rolls_back() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="test-cancellation",
                now=datetime.now(UTC),
            )

            assert await store.mark_cancellation_in_flight(
                ticket_id=ticket_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            # Simulate an unexpected ticket state change.
            async with factory.begin() as session:
                await session.execute(
                    update(Ticket)
                    .where(Ticket.id == ticket_id)
                    .values(
                        status="uncertain",
                        updated_at=datetime.now(UTC),
                    )
                )

            with pytest.raises(TicketStateConflict):
                await store.finish_cancellation_success(
                    ticket_id=ticket_id,
                    operation_id=operation_id,
                    now=datetime.now(UTC),
                )

            async with factory() as session:
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert operation.status == "in_flight"
                assert operation.status is OperationStatus.IN_FLIGHT

        finally:
            await engine.dispose()

    asyncio.run(scenario())


async def create_started_cancellation(
    store: PostgresTicketStore,
    event_id: UUID,
) -> tuple[UUID, UUID]:
    ticket_id = await create_active_ticket(store, event_id)
    operation_id = uuid4()

    assert await store.prepare_cancellation(
        ticket_id=ticket_id,
        operation_id=operation_id,
        request_fingerprint="test-cancellation",
        now=datetime.now(UTC),
    )

    assert await store.mark_cancellation_in_flight(
        ticket_id=ticket_id,
        operation_id=operation_id,
        now=datetime.now(UTC),
    )

    return ticket_id, operation_id


async def create_started_cancellation_for_errors(
    store: PostgresTicketStore,
    event_id: UUID,
) -> tuple[UUID, UUID]:
    ticket_id = await create_active_ticket(store, event_id)
    operation_id = uuid4()

    assert await store.prepare_cancellation(
        ticket_id=ticket_id,
        operation_id=operation_id,
        request_fingerprint="test-cancellation",
        now=datetime.now(UTC),
    )

    assert await store.mark_cancellation_in_flight(
        ticket_id=ticket_id,
        operation_id=operation_id,
        now=datetime.now(UTC),
    )

    return ticket_id, operation_id


def test_postgres_cancellation_failure_keeps_ticket_active() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            ticket_id, operation_id = await create_started_cancellation_for_errors(
                store,
                event_id,
            )

            recorded = await store.record_cancellation_error(
                ticket_id=ticket_id,
                operation_id=operation_id,
                outcome="failed",
                provider_http_status=400,
                error_code="provider_rejected",
                now=datetime.now(UTC),
            )

            assert recorded is True

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None
                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert operation.status == "failed"
                assert operation.status is OperationStatus.FAILED

            retry = await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=uuid4(),
                request_fingerprint="retry-cancellation",
                now=datetime.now(UTC),
            )

            assert retry is True

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_unknown_cancellation_blocks_retry() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            ticket_id, operation_id = await create_started_cancellation_for_errors(
                store,
                event_id,
            )

            recorded = await store.record_cancellation_error(
                ticket_id=ticket_id,
                operation_id=operation_id,
                outcome="unknown",
                provider_http_status=500,
                error_code="provider_error",
                now=datetime.now(UTC),
            )

            assert recorded is True

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None
                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert operation.status == "unknown"
                assert operation.status is OperationStatus.UNKNOWN

            retry = await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=uuid4(),
                request_fingerprint="retry-cancellation",
                now=datetime.now(UTC),
            )

            assert retry is False

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_cancellation_error_requires_in_flight() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="test-cancellation",
                now=datetime.now(UTC),
            )

            recorded = await store.record_cancellation_error(
                ticket_id=ticket_id,
                operation_id=operation_id,
                outcome="failed",
                provider_http_status=400,
                error_code="provider_rejected",
                now=datetime.now(UTC),
            )

            assert recorded is False

            async with factory() as session:
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert operation is not None
                assert operation.status == "prepared"
                assert operation.status is OperationStatus.PREPARED

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_aborted_prepared_cancellation_allows_retry() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="first-attempt",
                now=datetime.now(UTC),
            )

            aborted = await store.abort_prepared_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert aborted is True

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None
                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert operation.status == "failed"
                assert operation.status is OperationStatus.FAILED
                assert operation.error_code == "cancellation_not_started"

            retry = await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=uuid4(),
                request_fingerprint="second-attempt",
                now=datetime.now(UTC),
            )

            assert retry is True

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_in_flight_cancellation_cannot_be_aborted() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="first-attempt",
                now=datetime.now(UTC),
            )

            assert await store.mark_cancellation_in_flight(
                ticket_id=ticket_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            aborted = await store.abort_prepared_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert aborted is False

            retry = await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=uuid4(),
                request_fingerprint="second-attempt",
                now=datetime.now(UTC),
            )

            assert retry is False

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket is not None
                assert operation is not None
                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert operation.status == "in_flight"
                assert operation.status is OperationStatus.IN_FLIGHT

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_http_cancellation_with_real_postgres() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)

            ticket_before = await store.get_ticket_for_cancellation(
                ticket_id=ticket_id,
            )

            assert ticket_before is not None
            assert ticket_before.provider_ticket_id is not None

            provider = SimpleNamespace(
                unregister=AsyncMock(),
            )

            seats = SimpleNamespace(
                invalidate=AsyncMock(),
            )

            service = TicketCancellationService(
                store=store,
                provider=provider,
                seats=seats,
            )

            application = create_app(enable_sync=False)

            application.dependency_overrides[get_ticket_cancellation_service] = lambda: (
                service
            )

            transport = httpx.ASGITransport(app=application)

            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://test",
            ) as client:
                response = await client.delete(f"/api/tickets/{ticket_id}")

                assert response.status_code == 200
                assert response.json() == {"success": True}

                # A repeated request must not call the provider again.
                repeated = await client.delete(f"/api/tickets/{ticket_id}")

                assert repeated.status_code == 200
                assert repeated.json() == {"success": True}

            provider.unregister.assert_awaited_once_with(
                event_id=event_id,
                ticket_id=ticket_before.provider_ticket_id,
            )

            seats.invalidate.assert_awaited_once_with(event_id)

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)

                operation_count = await session.scalar(
                    select(func.count())
                    .select_from(TicketOperation)
                    .where(
                        TicketOperation.registration_id == ticket_id,
                        TicketOperation.operation_type == "cancel",
                    )
                )

                assert ticket is not None
                assert ticket.status == "cancelled"
                assert ticket.status is TicketStatus.CANCELLED
                assert ticket.cancelled_at is not None
                assert operation_count == 1

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_cleanup_releases_stale_prepared_registration() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            reserved, ticket_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )
            assert reserved is True

            now = datetime.now(UTC)

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(updated_at=now - timedelta(days=365))
                )

            expired = await store.expire_stale_prepared_operations(
                stale_before=now - timedelta(minutes=30),
                now=now,
                limit=1,
            )

            assert expired == 1

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket.status == "failed"
                assert ticket.status is TicketStatus.FAILED
                assert operation.status == "failed"
                assert operation.status is OperationStatus.FAILED
                assert operation.error_code == "stale_prepared"

            reserved_again, _, _ = await try_reserve(
                store,
                event_id=event_id,
            )
            assert reserved_again is True

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_cleanup_closes_stale_prepared_cancellation() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            ticket_id = await create_active_ticket(store, event_id)
            operation_id = uuid4()
            now = datetime.now(UTC)

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=operation_id,
                request_fingerprint="cleanup-test",
                now=now,
            )

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(updated_at=now - timedelta(days=365))
                )

            expired = await store.expire_stale_prepared_operations(
                stale_before=now - timedelta(minutes=30),
                now=now,
                limit=1,
            )

            assert expired == 1

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert operation.status == "failed"
                assert operation.status is OperationStatus.FAILED
                assert operation.error_code == "stale_prepared"

            assert await store.prepare_cancellation(
                ticket_id=ticket_id,
                operation_id=uuid4(),
                request_fingerprint="second-attempt",
                now=datetime.now(UTC),
            )

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_cleanup_does_not_touch_in_flight() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            ticket_id, operation_id = await create_started_cancellation_for_errors(
                store,
                event_id,
            )

            now = datetime.now(UTC)

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(updated_at=now - timedelta(days=365))
                )

            await store.expire_stale_prepared_operations(
                stale_before=now - timedelta(minutes=30),
                now=now,
            )

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert operation.status == "in_flight"
                assert operation.status is OperationStatus.IN_FLIGHT

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_cleanup_does_not_touch_unknown() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            ticket_id, operation_id = await create_started_cancellation_for_errors(
                store,
                event_id,
            )

            now = datetime.now(UTC)

            assert await store.record_cancellation_error(
                ticket_id=ticket_id,
                operation_id=operation_id,
                outcome="unknown",
                provider_http_status=500,
                error_code="provider_error",
                now=now,
            )

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(updated_at=now - timedelta(days=365))
                )

            await store.expire_stale_prepared_operations(
                stale_before=now - timedelta(minutes=30),
                now=now,
            )

            async with factory() as session:
                ticket = await session.get(Ticket, ticket_id)
                operation = await session.get(
                    TicketOperation,
                    operation_id,
                )

                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert operation.status == "unknown"
                assert operation.status is OperationStatus.UNKNOWN

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_get_pending() -> None:
    async def scenario() -> None:
        engine, factory, _ = await prepare_database()

        try:
            now = datetime.now(UTC)

            first_id = uuid4()
            second_id = uuid4()
            sent_id = uuid4()

            async with factory.begin() as session:
                session.add_all(
                    [
                        Outbox(
                            id=first_id,
                            event_type="ticket_purchased",
                            payload={"message": "First notification"},
                            status="pending",
                            created_at=now - timedelta(minutes=2),
                        ),
                        Outbox(
                            id=second_id,
                            event_type="ticket_purchased",
                            payload={"message": "Second notification"},
                            status="pending",
                            created_at=now - timedelta(minutes=1),
                        ),
                        Outbox(
                            id=sent_id,
                            event_type="ticket_purchased",
                            payload={"message": "Sent notification"},
                            status="sent",
                            created_at=now,
                        ),
                    ]
                )

            store = PostgresOutboxStore(factory)

            pending = await store.get_pending(limit=10000)
            pending_ids = [item.id for item in pending]

            assert first_id in pending_ids
            assert second_id in pending_ids
            assert sent_id not in pending_ids

            assert pending_ids.index(first_id) < pending_ids.index(second_id)

            assert pending == sorted(
                pending,
                key=lambda item: (item.created_at, item.id),
            )

            limited = await store.get_pending(limit=2)

            assert len(limited) == 2
            assert [item.id for item in limited] == pending_ids[:2]

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_mark_sent() -> None:
    async def scenario() -> None:
        engine, factory, _ = await prepare_database()

        try:
            event_id = uuid4()
            other_id = uuid4()
            claim_token = uuid4()

            async with factory.begin() as session:
                session.add_all(
                    [
                        Outbox(
                            id=event_id,
                            event_type="ticket_purchased",
                            payload={"message": "Test notification"},
                            status=OutboxStatus.PROCESSING,
                            claim_token=claim_token,
                            locked_until=datetime.now(UTC) + timedelta(minutes=5),
                            created_at=datetime.now(UTC),
                        ),
                        Outbox(
                            id=other_id,
                            event_type="ticket_purchased",
                            payload={"message": "Other notification"},
                            status="pending",
                            created_at=datetime.now(UTC),
                        ),
                    ]
                )

            store = PostgresOutboxStore(factory)
            assert (
                await store.mark_sent(
                    event_id,
                    claim_token=claim_token,
                )
                is True
            )

            async with factory() as session:
                sent_event = await session.get(Outbox, event_id)
                other_event = await session.get(Outbox, other_id)

                assert sent_event is not None
                assert other_event is not None

                assert sent_event.status == "sent"
                assert other_event.status == "pending"

                assert sent_event.status is OutboxStatus.SENT
                assert sent_event.claim_token is None
                assert sent_event.locked_until is None
                assert other_event.status is OutboxStatus.PENDING

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_workers_do_not_duplicate() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            event_id = uuid4()
            ticket_id = str(uuid4())

            async with factory.begin() as session:
                session.add(
                    Outbox(
                        id=event_id,
                        event_type=OutboxEventType.TICKET_PURCHASED,
                        payload={
                            "message": "Test notification",
                            "ticket_id": ticket_id,
                        },
                        status=OutboxStatus.PENDING,
                        created_at=datetime.now(UTC),
                    )
                )

            started = asyncio.Event()
            release = asyncio.Event()

            async def send_a(**kwargs: str) -> None:
                started.set()
                await release.wait()

            sender_a = SimpleNamespace(
                send=AsyncMock(side_effect=send_a),
            )
            sender_b = SimpleNamespace(
                send=AsyncMock(),
            )

            worker_a = OutboxWorker(
                store=PostgresOutboxStore(factory),
                sender=sender_a,
                batch_size=1,
            )
            worker_b = OutboxWorker(
                store=PostgresOutboxStore(factory),
                sender=sender_b,
                batch_size=1,
            )

            task_a = asyncio.create_task(worker_a.run_once())

            try:
                await asyncio.wait_for(started.wait(), timeout=5)

                result_b = await asyncio.wait_for(
                    worker_b.run_once(),
                    timeout=5,
                )
            finally:
                release.set()
                try:
                    result_a = await asyncio.wait_for(task_a, timeout=5)
                finally:
                    if not task_a.done():
                        task_a.cancel()
                        await asyncio.gather(
                            task_a,
                            return_exceptions=True,
                        )

            sender_a.send.assert_awaited_once_with(
                message="Test notification",
                reference_id=ticket_id,
                idempotency_key=str(event_id),
            )

            sender_b.send.assert_not_awaited()

            assert result_a == 1
            assert result_b == 0

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.SENT

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_claim_lifecycle() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            event_id = uuid4()
            sent_id = uuid4()

            async with factory.begin() as session:
                session.add_all(
                    [
                        Outbox(
                            id=event_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Pending notification"},
                            status=OutboxStatus.PENDING,
                            created_at=datetime.now(UTC),
                        ),
                        Outbox(
                            id=sent_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Sent notification"},
                            status=OutboxStatus.SENT,
                            created_at=datetime.now(UTC),
                        ),
                    ]
                )

            store_a = PostgresOutboxStore(factory)
            store_b = PostgresOutboxStore(factory)

            results = await asyncio.wait_for(
                asyncio.gather(
                    store_a.claim_next(lease_seconds=60),
                    store_b.claim_next(lease_seconds=60),
                ),
                timeout=5,
            )

            claimed = [item for item in results if item is not None]

            assert len(claimed) == 1

            first = claimed[0]

            assert first.id == event_id
            assert first.status is OutboxStatus.PROCESSING
            assert first.claim_token is not None
            assert first.locked_until is not None
            assert first.attempt_count == 1

            old_token = first.claim_token

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.attempt_count == 1

            assert (
                await store_b.claim_next(
                    lease_seconds=60,
                )
                is None
            )

            async with factory.begin() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.attempt_count == 1

                await session.execute(
                    update(Outbox)
                    .where(Outbox.id == event_id)
                    .values(
                        locked_until=datetime.now(UTC) - timedelta(seconds=1),
                    )
                )

            assert (
                await store_a.mark_sent(
                    event_id,
                    claim_token=old_token,
                )
                is False
            )

            recovered = await store_b.claim_next(
                lease_seconds=60,
            )

            assert recovered is not None
            assert recovered.id == event_id
            assert recovered.status is OutboxStatus.PROCESSING
            assert recovered.claim_token is not None
            assert recovered.claim_token != old_token
            assert recovered.attempt_count == 2

            assert (
                await store_a.mark_sent(
                    event_id,
                    claim_token=old_token,
                )
                is False
            )

            assert (
                await store_b.mark_sent(
                    event_id,
                    claim_token=recovered.claim_token,
                )
                is True
            )

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.SENT
                assert saved.claim_token is None
                assert saved.locked_until is None
                assert saved.attempt_count == 2

                previously_sent = await session.get(
                    Outbox,
                    sent_id,
                )

                assert previously_sent is not None
                assert previously_sent.status is OutboxStatus.SENT
                assert previously_sent.attempt_count == 0

            assert (
                await store_b.mark_sent(
                    event_id,
                    claim_token=recovered.claim_token,
                )
                is False
            )

            assert (
                await store_a.claim_next(
                    lease_seconds=60,
                )
                is None
            )

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())


def test_postgres_get_registration_by_key() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)

            reserved, registration_id, operation_id = await try_reserve(
                store,
                event_id=event_id,
            )

            assert reserved is True

            key = f"purchase-{uuid4()}"

            key = f"purchase-{uuid4()}"

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(idempotency_key=key)
                )

            found = await store.get_registration_by_key(key)

            assert found is not None
            assert found.registration_id == registration_id
            assert found.request_fingerprint == "integration-test"
            assert found.status == "prepared"

            missing = await store.get_registration_by_key("unknown-key")
            assert missing is None

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_reserve_registration_saves_idempotency_key() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            key = f"purchase-{uuid4()}"
            registration_id = uuid4()
            operation_id = uuid4()

            request = TicketCreate(
                event_id=event_id,
                first_name="Anna",
                last_name="Test",
                email="anna@example.com",
                seat="A16",
                idempotency_key=key,
            )

            reserved = await store.reserve_registration(
                registration_id=registration_id,
                operation_id=operation_id,
                request=request,
                request_fingerprint="new-purchase-fingerprint",
                now=datetime.now(UTC),
            )

            assert reserved is True

            found = await store.get_registration_by_key(key)

            assert found is not None
            assert found.registration_id == registration_id
            assert found.request_fingerprint == "new-purchase-fingerprint"
            assert found.status == "prepared"

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_concurrent_same_idempotency_key() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            key = f"concurrent-{uuid4()}"

            async def reserve(seat: str) -> bool:
                request = TicketCreate(
                    event_id=event_id,
                    first_name="Anna",
                    last_name="Test",
                    email="anna@example.com",
                    seat=seat,
                    idempotency_key=key,
                )

                return await store.reserve_registration(
                    registration_id=uuid4(),
                    operation_id=uuid4(),
                    request=request,
                    request_fingerprint="concurrent-test",
                    now=datetime.now(UTC),
                )

            results = await asyncio.wait_for(
                asyncio.gather(
                    reserve("A97"),
                    reserve("A98"),
                    return_exceptions=True,
                ),
                timeout=15.0,
            )

            assert sum(result is True for result in results) == 1
            assert sum(result is False for result in results) == 1, repr(results)

            async with factory() as session:
                count = await session.scalar(
                    select(func.count())
                    .select_from(TicketOperation)
                    .where(TicketOperation.idempotency_key == key)
                )

                assert count == 1

                ticket_count = await session.scalar(
                    select(func.count())
                    .select_from(Ticket)
                    .where(
                        Ticket.event_id == event_id,
                        Ticket.seat.in_(["A97", "A98"]),
                    )
                )

                assert ticket_count == 1

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_failed_registration_allows_retry_with_same_key() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            key = f"failed-retry-{uuid4()}"

            request = TicketCreate(
                event_id=event_id,
                first_name="Anna",
                last_name="Test",
                email="anna@example.com",
                seat="A17",
                idempotency_key=key,
            )

            registration_id = uuid4()
            operation_id = uuid4()

            assert await store.reserve_registration(
                registration_id=registration_id,
                operation_id=operation_id,
                request=request,
                request_fingerprint="failed-retry-test",
                now=datetime.now(UTC),
            )

            assert await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert await store.record_registration_error(
                registration_id=registration_id,
                operation_id=operation_id,
                outcome="failed",
                provider_http_status=400,
                error_code="provider_rejected",
                now=datetime.now(UTC),
            )

            found = await store.get_registration_by_key(key)
            assert found is None

            async with factory() as session:
                old_operation = await session.get(TicketOperation, operation_id)

                assert old_operation is not None
                assert old_operation.status == "failed"
                assert old_operation.idempotency_key is None

            new_registration_id = uuid4()

            assert await store.reserve_registration(
                registration_id=new_registration_id,
                operation_id=uuid4(),
                request=request,
                request_fingerprint="failed-retry-test",
                now=datetime.now(UTC),
            )

            repeated = await store.get_registration_by_key(key)

            assert repeated is not None
            assert repeated.registration_id == new_registration_id
            assert repeated.status == "prepared"

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_unknown_registration_keeps_idempotency_key() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            key = f"unknown-{uuid4()}"
            registration_id = uuid4()
            operation_id = uuid4()

            request = TicketCreate(
                event_id=event_id,
                first_name="Anna",
                last_name="Test",
                email="anna@example.com",
                seat="A18",
                idempotency_key=key,
            )

            assert await store.reserve_registration(
                registration_id=registration_id,
                operation_id=operation_id,
                request=request,
                request_fingerprint="unknown-first",
                now=datetime.now(UTC),
            )

            assert await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=datetime.now(UTC),
            )

            assert await store.record_registration_error(
                registration_id=registration_id,
                operation_id=operation_id,
                outcome="unknown",
                provider_http_status=500,
                error_code="provider_error",
                now=datetime.now(UTC),
            )

            found = await store.get_registration_by_key(key)

            assert found is not None
            assert found.registration_id == registration_id
            assert found.status == "unknown"
            assert found.idempotency_key == key

            another_request = request.model_copy(update={"seat": "A19"})

            reserved_again = await store.reserve_registration(
                registration_id=uuid4(),
                operation_id=uuid4(),
                request=another_request,
                request_fingerprint="unknown-second",
                now=datetime.now(UTC),
            )

            assert reserved_again is False

            async with factory() as session:
                operation_count = await session.scalar(
                    select(func.count())
                    .select_from(TicketOperation)
                    .where(TicketOperation.idempotency_key == key)
                )

                ticket_count = await session.scalar(
                    select(func.count())
                    .select_from(Ticket)
                    .where(
                        Ticket.event_id == event_id,
                        Ticket.seat.in_(["A18", "A19"]),
                    )
                )

                assert operation_count == 1
                assert ticket_count == 1

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_repeated_success_creates_one_outbox_event() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            now = datetime.now(UTC)
            key = f"outbox-retry-{uuid4()}"

            events = SimpleNamespace(
                get_event=AsyncMock(
                    return_value=SimpleNamespace(
                        status="published",
                        registration_deadline=now + timedelta(days=6),
                        event_time=now + timedelta(days=7),
                    )
                )
            )

            seats = SimpleNamespace(
                get_available_seats=AsyncMock(return_value=["A25"]),
                invalidate=AsyncMock(),
            )

            provider = SimpleNamespace(register=AsyncMock(return_value=uuid4()))

            store = PostgresTicketStore(factory)

            service = TicketRegistrationService(
                events=events,
                seats=seats,
                provider=provider,
                store=store,
                clock=lambda: now,
            )

            request = TicketCreate(
                event_id=event_id,
                first_name="Anna",
                last_name="Test",
                email="anna@example.com",
                seat="A25",
                idempotency_key=key,
            )

            first_ticket_id = await service.register(request)
            second_ticket_id = await service.register(request)

            assert second_ticket_id == first_ticket_id

            provider.register.assert_awaited_once()
            events.get_event.assert_awaited_once_with(event_id)
            seats.get_available_seats.assert_awaited_once_with(event_id)
            seats.invalidate.assert_awaited_once_with(event_id)

            existing = await store.get_registration_by_key(key)

            assert existing is not None
            assert existing.registration_id == first_ticket_id
            assert existing.status == "success"

            async with factory() as session:
                outbox_events = (
                    await session.scalars(
                        select(Outbox).where(
                            Outbox.payload["ticket_id"].astext == str(first_ticket_id)
                        )
                    )
                ).all()

                assert len(outbox_events) == 1
                assert outbox_events[0].event_type == "ticket_purchased"
                assert outbox_events[0].status == "pending"

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_expired_success_releases_key_but_keeps_ticket_and_outbox() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(factory)
            now = datetime.now(UTC)
            key = f"expired-success-{uuid4()}"
            registration_id = uuid4()
            operation_id = uuid4()

            request = TicketCreate(
                event_id=event_id,
                first_name="Anna",
                last_name="Test",
                email="anna@example.com",
                seat="A36",
                idempotency_key=key,
            )

            assert await store.reserve_registration(
                registration_id=registration_id,
                operation_id=operation_id,
                request=request,
                request_fingerprint="expired-success-test",
                now=now,
            )

            assert await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=now,
            )

            assert await store.finish_registration_success(
                registration_id=registration_id,
                operation_id=operation_id,
                provider_ticket_id=uuid4(),
                now=now,
            )

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(finished_at=now - timedelta(hours=25))
                )

            found = await store.get_registration_by_key(key)

            assert found is None

            async with factory() as session:
                operation = await session.get(TicketOperation, operation_id)
                ticket = await session.get(Ticket, registration_id)

                outbox_count = await session.scalar(
                    select(func.count())
                    .select_from(Outbox)
                    .where(Outbox.payload["ticket_id"].astext == str(registration_id))
                )

                assert operation is not None
                assert operation.status == "success"
                assert operation.status is OperationStatus.SUCCESS
                assert operation.idempotency_key is None

                assert ticket is not None
                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert outbox_count == 1

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_custom_idempotency_ttl_48_hours() -> None:
    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            store = PostgresTicketStore(
                factory,
                idempotency_ttl_hours=48,
            )

            now = datetime.now(UTC)
            key = f"ttl-48-{uuid4()}"
            registration_id = uuid4()
            operation_id = uuid4()

            request = TicketCreate(
                event_id=event_id,
                first_name="Anna",
                last_name="Test",
                email="anna@example.com",
                seat="A37",
                idempotency_key=key,
            )

            assert await store.reserve_registration(
                registration_id=registration_id,
                operation_id=operation_id,
                request=request,
                request_fingerprint="ttl-48-test",
                now=now,
            )

            assert await store.mark_registration_in_flight(
                registration_id=registration_id,
                operation_id=operation_id,
                now=now,
            )

            assert await store.finish_registration_success(
                registration_id=registration_id,
                operation_id=operation_id,
                provider_ticket_id=uuid4(),
                now=now,
            )

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(finished_at=now - timedelta(hours=25))
                )

            active = await store.get_registration_by_key(key)

            assert active is not None
            assert active.registration_id == registration_id
            assert active.status == "success"
            assert active.idempotency_key == key

            async with factory.begin() as session:
                await session.execute(
                    update(TicketOperation)
                    .where(TicketOperation.id == operation_id)
                    .values(finished_at=now - timedelta(hours=49))
                )

            expired = await store.get_registration_by_key(key)

            assert expired is None

            async with factory() as session:
                operation = await session.get(TicketOperation, operation_id)
                ticket = await session.get(Ticket, registration_id)

                outbox_count = await session.scalar(
                    select(func.count())
                    .select_from(Outbox)
                    .where(Outbox.payload["ticket_id"].astext == str(registration_id))
                )

                assert operation is not None
                assert operation.status == "success"
                assert operation.status is OperationStatus.SUCCESS
                assert operation.idempotency_key is None

                assert ticket is not None
                assert ticket.status == "active"
                assert ticket.status is TicketStatus.ACTIVE
                assert outbox_count == 1

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_sync_status_round_trip() -> None:

    async def scenario() -> None:
        engine, factory, _ = await prepare_database()

        try:
            now = datetime.now(UTC)

            async with factory() as session:
                repository = PostgresSyncStateRepository(session)

                statement = (
                    insert(SyncState)
                    .values(
                        id=1,
                        sync_status=SyncStatus.NEVER_RUN,
                        updated_at=now,
                    )
                    .on_conflict_do_update(
                        index_elements=[SyncState.id],
                        set_={
                            "sync_status": SyncStatus.NEVER_RUN,
                            "updated_at": now,
                        },
                    )
                )

                await session.execute(statement)

                query = select(SyncState.sync_status).where(SyncState.id == 1)

                assert await session.scalar(query) is SyncStatus.NEVER_RUN

                lease = await repository.try_start(
                    now=now,
                    stale_before=now - timedelta(minutes=5),
                )

                assert lease is not None
                assert await session.scalar(query) is SyncStatus.RUNNING

                assert await repository.finish_success(
                    lease=lease,
                    now=now,
                    newest_changed_at=None,
                )

                assert await session.scalar(query) is SyncStatus.SUCCESS

                lease = await repository.try_start(
                    now=now,
                    stale_before=now - timedelta(minutes=5),
                )

                assert lease is not None

                assert await repository.finish_failure(
                    lease=lease,
                    now=now,
                    error="Test synchronization error",
                )

                assert await session.scalar(query) is SyncStatus.FAILED

                await session.rollback()

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_unknown_event_type() -> None:
    async def scenario() -> None:
        engine, factory, _ = await prepare_database()

        try:
            event_id = uuid4()

            async with factory() as session:
                session.add(
                    Outbox(
                        id=event_id,
                        event_type="unknown_event",
                        payload={},
                        status=OutboxStatus.PENDING,
                        created_at=datetime.now(UTC),
                    )
                )

                await session.flush()
                session.expunge_all()

                outbox_event = await session.get(Outbox, event_id)

                assert outbox_event is not None
                assert outbox_event.event_type == "unknown_event"
                assert type(outbox_event.event_type) is str
                assert outbox_event.status is OutboxStatus.PENDING

                await session.rollback()

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_event_status_round_trip() -> None:

    async def scenario() -> None:
        engine, factory, event_id = await prepare_database()

        try:
            async with factory() as session:
                for value, expected in (
                    ("new", EventStatus.NEW),
                    ("published", EventStatus.PUBLISHED),
                    ("finished", EventStatus("finished")),
                    ("registration_closed", EventStatus("registration_closed")),
                    ("future_status", "future_status"),
                ):
                    await session.execute(
                        update(Event).where(Event.id == event_id).values(status=value)
                    )

                    actual = await session.scalar(
                        select(Event.status).where(Event.id == event_id)
                    )

                    assert actual == expected
                    assert type(actual) is type(expected)

                await session.rollback()

        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_recovers_after_worker_stop() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            event_id = uuid4()
            ticket_id = str(uuid4())
            message = "Test notification"

            async with factory.begin() as session:
                session.add(
                    Outbox(
                        id=event_id,
                        event_type=OutboxEventType.TICKET_PURCHASED,
                        payload={
                            "message": message,
                            "ticket_id": ticket_id,
                        },
                        status=OutboxStatus.PENDING,
                        created_at=datetime.now(UTC),
                    )
                )

            started = asyncio.Event()
            cancelled = asyncio.Event()

            async def interrupted_send(**kwargs: str) -> None:
                started.set()

                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()

            sender_a = AsyncMock()
            sender_a.send = AsyncMock(
                side_effect=interrupted_send,
            )

            sender_b = AsyncMock()
            sender_b.send = AsyncMock()

            worker_a = OutboxWorker(
                store=PostgresOutboxStore(factory),
                sender=sender_a,
                batch_size=1,
            )

            worker_b = OutboxWorker(
                store=PostgresOutboxStore(factory),
                sender=sender_b,
                batch_size=1,
            )

            worker_a.start()

            try:
                await asyncio.wait_for(
                    started.wait(),
                    timeout=5,
                )
            finally:
                await asyncio.wait_for(
                    worker_a.stop(),
                    timeout=5,
                )

            assert cancelled.is_set()

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.PROCESSING
                assert saved.claim_token is not None
                assert saved.locked_until is not None

            assert await worker_b.run_once() == 0
            sender_b.send.assert_not_awaited()

            async with factory.begin() as session:
                await session.execute(
                    update(Outbox)
                    .where(Outbox.id == event_id)
                    .values(
                        locked_until=datetime.now(UTC) - timedelta(seconds=1),
                    )
                )

            assert await worker_b.run_once() == 1

            sender_a.send.assert_awaited_once_with(
                message=message,
                reference_id=ticket_id,
                idempotency_key=str(event_id),
            )

            sender_b.send.assert_awaited_once_with(
                message=message,
                reference_id=ticket_id,
                idempotency_key=str(event_id),
            )

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.SENT
                assert saved.claim_token is None
                assert saved.locked_until is None

            assert await worker_b.run_once() == 0
            assert sender_b.send.await_count == 1

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_claim_respects_retry_schedule() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            now = datetime.now(UTC)
            delayed_id = uuid4()
            ready_id = uuid4()
            retry_at = now + timedelta(hours=1)

            async with factory.begin() as session:
                session.add_all(
                    [
                        Outbox(
                            id=delayed_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Delayed notification"},
                            status=OutboxStatus.PENDING,
                            created_at=now - timedelta(minutes=1),
                            attempt_count=1,
                            next_attempt_at=retry_at,
                            last_error="Temporary failure",
                        ),
                        Outbox(
                            id=ready_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Ready notification"},
                            status=OutboxStatus.PENDING,
                            created_at=now,
                        ),
                    ]
                )

            store = PostgresOutboxStore(factory)

            first = await store.claim_next(lease_seconds=60)

            assert first is not None
            assert first.id == ready_id
            assert first.attempt_count == 1

            assert await store.claim_next(lease_seconds=60) is None

            async with factory() as session:
                delayed = await session.get(Outbox, delayed_id)

                assert delayed is not None
                assert delayed.status is OutboxStatus.PENDING
                assert delayed.attempt_count == 1
                assert delayed.next_attempt_at == retry_at
                assert delayed.claim_token is None

            async with factory.begin() as session:
                await session.execute(
                    update(Outbox)
                    .where(Outbox.id == delayed_id)
                    .values(
                        next_attempt_at=datetime.now(UTC) - timedelta(seconds=1),
                    )
                )

            recovered = await store.claim_next(lease_seconds=60)

            assert recovered is not None
            assert recovered.id == delayed_id
            assert recovered.status is OutboxStatus.PROCESSING
            assert recovered.attempt_count == 2
            assert recovered.next_attempt_at is None
            assert recovered.claim_token is not None

            async with factory() as session:
                saved = await session.get(Outbox, delayed_id)

                assert saved is not None
                assert saved.status is OutboxStatus.PROCESSING
                assert saved.attempt_count == 2
                assert saved.next_attempt_at is None

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_records_retry_failure() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            event_id = uuid4()

            async with factory.begin() as session:
                session.add(
                    Outbox(
                        id=event_id,
                        event_type=OutboxEventType.TICKET_PURCHASED,
                        payload={"message": "Retry notification"},
                        status=OutboxStatus.PENDING,
                        created_at=datetime.now(UTC),
                    )
                )

            store = PostgresOutboxStore(factory)

            claimed = await store.claim_next(lease_seconds=60)

            assert claimed is not None
            assert claimed.claim_token is not None
            assert claimed.attempt_count == 1

            token = claimed.claim_token

            assert (
                await store.record_failure(
                    event_id,
                    claim_token=uuid4(),
                    error="Stale owner",
                    retry_delay_seconds=30,
                )
                is False
            )

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.PROCESSING
                assert saved.claim_token == token
                assert saved.attempt_count == 1
                assert saved.last_error is None

                before = await session.scalar(select(func.clock_timestamp()))

            assert (
                await store.record_failure(
                    event_id,
                    claim_token=token,
                    error="Temporary failure",
                    retry_delay_seconds=30,
                )
                is True
            )

            async with factory() as session:
                after = await session.scalar(select(func.clock_timestamp()))

                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.PENDING
                assert saved.attempt_count == 1
                assert saved.last_error == "Temporary failure"
                assert saved.claim_token is None
                assert saved.locked_until is None
                assert saved.next_attempt_at is not None

                assert (
                    before + timedelta(seconds=30)
                    <= saved.next_attempt_at
                    <= after + timedelta(seconds=30)
                )

                scheduled_at = saved.next_attempt_at

            assert (
                await store.record_failure(
                    event_id,
                    claim_token=token,
                    error="Repeated failure",
                    retry_delay_seconds=60,
                )
                is False
            )

            assert await store.claim_next(lease_seconds=60) is None

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.PENDING
                assert saved.attempt_count == 1
                assert saved.next_attempt_at == scheduled_at
                assert saved.last_error == "Temporary failure"

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_records_terminal_failure() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            event_id = uuid4()
            payload = {"message": "Terminal failure notification"}

            async with factory.begin() as session:
                session.add(
                    Outbox(
                        id=event_id,
                        event_type=OutboxEventType.TICKET_PURCHASED,
                        payload=payload,
                        status=OutboxStatus.PENDING,
                        created_at=datetime.now(UTC),
                    )
                )

            store_a = PostgresOutboxStore(factory)
            store_b = PostgresOutboxStore(factory)

            first = await store_a.claim_next(lease_seconds=60)

            assert first is not None
            assert first.claim_token is not None
            assert first.attempt_count == 1

            old_token = first.claim_token

            async with factory.begin() as session:
                await session.execute(
                    update(Outbox)
                    .where(Outbox.id == event_id)
                    .values(
                        locked_until=datetime.now(UTC) - timedelta(seconds=1),
                    )
                )

            assert (
                await store_a.record_failure(
                    event_id,
                    claim_token=old_token,
                    error="Expired owner",
                    retry_delay_seconds=None,
                )
                is False
            )

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.PROCESSING
                assert saved.claim_token == old_token
                assert saved.attempt_count == 1
                assert saved.last_error is None

            recovered = await store_b.claim_next(
                lease_seconds=60,
            )

            assert recovered is not None
            assert recovered.claim_token is not None
            assert recovered.claim_token != old_token
            assert recovered.attempt_count == 2

            assert (
                await store_a.record_failure(
                    event_id,
                    claim_token=old_token,
                    error="Stale owner",
                    retry_delay_seconds=None,
                )
                is False
            )

            assert (
                await store_b.record_failure(
                    event_id,
                    claim_token=recovered.claim_token,
                    error="Invalid payload",
                    retry_delay_seconds=None,
                )
                is True
            )

            assert (
                await store_b.claim_next(
                    lease_seconds=60,
                )
                is None
            )

            assert (
                await store_b.record_failure(
                    event_id,
                    claim_token=recovered.claim_token,
                    error="Repeated failure",
                    retry_delay_seconds=30,
                )
                is False
            )

            assert (
                await store_b.mark_sent(
                    event_id,
                    claim_token=recovered.claim_token,
                )
                is False
            )

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.FAILED
                assert saved.payload == payload
                assert saved.attempt_count == 2
                assert saved.last_error == "Invalid payload"
                assert saved.next_attempt_at is None
                assert saved.claim_token is None
                assert saved.locked_until is None

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_exhausted_retry_recovery() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            now = datetime.now(UTC)

            expired_id = uuid4()
            pending_id = uuid4()
            active_id = uuid4()
            ready_id = uuid4()

            active_token = uuid4()

            async with factory.begin() as session:
                session.add_all(
                    [
                        Outbox(
                            id=expired_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Expired final attempt"},
                            status=OutboxStatus.PROCESSING,
                            created_at=now - timedelta(minutes=4),
                            attempt_count=5,
                            claim_token=uuid4(),
                            locked_until=now - timedelta(minutes=1),
                        ),
                        Outbox(
                            id=pending_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Exhausted pending event"},
                            status=OutboxStatus.PENDING,
                            created_at=now - timedelta(minutes=3),
                            attempt_count=5,
                        ),
                        Outbox(
                            id=active_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Active final attempt"},
                            status=OutboxStatus.PROCESSING,
                            created_at=now - timedelta(minutes=2),
                            attempt_count=5,
                            claim_token=active_token,
                            locked_until=now + timedelta(hours=1),
                        ),
                        Outbox(
                            id=ready_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Ready notification"},
                            status=OutboxStatus.PENDING,
                            created_at=now,
                            attempt_count=4,
                        ),
                    ]
                )

            store = PostgresOutboxStore(factory)

            claimed = await store.claim_next(
                lease_seconds=60,
            )

            assert claimed is not None
            assert claimed.id == ready_id
            assert claimed.attempt_count == 5
            assert claimed.claim_token is not None

            assert (
                await store.claim_next(
                    lease_seconds=60,
                )
                is None
            )

            async with factory() as session:
                for event_id in (expired_id, pending_id):
                    saved = await session.get(Outbox, event_id)

                    assert saved is not None
                    assert saved.status is OutboxStatus.FAILED
                    assert saved.attempt_count == 5
                    assert saved.last_error == "retry_limit_exhausted"
                    assert saved.next_attempt_at is None
                    assert saved.claim_token is None
                    assert saved.locked_until is None

                active = await session.get(Outbox, active_id)

                assert active is not None
                assert active.status is OutboxStatus.PROCESSING
                assert active.attempt_count == 5
                assert active.claim_token == active_token
                assert active.locked_until == now + timedelta(hours=1)
                assert active.last_error is None

            assert (
                await store.mark_sent(
                    active_id,
                    claim_token=active_token,
                )
                is True
            )

            assert (
                await store.mark_sent(
                    ready_id,
                    claim_token=claimed.claim_token,
                )
                is True
            )

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_exhausted_recovery_batch_and_locks() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            now = datetime.now(UTC)
            event_ids = [uuid4() for _ in range(103)]

            async with factory.begin() as session:
                session.add_all(
                    [
                        Outbox(
                            id=event_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={"message": "Exhausted notification"},
                            status=OutboxStatus.PROCESSING,
                            created_at=now + timedelta(seconds=index),
                            attempt_count=5,
                            claim_token=uuid4(),
                            locked_until=now - timedelta(minutes=1),
                        )
                        for index, event_id in enumerate(event_ids)
                    ]
                )

            store_a = PostgresOutboxStore(factory)
            store_b = PostgresOutboxStore(factory)

            async def count_status(status: OutboxStatus) -> int:
                async with factory() as session:
                    return await session.scalar(
                        select(func.count())
                        .select_from(Outbox)
                        .where(Outbox.status == status)
                    )

            async with factory.begin() as locking_session:
                locked_id = await locking_session.scalar(
                    select(Outbox.id).where(Outbox.id == event_ids[0]).with_for_update()
                )

                assert locked_id == event_ids[0]

                result = await asyncio.wait_for(
                    store_a.claim_next(lease_seconds=60),
                    timeout=5,
                )

                assert result is None

                assert await count_status(OutboxStatus.FAILED) == 100
                assert await count_status(OutboxStatus.PROCESSING) == 3

                results = await asyncio.wait_for(
                    asyncio.gather(
                        store_a.claim_next(lease_seconds=60),
                        store_b.claim_next(lease_seconds=60),
                    ),
                    timeout=5,
                )

                assert results == [None, None]

                assert await count_status(OutboxStatus.FAILED) == 102
                assert await count_status(OutboxStatus.PROCESSING) == 1

                async with factory() as session:
                    locked = await session.get(
                        Outbox,
                        event_ids[0],
                    )

                    assert locked is not None
                    assert locked.status is OutboxStatus.PROCESSING
                    assert locked.attempt_count == 5

            assert (
                await store_a.claim_next(
                    lease_seconds=60,
                )
                is None
            )

            assert await count_status(OutboxStatus.FAILED) == 103
            assert await count_status(OutboxStatus.PROCESSING) == 0

            async with factory() as session:
                events = (await session.scalars(select(Outbox))).all()

                assert len(events) == 103

                for saved in events:
                    assert saved.status is OutboxStatus.FAILED
                    assert saved.attempt_count == 5
                    assert saved.last_error == "retry_limit_exhausted"
                    assert saved.claim_token is None
                    assert saved.locked_until is None
                    assert saved.next_attempt_at is None

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())


def test_postgres_outbox_worker_retry_lifecycle() -> None:
    async def scenario() -> None:
        engine = create_async_engine(get_safe_test_url())
        schema = f"test_outbox_{uuid4().hex}"

        try:
            async with engine.begin() as connection:
                await connection.execute(CreateSchema(schema))

            isolated_engine = engine.execution_options(
                schema_translate_map={None: schema},
            )

            async with isolated_engine.begin() as connection:
                await connection.run_sync(Outbox.__table__.create)

            factory = async_sessionmaker(
                isolated_engine,
                expire_on_commit=False,
            )

            event_id = uuid4()
            ticket_id = str(uuid4())
            message = "Retry lifecycle notification"

            async with factory.begin() as session:
                session.add(
                    Outbox(
                        id=event_id,
                        event_type=OutboxEventType.TICKET_PURCHASED,
                        payload={
                            "message": message,
                            "ticket_id": ticket_id,
                        },
                        status=OutboxStatus.PENDING,
                        created_at=datetime.now(UTC),
                    )
                )

            store = PostgresOutboxStore(factory)

            sender = SimpleNamespace(
                send=AsyncMock(
                    side_effect=RuntimeError("Capashino unavailable"),
                ),
            )

            worker = OutboxWorker(
                store=store,
                sender=sender,
                batch_size=10,
            )

            delays = [30, 60, 120, 240, None]

            for attempt, delay in enumerate(delays, start=1):
                async with factory() as session:
                    before = await session.scalar(select(func.clock_timestamp()))

                assert await worker.run_once() == 1
                assert sender.send.await_count == attempt

                async with factory() as session:
                    after = await session.scalar(select(func.clock_timestamp()))

                    saved = await session.get(Outbox, event_id)

                    assert saved is not None
                    assert saved.attempt_count == attempt
                    assert saved.last_error == "notification_send_failed"
                    assert saved.claim_token is None
                    assert saved.locked_until is None

                    if delay is None:
                        assert saved.status is OutboxStatus.FAILED
                        assert saved.next_attempt_at is None
                    else:
                        assert saved.status is OutboxStatus.PENDING
                        assert saved.next_attempt_at is not None

                        assert (
                            before + timedelta(seconds=delay)
                            <= saved.next_attempt_at
                            <= after + timedelta(seconds=delay)
                        )

                assert await worker.run_once() == 0
                assert sender.send.await_count == attempt

                if delay is not None:
                    async with factory.begin() as session:
                        await session.execute(
                            update(Outbox)
                            .where(Outbox.id == event_id)
                            .values(
                                next_attempt_at=datetime.now(UTC)
                                - timedelta(seconds=1),
                            )
                        )

            assert await worker.run_once() == 0
            assert sender.send.await_count == 5

            for sent_call in sender.send.await_args_list:
                assert sent_call.kwargs == {
                    "message": message,
                    "reference_id": ticket_id,
                    "idempotency_key": str(event_id),
                }

            async def redrive(target_id: UUID) -> bool:
                async with factory.begin() as session:
                    result = await session.execute(
                        update(Outbox)
                        .where(
                            Outbox.id == target_id,
                            Outbox.status == OutboxStatus.FAILED,
                            Outbox.last_error.in_(
                                (
                                    "notification_send_failed",
                                    "retry_limit_exhausted",
                                )
                            ),
                        )
                        .values(
                            status=OutboxStatus.PENDING,
                            attempt_count=0,
                            next_attempt_at=None,
                            claim_token=None,
                            locked_until=None,
                        )
                        .returning(Outbox.id)
                    )

                    return result.scalar_one_or_none() is not None

            assert await redrive(uuid4()) is False
            assert await redrive(event_id) is True
            assert await redrive(event_id) is False

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.PENDING
                assert saved.attempt_count == 0
                assert saved.next_attempt_at is None
                assert saved.claim_token is None
                assert saved.locked_until is None
                assert saved.last_error == "notification_send_failed"
                assert saved.payload == {
                    "message": message,
                    "ticket_id": ticket_id,
                }

            sender.send.side_effect = None
            sender.send.return_value = None

            assert await worker.run_once() == 1
            assert sender.send.await_count == 6

            sender.send.assert_awaited_with(
                message=message,
                reference_id=ticket_id,
                idempotency_key=str(event_id),
            )

            async with factory() as session:
                saved = await session.get(Outbox, event_id)

                assert saved is not None
                assert saved.status is OutboxStatus.SENT
                assert saved.attempt_count == 1
                assert saved.claim_token is None
                assert saved.locked_until is None
                assert saved.next_attempt_at is None

                total = await session.scalar(select(func.count()).select_from(Outbox))

                assert total == 1

            assert await redrive(event_id) is False
            assert await worker.run_once() == 0
            assert sender.send.await_count == 6

            for error, allowed in (
                ("invalid_payload", False),
                ("unknown_event_type", False),
                ("retry_limit_exhausted", True),
            ):
                target_id = uuid4()

                async with factory.begin() as session:
                    session.add(
                        Outbox(
                            id=target_id,
                            event_type=OutboxEventType.TICKET_PURCHASED,
                            payload={
                                "message": message,
                                "ticket_id": ticket_id,
                            },
                            status=OutboxStatus.FAILED,
                            created_at=datetime.now(UTC),
                            attempt_count=5,
                            last_error=error,
                        )
                    )

                assert await redrive(target_id) is allowed

                async with factory() as session:
                    saved = await session.get(Outbox, target_id)

                    assert saved is not None
                    assert saved.last_error == error
                    assert saved.claim_token is None
                    assert saved.locked_until is None
                    assert saved.next_attempt_at is None

                    if allowed:
                        assert saved.status is OutboxStatus.PENDING
                        assert saved.attempt_count == 0
                    else:
                        assert saved.status is OutboxStatus.FAILED
                        assert saved.attempt_count == 5

        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        DropSchema(schema, cascade=True, if_exists=True)
                    )
            finally:
                await engine.dispose()

    asyncio.run(scenario())
