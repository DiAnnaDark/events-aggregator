import asyncio
from datetime import date
from uuid import uuid4

import httpx
import pytest

from app.infrastructure.notifications.client import CapashinoClient
from app.infrastructure.provider.client import EventsProviderClient


@pytest.mark.parametrize(
    ("base_path", "prefix"),
    [
        ("", ""),
        ("/", ""),
        ("/gateway", "/gateway"),
        ("/gateway/", "/gateway"),
        ("/gateway///", "/gateway"),
    ],
)
def test_provider_urls(base_path, prefix) -> None:
    async def scenario() -> None:
        event_id = uuid4()
        ticket_id = uuid4()
        requests = []

        responses = iter(
            [
                httpx.Response(
                    200,
                    json={"next": None, "results": []},
                ),
                httpx.Response(200, json={"seats": ["A1"]}),
                httpx.Response(
                    201,
                    json={"ticket_id": str(ticket_id)},
                ),
                httpx.Response(200, json={"success": True}),
            ]
        )

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append((request.method, str(request.url)))
            return next(responses)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler),
        ) as client:
            provider = EventsProviderClient(
                base_url=f"http://provider.test{base_path}",
                api_key="test-key",
                client=client,
            )

            await provider.events(changed_at=date(2000, 1, 1))
            await provider.seats(event_id=event_id)

            await provider.register(
                event_id=event_id,
                first_name="Test",
                last_name="User",
                email="test@example.com",
                seat="A1",
            )

            await provider.unregister(
                event_id=event_id,
                ticket_id=ticket_id,
            )

        root = f"http://provider.test{prefix}/api/events/"

        assert requests == [
            ("GET", f"{root}?changed_at=2000-01-01"),
            ("GET", f"{root}{event_id}/seats/"),
            ("POST", f"{root}{event_id}/register/"),
            ("DELETE", f"{root}{event_id}/unregister/"),
        ]

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("base_path", "prefix"),
    [
        ("", ""),
        ("/", ""),
        ("/gateway", "/gateway"),
        ("/gateway/", "/gateway"),
        ("/gateway///", "/gateway"),
    ],
)
def test_capashino_url(base_path, prefix) -> None:
    async def scenario() -> None:
        requests = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append((request.method, str(request.url)))
            return httpx.Response(201)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler),
        ) as client:
            capashino = CapashinoClient(
                base_url=f"http://capashino.test{base_path}",
                api_key="test-key",
                client=client,
            )

            await capashino.send(
                message="Test notification",
                reference_id="ticket-123",
                idempotency_key="outbox-456",
            )

        assert requests == [
            (
                "POST",
                f"http://capashino.test{prefix}/api/notifications",
            ),
        ]

    asyncio.run(scenario())
