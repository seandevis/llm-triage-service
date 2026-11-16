"""The HTTP side of the homework: what a caller sees, not just what the service does.

The homework tests drive `TriageService` directly. These go through the routes,
because the status code and the wire format are the contract with the caller:
a refused stream must be a 402 and not a 200 with an error inside, and the token
counts the service needs must not leak into the events the client receives.
"""

from __future__ import annotations

import contextlib
import json

import httpx
import pytest

import app.config as config_module
from app.main import app as fastapi_app

from app.providers.base import TransientProviderError
from tests.conftest import SAMPLE_TEXT
from tests.homework.test_hw2_fallback import DownProvider


@contextlib.asynccontextmanager
async def serving(service):
    """The real routes over ASGI, serving this service. Built after `env(...)`,
    so the ledger and the fallback reflect the settings the test just set."""
    fastapi_app.state.settings = service.settings
    fastapi_app.state.service = service
    transport = httpx.ASGITransport(app=fastapi_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client


def _events(body: str) -> list[tuple[str, dict]]:
    out = []
    for block in body.strip().split("\n\n"):
        name, data = block.split("\n", 1)
        out.append((name.removeprefix("event: "), json.loads(data.removeprefix("data: "))))
    return out


async def test_a_stream_over_the_ceiling_is_a_402_not_a_200(make_service, mock_server, env):
    env(FAULT_RATE="0.0", TEMPERATURE="0.7", SPEND_CEILING_USD="0.001")
    service = make_service()
    mock_server.reset_stats()

    async with serving(service) as client:
        response = await client.post("/triage/stream", json={"text": SAMPLE_TEXT})

    assert response.status_code == 402, response.text
    assert mock_server.stats()["calls"] == 0
    assert service.limits.ledger.committed_usd == 0


async def test_stream_events_do_not_expose_token_counts(make_service, env):
    env(FAULT_RATE="0.0", TEMPERATURE="0.7", SPEND_CEILING_USD="1.0")
    service = make_service()

    async with serving(service) as client:
        response = await client.post("/triage/stream", json={"text": SAMPLE_TEXT})

    events = _events(response.text)
    assert events[-1][0] == "done"
    for _, payload in events:
        assert "input_tokens" not in payload and "output_tokens" not in payload
    assert service.limits.ledger.spent_usd > 0, "the stream was charged"
    assert service.limits.ledger.committed_usd == pytest.approx(service.limits.ledger.spent_usd)


async def test_health_limits_reports_the_fallback_and_how_often_it_answered(make_service, env):
    env(FAULT_RATE="0.0", TEMPERATURE="0.7", MAX_RETRIES="0", FALLBACK_PROVIDER="openai")
    service = make_service(provider=DownProvider(TransientProviderError("primary is down")))
    assert service.fallback is not None, "FALLBACK_PROVIDER=openai should build one"

    async with serving(service) as client:
        assert (await client.get("/limits")).json()["fallback"]["answers"] == 0
        response = await client.post("/triage", json={"text": SAMPLE_TEXT})
        assert response.status_code == 200, response.text
        health = (await client.get("/limits")).json()["fallback"]
    assert health == {"provider": "openai", "breaker_state": "closed", "answers": 1}


async def test_both_vendors_down_is_still_a_503(make_service, env):
    env(FAULT_RATE="0.0", TEMPERATURE="0.7", MAX_RETRIES="0", FALLBACK_PROVIDER="openai")
    service = make_service(provider=DownProvider(), fallback=DownProvider())

    async with serving(service) as client:
        response = await client.post("/triage", json={"text": SAMPLE_TEXT})

    assert response.status_code == 503
    assert response.headers["retry-after"]


async def test_no_fallback_configured_shows_none_in_limits(make_service, env):
    env(FAULT_RATE="0.0", TEMPERATURE="0.7")
    async with serving(make_service()) as client:
        assert (await client.get("/limits")).json()["fallback"] is None


def test_an_unknown_fallback_provider_is_rejected_at_startup(monkeypatch):
    monkeypatch.setenv("FALLBACK_PROVIDER", "gemini")
    config_module.reset_settings()
    with pytest.raises(ValueError, match="FALLBACK_PROVIDER"):
        config_module.get_settings()
    monkeypatch.delenv("FALLBACK_PROVIDER")
    config_module.reset_settings()


async def test_a_consumer_that_stops_early_gives_everything_back(make_service, env):
    """Stop reading after the first event and close the generator, the way the
    route does: the reservation and the concurrency permit must come back."""
    env(FAULT_RATE="0.0", TEMPERATURE="0.7", SPEND_CEILING_USD="1.0")
    service = make_service()

    async with contextlib.aclosing(service.triage_stream(SAMPLE_TEXT)) as events:
        async for _ in events:
            break  # the client hung up after "start"

    ledger = service.limits.ledger
    assert ledger.committed_usd == 0, "a reservation is still held after the consumer left"
    assert service.limits.limiter.in_flight == 0, "a concurrency permit is still held"


async def test_a_dropped_stream_is_cleaned_up_even_without_aclosing(make_service, env):
    """A direct caller that only `break`s still gets cleaned up, once the
    generator is closed -- which the garbage collector does for it."""
    import asyncio
    import gc

    env(FAULT_RATE="0.0", TEMPERATURE="0.7", SPEND_CEILING_USD="1.0")
    service = make_service()

    events = service.triage_stream(SAMPLE_TEXT)
    async for _ in events:
        break
    del events
    gc.collect()
    await asyncio.sleep(0.05)  # the loop runs the finalizer's aclose()

    assert service.limits.ledger.committed_usd == 0
    assert service.limits.limiter.in_flight == 0
