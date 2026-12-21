"""The composition root: the order the reliability layers wrap the provider.

The order is the lesson. From outside in:

    idempotency  ->  spend ceiling  ->  breaker + retry  ->  semaphore  ->  SDK

  * Idempotency outermost. A cached result must cost nothing: no permit, no
    budget, no upstream call. Put it inside the semaphore and a burst of
    duplicate retries queues up to be told something we already knew.

  * Spend ceiling next. It reserves before the attempt, so the refusal
    happens before the money is spent. Note it wraps the *retry loop*: every
    attempt is charged, because every attempt costs real tokens. Charging only
    the successful one is how a retry storm goes unnoticed.

  * Breaker and retry together. Retry asks the breaker before each attempt,
    so an outage stops the loop instead of feeding it.

  * Semaphore innermost, held around the upstream call alone. It bounds what
    reaches the provider, which is the scarce thing.

  * Rate limit inside the semaphore, immediately before the call. Every
    attempt takes a slot, retries included, because the provider counts
    every request it receives.
"""

from __future__ import annotations

from typing import Any, AsyncIterator

from app.config import Settings, get_settings
from app.providers.anthropic_p import AnthropicProvider
from app.providers.base import Provider
from app.providers.openai_p import OpenAIProvider
from app.reliability.breaker import CircuitBreaker, CircuitOpenError
from app.reliability.idempotency import IdempotencyStore, build_redis, make_key
from app.reliability.limits import Limits, SpendCeilingExceeded
from app.reliability.retry import RetryExhaustedError, RetryPolicy, with_retry
from app.schema import StreamEvent, TriageResult


def build_provider(provider_name: str) -> Provider | None:
    """The one place a dialect name becomes a concrete adapter.

    Imports are local so a process imports only the SDK of the dialect it is
    configured for. Until stage 7 is done, the OpenAI stub never loads for a
    service running the Anthropic dialect.

    Note what is NOT here: no reliability logic, no branching anywhere above
    this function. Everything from the semaphore upward is written against the
    Provider Protocol, so adding a dialect costs one adapter and one line here.
    """
    if not provider_name:
        return None

    providers = {
        "openai": OpenAIProvider,
        "anthropic": AnthropicProvider,
    }

    if provider_name not in providers:
        raise ValueError(f"Unknown provider: {provider_name}, expected providers: {providers.keys()}")

    return providers[provider_name](get_settings())


class TriageService:
    """Holds the provider and the reliability layers for the process."""

    def __init__(
        self,
        *,
        provider: Provider | None = None,
        fallback: Provider | None = None,
        settings: Settings | None = None,
        store: IdempotencyStore | None = None,
        limits: Limits | None = None,
        breaker: CircuitBreaker | None = None,
        fallback_breaker: CircuitBreaker | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.provider = provider or build_provider(self.settings.provider)
        if fallback:
            self.fallback = fallback
        elif self.settings.fallback_provider:
            self.fallback = build_provider(self.settings.fallback_provider)
        else:
            self.fallback = None
        self.store = store or IdempotencyStore(build_redis(self.settings))
        self.limits = limits or Limits.from_settings(self.settings)
        self.breaker = breaker or CircuitBreaker(name="anthropic")
        self.fallback_breaker = fallback_breaker or CircuitBreaker(name="fallback")
        self.policy = RetryPolicy(max_retries=self.settings.max_retries)
        # Salts the cache key with the settings that change the answer, so a
        # run at a different temperature or model does not serve the previous
        # run's cached result.
        self._key_salt = f"{self.settings.model}:{self.settings.temperature}"

    # --- unary ------------------------------------------------------------

    async def triage(self, text: str, *, idem_key: str | None = None) -> tuple[TriageResult, bool]:
        """Triage `text`. Returns `(result, served_from_cache)`.

        With an idempotency key, the second call returns the stored object and
        makes no upstream call at all.
        """
        key = make_key(text, idem_key=idem_key, salt=self._key_salt)
        return await self.store.get_or_call(key, lambda: self._attempt_with_limits(text, idem_key))

    async def _attempt_with_limits(self, text: str, idem_key: str | None) -> TriageResult:
        """One logical request: budget, breaker+retry, semaphore, upstream."""

        async def one_attempt(provider: Provider) -> TriageResult:
            # Reserve worst-case budget BEFORE the call. Raises rather than
            # reporting an overrun after the fact.
            reserved = await self.limits.ledger.reserve()
            settled = False
            try:
                async with self.limits.limiter():
                    await self._rate_slot()
                    result, in_tok, out_tok = await provider.extract_with_usage(text, idem_key=idem_key)
                await self.limits.ledger.settle(reserved, in_tok, out_tok)
                settled = True
                return result
            finally:
                if not settled:
                    await self.limits.ledger.release(reserved)

        try:
            return await with_retry(lambda: one_attempt(self.provider), policy=self.policy, breaker=self.breaker)
        except (RetryExhaustedError, CircuitOpenError):
            if not self.fallback:
                raise

            return await with_retry(
                lambda: one_attempt(self.fallback), policy=self.policy, breaker=self.fallback_breaker
            )

    # --- streaming --------------------------------------------------------

    async def triage_stream(self, text: str) -> AsyncIterator[StreamEvent]:
        """Stream a triage result.

        No retry and no cache on this path: a stream has already started
        delivering bytes to the caller, so a transparent retry would replay a
        different answer mid-response. A truncated stream surfaces as an
        `error` event, which is what `test_stream.py` asserts.

        Not charged against the spend ceiling: the stream does not report its
        token usage, so there is nothing to reserve or settle. A known gap, not
        an oversight -- README's "Known gaps" says what closing it would take.

        The caller is expected to have run `breaker.before_call()` already --
        the route does, so it can answer 503 with a real status code before any
        bytes go out. Once a StreamingResponse has started there is no status
        code left to change.
        """
        reserved = await self.limits.ledger.reserve()
        settled = False
        try:
            async with self.limits.limiter():
                await self._rate_slot()
                upstream_failed = False
                async for event in self.provider.stream(text):
                    if event.type == "done" and event.input_tokens is not None and event.output_tokens is not None:
                        await self.limits.ledger.settle(reserved, event.input_tokens, event.output_tokens)
                        settled = True
                    elif event.type == "error" and event.transient is not False:
                        upstream_failed = True
                    yield event
            # A permanent error still counts as success here: upstream answered,
            # and it was the request that could not be served. Only a transient
            # error is evidence that upstream is sick.
            if upstream_failed:
                await self.breaker.record_failure()
            else:
                await self.breaker.record_success()
        finally:
            if not settled:
                await self.limits.ledger.release(reserved)

    async def _rate_slot(self) -> None:
        if self.limits.rate is not None:
            await self.limits.rate.acquire()

    async def aclose(self) -> None:
        await self.provider.aclose()
        if self.fallback:
            await self.fallback.aclose()
