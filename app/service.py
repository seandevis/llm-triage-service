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

  * Both providers share the cache and limits. Each has its own breaker.
"""

from __future__ import annotations

import contextlib
from dataclasses import replace
from typing import AsyncIterator

from app.config import Settings, get_settings
from app.providers.base import Provider
from app.reliability.breaker import CircuitBreaker, CircuitOpenError
from app.reliability.idempotency import IdempotencyStore, build_redis, make_key
from app.reliability.limits import Limits, SpendCeilingExceeded
from app.reliability.retry import RetryExhaustedError, RetryPolicy, with_retry
from app.schema import StreamEvent, TriageResult


def build_provider(settings: Settings) -> Provider:
    """The one place a dialect name becomes a concrete adapter.

    Imports are local so a process imports only the SDK of the dialect it is
    configured for. Until stage 7 is done, the OpenAI stub never loads for a
    service running the Anthropic dialect.

    Note what is NOT here: no reliability logic, no branching anywhere above
    this function. Everything from the semaphore upward is written against the
    Provider Protocol, so adding a dialect costs one adapter and one line here.
    """
    if settings.provider == "openai":
        from app.providers.openai_p import OpenAIProvider

        return OpenAIProvider(settings)
    from app.providers.anthropic_p import AnthropicProvider

    return AnthropicProvider(settings)


def build_fallback(settings: Settings) -> Provider | None:
    if not settings.fallback_provider:
        return None
    return build_provider(
        replace(
            settings,
            provider=settings.fallback_provider,
            model=settings.fallback_model or settings.model,
        )
    )


# Refusals, invalid output and budget limits must never trigger failover.
_OUTAGE = (RetryExhaustedError, CircuitOpenError)


class TriageService:
    """Holds the provider and the reliability layers for the process."""

    def __init__(
        self,
        *,
        provider: Provider | None = None,
        settings: Settings | None = None,
        store: IdempotencyStore | None = None,
        limits: Limits | None = None,
        breaker: CircuitBreaker | None = None,
        fallback: Provider | None = None,
        fallback_breaker: CircuitBreaker | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.provider = provider or build_provider(self.settings)
        self.fallback = fallback if fallback is not None else build_fallback(self.settings)
        self.store = store or IdempotencyStore(build_redis(self.settings))
        self.limits = limits or Limits.from_settings(self.settings)
        self.breaker = breaker or CircuitBreaker(name=self.settings.provider)
        self.fallback_breaker = fallback_breaker or CircuitBreaker(
            name=f"fallback:{self.settings.fallback_provider or 'injected'}"
        )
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
        return await self.store.get_or_call(
            key, lambda: self._attempt_with_limits(text, idem_key)
        )

    async def _attempt_with_limits(self, text: str, idem_key: str | None) -> TriageResult:
        try:
            return await self._attempt_on(self.provider, self.breaker, text, idem_key)
        except _OUTAGE:
            if self.fallback is None:
                raise
        return await self._attempt_on(self.fallback, self.fallback_breaker, text, idem_key)

    async def _attempt_on(
        self,
        provider: Provider,
        breaker: CircuitBreaker,
        text: str,
        idem_key: str | None,
    ) -> TriageResult:
        async def one_attempt() -> TriageResult:
            # Reserve worst-case budget BEFORE the call. Raises rather than
            # reporting an overrun after the fact.
            reserved = await self.limits.ledger.reserve()
            settled = False
            try:
                async with self.limits.limiter():
                    await self._rate_slot()
                    result, in_tok, out_tok = await provider.extract_with_usage(
                        text, idem_key=idem_key
                    )
                await self.limits.ledger.settle(reserved, in_tok, out_tok)
                settled = True
                return result
            finally:
                if not settled:
                    await self.limits.ledger.release(reserved)

        return await with_retry(one_attempt, policy=self.policy, breaker=breaker)

    # --- streaming --------------------------------------------------------

    async def triage_stream(self, text: str) -> AsyncIterator[StreamEvent]:
        """Reserve before the first event and settle before yielding the result.

        Switching providers mid-stream could mix two responses. A completed
        stream without usage costs the full reservation. On disconnect we
        release the reservation even though the provider may still bill us.
        """
        ledger = self.limits.ledger
        reserved = await ledger.reserve()
        settled = False
        upstream_failed = False
        try:
            async with self.limits.limiter():
                await self._rate_slot()
                # Close the upstream stream immediately if the client disconnects.
                async with contextlib.aclosing(self.provider.stream(text)) as events:
                    async for event in events:
                        if event.type == "error" and event.transient is not False:
                            upstream_failed = True
                        if not settled and (
                            event.type == "done"
                            or (event.type == "error" and event.usage is not None)
                        ):
                            if event.usage is not None:
                                await ledger.settle(
                                    reserved, event.usage.input_tokens, event.usage.output_tokens
                                )
                            else:
                                await ledger.settle(
                                    reserved, ledger.estimated_input_tokens, ledger.max_tokens
                                )
                            settled = True
                        yield event
        finally:
            if not settled:
                await ledger.release(reserved)
        # A permanent error still counts as success here: upstream answered,
        # and it was the request that could not be served. Only a transient
        # error is evidence that upstream is sick.
        if upstream_failed:
            await self.breaker.record_failure()
        else:
            await self.breaker.record_success()

    async def _rate_slot(self) -> None:
        if self.limits.rate is not None:
            await self.limits.rate.acquire()

    async def aclose(self) -> None:
        # The fallback's client must close even if the primary's close fails.
        try:
            await self.provider.aclose()
        finally:
            if self.fallback is not None:
                await self.fallback.aclose()
