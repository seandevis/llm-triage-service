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

from dataclasses import replace
from typing import Any, AsyncIterator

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
    """The second vendor, or None when FALLBACK_PROVIDER is empty.

    The adapter is built from a copy of the settings that names the fallback's
    own dialect, model and base URL, so nothing of the primary's leaks into it.
    `replace` re-runs Settings validation, so a fallback pointed at a real host
    still needs ALLOW_REAL_API=true, same as the primary.
    """
    if not settings.fallback_provider:
        return None
    base_url = settings.fallback_base_url
    return build_provider(
        replace(
            settings,
            provider=settings.fallback_provider,
            model=settings.fallback_model or settings.model,
            provider_base_url=settings.provider_base_url if base_url is None else base_url,
        )
    )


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
        self.store = store or IdempotencyStore(build_redis(self.settings))
        self.limits = limits or Limits.from_settings(self.settings)
        self.breaker = breaker or CircuitBreaker(name="anthropic")
        # The second vendor, if any. It gets a breaker of its own: sharing the
        # primary's would mean the outage we are routing around also closes the
        # door on the fallback.
        self.fallback = fallback if fallback is not None else build_fallback(self.settings)
        self.fallback_breaker = fallback_breaker or CircuitBreaker(
            name=self.settings.fallback_provider or "fallback"
        )
        self.fallback_answers = 0  # requests the fallback answered; shown by /health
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
        """One logical request, answered by the primary or, if it is down, the fallback.

        "Down" means exactly two things: the primary's retries ran out
        (RetryExhaustedError) or its breaker is open (CircuitOpenError). Anything
        else -- a refusal, an answer that will not validate, a spend refusal --
        is about the request, not the provider, and the fallback would meet the
        same problem, so it propagates untouched.
        """
        try:
            return await self._run(self.provider, self.breaker, text, idem_key)
        except (RetryExhaustedError, CircuitOpenError):
            if self.fallback is None:
                raise
        result = await self._run(self.fallback, self.fallback_breaker, text, idem_key)
        self.fallback_answers += 1
        return result

    async def _run(
        self, provider: Provider, breaker: CircuitBreaker, text: str, idem_key: str | None
    ) -> TriageResult:
        """Budget, breaker+retry, semaphore, upstream -- for one provider.

        Both vendors go through here, so the spend ceiling, the concurrency
        limit and the rate limit apply to a fallback answer exactly as they do
        to a primary one.
        """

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
        """Stream a triage result.

        No retry and no cache on this path: a stream has already started
        delivering bytes to the caller, so a transparent retry would replay a
        different answer mid-response. A truncated stream surfaces as an
        `error` event, which is what `test_stream.py` asserts.

        Charged against the same spend ceiling as `triage`: the worst case is
        reserved before anything reaches the provider (SpendCeilingExceeded is
        raised on the first iteration), the real cost is settled from the token
        usage the provider puts on the `done` event, and a stream that fails or
        is abandoned gives its reservation back.

        Cleanup (releasing the reservation, the permit and the rate slot) runs
        when the generator is closed. Iterate it to the end, or wrap it in
        `contextlib.aclosing(...)` so an early `break` or a cancelled consumer
        closes it at once rather than whenever the garbage collector gets to it.
        The route does this; a direct caller should too.

        The caller is expected to have run `breaker.before_call()` already --
        the route does, so it can answer 503 with a real status code before any
        bytes go out. Once a StreamingResponse has started there is no status
        code left to change.
        """
        ledger = self.limits.ledger
        reserved = await ledger.reserve()
        settled = False
        upstream_failed = False
        try:
            async with self.limits.limiter():
                await self._rate_slot()
                async for event in self.provider.stream(text):
                    if event.type == "error" and event.transient is not False:
                        upstream_failed = True
                    if event.type == "done" and not settled:
                        # Settle before handing `done` over, so the cost is
                        # booked even if the caller stops reading right here.
                        # A provider that did not report usage is charged the
                        # worst case it reserved, never zero: unknown is not free.
                        in_tok = event.input_tokens
                        out_tok = event.output_tokens
                        await ledger.settle(
                            reserved,
                            ledger.estimated_input_tokens if in_tok is None else in_tok,
                            ledger.max_tokens if out_tok is None else out_tok,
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
        await self.provider.aclose()
        if self.fallback is not None:
            await self.fallback.aclose()
