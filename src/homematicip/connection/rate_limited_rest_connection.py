import httpx2

from homematicip.connection import RATE_LIMITER_FILL_RATE, RATE_LIMITER_TOKENS
from homematicip.connection.connection_context import ConnectionContext
from homematicip.connection.rest_connection import RestConnection, RestResult
from homematicip.connection.throttling import (
    ThrottleCoordinator,
    get_throttle_coordinator,
)


class RateLimitedRestConnection(RestConnection):
    def __init__(
        self,
        context: ConnectionContext,
        tokens: int = RATE_LIMITER_TOKENS,
        fill_rate: int = RATE_LIMITER_FILL_RATE,
        httpx_client_session: httpx2.AsyncClient | None = None,
    ):
        """Initialize a REST connection using its egress-scoped request governor.

        Explicit custom limiter settings retain an isolated coordinator. Normal
        clients share the coordinator selected by context.egress_id.
        """
        super().__init__(context, httpx_client_session=httpx_client_session)
        if tokens == RATE_LIMITER_TOKENS and fill_rate == RATE_LIMITER_FILL_RATE:
            self._throttle_coordinator = get_throttle_coordinator(context.egress_id)
        else:
            self._throttle_coordinator = ThrottleCoordinator(
                tokens=tokens, fill_rate=fill_rate
            )

    async def async_post(
        self,
        url: str,
        data: dict | None = None,
        custom_header: dict | None = None,
    ) -> RestResult:
        """Wait for the egress-scoped request budget, then post to the cloud."""
        await self._throttle_coordinator.wait_for_request()
        return await super().async_post(url, data, custom_header)
