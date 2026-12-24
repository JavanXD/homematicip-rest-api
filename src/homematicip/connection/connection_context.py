from dataclasses import dataclass, field
from ssl import SSLContext

import httpx2

from homematicip.connection.client_characteristics_builder import (
    ClientCharacteristicsBuilder,
)
from homematicip.connection.client_token_builder import ClientTokenBuilder
from homematicip.connection.connection_url_resolver import ConnectionUrlResolver


class ConnectionContextBuilder:

    @classmethod
    async def build_context_async(
        cls,
        accesspoint_id: str,
        lookup_url: str = "https://lookup.homematic.com:48335/getHost",
        auth_token: str | None = None,
        enforce_ssl: bool = True,
        httpx_client_session: httpx2.AsyncClient | None = None,
        ssl_ctx=None,
        websocket_heartbeat_interval: int = 30,
        websocket_connect_timeout: int = 30,
        websocket_message_stale_timeout: int = 1800,
        websocket_initial_backoff: int = 8,
        websocket_max_backoff: int = 900,
        egress_id: str | None = None,
    ):
        """Create a connection context and resolve cloud hosts."""
        ctx = ConnectionContext(
            accesspoint_id=accesspoint_id,
            egress_id=egress_id,
            client_auth_token=ClientTokenBuilder.build_client_token(accesspoint_id),
            ssl_ctx=ssl_ctx,
            enforce_ssl=enforce_ssl,
            websocket_heartbeat_interval=websocket_heartbeat_interval,
            websocket_connect_timeout=websocket_connect_timeout,
            websocket_message_stale_timeout=websocket_message_stale_timeout,
            websocket_initial_backoff=websocket_initial_backoff,
            websocket_max_backoff=websocket_max_backoff,
        )
        cc = ClientCharacteristicsBuilder.get(accesspoint_id)
        ctx.rest_url, ctx.websocket_url = await ConnectionUrlResolver.lookup_urls_async(
            cc, lookup_url, enforce_ssl, ssl_ctx, httpx_client_session, egress_id
        )
        if auth_token is not None:
            ctx.auth_token = auth_token
        return ctx

    @classmethod
    def build_context(
        cls,
        accesspoint_id: str,
        lookup_url: str = "https://lookup.homematic.com:48335/getHost",
        auth_token: str | None = None,
        enforce_ssl: bool = True,
        ssl_ctx: SSLContext | str | bool | None = None,
        websocket_heartbeat_interval: int = 30,
        websocket_connect_timeout: int = 30,
        websocket_message_stale_timeout: int = 1800,
        websocket_initial_backoff: int = 8,
        websocket_max_backoff: int = 900,
        egress_id: str | None = None,
    ):
        """Create a connection context and resolve cloud hosts."""
        ctx = ConnectionContext(
            accesspoint_id=accesspoint_id,
            egress_id=egress_id,
            client_auth_token=ClientTokenBuilder.build_client_token(accesspoint_id),
            ssl_ctx=ssl_ctx,
            enforce_ssl=enforce_ssl,
            websocket_heartbeat_interval=websocket_heartbeat_interval,
            websocket_connect_timeout=websocket_connect_timeout,
            websocket_message_stale_timeout=websocket_message_stale_timeout,
            websocket_initial_backoff=websocket_initial_backoff,
            websocket_max_backoff=websocket_max_backoff,
        )
        cc = ClientCharacteristicsBuilder.get(accesspoint_id)
        ctx.rest_url, ctx.websocket_url = ConnectionUrlResolver.lookup_urls(
            cc, lookup_url, enforce_ssl, ssl_ctx, egress_id
        )
        if auth_token is not None:
            ctx.auth_token = auth_token
        return ctx


@dataclass
class ConnectionContext:
    auth_token: str | None = field(default=None, repr=False)
    client_auth_token: str | None = field(default=None, repr=False)

    websocket_url: str = "ws://localhost:8765"
    rest_url: str | None = None
    accesspoint_id: str | None = None
    # Stable identifier for the public egress route. Leave unset for the
    # backwards-compatible process-local default coordinator.
    egress_id: str | None = None

    enforce_ssl: bool = True
    ssl_ctx: SSLContext | str | bool | None = None
    websocket_heartbeat_interval: int = 30
    websocket_connect_timeout: int = 30
    websocket_message_stale_timeout: int = 1800
    websocket_initial_backoff: int = 8
    websocket_max_backoff: int = 900

    async def relookup_urls_async(
        self, lookup_url: str = "https://lookup.homematic.com:48335/getHost"
    ) -> bool:
        """Re-resolve cloud hosts using this context's egress coordinator."""
        cc = ClientCharacteristicsBuilder.get(self.accesspoint_id)
        urls = await ConnectionUrlResolver.lookup_urls_async(
            cc, lookup_url, self.enforce_ssl, self.ssl_ctx,
            egress_id=self.egress_id,
        )
        if urls == (self.rest_url, self.websocket_url):
            return False
        self.rest_url, self.websocket_url = urls
        return True
