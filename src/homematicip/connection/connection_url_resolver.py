from ssl import SSLContext

import httpx2

from homematicip.connection import get_ssl_verify
from homematicip.connection.throttling import get_throttle_coordinator
from homematicip.exceptions.connection_exceptions import (
    HmipConnectionError,
    HmipThrottlingError,
)


class ConnectionUrlResolver:
    """Lookup REST and websocket URLs."""

    @staticmethod
    async def lookup_urls_async(
        client_characteristics: dict,
        lookup_url: str,
        enforce_ssl: bool = True,
        ssl_context: SSLContext | None = None,
        httpx_client_session: httpx2.AsyncClient | None = None,
        egress_id: str | None = None,
    ) -> tuple[str, str]:
        """Resolve cloud hosts through the selected egress request governor."""
        verify = ConnectionUrlResolver._get_verify(enforce_ssl, ssl_context)
        coordinator = get_throttle_coordinator(egress_id)
        await coordinator.wait_for_request()
        try:
            if httpx_client_session is None:
                async with httpx2.AsyncClient(verify=verify) as client:
                    result = await client.post(lookup_url, json=client_characteristics)
            else:
                result = await httpx_client_session.post(
                    lookup_url, json=client_characteristics
                )
            return ConnectionUrlResolver._urls_from_response(result, egress_id)
        except httpx2.HTTPError as err:
            raise HmipConnectionError(
                f"Lookup of the cloud hosts failed: {err}"
            ) from err

    @staticmethod
    def _urls_from_response(
        result: httpx2.Response, egress_id: str | None = None
    ) -> tuple[str, str]:
        if result.status_code == 429:
            get_throttle_coordinator(egress_id).record_throttled(
                result.headers.get("Retry-After")
            )
            raise HmipThrottlingError
        try:
            result.raise_for_status()
            js = result.json()
            return js["urlREST"], js["urlWebSocket"]
        except (ValueError, KeyError, TypeError) as err:
            raise HmipConnectionError(
                f"Lookup of the cloud hosts returned an unexpected answer: {err!r}"
            ) from err
        except httpx2.HTTPStatusError as err:
            raise HmipConnectionError(
                f"Lookup of the cloud hosts failed: {err}"
            ) from err

    @staticmethod
    def lookup_urls(
        client_characteristics: dict,
        lookup_url: str,
        enforce_ssl: bool = True,
        ssl_context=None,
        egress_id: str | None = None,
    ) -> tuple[str, str]:
        """Synchronous lookup, also subject to the selected egress budget."""
        verify = ConnectionUrlResolver._get_verify(enforce_ssl, ssl_context)
        coordinator = get_throttle_coordinator(egress_id)
        coordinator.wait_for_request_sync()
        try:
            result = httpx2.post(
                lookup_url, json=client_characteristics, verify=verify
            )
            return ConnectionUrlResolver._urls_from_response(result, egress_id)
        except httpx2.HTTPError as err:
            raise HmipConnectionError(
                f"Lookup of the cloud hosts failed: {err}"
            ) from err

    @staticmethod
    def _get_verify(enforce_ssl: bool, ssl_context):
        return get_ssl_verify(enforce_ssl, ssl_context)
