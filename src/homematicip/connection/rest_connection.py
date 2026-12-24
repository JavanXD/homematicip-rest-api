import contextlib
import json
import logging
from dataclasses import dataclass, field
from ssl import SSLContext
from typing import Any

import httpx2

from homematicip.connection import (
    ATTR_ACCESSPOINT_ID,
    ATTR_AUTH_TOKEN,
    ATTR_CLIENT_AUTH,
    THROTTLE_STATUS_CODE,
    get_ssl_verify,
)
from homematicip.connection.connection_context import ConnectionContext
from homematicip.connection.throttling import get_throttle_coordinator
from homematicip.exceptions.connection_exceptions import HmipThrottlingError

LOGGER = logging.getLogger(__name__)

MAX_LOGGED_BODY_LENGTH = 2000

SENSITIVE_LOG_KEYS = {
    "accessPointId",
    "ACCESSPOINT-ID",
    "authToken",
    "AUTHTOKEN",
    "authorizationPin",
    "clientAuthToken",
    "CLIENTAUTH",
    "clientId",
    "deviceId",
    "id",
    "pin",
    "PIN",
    "sgtin",
}


@dataclass
class RestResult:
    status: int = -1
    status_text: str = ""
    json: dict | None = None
    exception: Exception | None = None
    success: bool = False
    text: str = ""

    def __post_init__(self):
        self.status_text = httpx2.codes.get_reason_phrase(self.status)
        if self.status_text == "":
            self.status_text = "No status code"
        self.success = 200 <= self.status < 300

    @property
    def error_code(self) -> str | None:
        """The errorCode the cloud sent with a failed request, None if there is none."""
        if self.success:
            return None
        with contextlib.suppress(ValueError, KeyError, TypeError):
            if error_code := json.loads(self.text)["errorCode"]:
                return str(error_code)
        return None


@dataclass
class RestConnection:
    _context: ConnectionContext | None = None
    _headers: dict[str, str] = field(default=None, repr=False)
    _verify = None
    _log_status_exceptions = True
    _httpx_client_session: httpx2.AsyncClient | None = None

    def __init__(
        self,
        context: ConnectionContext,
        httpx_client_session: httpx2.AsyncClient | None = None,
        log_status_exceptions: bool = True,
    ):
        """Initialize the RestConnection object."""
        LOGGER.debug("Initialize new RestConnection")
        self.update_connection_context(context)
        self._log_status_exceptions = log_status_exceptions
        self._httpx_client_session = httpx_client_session

    def update_connection_context(self, context: ConnectionContext) -> None:
        self._context = context
        self._headers = self._get_header(context)
        self._verify = self._get_verify(context.enforce_ssl, context.ssl_ctx)

    @staticmethod
    def _get_header(context: ConnectionContext) -> dict[str, str]:
        return {
            "content-type": "application/json",
            "VERSION": "12",
            ATTR_AUTH_TOKEN: context.auth_token,
            ATTR_CLIENT_AUTH: context.client_auth_token,
            ATTR_ACCESSPOINT_ID: context.accesspoint_id,
        }

    def get_header(self) -> dict[str, str]:
        return self._headers

    @staticmethod
    def _redact_response_body(text: str) -> str:
        if not text:
            return "<empty>"
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            return RestConnection._truncate(text)
        return RestConnection._truncate(
            json.dumps(RestConnection._redact_sensitive_data(parsed))
        )

    @staticmethod
    def _truncate(text: str) -> str:
        if len(text) <= MAX_LOGGED_BODY_LENGTH:
            return text
        return f"{text[:MAX_LOGGED_BODY_LENGTH]}... (truncated)"

    @staticmethod
    def _redact_sensitive_data(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: (
                    "REDACTED"
                    if key in SENSITIVE_LOG_KEYS and item is not None
                    else RestConnection._redact_sensitive_data(item)
                )
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [RestConnection._redact_sensitive_data(item) for item in value]
        return value

    async def async_post(
        self,
        url: str,
        data: dict | None = None,
        custom_header: dict | None = None,
    ) -> RestResult:
        """Send a POST request and return a RestResult."""
        full_url = self._build_url(self._context.rest_url, url)
        try:
            data_logging = self._redact_sensitive_data(data or {})
            header = self._headers if custom_header is None else custom_header
            LOGGER.debug("Sending post request to url %s. Data is: %s", full_url, data_logging)
            response = await self._execute_request_async(full_url, data, header)
            LOGGER.debug("Got response %s.", response.status_code)

            if response.status_code == THROTTLE_STATUS_CODE:
                LOGGER.error(
                    "Got error 429 (Throttling active). Retry-After: %s. Response body: %s",
                    response.headers.get("Retry-After", "<absent>"),
                    self._redact_response_body(response.text),
                )
                coordinator = getattr(self, "_throttle_coordinator", None)
                if coordinator is None:
                    coordinator = get_throttle_coordinator(self._context.egress_id)
                coordinator.record_throttled(response.headers.get("Retry-After"))
                raise HmipThrottlingError

            response.raise_for_status()
            result = RestResult(status=response.status_code)
            with contextlib.suppress(json.JSONDecodeError):
                result.json = response.json()
            return result
        except httpx2.RequestError as exc:
            LOGGER.error("An error occurred while requesting %r.", exc.request.url)
            return RestResult(status=-1, exception=exc)
        except httpx2.HTTPStatusError as exc:
            if self._log_status_exceptions:
                LOGGER.error(
                    "Error response %s while requesting %r with data %s. Response body: %s",
                    exc.response.status_code,
                    exc.request.url,
                    data_logging if data_logging is not None else "<no-data>",
                    self._redact_response_body(exc.response.text),
                )
            return RestResult(
                status=exc.response.status_code,
                exception=exc,
                text=exc.response.text,
            )

    async def _execute_request_async(
        self, url: str, data: dict | None = None, header: dict | None = None
    ):
        if self._httpx_client_session is None:
            async with httpx2.AsyncClient(verify=self._verify) as client:
                return await client.post(url, json=data, headers=header)
        return await self._httpx_client_session.post(url, json=data, headers=header)

    @staticmethod
    def _build_url(base_url: str, path: str) -> str:
        return f"{base_url}/hmip/{path}"

    @staticmethod
    def _get_verify(enforce_ssl: bool, ssl_context) -> SSLContext | bool:
        return get_ssl_verify(enforce_ssl, ssl_context)
