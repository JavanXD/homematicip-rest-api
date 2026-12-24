import asyncio
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from unittest.mock import patch

import pytest

from homematicip.connection.connection_context import ConnectionContext
from homematicip.connection.connection_url_resolver import ConnectionUrlResolver
from homematicip.connection.rate_limited_rest_connection import (
    RateLimitedRestConnection,
)
from homematicip.connection.throttling import (
    ThrottleCoordinator,
    clear_throttled,
    get_throttle_coordinator,
    throttle_cooldown_remaining,
)
from homematicip.exceptions.connection_exceptions import HmipThrottlingError


def test_default_rest_connections_share_the_same_process_budget():
    context = ConnectionContext(rest_url="https://example.invalid")
    first = RateLimitedRestConnection(context)
    second = RateLimitedRestConnection(context)
    assert first._throttle_coordinator is second._throttle_coordinator
    assert first._throttle_coordinator is get_throttle_coordinator()


def test_clients_on_same_egress_share_but_different_egresses_are_isolated():
    first = RateLimitedRestConnection(
        ConnectionContext(rest_url="https://one.invalid", egress_id="warp-a")
    )
    second = RateLimitedRestConnection(
        ConnectionContext(rest_url="https://two.invalid", egress_id="warp-a")
    )
    third = RateLimitedRestConnection(
        ConnectionContext(rest_url="https://three.invalid", egress_id="direct-isolated-test")
    )
    first._throttle_coordinator.clear_throttled()
    assert first._throttle_coordinator is second._throttle_coordinator
    assert first._throttle_coordinator is not third._throttle_coordinator

    first._throttle_coordinator.record_throttled("42")
    assert 41.0 <= second._throttle_coordinator.cooldown_remaining() <= 42.0
    assert third._throttle_coordinator.cooldown_remaining() == 0.0
    first._throttle_coordinator.clear_throttled()


def test_refill_preserves_fractional_elapsed_time():
    clock = [100.0]
    with patch("homematicip.connection.throttling.time.monotonic", side_effect=lambda: clock[0]):
        coordinator = ThrottleCoordinator(tokens=1, fill_rate=10)
        assert coordinator._try_acquire() is None
        assert coordinator._try_acquire() == 10.0
        clock[0] += 4
        assert coordinator._try_acquire() == 6.0
        clock[0] += 6
        assert coordinator._try_acquire() is None


def test_full_bucket_does_not_bank_excess_refill_time():
    clock = [100.0]
    with patch("homematicip.connection.throttling.time.monotonic", side_effect=lambda: clock[0]):
        coordinator = ThrottleCoordinator(tokens=1, fill_rate=10)
        clock[0] += 104
        assert coordinator._try_acquire() is None
        assert coordinator._try_acquire() == 10.0


def test_new_429_extends_but_never_shortens_cooldown():
    clock = [100.0]
    coordinator = ThrottleCoordinator(tokens=1, fill_rate=10, cooldown=30)
    with patch("homematicip.connection.throttling.time.monotonic", side_effect=lambda: clock[0]):
        coordinator.record_throttled()
        clock[0] += 10
        coordinator.record_throttled()
        assert coordinator.cooldown_remaining() == 30.0


def test_retry_after_delta_seconds_overrides_fallback_cooldown():
    clock = [100.0]
    coordinator = ThrottleCoordinator(cooldown=900)
    with patch("homematicip.connection.throttling.time.monotonic", side_effect=lambda: clock[0]):
        coordinator.record_throttled("35")
        assert coordinator.cooldown_remaining() == 35.0


def test_retry_after_http_date_is_supported():
    coordinator = ThrottleCoordinator(cooldown=900)
    retry_at = datetime.now(UTC) + timedelta(seconds=30)
    coordinator.record_throttled(format_datetime(retry_at, usegmt=True))
    assert 20.0 <= coordinator.cooldown_remaining() <= 30.0


def test_invalid_retry_after_uses_fallback_cooldown():
    clock = [100.0]
    coordinator = ThrottleCoordinator(cooldown=45)
    with patch("homematicip.connection.throttling.time.monotonic", side_effect=lambda: clock[0]):
        coordinator.record_throttled("not-a-date")
        assert coordinator.cooldown_remaining() == 45.0


@pytest.mark.parametrize("retry_after", ["1.5", "-1", "inf", "nan"])
def test_non_standard_retry_after_uses_fallback_cooldown(retry_after):
    clock = [100.0]
    coordinator = ThrottleCoordinator(cooldown=45)
    with patch("homematicip.connection.throttling.time.monotonic", side_effect=lambda: clock[0]):
        coordinator.record_throttled(retry_after)
        assert coordinator.cooldown_remaining() == 45.0


def test_extreme_retry_after_is_capped_to_one_day():
    clock = [100.0]
    coordinator = ThrottleCoordinator(cooldown=45)
    with patch("homematicip.connection.throttling.time.monotonic", side_effect=lambda: clock[0]):
        coordinator.record_throttled("999999999999999999999999999999999999999999")
        assert coordinator.cooldown_remaining() == 86400.0

def test_oversized_integer_retry_after_is_capped_without_overflow():
    clock = [100.0]
    coordinator = ThrottleCoordinator(cooldown=45)
    with patch("homematicip.connection.throttling.time.monotonic", side_effect=lambda: clock[0]):
        coordinator.record_throttled(10**1000)
        assert coordinator.cooldown_remaining() == 86400.0


def test_far_future_retry_after_date_is_capped_to_one_day():
    coordinator = ThrottleCoordinator(cooldown=45)
    retry_at = datetime.now(UTC) + timedelta(days=365)
    coordinator.record_throttled(format_datetime(retry_at, usegmt=True))
    assert 86399.0 <= coordinator.cooldown_remaining() <= 86400.0


@pytest.mark.asyncio
async def test_wait_for_cooldown_blocks_until_deadline():
    coordinator = ThrottleCoordinator(tokens=1, fill_rate=10, cooldown=0.02)
    coordinator.record_throttled()
    await coordinator.wait_for_cooldown()
    assert coordinator.cooldown_remaining() == 0.0


def test_lookup_429_records_retry_after_for_selected_egress(mocker):
    egress_id = "test-lookup-429"
    clear_throttled(egress_id)
    response = mocker.Mock()
    response.status_code = 429
    response.headers = {"Retry-After": "42"}

    with pytest.raises(HmipThrottlingError):
        ConnectionUrlResolver._urls_from_response(response, egress_id)

    assert 41.0 <= throttle_cooldown_remaining(egress_id) <= 42.0
    clear_throttled(egress_id)


@pytest.mark.asyncio
async def test_state_refresh_retry_uses_its_connection_egress(mocker):
    from homematicip.async_home import AsyncHome
    from homematicip.connection.connection_context import ConnectionContext
    from homematicip.exceptions.connection_exceptions import HmipAuthenticationError

    home = AsyncHome()
    home._connection_context = ConnectionContext(egress_id="warp-state-refresh")
    cooldown = mocker.patch(
        "homematicip.async_home.throttle_cooldown_remaining", return_value=0.0
    )

    async def fail_authentication(*, clear_config=False):
        raise HmipAuthenticationError("invalid credentials")

    home.get_current_state_async = fail_authentication

    with pytest.raises(HmipAuthenticationError):
        await home.get_current_state_async_with_retry()

    cooldown.assert_called_once_with("warp-state-refresh")


@pytest.mark.asyncio
async def test_websocket_handshake_429_records_retry_after_for_egress(mocker):
    from unittest.mock import AsyncMock

    import aiohttp

    from homematicip.connection.connection_context import ConnectionContext
    from homematicip.connection.websocket_handler import WebsocketHandler

    egress_id = "test-websocket-429"
    coordinator = get_throttle_coordinator(egress_id)
    coordinator.clear_throttled()

    request_info = mocker.Mock()
    handshake_error = aiohttp.WSServerHandshakeError(
        request_info,
        (),
        status=429,
        message="Too Many Requests",
        headers={"Retry-After": "42"},
    )

    class FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def ws_connect(self, *_args, **_kwargs):
            raise handshake_error

    handler = WebsocketHandler()
    handler._handle_reconnect = AsyncMock(
        side_effect=lambda *_args: handler._stop_event.set()
    )
    mocker.patch(
        "homematicip.connection.websocket_handler.aiohttp.ClientSession",
        return_value=FakeSession(),
    )
    mocker.patch(
        "homematicip.connection.websocket_handler.asyncio.sleep",
        new=AsyncMock(),
    )

    await handler._connect(
        ConnectionContext(
            websocket_url="wss://example.invalid",
            egress_id=egress_id,
        )
    )

    assert 41.0 <= coordinator.cooldown_remaining() <= 42.0
    coordinator.clear_throttled()


@pytest.mark.asyncio
async def test_rest_429_log_does_not_expose_unrelated_response_headers(mocker, caplog):
    import logging

    from homematicip.connection.connection_context import ConnectionContext
    from homematicip.connection.rest_connection import RestConnection
    from homematicip.connection.throttling import clear_throttled
    from homematicip.exceptions.connection_exceptions import HmipThrottlingError

    egress_id = "test-rest-429-log"
    context = ConnectionContext(
        rest_url="https://example.invalid",
        egress_id=egress_id,
    )
    connection = RestConnection(context)
    response = mocker.Mock()
    response.status_code = 429
    response.headers = {
        "Retry-After": "30",
        "Set-Cookie": "session=do-not-log",
        "X-Internal-Token": "sensitive-value",
    }
    response.text = "{}"
    connection._execute_request_async = mocker.AsyncMock(return_value=response)

    with caplog.at_level(logging.ERROR), pytest.raises(HmipThrottlingError):
        await connection.async_post("home/getCurrentState")

    assert "Retry-After: 30" in caplog.text
    assert "do-not-log" not in caplog.text
    assert "sensitive-value" not in caplog.text
    clear_throttled(egress_id)



@pytest.mark.asyncio
async def test_wait_for_request_propagates_cancellation_while_waiting(mocker):
    coordinator = ThrottleCoordinator(tokens=1, fill_rate=60)
    assert coordinator._try_acquire() is None

    sleeping = asyncio.Event()
    release_sleep = asyncio.Event()

    async def blocked_sleep(_delay):
        sleeping.set()
        await release_sleep.wait()

    mocker.patch(
        "homematicip.connection.throttling.asyncio.sleep",
        side_effect=blocked_sleep,
    )
    task = asyncio.create_task(coordinator.wait_for_request())
    await asyncio.wait_for(sleeping.wait(), timeout=1)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_wait_for_cooldown_propagates_cancellation(mocker):
    coordinator = ThrottleCoordinator(cooldown=60)
    coordinator.record_throttled("60")

    sleeping = asyncio.Event()

    async def blocked_sleep(_delay):
        sleeping.set()
        await asyncio.Event().wait()

    mocker.patch(
        "homematicip.connection.throttling.asyncio.sleep",
        side_effect=blocked_sleep,
    )
    task = asyncio.create_task(coordinator.wait_for_cooldown())
    await asyncio.wait_for(sleeping.wait(), timeout=1)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_websocket_stop_cancels_reconnect_while_waiting_for_cooldown(mocker):
    import asyncio
    from unittest.mock import AsyncMock

    from homematicip.connection.connection_context import ConnectionContext
    from homematicip.connection.throttling import ThrottleCoordinator
    from homematicip.connection.websocket_handler import WebsocketHandler

    coordinator = ThrottleCoordinator(cooldown=60)
    coordinator.record_throttled("60")
    entered_wait = asyncio.Event()

    async def wait_for_cooldown():
        entered_wait.set()
        await asyncio.Event().wait()

    coordinator.wait_for_cooldown = AsyncMock(side_effect=wait_for_cooldown)
    mocker.patch(
        "homematicip.connection.websocket_handler.get_throttle_coordinator",
        return_value=coordinator,
    )

    handler = WebsocketHandler()
    await handler.start(ConnectionContext(websocket_url="wss://example.invalid"))
    await asyncio.wait_for(entered_wait.wait(), timeout=1)

    await asyncio.wait_for(handler.stop(), timeout=1)

    assert not handler.is_running()
    assert handler._reconnect_task is None
