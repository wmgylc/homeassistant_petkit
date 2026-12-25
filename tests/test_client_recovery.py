"""Tests for Petkit client session recovery without Home Assistant dependencies."""

from __future__ import annotations

import asyncio
from collections import Counter
import importlib.util
import logging
from pathlib import Path
import sys
from types import ModuleType

import pytest


class _PypetkitError(Exception):
    """Fake base pypetkitapi error."""


class _SessionError(_PypetkitError):
    """Fake library session error (sibling of expired error)."""


class _SessionExpired(_PypetkitError):
    """Fake library session-expired error (sibling of session error)."""


class _FakePetKitClient:
    """Small pypetkitapi stand-in to exercise the integration client."""

    def __init__(self, *args, **kwargs) -> None:
        self._session = object()
        self._login_lock = asyncio.Lock()
        self.calls: Counter[str] = Counter()
        self.login_calls = 0
        self.login_failures = 0
        self.fail_login = False
        self.fail_retry = False
        self.retry_session_error: type[Exception] | None = None
        self.first_error_cls: type[Exception] = _SessionExpired
        self.active_logins = 0
        self.max_concurrent_logins = 0

    async def login(self, valid_code: str | None = None) -> None:
        self.login_calls += 1
        self.active_logins += 1
        self.max_concurrent_logins = max(self.max_concurrent_logins, self.active_logins)
        try:
            await asyncio.sleep(0.01)
            if self.fail_login:
                self.login_failures += 1
                raise RuntimeError("fake-login-error")
            self._session = object()
        finally:
            self.active_logins -= 1

    async def _run(self, name: str) -> str:
        self.calls[name] += 1
        attempt = self.calls[name]
        if attempt == 1:
            self._session = None
            if name == "get_devices_data":

                async def expired_task() -> None:
                    raise self.first_error_cls

                await self._safe_gather([expired_task()], "main_tasks")
            raise self.first_error_cls
        if self.retry_session_error is not None:
            raise self.retry_session_error
        if self.fail_retry:
            raise TimeoutError("credential-secret")
        return name

    async def get_devices_data(self, device_id: int | None = None) -> None:
        await self._run("get_devices_data")

    async def get_iot_mqtt_config(self) -> object:
        return await self._run("get_iot_mqtt_config")

    async def get_live_feed(self, device_id: int) -> object:
        return await self._run("get_live_feed")

    async def send_api_request(self, device_id, action, setting=None) -> bool:
        await self._run("send_api_request")
        return True


def _load_client_class():
    """Load client.py against isolated pypetkitapi and logger stubs."""
    package_name = "_petkit_client_test"
    package = ModuleType(package_name)
    package.__path__ = []
    const = ModuleType(f"{package_name}.const")
    const.LOGGER = logging.getLogger(package_name)
    const.LOGIN_RETRY_INTERVAL = 3600

    api = ModuleType("pypetkitapi")
    api.IotInfo = type("IotInfo", (), {})
    api.LiveFeed = type("LiveFeed", (), {})
    api.PetKitClient = _FakePetKitClient
    api.PetkitSessionError = _SessionError
    api.PetkitSessionExpiredError = _SessionExpired

    previous_api = sys.modules.get("pypetkitapi")
    sys.modules[package_name] = package
    sys.modules[f"{package_name}.const"] = const
    sys.modules["pypetkitapi"] = api
    try:
        source = (
            Path(__file__).resolve().parents[1]
            / "custom_components"
            / "petkit"
            / "client.py"
        )
        spec = importlib.util.spec_from_file_location(f"{package_name}.client", source)
        assert spec and spec.loader
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module.PetkitApiClient
    finally:
        for name in (f"{package_name}.client", f"{package_name}.const", package_name):
            sys.modules.pop(name, None)
        if previous_api is None:
            sys.modules.pop("pypetkitapi", None)
        else:
            sys.modules["pypetkitapi"] = previous_api


PetkitApiClient = _load_client_class()


def test_session_error_classes_are_independent_siblings():
    """Test stubs mirror pypetkitapi 1.31.1 where the two errors do not inherit."""
    assert not issubclass(_SessionExpired, _SessionError)
    assert not issubclass(_SessionError, _SessionExpired)


def test_authenticated_api_methods_share_one_recovery_path():
    """All session-bound public methods use one login-and-retry implementation."""

    async def exercise() -> None:
        cases = (
            ("get_devices_data", lambda client: client.get_devices_data()),
            ("get_iot_mqtt_config", lambda client: client.get_iot_mqtt_config()),
            ("get_live_feed", lambda client: client.get_live_feed(42)),
            (
                "send_api_request",
                lambda client: client.send_api_request(42, "action"),
            ),
        )
        for error_cls in (_SessionError, _SessionExpired):
            for method_name, call in cases:
                client = PetkitApiClient()
                client.first_error_cls = error_cls
                await call(client)
                assert client.calls[method_name] == 2
                assert client.login_calls == 1

    asyncio.run(exercise())


def test_safe_gather_lets_session_expired_escape_and_triggers_relogin():
    """_safe_gather must re-raise PetkitSessionExpiredError so recovery runs."""

    async def exercise() -> None:
        client = PetkitApiClient()
        client.first_error_cls = _SessionExpired
        await client.get_devices_data()
        assert client.calls["get_devices_data"] == 2
        assert client.login_calls == 1

    asyncio.run(exercise())


def test_login_is_serialized_by_login_lock():
    """Concurrent direct login() calls are serialized by _login_lock."""

    async def exercise() -> None:
        client = PetkitApiClient()
        await asyncio.gather(client.login(), client.login(), client.login())
        assert client.login_calls == 3
        assert client.max_concurrent_logins == 1

    asyncio.run(exercise())


def test_concurrent_expiry_uses_one_login():
    """Concurrent expired requests share the successful session refresh."""

    async def exercise() -> None:
        client = PetkitApiClient()
        attempts: Counter[str] = Counter()

        async def operation(name: str) -> str:
            attempts[name] += 1
            if attempts[name] == 1:
                await asyncio.sleep(0.01)
                client._session = None  # noqa: SLF001
                raise _SessionExpired
            return name

        results = await asyncio.gather(
            client.async_call_with_session_recovery(operation, "first"),
            client.async_call_with_session_recovery(operation, "second"),
        )

        assert results == ["first", "second"]
        assert client.login_calls == 1

    asyncio.run(exercise())


def test_successful_library_login_is_logged_once(caplog):
    """A login performed inside a library fallback is visible in integration logs."""

    async def exercise() -> str:
        client = PetkitApiClient()

        async def operation() -> str:
            await client.login()
            return "ok"

        return await client.async_call_with_session_recovery(operation)

    caplog.set_level(logging.INFO, logger="_petkit_client_test")
    assert asyncio.run(exercise()) == "ok"
    assert "session refreshed while operation completed successfully" in caplog.text
    assert "Petkit login failed" not in caplog.text


def test_successful_session_recovery_does_not_log_login_failure(caplog):
    """Successful re-login and retry must not also produce a failure log."""

    async def exercise() -> None:
        await PetkitApiClient().get_live_feed(42)

    caplog.set_level(logging.INFO, logger="_petkit_client_test")
    asyncio.run(exercise())

    assert "Petkit session recovery succeeded" in caplog.text
    assert "Petkit login failed" not in caplog.text
    assert "Petkit session recovery failed" not in caplog.text


def test_non_session_failure_is_not_retried():
    """Only the library's explicit expired-session error triggers login recovery."""

    async def exercise() -> None:
        client = PetkitApiClient()
        calls = 0

        async def operation() -> None:
            nonlocal calls
            calls += 1
            raise TimeoutError

        with pytest.raises(TimeoutError):
            await client.async_call_with_session_recovery(operation)

        assert calls == 1
        assert client.login_calls == 0

    asyncio.run(exercise())


def test_login_failure_is_sanitized_and_schedules_fallback(caplog):
    """Login failures expose only the exception type and schedule a fallback."""
    client = PetkitApiClient()
    client.fail_login = True
    caplog.set_level(logging.ERROR, logger="_petkit_client_test")

    async def exercise() -> None:
        with pytest.raises(RuntimeError, match="fake-login-error"):
            await client.get_live_feed(42)
        assert client.login_retry_pending
        await client.async_stop()

    asyncio.run(exercise())

    assert client.calls["get_live_feed"] == 1
    assert "Petkit login failed" in caplog.text
    assert "RuntimeError" in caplog.text
    assert "fake-login-error" not in caplog.text


def test_hourly_login_retry_repeats_until_success(caplog):
    """One shared hourly retry continues until login recovers, without API retries."""

    async def exercise() -> None:
        client = PetkitApiClient(retry_interval=0.01)
        client.fail_login = True
        retry_states: list[bool] = []

        async def on_retry_state(pending: bool) -> None:
            retry_states.append(pending)

        client.set_login_retry_callback(on_retry_state)
        try:
            with pytest.raises(RuntimeError, match="fake-login-error"):
                await client.get_live_feed(42)

            with pytest.raises(RuntimeError, match="retry is scheduled"):
                await client.get_live_feed(42)
            assert client.calls["get_live_feed"] == 1
            assert client.login_calls == 1

            while client.login_failures < 2:
                await asyncio.sleep(0)
            assert client.login_retry_pending

            client.fail_login = False
            while client.login_retry_pending:
                await asyncio.sleep(0)

            assert client.login_calls == 3
            assert retry_states == [True, False]
        finally:
            await client.async_stop()

    caplog.set_level(logging.INFO, logger="_petkit_client_test")
    asyncio.run(exercise())

    assert "Petkit hourly login retry failed (RuntimeError)" in caplog.text
    assert "Petkit login retry succeeded" in caplog.text
    assert "fake-login-error" not in caplog.text


def test_retry_is_limited_to_once_and_reports_failure_type_only(caplog):
    """A failed retry is logged once with a sanitized exception type."""
    client = PetkitApiClient()
    client.fail_retry = True
    caplog.set_level(logging.ERROR, logger="_petkit_client_test")

    with pytest.raises(TimeoutError, match="credential-secret"):
        asyncio.run(client.get_live_feed(42))

    assert client.calls["get_live_feed"] == 2
    assert client.login_calls == 1
    assert "after new login (TimeoutError)" in caplog.text
    assert "credential-secret" not in caplog.text


def test_retry_session_expired_does_not_schedule_hourly_cooldown(caplog):
    """If relogin succeeds but the immediate retry still hits session expiry, do not freeze."""
    client = PetkitApiClient()
    client.retry_session_error = _SessionExpired
    caplog.set_level(logging.ERROR, logger="_petkit_client_test")

    async def exercise() -> None:
        with pytest.raises(_SessionExpired):
            await client.get_live_feed(42)
        assert not client.login_retry_pending
        assert client.calls["get_live_feed"] == 2
        assert client.login_calls == 1

    asyncio.run(exercise())
    assert "after new login (_SessionExpired)" in caplog.text


def test_validate_session_reentry_does_not_deadlock():
    """Library validate_session holds _login_lock before calling self.login()."""

    async def exercise() -> None:
        client = PetkitApiClient()
        async with client._login_lock:  # noqa: SLF001
            await asyncio.wait_for(client.login(), timeout=1.0)
        assert client.login_calls == 1

    asyncio.run(exercise())
