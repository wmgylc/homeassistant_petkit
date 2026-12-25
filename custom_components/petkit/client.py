"""Petkit API client with shared session-expiry recovery."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from types import TracebackType
from typing import Any, Self, TypeVar

from pypetkitapi import (
    IotInfo,
    LiveFeed,
    PetKitClient,
    PetkitSessionError,
    PetkitSessionExpiredError,
)

from .const import LOGGER, LOGIN_RETRY_INTERVAL

SESSION_ERRORS = (PetkitSessionError, PetkitSessionExpiredError)

_ResultT = TypeVar("_ResultT")


class PetkitLoginRetryPendingError(RuntimeError):
    """Raised while the shared client is waiting for its next login retry."""


class _ReentrantAsyncLock:
    """Task-reentrant asyncio lock compatible with pypetkitapi's ``_login_lock``."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._owner: asyncio.Task[Any] | None = None
        self._depth = 0

    def locked(self) -> bool:
        """Return whether the lock is currently held."""
        return self._lock.locked()

    async def acquire(self) -> bool:
        """Acquire the lock, allowing re-entry by the owning asyncio task."""
        current = asyncio.current_task()
        if self._owner is current and current is not None:
            self._depth += 1
            return True
        await self._lock.acquire()
        self._owner = current
        self._depth = 1
        return True

    def release(self) -> None:
        """Release one level of acquisition by the owning asyncio task."""
        if self._depth > 1:
            self._depth -= 1
            return
        self._depth = 0
        self._owner = None
        self._lock.release()

    async def __aenter__(self) -> Self:
        await self.acquire()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.release()


class PetkitApiClient(PetKitClient):
    """Share session recovery and retry failed logins hourly."""

    def __init__(
        self,
        *args: Any,
        retry_interval: float = LOGIN_RETRY_INTERVAL,
        task_factory: Callable[[Any], asyncio.Task] | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the client and track successful logins."""
        super().__init__(*args, **kwargs)
        self._login_lock = _ReentrantAsyncLock()
        self._session_generation = 0
        self._task_factory = task_factory or asyncio.create_task
        self._login_retry_interval = retry_interval
        self._login_retry_pending = False
        self._login_retry_task: asyncio.Task[None] | None = None
        self._login_retry_callback: Callable[[bool], Awaitable[None]] | None = None

    @property
    def login_retry_pending(self) -> bool:
        """Return whether the client is waiting for its hourly login retry."""
        return self._login_retry_pending

    def set_login_retry_callback(
        self, callback: Callable[[bool], Awaitable[None]]
    ) -> None:
        """Set the integration callback for login-retry state changes."""
        self._login_retry_callback = callback

    async def _notify_login_retry_state(self, pending: bool) -> None:
        """Notify the integration without letting callback errors break login."""
        if self._login_retry_callback is None:
            return
        try:
            await self._login_retry_callback(pending)
        except Exception as exception:  # noqa: BLE001
            LOGGER.error(
                "Petkit login retry state callback failed (%s)",
                type(exception).__name__,
            )

    async def _async_login_once(
        self,
        valid_code: str | None = None,
        *,
        scheduled_retry: bool = False,
    ) -> None:
        """Perform one login and update the shared session generation."""
        try:
            await super().login(valid_code)
        except Exception as exception:
            message = (
                "Petkit hourly login retry failed (%s)"
                if scheduled_retry
                else "Petkit login failed (%s)"
            )
            LOGGER.error(message, type(exception).__name__)
            raise
        self._session_generation += 1

    async def _async_login_unlocked(self, valid_code: str | None = None) -> None:
        """Perform a login while the caller already holds ``_login_lock``."""
        if self._login_retry_pending:
            raise PetkitLoginRetryPendingError("Petkit login retry is scheduled")
        await self._async_login_once(valid_code)

    async def login(self, valid_code: str | None = None) -> None:
        """Track successful logins, including those initiated by the library."""
        try:
            async with self._login_lock:
                await self._async_login_unlocked(valid_code)
        except PetkitLoginRetryPendingError:
            raise
        except Exception:
            await self._async_schedule_login_retry()
            raise

    async def _async_schedule_login_retry(self) -> None:
        """Start one shared retry loop after the first failed login."""
        async with self._login_lock:
            if self._login_retry_pending:
                return
            self._login_retry_pending = True
            self._login_retry_task = self._task_factory(self._async_login_retry_loop())
        await self._notify_login_retry_state(True)

    async def _async_login_retry_loop(self) -> None:
        """Retry login hourly until it succeeds or the integration unloads."""
        current_task = asyncio.current_task()
        try:
            while True:
                await asyncio.sleep(self._login_retry_interval)
                try:
                    async with self._login_lock:
                        await self._async_login_once(scheduled_retry=True)
                        self._login_retry_pending = False
                        self._login_retry_task = None
                except Exception:  # noqa: BLE001
                    continue

                LOGGER.info("Petkit login retry succeeded")
                await self._notify_login_retry_state(False)
                return
        finally:
            if self._login_retry_task is current_task:
                self._login_retry_task = None

    async def async_stop(self) -> None:
        """Cancel the hourly retry task when the config entry unloads."""
        task = self._login_retry_task
        self._login_retry_pending = False
        self._login_retry_task = None
        if task is None or task is asyncio.current_task():
            return
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    async def _safe_gather(self, tasks: list[Any], label: str) -> bool:
        """Let session expiry escape the library's concurrent-task collector."""
        if not tasks:
            return True

        results = await asyncio.gather(*tasks, return_exceptions=True)
        has_errors = False
        for result in results:
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, SESSION_ERRORS):
                raise result
            if isinstance(result, Exception):
                has_errors = True
                LOGGER.error("Petkit task %s failed (%s)", label, type(result).__name__)
        return not has_errors

    async def async_call_with_session_recovery(
        self,
        operation: Callable[..., Awaitable[_ResultT]],
        *args: Any,
        **kwargs: Any,
    ) -> _ResultT:
        """Retry once after re-authenticating a failed Petkit session."""
        if self._login_retry_pending:
            raise PetkitLoginRetryPendingError("Petkit login retry is scheduled")

        generation = self._session_generation
        operation_name = getattr(operation, "__name__", "operation")
        try:
            result = await operation(*args, **kwargs)
        except SESSION_ERRORS as session_error:
            relogin_performed = False
            schedule_retry = False
            login_error: Exception | None = None
            async with self._login_lock:
                needs_login = (
                    self._session is None or generation == self._session_generation
                )
                if needs_login:
                    try:
                        await self._async_login_unlocked()
                    except PetkitLoginRetryPendingError:
                        raise
                    except Exception as exception:  # noqa: BLE001
                        schedule_retry = True
                        login_error = exception
                    else:
                        relogin_performed = True

            if schedule_retry and login_error is not None:
                await self._async_schedule_login_retry()
                raise login_error from session_error

            try:
                result = await operation(*args, **kwargs)
            except Exception as exception:
                refresh_source = "new login" if relogin_performed else "shared login"
                LOGGER.error(
                    "Petkit session recovery failed for %s after %s (%s)",
                    operation_name,
                    refresh_source,
                    type(exception).__name__,
                )
                raise

            refresh_source = "new login" if relogin_performed else "shared login"
            LOGGER.info(
                "Petkit session recovery succeeded for %s after %s",
                operation_name,
                refresh_source,
            )
            return result
        else:
            if generation != self._session_generation:
                LOGGER.info(
                    "Petkit session refreshed while %s completed successfully",
                    operation_name,
                )
            return result

    async def get_devices_data(self, device_id: int | None = None) -> None:
        """Fetch device data with shared session recovery."""
        await self.async_call_with_session_recovery(
            super().get_devices_data,
            device_id,
        )

    async def get_iot_mqtt_config(self) -> IotInfo:
        """Fetch MQTT credentials with shared session recovery."""
        return await self.async_call_with_session_recovery(super().get_iot_mqtt_config)

    async def get_live_feed(self, device_id: int) -> LiveFeed | None:
        """Fetch the camera feed with shared session recovery."""
        return await self.async_call_with_session_recovery(
            super().get_live_feed,
            device_id,
        )

    async def send_api_request(
        self,
        device_id: int,
        action: Any,
        setting: dict | int | None = None,
    ) -> bool:
        """Apply the shared session recovery to device control commands."""
        return await self.async_call_with_session_recovery(
            super().send_api_request,
            device_id,
            action,
            setting,
        )
