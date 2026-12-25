"""Tests for Petkit IoT MQTT hardening without Home Assistant dependencies."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
import importlib.util
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace


class _FakeReasonCode:
    def __init__(self, is_failure: bool = False) -> None:
        self.is_failure = is_failure


class _FakePahoClient:
    def __init__(self, *args, **kwargs) -> None:
        self.reconnect_delays: list[tuple[int, int]] = []
        self.disconnected = False
        self.loop_stopped = False
        self.loop_started = False
        self.connected_async = False
        self.on_connect = None
        self.on_disconnect = None
        self.on_message = None
        self.on_subscribe = None

    def tls_set_context(self, ctx) -> None:
        pass

    def username_pw_set(self, username, password) -> None:
        pass

    def will_set(self, topic, payload=None, qos=0, retain=False) -> None:
        pass

    def reconnect_delay_set(self, min_delay=1, max_delay=120) -> None:
        self.reconnect_delays.append((min_delay, max_delay))

    def enable_logger(self, logger) -> None:
        pass

    def connect_async(self, host, port, keepalive=60) -> None:
        self.connected_async = True

    def loop_start(self) -> None:
        self.loop_started = True

    def disconnect(self) -> None:
        self.disconnected = True

    def loop_stop(self) -> None:
        self.loop_stopped = True


class _FakeHass:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.executor_calls: list[str] = []
        self.created_tasks: list[asyncio.Task] = []
        self.bus = SimpleNamespace(async_fire=lambda event, data: None)

    def async_create_task(self, coro):
        task = self.loop.create_task(coro)
        self.created_tasks.append(task)
        return task

    async def async_add_executor_job(self, func, *args):
        self.executor_calls.append(getattr(func, "__name__", repr(func)))
        return func(*args)

    def add_job(self, func, *args) -> None:
        self.loop.create_task(func(*args))


class _FakeClient:
    def __init__(self, iot_info=None, fail_count: int = 0) -> None:
        self.iot_info = iot_info
        self.fail_count = fail_count
        self.calls = 0

    async def get_iot_mqtt_config(self):
        self.calls += 1
        if self.calls <= self.fail_count:
            raise RuntimeError("transient-config-error")
        return self.iot_info


def _load_iot_mqtt_module():
    """Load iot_mqtt.py with lightweight Home Assistant and pypetkitapi stubs."""
    pkg = "_petkit_mqtt_test"
    package = ModuleType(pkg)
    package.__path__ = []

    const = ModuleType(f"{pkg}.const")
    const.DEFAULT_SCAN_INTERVAL = 60
    const.SCAN_INTERVAL_SLOW = 190

    coord = ModuleType(f"{pkg}.coordinator")
    coord.PetkitDataUpdateCoordinator = object

    api = ModuleType("pypetkitapi")
    api_client = ModuleType("pypetkitapi.client")
    api_client.PetKitClient = object

    ha = ModuleType("homeassistant")
    ha_core = ModuleType("homeassistant.core")
    ha_core.HomeAssistant = object
    ha_util = ModuleType("homeassistant.util")
    ha_dt = ModuleType("homeassistant.util.dt")
    ha_dt.utcnow = lambda: datetime.now(UTC)

    paho = ModuleType("paho")
    paho_mqtt = ModuleType("paho.mqtt")
    paho_client = ModuleType("paho.mqtt.client")
    paho_client.Client = _FakePahoClient
    paho_client.MQTTv311 = 4
    paho_enums = ModuleType("paho.mqtt.enums")
    paho_enums.CallbackAPIVersion = SimpleNamespace(VERSION2=2)

    saved = {}
    to_inject = {
        pkg: package,
        f"{pkg}.const": const,
        f"{pkg}.coordinator": coord,
        "pypetkitapi": api,
        "pypetkitapi.client": api_client,
        "homeassistant": ha,
        "homeassistant.core": ha_core,
        "homeassistant.util": ha_util,
        "homeassistant.util.dt": ha_dt,
        "paho": paho,
        "paho.mqtt": paho_mqtt,
        "paho.mqtt.client": paho_client,
        "paho.mqtt.enums": paho_enums,
    }
    for name, mod in to_inject.items():
        saved[name] = sys.modules.get(name)
        sys.modules[name] = mod

    try:
        source = (
            Path(__file__).resolve().parents[1]
            / "custom_components"
            / "petkit"
            / "iot_mqtt.py"
        )
        spec = importlib.util.spec_from_file_location(f"{pkg}.iot_mqtt", source)
        assert spec and spec.loader
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module, ha_dt
    finally:
        for name, prev in saved.items():
            if prev is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = prev


iot_mqtt, fake_dt = _load_iot_mqtt_module()


def _valid_iot():
    return SimpleNamespace(
        mqtt_host="broker.example.com:8883",
        device_name="dev1",
        device_secret="secret",
        product_key="pk1",
    )


def _make_coordinator():
    async def refresh():
        pass

    return SimpleNamespace(
        mqtt_connected=False,
        update_interval=timedelta(seconds=60),
        async_request_refresh=refresh,
    )


def test_on_subscribe_resets_reconnect_delay_and_handles_empty_reason_codes():
    """Verify _on_subscribe handles empty/rejected codes and resets delay."""

    async def exercise() -> None:
        loop = asyncio.get_running_loop()
        hass = _FakeHass(loop)
        coord = _make_coordinator()
        listener = iot_mqtt.PetkitIotMqttListener(
            hass, _FakeClient(_valid_iot()), coord
        )
        fake_client = _FakePahoClient()
        fake_client.reconnect_delay_set(min_delay=60, max_delay=300)

        listener._on_subscribe(fake_client, None, 1, [], None)  # noqa: SLF001
        assert listener.connection_status == iot_mqtt.MqttConnectionStatus.NOT_STARTED

        listener._on_subscribe(  # noqa: SLF001
            fake_client, None, 1, [_FakeReasonCode(True)], None
        )
        assert listener.connection_status == iot_mqtt.MqttConnectionStatus.NOT_STARTED

        listener._on_subscribe(  # noqa: SLF001
            fake_client, None, 1, [_FakeReasonCode(False)], None
        )
        await asyncio.sleep(0)
        assert listener.connection_status == iot_mqtt.MqttConnectionStatus.CONNECTED
        assert fake_client.reconnect_delays[-1] == (10, 300)
        assert coord.mqtt_connected is True
        assert coord.update_interval == timedelta(seconds=190)

    asyncio.run(exercise())


def test_async_stop_uses_executor_for_loop_stop_and_cancels_tasks():
    """Verify async_stop offloads loop_stop and cancels background tasks."""

    async def exercise() -> None:
        loop = asyncio.get_running_loop()
        hass = _FakeHass(loop)
        coord = _make_coordinator()
        listener = iot_mqtt.PetkitIotMqttListener(
            hass, _FakeClient(_valid_iot()), coord
        )
        await listener.async_start()
        fake_client = listener._mqtt_client  # noqa: SLF001
        watchdog = listener._watchdog_task  # noqa: SLF001
        assert fake_client is not None
        assert watchdog is not None

        await listener.async_stop()
        await asyncio.sleep(0)
        assert fake_client.disconnected is True
        assert fake_client.loop_stopped is True
        assert "loop_stop" in hass.executor_calls
        assert watchdog.cancelled() or watchdog.done()
        assert listener.connection_status == iot_mqtt.MqttConnectionStatus.DISCONNECTED

    asyncio.run(exercise())


def test_startup_retry_recovers_after_config_failure():
    """Verify failed MQTT startup retries with backoff and recovers."""

    async def exercise() -> None:
        loop = asyncio.get_running_loop()
        hass = _FakeHass(loop)
        coord = _make_coordinator()
        client = _FakeClient(_valid_iot(), fail_count=1)
        listener = iot_mqtt.PetkitIotMqttListener(
            hass,
            client,
            coord,
            startup_retry_initial_delay=0.01,
            startup_retry_max_delay=0.02,
        )
        await listener.async_start()
        assert listener.connection_status == iot_mqtt.MqttConnectionStatus.FAILED
        assert listener._startup_retry_task is not None  # noqa: SLF001

        await asyncio.sleep(0.05)
        assert client.calls == 2
        assert listener.connection_status == iot_mqtt.MqttConnectionStatus.CONNECTING
        await listener.async_stop()

    asyncio.run(exercise())


def test_silent_detection_does_not_trigger_when_device_is_idle():
    """Verify silent watchdog does not reconnect when the device is idle."""

    async def exercise() -> None:
        loop = asyncio.get_running_loop()
        hass = _FakeHass(loop)
        coord = _make_coordinator()
        coord.mqtt_connected = True
        coord.update_interval = timedelta(seconds=190)

        now = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)
        fake_dt.utcnow = lambda: now

        listener = iot_mqtt.PetkitIotMqttListener(
            hass, _FakeClient(_valid_iot()), coord
        )
        connected = iot_mqtt.MqttConnectionStatus.CONNECTED
        listener._connection_status = connected  # noqa: SLF001
        listener._subscribed_at = now - timedelta(hours=2)  # noqa: SLF001
        listener._last_message_at = now - timedelta(hours=1)  # noqa: SLF001

        # Latest REST event is older than subscription (idle since then)
        old_ts = int((now - timedelta(hours=3)).timestamp())
        entities = {
            1: SimpleNamespace(
                device_records=[SimpleNamespace(timestamp=old_ts, sub_content=[])]
            )
        }

        triggered = await listener.async_check_rest_activity(entities)
        assert triggered is False
        assert coord.mqtt_connected is True
        assert coord.update_interval == timedelta(seconds=190)

    asyncio.run(exercise())


def test_silent_detection_downgrades_polling_applies_backoff_and_resets_on_message():
    """Verify silent detection downgrades polling, backs off, and resets on message."""

    async def exercise() -> None:
        loop = asyncio.get_running_loop()
        hass = _FakeHass(loop)
        coord = _make_coordinator()
        coord.mqtt_connected = True
        coord.update_interval = timedelta(seconds=190)

        base_now = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)
        fake_dt.utcnow = lambda: base_now

        listener = iot_mqtt.PetkitIotMqttListener(
            hass, _FakeClient(_valid_iot()), coord
        )
        await listener.async_start()
        connected = iot_mqtt.MqttConnectionStatus.CONNECTED
        listener._connection_status = connected  # noqa: SLF001
        listener._subscribed_at = base_now - timedelta(minutes=30)  # noqa: SLF001
        listener._last_message_at = base_now - timedelta(minutes=30)  # noqa: SLF001

        # REST shows a new event 20 minutes after last MQTT message (and >120s after subscribe)
        event_ts = int((base_now - timedelta(minutes=10)).timestamp())
        entities = {
            1: SimpleNamespace(
                device_records=[SimpleNamespace(timestamp=event_ts, sub_content=[])]
            )
        }

        triggered = await listener.async_check_rest_activity(entities)
        assert triggered is True
        assert coord.mqtt_connected is False
        assert coord.update_interval == timedelta(seconds=60)
        assert listener._silent_backoff_index == 1  # noqa: SLF001

        # Wait for reconnect task to complete, simulate re-subscribed immediately
        await asyncio.sleep(0.01)
        listener._connection_status = connected  # noqa: SLF001
        listener._subscribed_at = base_now - timedelta(minutes=30)  # noqa: SLF001
        listener._last_message_at = base_now - timedelta(minutes=30)  # noqa: SLF001

        # Still inside 15m cooldown -> must NOT re-trigger
        assert await listener.async_check_rest_activity(entities) is False

        # Receiving a real MQTT message resets backoff index to 0
        await listener.async_handle_message("/pk1/dev1/user/get", b'{"type":"test"}')
        assert listener._silent_backoff_index == 0  # noqa: SLF001

        await listener.async_stop()

    asyncio.run(exercise())
