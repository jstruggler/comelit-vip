"""Tests for explicitly enabled, fail-closed local audio probe."""

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import voluptuous as vol
from homeassistant.core import Context
from homeassistant.exceptions import HomeAssistantError
from homeassistant.setup import async_setup_component

from custom_components.comelit_vip import CONFIG_SCHEMA
from custom_components.comelit_vip.audio_probe import Probe
from custom_components.comelit_vip.const import DOMAIN
from custom_components.comelit_vip.viper.caeiros_audio import RELEASE, RingAudio

POLICY = {
    "entrance": "12345678",
    "event_entity": "event.example_ring",
    "required_states": {"input_boolean.example_allowed": "on", "binary_sensor.example_guard": "off"},
}


async def test_default_does_not_register_audio_probe(hass):
    assert await async_setup_component(hass, DOMAIN, {})
    assert not hass.services.has_service(DOMAIN, "audio_probe_status")
    assert not hass.services.has_service(DOMAIN, "audio_probe_answer")
    assert not hass.services.has_service(DOMAIN, "audio_probe_hangup")


async def test_explicit_config_registers_admin_services(hass, hass_admin_user, hass_read_only_user):
    assert await async_setup_component(hass, DOMAIN, {DOMAIN: {"audio_probe": POLICY}})
    for name in ("status", "answer", "hangup"):
        assert hass.services.has_service(DOMAIN, "audio_probe_" + name)
    response = await hass.services.async_call(
        DOMAIN,
        "audio_probe_status",
        {},
        blocking=True,
        return_response=True,
        context=Context(user_id=hass_admin_user.id),
    )
    assert response == {"eligible_ring": None, "active_probe": None, "last_probe": None}
    for context in (Context(), Context(user_id=hass_read_only_user.id)):
        with pytest.raises(HomeAssistantError):
            await hass.services.async_call(
                DOMAIN, "audio_probe_status", {}, blocking=True, return_response=True, context=context
            )
    with pytest.raises(HomeAssistantError, match="No matching live ring"):
        await hass.services.async_call(
            DOMAIN,
            "audio_probe_answer",
            {"ring_key": "test"},
            blocking=True,
            return_response=True,
            context=Context(user_id=hass_admin_user.id),
        )


@pytest.mark.parametrize(
    "policy",
    [
        {},
        {**POLICY, "entrance": ""},
        {**POLICY, "entrance": "12345678901"},
        {**POLICY, "event_entity": "binary_sensor.example_ring"},
        {**POLICY, "required_states": {}},
        {**POLICY, "required_states": {"input_boolean.example_allowed": "unknown"}},
    ],
)
def test_bad_policy_rejected(policy):
    with pytest.raises(vol.Invalid):
        CONFIG_SCHEMA({DOMAIN: {"audio_probe": policy}})


async def test_context_blocks_missing_unknown_unavailable_and_wrong_values(hass):
    probe = Probe(hass, POLICY)
    assert not probe.context()
    assert probe.eligible() is None
    hass.states.async_set("input_boolean.example_allowed", "on")
    for value in ("unknown", "unavailable", "on"):
        hass.states.async_set("binary_sensor.example_guard", value)
        assert not probe.context()
        assert probe.eligible() is None
    hass.states.async_set("binary_sensor.example_guard", "off")
    assert probe.context()
    assert probe.eligible() is None  # No actual ring, despite allowed states.
    hass.states.async_remove("binary_sensor.example_guard")
    assert not probe.context()


async def test_only_one_fresh_matching_entrance_ring_is_eligible(hass, monkeypatch):
    probe = Probe(hass, POLICY)
    hass.states.async_set("input_boolean.example_allowed", "on")
    hass.states.async_set("binary_sensor.example_guard", "off")
    now = datetime.now(UTC)
    ring_key = str(int(now.timestamp() * 1_000_000))
    hass.states.async_set(POLICY["event_entity"], now.isoformat(), {"event_type": "ring"})
    ready = asyncio.Event()
    ready.set()
    audio = SimpleNamespace(_live=lambda: True, ring_key=ring_key)
    event = SimpleNamespace(tag=b"PP")
    feed = SimpleNamespace(
        ready=ready,
        ended=False,
        queue=asyncio.Queue(),
        conn=SimpleNamespace(event=event, caeiros_audio=audio),
        ring_key=ring_key,
        last_media=asyncio.get_running_loop().time(),
    )
    hub = SimpleNamespace(available=True, inbound_feed=lambda address: feed if address == POLICY["entrance"] else None)
    entry = SimpleNamespace(runtime_data=hub)
    entries = [entry]
    with monkeypatch.context() as patch:
        patch.setattr(hass.config_entries, "async_entries", lambda domain=None: entries)
        assert probe.eligible() is audio
        event.tag = b"FF"
        assert probe.eligible() is None
        event.tag = b"PP"
        hass.states.async_set(POLICY["event_entity"], (now - timedelta(seconds=10)).isoformat(), {"event_type": "ring"})
        assert probe.eligible() is None
        hass.states.async_set(POLICY["event_entity"], now.isoformat(), {"event_type": "ring"})
        feed.last_media -= 4
        assert probe.eligible() is None
        feed.last_media = asyncio.get_running_loop().time()
        entries.append(entry)
        assert probe.eligible() is None
        entries.pop()
        assert probe.eligible() is audio
        feed.ended = True
        assert probe.eligible() is None


async def test_watchdog_hangs_up_when_policy_is_lost(hass):
    probe = Probe(hass, POLICY)
    connection = SimpleNamespace(failed=False, control_lock=asyncio.Lock(), send=AsyncMock())
    audio = RingAudio(
        connection,
        "test",
        13,
        lambda: True,
        asyncio.get_running_loop().time() + 30,
        AsyncMock(),
    )
    audio.state = "active"
    audio.owner = True
    audio.answer_attempted = True
    audio.tx_handle = 14
    probe.current = audio
    await probe.watch(audio)
    connection.send.assert_awaited_once_with(RELEASE, 0x60)
    assert audio.ended.is_set()
    assert audio.state == "closed"
    assert probe.current is None
    assert probe.last["ring_key"] == "test"
    assert probe.last["state"] == "closed"
    assert [event["stage"] for event in probe.last["diagnostic"]] == ["watch_policy_changed", "invalidate"]
