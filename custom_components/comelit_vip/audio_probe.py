"""Explicit administrator-only, short ring audio protocol probe.

No microphone input, audio playback, access commands or network listener.
"""

import asyncio
from datetime import datetime

import voluptuous as vol
from homeassistant.core import SupportsResponse
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.service import async_register_admin_service

from .const import DOMAIN
from .viper.ctp import encode_logaddr

CONF_AUDIO_PROBE = "audio_probe"
CONF_ENTRANCE = "entrance"
CONF_EVENT_ENTITY = "event_entity"
CONF_REQUIRED_STATES = "required_states"


def _entrance(value):
    """Validate a non-empty ViP logical address, without guessing an entrance."""
    value = cv.string(value)
    try:
        if not value.strip() or value != value.strip():
            raise ValueError("empty or padded logical address")
        encode_logaddr(value)
    except ValueError as err:
        raise vol.Invalid(str(err)) from err
    return value


AUDIO_PROBE_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_ENTRANCE): _entrance,
        vol.Required(CONF_EVENT_ENTITY): vol.All(cv.entity_id, vol.Match(r"^event\.")),
        vol.Required(CONF_REQUIRED_STATES): vol.All({cv.entity_id: vol.In(("on", "off"))}, vol.Length(min=1)),
    }
)


def snapshot(audio):
    """Return counters and ownership status without exposing audio data."""
    return {
        "ring_key": audio.ring_key,
        "state": audio.state,
        "confirmed": audio.owner,
        "peer_audio_handle": audio.tx_handle is not None,
        "rx_pcma_packets": audio.rx_packets,
        "tx_silence_packets": audio.tx_packets,
        "reason": audio.reason,
        "answer_transport_ack": audio.answer_transport_acked.is_set(),
        "answer_peer_handle": audio.answer_peer_handle,
        "media_offer_transport_ack": audio.probe_offer_acked.is_set(),
        "media_probe_peer_handle": audio.probe_peer_ready.is_set(),
        "diagnostic": list(audio.diagnostic),
    }


class Probe:
    """A local, explicit administrator-only ring diagnostic."""

    def __init__(self, hass, policy):
        self.hass = hass
        self.entrance = policy[CONF_ENTRANCE]
        self.event_entity = policy[CONF_EVENT_ENTITY]
        self.required_states = dict(policy[CONF_REQUIRED_STATES])
        self.lock = asyncio.Lock()
        self.current = None
        self.last = None

    async def authorize(self, call):
        """Require an active Home Assistant administrator."""
        uid = call.context.user_id
        user = await self.hass.auth.async_get_user(uid) if uid else None
        if not user or not user.is_active or not user.is_admin:
            raise HomeAssistantError("Active administrator required")

    def context(self):
        """Require every configured local policy state to match."""
        return bool(self.required_states) and all(
            self.hass.states.is_state(entity, state) for entity, state in self.required_states.items()
        )

    def eligible(self):
        """Identify exactly one fresh, matching entrance ring."""
        if not self.context():
            return None

        event = self.hass.states.get(self.event_entity)

        if not event or event.attributes.get("event_type") != "ring":
            return None

        try:
            ring_time = datetime.fromisoformat(event.state.replace("Z", "+00:00")).timestamp()
        except ValueError, TypeError:
            return None

        matches = []
        now = asyncio.get_running_loop().time()

        for entry in self.hass.config_entries.async_entries(DOMAIN):
            hub = getattr(entry, "runtime_data", None)

            if not hub or not hub.available:
                continue

            feed = hub.inbound_feed(self.entrance)

            if not feed or feed.ended or not feed.ready.is_set() or feed.queue is None:
                continue

            audio = getattr(feed.conn, "caeiros_audio", None)

            if not audio or not audio._live() or feed.conn.event.tag != b"PP":
                continue

            if abs(int(feed.ring_key) / 1e6 - ring_time) > 1.5:
                continue

            if feed.last_media is None or now - feed.last_media > 3:
                continue

            matches.append(audio)

        return matches[0] if len(matches) == 1 else None

    async def status(self, call):
        """Report whether a ring is eligible for the probe."""
        await self.authorize(call)

        audio = self.eligible()
        pending = None

        if (
            audio
            and audio.state == "ready"
            and not audio.answer_attempted
            and audio.deadline - asyncio.get_running_loop().time() >= 12
        ):
            pending = snapshot(audio)

        return {
            "eligible_ring": pending,
            "active_probe": (snapshot(self.current) if self.current else None),
            "last_probe": self.last,
        }

    async def watch(self, audio):
        """Stop the probe as soon as the ring or local policy changes."""
        try:
            while not audio.ended.is_set():
                if self.eligible() is not audio:
                    audio._diag("watch_policy_changed")
                    await audio.hangup(audio.ring_key)
                    break

                await asyncio.sleep(0.2)

        finally:
            self.last = snapshot(audio)

            if self.current is audio:
                self.current = None

    async def answer(self, call):
        """Attempt a short, explicit silence-only probe for this ring."""
        await self.authorize(call)

        async with self.lock:
            if self.current is not None:
                raise HomeAssistantError("Probe busy")

            audio = self.eligible()

            if (
                audio is None
                or audio.ring_key != call.data["ring_key"]
                or audio.state != "ready"
                or audio.answer_attempted
                or audio.deadline - asyncio.get_running_loop().time() < 12
            ):
                raise HomeAssistantError("No matching live ring")

            audio._diag("probe_authorized")
            audio.probe_only = True
            audio.probe_policy = lambda: self.eligible() is audio

            audio.deadline = min(audio.deadline, asyncio.get_running_loop().time() + 15)

            self.current = audio

            self.hass.async_create_background_task(self.watch(audio), "Comelit audio probe watchdog")

            try:
                await audio.answer(audio.ring_key)
                return snapshot(audio)

            except BaseException as exc:
                audio._diag("probe_error", exception=type(exc).__name__)
                if not audio.ended.is_set():
                    await audio.hangup(audio.ring_key)

                self.last = snapshot(audio)

                if not isinstance(exc, Exception):
                    raise

                raise HomeAssistantError("Probe negotiation failed; inspect audio_probe_status") from None

    async def hangup(self, call):
        """Stop the matching active probe."""
        await self.authorize(call)

        audio = self.current

        if not audio or audio.ring_key != call.data["ring_key"]:
            raise HomeAssistantError("No matching probe")

        await audio.hangup(audio.ring_key)

        return snapshot(audio)


def register(hass, policy):
    """Register the administrator-only probe using an explicit local policy."""
    probe = Probe(hass, AUDIO_PROBE_SCHEMA(policy))

    for name in ("status", "answer", "hangup"):
        schema = vol.Schema({} if name == "status" else {vol.Required("ring_key"): str})

        async_register_admin_service(
            hass, DOMAIN, "audio_probe_" + name, getattr(probe, name), schema=schema, supports_response=SupportsResponse.ONLY
        )
