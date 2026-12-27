"""Entrance camera, served from the integration's RTSP relay."""

from __future__ import annotations

import asyncio
import contextlib
import logging

from homeassistant.components.camera import Camera, CameraEntityFeature
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import ComelitVipEntry
from .entity import ComelitVipEntity
from .hub import ComelitVipHub

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ComelitVipEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up one camera per entrance, if there is a relay to serve them."""
    hub = entry.runtime_data
    if hub.config is None or not hub.config.entrances:
        _LOGGER.debug("no entrance panel in the configuration, skipping the camera")
        return
    if hub.relay is None:
        _LOGGER.warning("the RTSP relay is not listening, so there is no camera")
        return
    only = len(hub.config.entrances) == 1
    entities = [ComelitVipCamera(hub, address, name, only=only) for name, address in hub.config.entrances]
    if hub.inbound_relay is not None:
        entities.extend(
            ComelitVipCamera(hub, address, name, only=only, inbound_only=True) for name, address in hub.config.entrances
        )
    async_add_entities(entities)


class ComelitVipCamera(ComelitVipEntity, Camera):
    """One entrance panel, served through the RTSP relay."""

    _attr_supported_features = CameraEntityFeature.STREAM

    def __init__(self, hub: ComelitVipHub, address: str, name: str, *, only: bool, inbound_only: bool = False) -> None:
        """Set up the camera for one entrance, keyed by its address."""
        self.inbound_only = inbound_only
        if inbound_only:
            self._inbound_lock = asyncio.Lock()
            self._inbound_stream_key = None
        ComelitVipEntity.__init__(self, hub, f"camera_{address}" + ("_inbound_v4" if inbound_only else ""))
        Camera.__init__(self)
        self.address = address
        if inbound_only:
            self._attr_name = f"{name or address} inbound live"
        elif only:
            self._attr_translation_key = "entrance"
        else:
            self._attr_name = name or address

    @property
    def extra_state_attributes(self) -> dict[str, str | int | None]:
        """Return the URL other consumers such as Frigate can pull."""
        if self.inbound_only:
            relay = self.hub.inbound_relay
            return {"entrance": self.address, "caeiros_inbound_only": True, "viewers": relay.viewers if relay else 0}
        taken = self.hub.snapshots_at.get(self.address)
        return {
            "entrance": self.address,
            "stream_url": self.hub.stream_url(target=self.address),
            "viewers": self.hub.relay.viewers if self.hub.relay else 0,
            "snapshot_at": taken.isoformat() if taken else None,
        }

    @property
    def available(self) -> bool:
        """Return availability for the selected camera mode."""
        if self.inbound_only:
            return self.hub.available and self.hub.inbound_relay is not None
        return super().available

    async def _stop_inbound_stream(self, feed, stream) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(feed.finished.wait(), 52.0)
        # Never stop the next ring's stream. This instance is ring-bound.
        stream.dynamic_stream_settings.preload_stream = False
        await stream.stop()

    async def async_create_stream(self):
        """Create a stream, scoped to the current ring for inbound video."""
        if not self.inbound_only:
            return await super().async_create_stream()
        async with self._inbound_lock:
            feed = self.hub.inbound_feed(self.address)
            if feed is None:
                return None
            key = feed.ring_key
            if self.stream is not None and self._inbound_stream_key != key:
                old, self.stream = self.stream, None
                old.dynamic_stream_settings.preload_stream = False
                # The old source is ring-bound, so even a delayed worker cannot
                # subscribe to another ring. Stop and revoke its HLS token.
                await old.stop()
            if self.hub.inbound_feed(self.address) is not feed:
                return None
            was_new = self.stream is None
            stream = await super().async_create_stream()
            if stream is not None:
                self._inbound_stream_key = key
                stream.dynamic_stream_settings.preload_stream = False
                if was_new:
                    self.hass.async_create_task(self._stop_inbound_stream(feed, stream), "comelit_vip.inbound_stream_stop")
            return stream

    async def stream_source(self) -> str | None:
        """Return the relay URL, as reachable from inside Home Assistant."""
        if self.inbound_only:
            relay = self.hub.inbound_relay
            feed = self.hub.inbound_feed(self.address)
            if relay is None or feed is None:
                return None
            return f"rtsp://127.0.0.1:{relay.port}/{relay.path}/{self.address}/{feed.ring_key}"
        return self.hub.stream_url("127.0.0.1", self.address)

    async def async_camera_image(self, width: int | None = None, height: int | None = None) -> bytes | None:
        """Return the last still; fetching one would start a call on the panel."""
        return None if self.inbound_only else self.hub.snapshots.get(self.address)

    def _handle_hub_event(self, kind: str, data: dict) -> None:
        super()._handle_hub_event(kind, data)
        if kind == "snapshot" and data.get("entrance") == self.address:
            self.async_write_ha_state()
