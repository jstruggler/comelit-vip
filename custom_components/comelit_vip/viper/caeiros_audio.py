"""Experimental, ring-bound PCMA transport. No HA services or auto-answer.

Protocol reference: MaxRink/comelit-vip, commit 14e39f6c59a8d622d6212bcb0a7fe7d1e928d23f
(MIT), viper/call.py and viper/session.py. This implementation deliberately
does not fall back to an unconfirmed channel or initiate a new CTP connection.
Not validated on the physical panel; staging only.
"""

from __future__ import annotations

import asyncio
import secrets
import struct
import time
from collections.abc import Awaitable, Callable

from .ctp import FLAG_ACK, FLAG_DATA, OP_RELEASE, OP_SETUP_ACK, encode_logaddr
from .errors import ViperError
from .rtp import RtpPacket

ANSWER = struct.pack(">H", OP_SETUP_ACK) + bytes(6)
RELEASE = struct.pack(">HB", OP_RELEASE, 0)
PCMA = 8
FRAME = 160
SILENCE = b"\xd5" * FRAME
MAX_BUFFER = FRAME * 10
MEDIA_REQUEST = 0x0011
VOICE_STATUS = 0x0070
AUDIO_MEDIUM = 0x18


def audio_offer(handle: int) -> bytes:
    """Encode the PCMA media offer for the given channel."""
    if not 0 < handle <= 0xFFFF:
        raise ValueError("invalid audio handle")
    return struct.pack(">HBB", MEDIA_REQUEST, AUDIO_MEDIUM, 2) + bytes(4) + struct.pack("<H", handle) + bytes(2)


def peer_audio_handle(body: bytes) -> int | None:
    """Extract the peer audio handle from a matching media request."""
    if len(body) < 10 or body[:4] != struct.pack(">HBB", MEDIA_REQUEST, AUDIO_MEDIUM, 2):
        return None
    h = struct.unpack_from("<H", body, 8)[0]
    return h or None


def voice_on(address: str) -> bytes:
    """Encode the voice status request for this logical address."""
    return struct.pack(">H", VOICE_STATUS) + encode_logaddr(address) + b"\x01\x00"


def rtp_frame(seq: int, ts: int, ssrc: int, payload: bytes, first: bool) -> bytes:
    """Encode one RTP packet carrying exactly one PCMA frame."""
    if len(payload) != FRAME:
        raise ValueError("PCMA must be 160 samples")
    return struct.pack(">BBHII", 0x80, PCMA | (0x80 if first else 0), seq, ts, ssrc) + payload


class RingAudio:
    """One existing PP ring, one owner, one attempt, bounded lifetime.

    The caller must enforce authenticated user intent independently. No
    access-control actions, new calls, network listeners, recordings or retries.
    """

    def __init__(
        self,
        conn,
        ring_key: str,
        rx_handle: int,
        alive: Callable[[], bool],
        deadline: float,
        send_media: Callable[[int, bytes], Awaitable[None]],
    ) -> None:
        self.conn = conn
        self.ring_key = ring_key
        self.rx_handle = rx_handle
        self.alive = alive
        self.deadline = deadline
        self.send_media = send_media
        self.state = "ready"
        self.owner = False
        self.answer_attempted = False
        self.answer_ack: int | None = None
        self.answer_transport_acked = asyncio.Event()
        self.answer_peer_handle = False
        self.probe_offer_ack: int | None = None
        self.probe_offer_acked = asyncio.Event()
        self.probe_peer_ready = asyncio.Event()
        self.probe_policy = None
        self.tx_handle: int | None = None
        self.confirmed = asyncio.Event()
        self.tx_ready = asyncio.Event()
        self.ended = asyncio.Event()
        self.lock = asyncio.Lock()
        self.mic = bytearray()
        self.rx: asyncio.Queue[bytes] = asyncio.Queue(maxsize=25)
        self.tx_task: asyncio.Task | None = None
        self.rx_packets = 0
        self.tx_packets = 0
        self.reason = ""
        self._release_attempted = False
        self.peer_ended = False
        self.probe_only = False
        self.forbidden_handles = {0}
        self.diagnostic = []
        self._diagnostic_started = time.monotonic()

    def _diag(self, stage, **metadata):
        # Bounded metadata only. Never include a packet body, address or exception text.
        if len(self.diagnostic) < 64:
            self.diagnostic.append(
                {
                    "ms": round((time.monotonic() - self._diagnostic_started) * 1000),
                    "stage": stage,
                    **metadata,
                }
            )

    def _live(self) -> bool:
        return self.state != "closed" and self.alive() and not self.conn.failed

    def _check(self, key: str) -> None:
        if key != self.ring_key or not self._live():
            self._diag(
                "check_not_live", key_matches=key == self.ring_key, state=self.state, connection_failed=self.conn.failed
            )
            raise ViperError("ring changed or no longer active")
        if asyncio.get_running_loop().time() >= self.deadline:
            self._diag("check_deadline")
            raise ViperError("audio deadline expired")
        if self.probe_only and self.probe_policy is not None and not self.probe_policy():
            self._diag("check_policy_changed")
            raise ViperError("audio probe no longer authorized")

    async def _control(self, body: bytes, flags: int = FLAG_DATA) -> None:
        op = int.from_bytes(body[:2], "big")
        self._diag("control_lock_wait", op=op, locked=self.conn.control_lock.locked())
        async with self.conn.control_lock:
            self._diag("control_lock_acquired", op=op)
            self._check(self.ring_key)
            if body == ANSWER and self.state == "answering":
                self.answer_ack = (self.conn.sequence + 1) & 0xFF
            if self.state == "media_probe" and body == audio_offer(self.rx_handle):
                self.probe_offer_ack = (self.conn.sequence + 1) & 0xFF
                self._diag("media_offer_expected_ack", ack=self.probe_offer_ack)
            self._diag("send_begin", op=op, sequence=self.conn.sequence, expected_ack=self.answer_ack)
            try:
                await asyncio.wait_for(self.conn.send(body, flags), 2)
            except BaseException as exc:
                self._diag("send_error", op=op, exception=type(exc).__name__)
                raise
            self._diag("send_done", op=op, sequence=self.conn.sequence)

    def observe(self, packet) -> None:
        """Track the peer confirmation, media handle and release."""
        if self.state in ("answering", "media_probe"):
            self._diag(
                "rx_control",
                op=packet.opcode,
                flags=packet.flags,
                seq=packet.sequence,
                ack=packet.acknowledgement,
                expected_ack=self.probe_offer_ack if self.state == "media_probe" else self.answer_ack,
            )
            if packet.opcode in (MEDIA_REQUEST, 0x0012) and len(packet.body) >= 4:
                self._diag("rx_media_metadata", op=packet.opcode, medium=packet.body[2], transport=packet.body[3])
        if packet.opcode == OP_RELEASE or packet.is_fin:
            self.peer_ended = True
            self.invalidate("peer_release")
            return
        if self.state not in ("answering", "active", "media_probe") or not self._live():
            return
        bare_ack = packet.flags == FLAG_ACK and not packet.body
        handle = peer_audio_handle(packet.body)
        valid_handle = (
            handle and handle not in self.forbidden_handles and handle != getattr(self.conn.session, "_ctpp_handle", None)
        )
        if self.state == "media_probe":
            # Never promote ownership during this diagnostic, even on a late answer.
            if self.probe_offer_ack is not None and packet.acknowledgement == self.probe_offer_ack:
                if bare_ack:
                    self.probe_offer_acked.set()
                    self._diag("media_offer_transport_ack")
                if valid_handle and packet.flags == FLAG_DATA:
                    self.probe_peer_ready.set()
                    self._diag("media_probe_peer_handle")
            return
        if self.state == "answering" and self.answer_ack is not None and packet.acknowledgement == self.answer_ack:
            if bare_ack:
                self.answer_transport_acked.set()
                self._diag("answer_transport_ack")
            if valid_handle and packet.flags == FLAG_DATA:
                self.answer_peer_handle = True
                self._diag("answer_peer_handle")
        if packet.opcode == OP_SETUP_ACK and self.answer_ack is not None and packet.acknowledgement == self.answer_ack:
            self.owner = True
            self.confirmed.set()
        if self.answer_ack is not None and self.tx_handle is None:
            handle = peer_audio_handle(packet.body)
            # Never send media down management or the CTPP control channel.
            if handle and handle not in self.forbidden_handles and handle != getattr(self.conn.session, "_ctpp_handle", None):
                self.tx_handle = handle
                self.tx_ready.set()

    async def _wait(self, event: asyncio.Event, seconds: float, *, allow_timeout=False) -> bool:
        phase = (
            "answer_confirmation"
            if event is self.confirmed
            else "media_probe_peer_handle"
            if event is self.probe_peer_ready
            else "peer_audio_handle"
        )
        self._diag("wait_begin", phase=phase)
        waiter = asyncio.create_task(event.wait())
        ended = asyncio.create_task(self.ended.wait())
        try:
            done, _ = await asyncio.wait((waiter, ended), timeout=seconds, return_when=asyncio.FIRST_COMPLETED)
            self._diag("wait_result", phase=phase, received=waiter in done, ended=ended in done)
            if ended in done:
                raise ViperError("audio negotiation ended")
            if waiter not in done and not allow_timeout:
                raise ViperError("audio negotiation not confirmed")
            self._check(self.ring_key)
            return waiter in done
        finally:
            waiter.cancel()
            ended.cancel()
            await asyncio.gather(waiter, ended, return_exceptions=True)

    async def _probe_media_offer(self) -> None:
        """One offer after a matching transport ACK, without claiming the call."""
        self._check(self.ring_key)
        if not self.probe_only or self.probe_policy is None or not self.answer_transport_acked.is_set() or self.owner:
            raise ViperError("media diagnostic not authorized")
        self.state = "media_probe"
        self._diag("media_probe_begin")
        await self._control(audio_offer(self.rx_handle))
        await self._wait(self.probe_peer_ready, 3, allow_timeout=True)
        self._check(self.ring_key)
        reason = (
            "media_probe_peer_handle"
            if self.probe_peer_ready.is_set()
            else "media_probe_answer_peer_handle"
            if self.answer_peer_handle
            else "media_probe_ack_only"
            if self.probe_offer_acked.is_set()
            else "media_probe_no_ack"
        )
        # No VOICE_STATUS, RTP, mic or RELEASE on this branch.
        self._diag("media_probe_complete", result=reason)
        await self._finish(reason, send_release=False)

    async def answer(self, key: str) -> None:
        """Attempt one explicit, ring-bound audio negotiation."""
        async with self.lock:
            self._check(key)
            if self.state != "ready" or self.answer_attempted:
                raise ViperError("answer already attempted")
            if self.conn.event.tag != b"PP" or not self.conn.event.origin:
                raise ViperError("not an entrance ring")
            if self.deadline - asyncio.get_running_loop().time() < 7:
                raise ViperError("not enough time left in existing media session")
            self.state = "answering"
            self.answer_attempted = True
            self._diag("answer_started")
            try:
                # The existing Caeiros preview owns handshake and media handles.
                # This sequence is experimental atop that handshake.
                await self._control(ANSWER)
                confirmed = await self._wait(self.confirmed, 2, allow_timeout=self.probe_only)
                if not confirmed and not self.owner:
                    await self._probe_media_offer()
                    return
                offer = audio_offer(self.rx_handle)
                await self._control(offer)
                await self._wait(self.tx_ready, 3)
                await self._control(voice_on(self.conn.event.origin))
                await self._control(offer)
                self._check(key)
                self.state = "active"
                self.tx_task = asyncio.create_task(self._send_loop())
            except BaseException as exc:
                self._diag("answer_error", exception=type(exc).__name__)
                await self._finish("negotiation_failed", send_release=True)
                raise

    def receive(self, packet: RtpPacket) -> bool:
        """Route only PCMA during an owned, active call; never into H264."""
        if self.state != "active" or not self._live() or not self.owner:
            return False
        if asyncio.get_running_loop().time() >= self.deadline:
            return False
        if packet.payload_type != PCMA or not 0 < len(packet.payload) <= 1920:
            return False
        if self.probe_only:
            self.rx_packets += 1
            return True
        if self.rx.full():
            self.rx.get_nowait()
        self.rx.put_nowait(bytes(packet.payload))
        self.rx_packets += 1
        return True

    def push_mic(self, key: str, payload: bytes) -> bool:
        """Buffer microphone data only for an active, owned, matching ring."""
        if self.probe_only:
            return False
        if key != self.ring_key or self.state != "active" or not self._live() or not self.owner:
            return False
        if asyncio.get_running_loop().time() >= self.deadline:
            return False
        if not isinstance(payload, bytes) or not 0 < len(payload) <= 1920:
            return False
        self.mic.extend(payload)
        if len(self.mic) > MAX_BUFFER:
            del self.mic[:-MAX_BUFFER]
        return True

    async def _send_loop(self) -> None:
        seq, ts, ssrc = secrets.randbits(16), secrets.randbits(32), secrets.randbits(32)
        first = True
        loop = asyncio.get_running_loop()
        until = loop.time()
        try:
            while self.state == "active" and self._live():
                if loop.time() >= self.deadline:
                    await self._finish("timeout", send_release=True)
                    return
                until = max(until + 0.02, loop.time())
                await asyncio.sleep(max(0, until - loop.time()))
                if self.state != "active" or not self._live():
                    break
                if loop.time() >= self.deadline:
                    continue
                handle = self.tx_handle
                if handle is None:
                    break
                if self.probe_only:
                    self.mic.clear()
                    payload = SILENCE
                elif len(self.mic) >= FRAME:
                    payload = bytes(self.mic[:FRAME])
                    del self.mic[:FRAME]
                else:
                    # Do not keep incomplete stale audio across an underrun.
                    self.mic.clear()
                    payload = SILENCE
                await asyncio.wait_for(self.send_media(handle, rtp_frame(seq, ts, ssrc, payload, first)), 0.25)
                first = False
                self.tx_packets += 1
                seq = (seq + 1) & 0xFFFF
                ts = (ts + FRAME) & 0xFFFFFFFF
        except asyncio.CancelledError:
            raise
        except Exception:
            await self._finish("media_error", send_release=True)
        finally:
            if self.state != "closed":
                self.invalidate("media_stopped")

    def invalidate(self, reason: str) -> None:
        """Immediate fail-closed, including peer release and displaced ring."""
        if self.answer_attempted:
            self._diag("invalidate", reason=reason)
        self.state = "closed"
        self.reason = reason
        self.ended.set()
        self.mic.clear()
        while not self.rx.empty():
            self.rx.get_nowait()
        task = self.tx_task
        if task is not None and task is not asyncio.current_task() and not task.done():
            task.cancel()

    async def _finish(self, reason: str, *, send_release: bool) -> None:
        # Only the confirmed owner may send one release, and only while
        # this connection still belongs to the same ring. Stop audio first.
        owned = self.owner and self._live() and not self._release_attempted
        self.invalidate(reason)
        if send_release and owned:
            self._release_attempted = True
            try:
                async with self.conn.control_lock:
                    if self.alive() and not self.conn.failed and not self.peer_ended:
                        await asyncio.wait_for(self.conn.send(RELEASE, 0x60), 2)
            except Exception:
                pass  # no retry, no second call

    async def hangup(self, key: str) -> None:
        """Stop the matching audio session and release only if owned."""
        if key != self.ring_key:
            raise ViperError("wrong ring")
        async with self.lock:
            await self._finish("user_hangup", send_release=True)
