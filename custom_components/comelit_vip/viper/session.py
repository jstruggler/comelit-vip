"""Session with a Comelit ViP panel over TCP 64100.

One TCP connection, one reader task, one CTPP channel. Registration, door
open, inbound calls and the outgoing video call are all CTP connections on
that channel.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import secrets
import socket
import struct
from collections.abc import Callable, AsyncIterator
from datetime import UTC, datetime
from itertools import count

from .ctp import (
    FLAG_ACK,
    FLAG_DATA,
    FLAG_FIN,
    FLAG_SYN,
    OP_INVITE,
    OP_CAPABILITIES,
    OP_SETUP_ACK,
    OP_OPEN_ACTUATOR,
    OP_OPEN_DOOR,
    OP_REGISTER,
    OP_REGISTER_RESPONSE,
    OP_RELEASE,
    CtpPacket,
    build_ctp_packet,
    encode_logaddr,
    parse_ctp_packet,
    parse_invite,
    peer_connection_id,
)
from .errors import ViperError
from .caeiros_audio import RingAudio
from .frames import (
    CLOSEACK_MAGIC,
    MGMT_HANDLE,
    OPEN_MAGIC,
    OPENACK_MAGIC,
    Frame,
    encode_close_channel,
    encode_frame,
    encode_open_ack,
    encode_open_channel,
    parse_header,
    parse_mgmt,
)
from .models import PanelConfig, RingEvent
from .rtp import RtpPacket, parse_rtp_packet
from .tasks import end_task

_LOGGER = logging.getLogger(__name__)

DEFAULT_PORT = 64100
REQUEST_TIMEOUT = 10.0
CTP_TIMEOUT = 10.0
# An unanswered ring keeps a 6741W busy for about a minute and no RELEASE was
# seen after it; a call that was answered is released with a cause when it ends.
INBOUND_CALL_TIMEOUT = 120.0
CAUSE_BUSY = 8
_REGISTER_TAIL = b"\x10\x0e\x00"
FIRST_HANDLE = 0x7474

RingCallback = Callable[[RingEvent], None]
CallEndCallback = Callable[[RingEvent, int | None], None]
FirstFrameCallback = Callable[[RingEvent, bytes], None]
DisconnectCallback = Callable[[Exception | None], None]


class ViperAuthError(ViperError):
    """The panel did not accept the user token; ``code`` is its response code."""

    def __init__(self, message: str, code: object = None) -> None:
        super().__init__(message)
        self.code = code


class ViperConnectionError(ViperError):
    """The TCP connection failed or was lost."""


class ViperRefusedError(ViperError):
    """The panel released a connection instead of answering it."""

    def __init__(self, cause: int | None) -> None:
        reason = "the panel is busy with a call" if cause == CAUSE_BUSY else "the panel refused the request"
        super().__init__(f"{reason} (cause {cause})")
        self.cause = cause


class ViperTimeoutError(ViperError):
    """The panel did not answer in time."""


class CtpConnection:
    """One transaction on the CTPP channel."""

    def __init__(self, session: ViperSession, local_id: bytes, peer_id: bytes, *, source: str, destination: str) -> None:
        self.session = session
        self.local_id = local_id
        self.peer_id = peer_id
        self.source = source
        self.destination = destination
        self.sequence = secrets.randbelow(256)
        self.acknowledgement = secrets.randbelow(256)
        self.inbox: asyncio.Queue[CtpPacket | None] = asyncio.Queue()
        self.auto_ack = True
        self.persistent = False  # registration keeps routing after its FIN
        self.call_id: bytes | None = None
        self.event: RingEvent | None = None
        self.failed = False
        self.failure = ""
        self.end_reported = False
        self.caeiros_audio: RingAudio | None = None

        # CAEIROS_6741W_FIRST_FRAME_V3
        #
        # Serializa comandos de controlo enviados pela mesma ligação CTP
        # inbound. ACKs automáticos não usam este lock para evitar deadlock.
        self.control_lock = asyncio.Lock()
        # Serializa todos os envios nesta ligação CTP.
        self._send_lock = asyncio.Lock()

    async def send(self, body: bytes, flags: int = FLAG_DATA) -> None:
        """Send a packet on this connection."""
        # A displaced connection's id belongs to the inbound call now; a
        # RELEASE or FIN sent here would end that call on the panel.
        async with self._send_lock:
            if self.failed:
                raise ViperConnectionError(self.failure)

            packet = build_ctp_packet(
                flags=flags,
                connection=self.local_id,
                sequence=self.sequence,
                acknowledgement=self.acknowledgement,
                body=body,
                source=self.source,
                destination=self.destination,
            )

            await self.session.send_ctp(packet)

            if body:
                self.sequence = (self.sequence + 1) & 0xFF

    async def ack(self, packet: CtpPacket) -> None:
        """Acknowledge a packet."""
        self.acknowledgement = (packet.sequence + 1) & 0xFF
        await self.send(b"", FLAG_ACK)

    async def fin(self) -> None:
        """Close this connection."""
        await self.send(b"", FLAG_FIN)

    async def handle_incoming(self, packet: CtpPacket) -> None:
        """Take a packet the reader routed here."""
        if self.caeiros_audio is not None:
            self.caeiros_audio.observe(packet)
        if packet.body and self.auto_ack:
            await self.ack(packet)
        self.inbox.put_nowait(packet)

    def fail(self, reason: str = "connection displaced by an inbound call") -> None:
        """End this connection and wake anything waiting on it."""
        self.failed = True
        if self.caeiros_audio is not None:
            self.caeiros_audio.invalidate('connection_failed')
        self.failure = reason
        self.inbox.put_nowait(None)

    async def wait(self, *, opcode: int | None = None, timeout: float | None = None) -> CtpPacket:
        """Wait for the next packet, optionally matching an opcode."""
        timeout = CTP_TIMEOUT if timeout is None else timeout
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise ViperTimeoutError(f"no CTP packet (opcode={opcode}) within {timeout}s")
            try:
                packet = await asyncio.wait_for(self.inbox.get(), remaining)
            except TimeoutError as exc:
                raise ViperTimeoutError(f"no CTP packet (opcode={opcode}) within {timeout}s") from exc
            if packet is None:
                self.inbox.put_nowait(None)  # keep the sentinel for the next waiter
                raise ViperConnectionError(self.failure)
            if opcode is None or packet.opcode == opcode:
                return packet
            if packet.opcode == OP_RELEASE:
                raise ViperRefusedError(packet.release_cause)




# CAEIROS_6741W_FIRST_FRAME_V3
#
# Reconstitui apenas o primeiro access-unit H.264 utilizável.
# Não é um decoder: apenas converte RTP packetization-mode=1 em Annex-B.
class _InboundFirstFrameAssembler:
    _START = b"\x00\x00\x00\x01"

    def __init__(self) -> None:
        self.sps: bytes | None = None
        self.pps: bytes | None = None

        self._timestamp: int | None = None
        self._access_unit: list[bytes] = []

        self._fu: bytearray | None = None
        self._fu_timestamp: int | None = None
        self._fu_next_sequence: int | None = None

    def _reset_fu(self) -> None:
        self._fu = None
        self._fu_timestamp = None
        self._fu_next_sequence = None

    def _nals(self, packet: RtpPacket) -> list[bytes]:
        payload = packet.payload

        if not payload:
            return []

        kind = payload[0] & 0x1F

        # Single NAL unit.
        if 1 <= kind <= 23:
            self._reset_fu()
            return [payload]

        # STAP-A.
        if kind == 24:
            self._reset_fu()

            result: list[bytes] = []
            offset = 1

            while offset + 2 <= len(payload):
                size = int.from_bytes(
                    payload[offset:offset + 2],
                    "big",
                )
                offset += 2

                if size <= 0 or offset + size > len(payload):
                    return []

                result.append(
                    payload[offset:offset + size]
                )
                offset += size

            return result

        # FU-A.
        if kind == 28 and len(payload) >= 2:
            indicator = payload[0]
            header = payload[1]

            start = bool(header & 0x80)
            end = bool(header & 0x40)
            nal_type = header & 0x1F

            if start:
                nal_header = bytes(
                    [
                        (indicator & 0xE0)
                        | nal_type
                    ]
                )

                self._fu = bytearray(
                    nal_header + payload[2:]
                )
                self._fu_timestamp = packet.timestamp
                self._fu_next_sequence = (
                    packet.sequence + 1
                ) & 0xFFFF

            else:
                if (
                    self._fu is None
                    or self._fu_timestamp != packet.timestamp
                    or self._fu_next_sequence != packet.sequence
                ):
                    self._reset_fu()
                    return []

                self._fu.extend(payload[2:])
                self._fu_next_sequence = (
                    packet.sequence + 1
                ) & 0xFFFF

            if end and self._fu is not None:
                nal = bytes(self._fu)
                self._reset_fu()
                return [nal]

            return []

        self._reset_fu()
        return []

    def feed(self, packet: RtpPacket) -> bytes | None:
        if self._timestamp != packet.timestamp:
            self._timestamp = packet.timestamp
            self._access_unit = []

        for nal in self._nals(packet):
            if not nal:
                continue

            kind = nal[0] & 0x1F

            if kind == 7:
                self.sps = nal
            elif kind == 8:
                self.pps = nal
            else:
                self._access_unit.append(nal)

        if not packet.marker:
            return None

        access_unit = self._access_unit
        self._access_unit = []

        if (
            self.sps is None
            or self.pps is None
            or not any(
                nal and (nal[0] & 0x1F) == 5
                for nal in access_unit
            )
        ):
            return None

        nals = [
            self.sps,
            self.pps,
            *access_unit,
        ]

        return b"".join(
            self._START + nal
            for nal in nals
        )

# CAEIROS_6741W_INBOUND_VIDEO_V4
_INBOUND_PACKET_LIMIT = 1024
_INBOUND_BYTE_LIMIT = 2 * 1024 * 1024
_INBOUND_MEDIA_SECONDS = 48.0


def _keyframe_packets(frame: bytes, last: RtpPacket) -> list[RtpPacket]:
    """Repacketize a complete Annex-B IDR for a new RTP consumer."""
    payloads = []
    for nal in frame.split(b"\x00\x00\x00\x01"):
        if not nal:
            continue
        if len(nal) <= 1200:
            payloads.append(nal)
            continue
        indicator = (nal[0] & 0xE0) | 28
        kind = nal[0] & 0x1F
        for offset in range(1, len(nal), 1198):
            end = min(offset + 1198, len(nal))
            flag = (0x80 if offset == 1 else 0) | (0x40 if end == len(nal) else 0)
            payloads.append(bytes((indicator, kind | flag)) + nal[offset:end])
    return [RtpPacket(i == len(payloads) - 1, last.payload_type,
                      (last.sequence - len(payloads) + 1 + i) & 0xFFFF,
                      last.timestamp, last.ssrc, payload)
            for i, payload in enumerate(payloads)]


class _InboundGop:
    """Bounded replay from the last complete IDR; no disk storage."""
    def __init__(self) -> None:
        self.assembler = _InboundFirstFrameAssembler()
        self.items: list[RtpPacket] = []
        self.size = 0
        self.last_seq: int | None = None
        self.au_timestamp: int | None = None
        self.au_bytes = 0
        self.au_packets = 0

    def push(self, packet: RtpPacket) -> bytes | None:
        if self.last_seq is not None and packet.sequence != (self.last_seq + 1) & 0xFFFF:
            self.items.clear()
            self.size = 0
            self.assembler = _InboundFirstFrameAssembler()
        self.last_seq = packet.sequence
        if packet.timestamp != self.au_timestamp:
            self.au_timestamp = packet.timestamp
            self.au_bytes = 0
            self.au_packets = 0
        self.au_bytes += len(packet.payload)
        self.au_packets += 1
        if self.au_bytes > _INBOUND_BYTE_LIMIT or self.au_packets > _INBOUND_PACKET_LIMIT:
            self.items.clear()
            self.size = 0
            self.assembler = _InboundFirstFrameAssembler()
            return None
        frame = self.assembler.feed(packet)
        if frame is not None:
            self.items = _keyframe_packets(frame, packet)
            self.size = sum(len(p.payload) for p in self.items)
        elif self.items:
            self.items.append(packet)
            self.size += len(packet.payload)
        if len(self.items) > _INBOUND_PACKET_LIMIT or self.size > _INBOUND_BYTE_LIMIT:
            self.items.clear()
            self.size = 0
        return frame


class InboundVideoFeed:
    """Media belongs to the inbound watcher; subscribers only receive RTP."""
    def __init__(self, conn: CtpConnection) -> None:
        self.conn = conn
        self.ring_key = str(int(conn.event.received_at.timestamp() * 1000000))
        self.started = asyncio.get_running_loop().time()
        self.ready = asyncio.Event()
        self.finished = asyncio.Event()
        self.ended = False
        self.requesters = 0
        self.source: tuple[int, int, int] | None = None
        self.gop = _InboundGop()
        self.candidates: dict[tuple[int, int, int], _InboundGop] = {}
        self.queue: asyncio.Queue[RtpPacket | None] | None = None
        self.queued_bytes = 0
        self.last_media: float | None = None
        self.packets_seen = 0

    def push(self, handle: int, packet: RtpPacket) -> None:
        if self.ended or self.conn.failed or not packet.payload or len(packet.payload) > 65523:
            return
        source = (handle, packet.ssrc, packet.payload_type)
        if self.source is None:
            if source not in self.candidates:
                if len(self.candidates) >= 8:
                    return
                self.candidates[source] = _InboundGop()
            candidate = self.candidates[source]
            frame = candidate.push(packet)
            if frame is None or not candidate.items:
                return
            self.source, self.gop = source, candidate
            self.candidates.clear()
            self.ready.set()
            self.conn.session.log.info("CAEIROS inbound V4: complete IDR ready")
        elif source == self.source:
            self.gop.push(packet)
            if self.queue is not None:
                if self.queue.full() or self.queued_bytes + len(packet.payload) > 4 * 1024 * 1024:
                    # No silent packet dropping: terminate only the consumer.
                    self.detach(self.queue)
                else:
                    self.queue.put_nowait(packet)
                    self.queued_bytes += len(packet.payload)
        else:
            return
        self.last_media = asyncio.get_running_loop().time()
        self.packets_seen += 1

    async def attach(self) -> asyncio.Queue[RtpPacket | None]:
        self.requesters += 1
        try:
            await asyncio.wait_for(self.ready.wait(), 12.0)
            if self.ended or self.conn.failed or not self.gop.items or self.queue is not None:
                raise ViperError("inbound video not available")
            q: asyncio.Queue[RtpPacket | None] = asyncio.Queue(maxsize=2 * _INBOUND_PACKET_LIMIT)
            for packet in self.gop.items:
                q.put_nowait(packet)
            self.queue = q
            self.queued_bytes = sum(len(p.payload) for p in self.gop.items)
            return q
        finally:
            self.requesters -= 1

    def detach(self, q: asyncio.Queue[RtpPacket | None]) -> None:
        if self.queue is q:
            self.queue = None
            self.queued_bytes = 0
        while not q.empty():
            q.get_nowait()
        q.put_nowait(None)

    def finish(self) -> None:
        if self.ended:
            return
        self.ended = True
        if self.conn.caeiros_audio is not None:
            self.conn.caeiros_audio.invalidate('feed_finished')
        self.finished.set()
        self.ready.set()
        if self.queue is not None:
            self.detach(self.queue)
        self.gop.items.clear()
        self.candidates.clear()
        self.conn.session.log.info("CAEIROS inbound V4: media finished, packets=%d", self.packets_seen)


class InboundVideoCall:
    """RTSP adapter. Never sends INVITE, RELEASE, FIN or access commands."""
    conn = None  # do not enter the outbound door-control path

    def __init__(self, target: str, feed: InboundVideoFeed) -> None:
        self.target, self.feed = target, feed
        self.queue: asyncio.Queue[RtpPacket | None] | None = None
        self.replay = _InboundGop()

    async def open(self) -> None:
        self.queue = await self.feed.attach()

    async def packets(self) -> AsyncIterator[RtpPacket]:
        q = self.queue
        if q is None:
            return
        while not self.feed.ended and not self.feed.conn.failed:
            try:
                packet = await asyncio.wait_for(q.get(), 5.0)
            except TimeoutError:
                return
            if packet is None or self.feed.ended or self.feed.conn.failed:
                return
            if self.feed.queue is q:
                self.feed.queued_bytes = max(0, self.feed.queued_bytes - len(packet.payload))
            self.replay.push(packet)
            yield packet

    async def close(self) -> None:
        if self.queue is not None:
            self.feed.detach(self.queue)
            self.queue = None
        self.replay.items.clear()


class ViperSession:
    """Client for one panel."""

    def __init__(self, host: str, port: int = DEFAULT_PORT, *, logger: logging.Logger | None = None) -> None:
        self.host = host
        self.port = port
        self.log = logger or _LOGGER
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._reader_task: asyncio.Task | None = None
        self._write_lock = asyncio.Lock()
        self._handles = count(FIRST_HANDLE)
        self._msg_ids = count(1)
        self._open_waiters: dict[int, asyncio.Future[int]] = {}
        self._open_handles: set[int] = set()
        self._json_waiters: dict[tuple[int, int], asyncio.Future[dict]] = {}
        self._binary_handlers: dict[int, Callable[[int, bytes], None]] = {}
        self._incoming_channel_handler: Callable[[str, int], None] | None = None
        self._ctpp_handle: int | None = None
        self._connections: dict[bytes, CtpConnection] = {}
        self._call_tasks: set[asyncio.Task] = set()
        self.config: PanelConfig | None = None
        self.source: str | None = None
        self.on_ring: RingCallback | None = None
        self.on_call_end: CallEndCallback | None = None

        # CAEIROS_6741W_FIRST_FRAME_V3
        self.on_first_frame: FirstFrameCallback | None = None

        self.on_disconnect: DisconnectCallback | None = None
        self.last_rx: float = 0.0
        self.registered_at: float | None = None
        self.refreshes = 0
        self.renewals = 0
        self._registration: CtpConnection | None = None
        self._tearing_down = False

    # ------------------------------------------------------------------ transport
    @property
    def local_address(self) -> str | None:
        """Return our IP on the interface that reaches the panel."""
        if self._writer is None:
            return None
        sockname = self._writer.get_extra_info("sockname")
        return sockname[0] if sockname else None

    @property
    def connected(self) -> bool:
        """Return whether the socket is open and the reader is running."""
        return self._writer is not None and not self._writer.is_closing() and self._reader_task is not None

    @property
    def registered(self) -> bool:
        """Return whether the last registration handshake succeeded."""
        return self.registered_at is not None

    @property
    def registration_age(self) -> float | None:
        """Return how long ago the registration was last confirmed."""
        if self.registered_at is None:
            return None
        return asyncio.get_running_loop().time() - self.registered_at

    @property
    def calls_active(self) -> bool:
        """Return whether a call the panel raised is still being followed."""
        return bool(self._call_tasks)

    async def connect(self) -> None:
        """Open the connection and start the reader."""
        await self._teardown(None, notify=False)
        try:
            self._reader, self._writer = await asyncio.wait_for(asyncio.open_connection(self.host, self.port), REQUEST_TIMEOUT)
        except (OSError, TimeoutError) as exc:
            raise ViperConnectionError(f"cannot connect to {self.host}:{self.port}: {exc}") from exc
        sock = self._writer.get_extra_info("socket")
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        self.last_rx = asyncio.get_running_loop().time()
        self._handles = count(FIRST_HANDLE)
        self._open_handles.clear()
        self._reader_task = asyncio.create_task(self._read_loop(), name="comelit_vip.reader")

    async def close(self) -> None:
        """Close the connection without raising the disconnect callback."""
        await self._teardown(None, notify=False)

    async def _teardown(self, error: Exception | None, *, notify: bool) -> None:
        """Stop the reader and call tasks, close the socket, fail every waiter."""
        if self._tearing_down:
            return
        self._tearing_down = True
        try:
            # The reader calls this from inside itself; awaiting it would deadlock.
            current = asyncio.current_task()
            tasks = [task for task in (self._reader_task, *self._call_tasks) if task is not None and task is not current]
            self._reader_task = None
            self._call_tasks.clear()
            for task in tasks:
                await end_task(task)
            writer, self._writer, self._reader = self._writer, None, None
            if writer is not None:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()
            error = error or ViperConnectionError("session closed")
            for conn in self._connections.values():
                conn.fail(str(error))
            self._connections.clear()
            self._binary_handlers.clear()
            self._open_handles.clear()
            self._incoming_channel_handler = None
            self._ctpp_handle = None
            self._registration = None
            self.registered_at = None
            self._fail_waiters(error)
        finally:
            self._tearing_down = False
        if notify and self.on_disconnect is not None:
            try:
                self.on_disconnect(error)
            except Exception:
                self.log.exception("disconnect callback failed")

    async def _send_frame(self, handle: int, payload: bytes) -> None:
        if self._writer is None or self._writer.is_closing():
            raise ViperConnectionError("not connected")
        data = encode_frame(handle, payload)
        async with self._write_lock:
            try:
                self._writer.write(data)
                await self._writer.drain()
            except (OSError, ConnectionError) as exc:
                raise ViperConnectionError(f"write failed: {exc}") from exc

    async def send_ctp(self, packet: bytes) -> None:
        """Send a raw packet on the CTPP channel."""
        if self._ctpp_handle is None:
            raise ViperError("CTPP channel is not open")
        await self._send_frame(self._ctpp_handle, packet)

    async def _read_loop(self) -> None:
        error: Exception | None = None
        try:
            assert self._reader is not None
            while True:
                header = await self._reader.readexactly(8)
                length, handle = parse_header(header)
                payload = await self._reader.readexactly(length) if length else b""
                self.last_rx = asyncio.get_running_loop().time()
                try:
                    await self._dispatch(Frame(handle, payload))
                except Exception:
                    self.log.exception("error handling frame on handle %#06x", handle)
        except asyncio.CancelledError:
            raise  # cancelled by a teardown already in progress
        except asyncio.IncompleteReadError:
            error = ViperConnectionError("panel closed the connection")
        except (OSError, ConnectionError, ValueError) as exc:
            error = ViperConnectionError(str(exc))
        await self._teardown(error or ViperConnectionError("reader stopped"), notify=True)

    def _fail_waiters(self, exc: Exception) -> None:
        for fut in list(self._open_waiters.values()) + list(self._json_waiters.values()):
            if not fut.done():
                fut.set_exception(exc)
        self._open_waiters.clear()
        self._json_waiters.clear()

    # ------------------------------------------------------------------ dispatch
    async def _dispatch(self, frame: Frame) -> None:
        if frame.handle == MGMT_HANDLE:
            magic, handle, name = parse_mgmt(frame.payload)
            if magic == OPENACK_MAGIC:
                fut = self._open_waiters.pop(handle, None)
                if fut is not None and not fut.done():
                    fut.set_result(handle)
            elif magic == OPEN_MAGIC:
                # The panel's handle shares our pool.
                self._open_handles.add(handle)
                await self._send_frame(MGMT_HANDLE, encode_open_ack(handle))
                if self._incoming_channel_handler is not None and name is not None:
                    self._incoming_channel_handler(name, handle)
                else:
                    self.log.debug("unexpected incoming channel %s handle=%#06x", name, handle)
            elif magic == CLOSEACK_MAGIC:
                pass
            else:
                self.log.debug("unknown mgmt frame: %s", frame.payload.hex())
            return

        if frame.handle == self._ctpp_handle:
            await self._dispatch_ctp(frame.payload)
            return

        handler = self._binary_handlers.get(frame.handle)
        if handler is not None:
            handler(frame.handle, frame.payload)
            return

        if frame.payload[:1] == b"{":
            try:
                obj = json.loads(frame.payload.decode("utf-8", "replace"))
            except ValueError:
                self.log.debug("bad JSON on handle %#06x: %r", frame.handle, frame.payload[:80])
                return
            key = (frame.handle, int(obj.get("message-id", -1)))
            fut = self._json_waiters.pop(key, None)
            if fut is not None and not fut.done():
                fut.set_result(obj)
            else:
                self.log.debug("unsolicited JSON on handle %#06x: %s", frame.handle, obj)
            return
        self.log.debug("frame on unknown handle %#06x: %s", frame.handle, frame.payload[:32].hex())

    async def _dispatch_ctp(self, payload: bytes) -> None:
        try:
            packet = parse_ctp_packet(payload)
        except ValueError as exc:
            self.log.debug("not a CTP packet (%s): %s", exc, payload.hex())
            return
        self.log.debug(
            "CTP rx flags=%#04x conn=%s seq=%d ack=%d op=%s %s->%s body=%s",
            packet.flags,
            packet.connection.hex(),
            packet.sequence,
            packet.acknowledgement,
            f"{packet.opcode:#06x}" if packet.opcode is not None else None,
            packet.source,
            packet.destination,
            packet.body.hex(),
        )
        conn = self._connections.get(packet.connection)
        if conn is not None and self._displaces(packet, conn):
            self._displace(conn)
            conn = None
        if conn is not None:
            await conn.handle_incoming(packet)
            if conn.persistent and packet.opcode == OP_REGISTER_RESPONSE and not packet.is_syn:
                # A repeated registration answer is a renewal; the app answers it with a FIN.
                self.renewals += 1
                await conn.fin()
            return
        if packet.is_syn:
            await self._accept_inbound(packet)
            return
        self.log.debug("CTP packet for unknown connection %s", packet.connection.hex())

    def _displaces(self, packet: CtpPacket, conn: CtpConnection) -> bool:
        """Return whether ``packet`` is a new inbound call on an id ``conn`` holds.

        A 6741W picks inbound ids with the top bit clear, so they do not meet
        our outbound ids; what they can meet is an earlier inbound call whose
        RELEASE was missed. The panel echoes our INVITE back, so the opcode
        alone is not enough; the call id tells a retransmit from a new call.
        """
        if not packet.is_syn or packet.opcode != OP_INVITE:
            return False
        try:
            _origin, _callee, call_id, _tag = parse_invite(packet.body)
        except ValueError:
            call_id = b""
        return conn.call_id != call_id

    def _displace(self, conn: CtpConnection) -> None:
        """Hand a connection's id to the inbound call that landed on it."""
        self.log.warning(
            "inbound call landed on connection %s, which was in use towards %s; ending that one",
            conn.peer_id.hex(),
            conn.destination,
        )
        self._connections.pop(conn.peer_id, None)
        conn.fail()
        if conn is self._registration:
            self._registration = None
        if conn.event is not None:
            # Reported here so the old call's end precedes the new ring.
            self._report_call_end(conn.event, None)
            conn.end_reported = True

    async def _accept_inbound(self, packet: CtpPacket) -> None:
        """Adopt a connection the panel opened."""
        conn = CtpConnection(
            self,
            local_id=peer_connection_id(packet.connection),
            peer_id=packet.connection,
            source=self.source or packet.destination,
            destination=packet.source,
        )
        if packet.opcode != OP_INVITE:
            self.log.info("inbound CTP connection with opcode %s from %s", packet.opcode, packet.source)
            with contextlib.suppress(ViperError, OSError, ValueError):
                await conn.handle_incoming(packet)
            return
        # CAEIROS_6741W_FIRST_FRAME_V3
        #
        # O ACK do INVITE recebido é o próximo sequence que o peer
        # espera da nossa direção. Isto é necessário quando reutilizamos
        # a ligação inbound para enviar SETUP_ACK/media.
        conn.sequence = packet.acknowledgement

        event = self._ring_event(packet)
        conn.call_id = event.call_id
        conn.event = event
        if event.tag == b"PP":
            for previous in self._connections.values():
                older = getattr(previous, "caeiros_video", None)
                if older is not None and previous.event.origin == event.origin:
                    older.finish()
            conn.caeiros_video = InboundVideoFeed(conn)
        self._connections[packet.connection] = conn
        self.log.info("incoming call raised by %s, carried from %s", event.origin or "?", packet.source)
        # Report the ring before the acknowledgement, which can fail.
        self._report_ring(event)
        try:
            await conn.handle_incoming(packet)
        except (ViperError, OSError, ValueError) as err:
            self.log.warning("could not acknowledge the call from %s (%s)", packet.source, err)
            self._connections.pop(packet.connection, None)
            self._report_call_end(event, None)
            return
        task = asyncio.create_task(self._watch_inbound_call(conn, event), name="comelit_vip.inbound_call")
        self._call_tasks.add(task)
        task.add_done_callback(self._call_tasks.discard)

    def _ring_event(self, packet: CtpPacket) -> RingEvent:
        """Build a RingEvent from an INVITE, leaving unreadable fields empty."""
        origin = ""
        call_id = tag = b""
        try:
            origin, _callee, call_id, tag = parse_invite(packet.body)
        except ValueError:
            self.log.debug("unreadable INVITE body: %s", packet.body.hex())
        return RingEvent(
            caller=packet.source,
            callee=packet.destination,
            connection=packet.connection,
            call_id=call_id,
            received_at=datetime.now(UTC),
            body=packet.body,
            origin=origin,
            tag=tag,
        )

    def _report_ring(self, event: RingEvent) -> None:
        if self.on_ring is not None:
            try:
                self.on_ring(event)
            except Exception:
                self.log.exception("ring callback failed")

    def _report_call_end(self, event: RingEvent, cause: int | None) -> None:
        if self.on_call_end is not None:
            try:
                self.on_call_end(event, cause)
            except Exception:
                self.log.exception("call-end callback failed")

    async def _capture_inbound_first_frame(
        self,
        conn: CtpConnection,
        event: RingEvent,
    ) -> tuple[bool, int | None]:
        """Capture one H264 IDR access-unit from an entrance ring.

        Returns (ended, cause).  No audio is requested and no new CTP
        call is created.
        """

        # Só o posto exterior PP. Não tocar em chamadas internas/floor.
        if event.tag != b"PP":
            return False, None

        # Não disputar o handler global com uma VideoCall já ativa.
        if self._incoming_channel_handler is not None:
            self.log.debug(
                "first-frame skipped: media channel handler already in use"
            )
            return False, None

        udp_handle = None
        spare_rtpc_handle = None
        video_handle = None
        media_handle = None

        assembler = _InboundFirstFrameAssembler()
        feed = getattr(conn, "caeiros_video", None)
        loop = asyncio.get_running_loop()
        first_frame: asyncio.Future[bytes] = loop.create_future()

        def _on_media(handle: int, payload: bytes) -> None:
            try:
                packet = parse_rtp_packet(payload)
            except ValueError:
                return

            audio = conn.caeiros_audio
            if audio is not None and audio.state in ('answering', 'active') and packet.payload_type in (0, 8):
                audio.receive(packet)
                return
            if feed is not None:
                try:
                    feed.push(handle, packet)
                except Exception:
                    self.log.exception("CAEIROS inbound V4: RTP fanout failed")
                    feed.finish()
            frame = assembler.feed(packet)

            if (
                frame is not None
                and not first_frame.done()
            ):
                first_frame.set_result(frame)

        try:
            # ----------------------------------------------------------
            # CAPABILITIES do 6741W.
            # ----------------------------------------------------------
            deadline = loop.time() + 3.0
            capabilities = None

            while capabilities is None:
                remaining = deadline - loop.time()

                if remaining <= 0:
                    raise ViperTimeoutError(
                        "no inbound capabilities within 3s"
                    )

                packet = await conn.wait(
                    timeout=remaining
                )

                if packet.opcode == OP_RELEASE:
                    return True, packet.release_cause

                if packet.is_fin:
                    return True, None

                if packet.opcode == OP_CAPABILITIES:
                    capabilities = packet

            # ----------------------------------------------------------
            # SETUP_ACK.
            #
            # Validado experimentalmente no 6741W:
            # o peer responde com ACK do sequence seguinte.
            # ----------------------------------------------------------
            async with conn.control_lock:
                conn.sequence = capabilities.acknowledgement

                setup_ack = (
                    struct.pack(">H", OP_SETUP_ACK)
                    + b"\x00" * 6
                )

                await conn.send(
                    setup_ack,
                    FLAG_DATA,
                )

                # Dar ao painel a oportunidade de confirmar o SETUP_ACK.
                # ACKs automáticos continuam livres de control_lock.
                try:
                    packet = await conn.wait(
                        timeout=2.0
                    )
                except ViperTimeoutError:
                    packet = None

                if packet is not None:
                    if packet.opcode == OP_RELEASE:
                        return True, packet.release_cause

                    if packet.is_fin:
                        return True, None

            # ----------------------------------------------------------
            # Geometria de canais já validada no probe v5.1.
            # Nenhum AUDIO_OFFER é enviado.
            # ----------------------------------------------------------
            udp_handle = await self.open_channel(
                "UDPM"
            )

            spare_rtpc_handle = await self.open_channel(
                "RTPC"
            )

            video_handle = await self.open_channel(
                "RTPC"
            )

            media_handle = (
                video_handle + 1
            ) & 0xFFFF

            self.reserve_handle(
                media_handle
            )

            for handle in (
                spare_rtpc_handle,
                video_handle,
                media_handle,
            ):
                self.set_binary_handler(
                    handle,
                    _on_media,
                )

            # CAEIROS_AUDIO_PILOT_V01: passive until an explicit, ring-bound answer.
            # No HA services or automatic callers are registered by this patch.
            if feed is not None:
                conn.caeiros_audio = RingAudio(
                    conn, feed.ring_key, spare_rtpc_handle,
                    lambda: (
                        self._connections.get(conn.peer_id) is conn
                        and not feed.ended and feed.ready.is_set()
                        and self._writer is not None and not self._writer.is_closing()
                    ),
                    feed.started + _INBOUND_MEDIA_SECONDS,
                    self._send_frame,
                )
                conn.caeiros_audio.forbidden_handles.update(self._open_handles - {spare_rtpc_handle})

            video_settings = struct.pack(
                "<HIHHHHBB",
                0xFFFF,  # max payload
                0,       # bitrate: panel decide
                800,
                480,
                320,
                240,
                16,
                0,
            )

            video_offer = (
                bytes.fromhex(
                    "00 11 14 32 00 00 00 00"
                )
                + struct.pack(
                    "<H",
                    video_handle,
                )
                + video_settings
            )

            async with conn.control_lock:
                await conn.send(
                    video_offer,
                    FLAG_DATA,
                )

            try:
                frame = await asyncio.wait_for(
                    first_frame,
                    timeout=8.0,
                )
            except TimeoutError:
                self.log.warning(
                    "first-frame: no complete H264 IDR from %s within 8s",
                    event.origin,
                )
                return False, None

            self.log.debug(
                "first-frame: captured %d H264 bytes from %s",
                len(frame),
                event.origin,
            )

            if self.on_first_frame is not None:
                try:
                    self.on_first_frame(
                        event,
                        frame,
                    )
                except Exception:
                    self.log.exception(
                        "first-frame callback failed"
                    )

            # Keep the original media channels while an inbound-only RTSP
            # consumer is interested. The watcher still owns CTP and RELEASE.
            if feed is not None and not feed.ended:
                end_at = feed.started + _INBOUND_MEDIA_SECONDS
                refresh_at = loop.time() + 12.0
                idle_at = loop.time() + 3.0
                while loop.time() < end_at and not conn.failed and not feed.ended:
                    if self._connections.get(conn.peer_id) is not conn:
                        break
                    if feed.queue is not None or feed.requesters:
                        idle_at = loop.time() + 3.0
                    elif loop.time() >= idle_at:
                        break
                    if feed.last_media is not None and loop.time() - feed.last_media > 5.0:
                        self.log.warning("CAEIROS inbound V4: media silent")
                        break
                    if loop.time() >= refresh_at and (feed.queue is not None or feed.requesters):
                        async with conn.control_lock:
                            if conn.failed or self._connections.get(conn.peer_id) is not conn:
                                break
                            await conn.send(video_offer, FLAG_DATA)
                        refresh_at = loop.time() + 15.0
                    try:
                        packet = await conn.wait(timeout=1.0)
                    except ViperTimeoutError:
                        continue
                    if packet.opcode == OP_RELEASE:
                        return True, packet.release_cause
                    if packet.is_fin:
                        return True, None
            return False, None

        except ViperRefusedError as err:
            return True, err.cause

        except ViperConnectionError:
            raise

        except (
            ViperTimeoutError,
            ViperError,
            OSError,
        ) as err:
            self.log.warning(
                "first-frame capture failed for %s: %s",
                event.origin or "?",
                err,
            )
            return False, None

        finally:
            if conn.caeiros_audio is not None:
                await conn.caeiros_audio.hangup(conn.caeiros_audio.ring_key)
            if feed is not None:
                feed.finish()
            for handle in (
                spare_rtpc_handle,
                video_handle,
                media_handle,
            ):
                if handle is not None:
                    self.set_binary_handler(
                        handle,
                        None,
                    )

            # media_handle foi apenas reservado localmente.
            # Não enviar CLOSE para um canal que não abrimos via MGMT.
            if media_handle is not None:
                self._open_handles.discard(
                    media_handle
                )

            for handle in (
                video_handle,
                spare_rtpc_handle,
                udp_handle,
            ):
                if handle is None:
                    continue

                with contextlib.suppress(
                    ViperError,
                    OSError,
                    ConnectionError,
                ):
                    await self.close_channel(
                        handle
                    )

    async def _watch_inbound_call(self, conn: CtpConnection, event: RingEvent) -> None:
        """Follow an inbound call until the panel releases it, then report its end."""
        cause: int | None = None
        deadline = asyncio.get_running_loop().time() + INBOUND_CALL_TIMEOUT

        try:
            try:
                ended, capture_cause = (
                    await self._capture_inbound_first_frame(conn, event)
                )
            finally:
                feed = getattr(conn, "caeiros_video", None)
                if feed is not None:
                    feed.finish()

            if ended:
                cause = capture_cause

            else:
                while True:
                    remaining = (
                        deadline
                        - asyncio.get_running_loop().time()
                    )

                    packet = await conn.wait(
                        timeout=remaining
                    )

                    if packet.opcode == OP_RELEASE:
                        cause = packet.release_cause
                        break

                    if packet.is_fin:
                        break

            with contextlib.suppress(ViperError):
                await conn.fin()

        except ViperTimeoutError:
            self.log.debug(
                "inbound call %s never released; dropping",
                conn.peer_id.hex(),
            )

        except ViperConnectionError:
            self.log.debug(
                "inbound call %s ended with the connection",
                conn.peer_id.hex(),
            )

        finally:
            self.release_connection(conn)

            if not conn.end_reported:
                self._report_call_end(
                    event,
                    cause,
                )

    # ------------------------------------------------------------------ channels
    async def open_channel(self, name: str, registration: bytes = b"") -> int:
        """Open a channel and return its handle."""
        handle = self._next_handle()
        fut: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        self._open_waiters[handle] = fut
        try:
            await self._send_frame(MGMT_HANDLE, encode_open_channel(name, handle, registration))
            await asyncio.wait_for(fut, REQUEST_TIMEOUT)
        except TimeoutError as exc:
            self._open_waiters.pop(handle, None)
            self._open_handles.discard(handle)
            raise ViperTimeoutError(f"no ack opening channel {name}") from exc
        except ViperConnectionError:
            self._open_waiters.pop(handle, None)
            self._open_handles.discard(handle)
            raise
        return handle

    def _next_handle(self) -> int:
        """Return an unused handle and mark it in use."""
        while True:
            handle = next(self._handles) & 0xFFFF
            if handle != MGMT_HANDLE and handle not in self._open_handles:
                self._open_handles.add(handle)
                return handle

    def reserve_handle(self, handle: int) -> None:
        """Keep ``handle`` out of the pool, for a channel the panel uses without opening it."""
        self._open_handles.add(handle)

    async def close_channel(self, handle: int) -> None:
        """Close a channel."""
        self._binary_handlers.pop(handle, None)
        self._open_handles.discard(handle)
        with contextlib.suppress(ViperConnectionError):
            await self._send_frame(MGMT_HANDLE, encode_close_channel(handle))

    def set_binary_handler(self, handle: int, handler: Callable[[int, bytes], None] | None) -> None:
        """Route raw frames on ``handle`` to ``handler``."""
        if handler is None:
            self._binary_handlers.pop(handle, None)
        else:
            self._binary_handlers[handle] = handler

    def set_incoming_channel_handler(self, handler: Callable[[str, int], None] | None) -> None:
        """Set the callback for channels the panel opens towards us."""
        self._incoming_channel_handler = handler

    async def request(self, handle: int, message: str, **fields: object) -> dict:
        """Send a JSON request and wait for its response."""
        mid = next(self._msg_ids)
        obj: dict[str, object] = {"message": message, "message-type": "request", "message-id": mid}
        obj.update(fields)
        fut: asyncio.Future[dict] = asyncio.get_running_loop().create_future()
        self._json_waiters[(handle, mid)] = fut
        await self._send_frame(handle, json.dumps(obj, separators=(",", ":")).encode())
        try:
            return await asyncio.wait_for(fut, REQUEST_TIMEOUT)
        except TimeoutError as exc:
            self._json_waiters.pop((handle, mid), None)
            raise ViperTimeoutError(f"no response to {message}") from exc

    # ------------------------------------------------------------------ high level
    async def authenticate(self, user_token: str) -> None:
        """Authenticate with an app user token."""
        handle = await self.open_channel("UAUT")
        try:
            resp = await self.request(handle, "access", **{"user-token": user_token})
        finally:
            await self.close_channel(handle)
        code = resp.get("response-code")
        if code != 200:
            raise ViperAuthError(f"authentication failed: code={code} {resp.get('response-string') or resp}", code)

    async def get_configuration(self, addressbooks: str = "all") -> PanelConfig:
        """Fetch the configuration and remember our source address."""
        handle = await self.open_channel("UCFG")
        try:
            resp = await self.request(handle, "get-configuration", addressbooks=addressbooks)
        finally:
            await self.close_channel(handle)
        if resp.get("response-code") != 200:
            raise ViperError(f"get-configuration failed: {resp}")
        config = PanelConfig.from_response(resp)
        try:
            encode_logaddr(config.source)
        except ValueError as exc:
            raise ViperError(f"the panel's address {config.source!r} is not a ViP address") from exc
        self.config = config
        self.source = config.source
        return self.config

    async def server_info(self) -> dict:
        """Return model, firmware and capabilities from the INFO channel."""
        handle = await self.open_channel("INFO")
        try:
            return await self.request(handle, "server-info")
        finally:
            await self.close_channel(handle)

    async def start_ctp(self) -> None:
        """Open the CTPP channel and register for calls."""
        if self.source is None or self.config is None:
            raise ViperError("call get_configuration() first")
        self._ctpp_handle = await self.open_channel("CTPP", encode_logaddr(self.source))
        await self.open_channel("CSPB")
        await self._register()

    async def refresh_registration(self) -> None:
        """Register again on the connection already open.

        The registration is a lease of about an hour. When it lapses the panel
        stops delivering calls but keeps the socket open and answering.
        """
        if self._ctpp_handle is None:
            raise ViperError("CTPP channel is not open")
        await self._register()
        self.refreshes += 1

    async def _register(self) -> None:
        """Run one registration handshake."""
        if self.source is None or self.config is None:
            raise ViperError("call get_configuration() first")
        previous = self._registration
        conn = self._new_connection(destination=self.config.apt_address)
        body = struct.pack(">H", OP_REGISTER) + conn.local_id + encode_logaddr(self.source) + _REGISTER_TAIL
        try:
            await conn.send(body, FLAG_SYN)
            await conn.wait(opcode=OP_REGISTER_RESPONSE)
        except Exception:
            self.release_connection(conn)
            self.registered_at = None
            raise
        # Not before the answer, or the answer itself counts as a renewal.
        conn.persistent = True
        self._registration = conn
        with contextlib.suppress(ViperError):
            await conn.fin()
        if previous is not None and previous is not conn:
            self.release_connection(previous)
        self.registered_at = asyncio.get_running_loop().time()

    def _new_connection(self, *, destination: str, source: str | None = None) -> CtpConnection:
        while True:
            local = struct.pack(">H", secrets.randbelow(0x7FFE) + 1)
            peer = peer_connection_id(local)
            if peer not in self._connections and local not in self._connections:
                break
        conn = CtpConnection(self, local, peer, source=source or self.source or "", destination=destination)
        self._connections[peer] = conn
        return conn

    def release_connection(self, conn: CtpConnection) -> None:
        """Drop a finished connection, unless its id has been handed to another."""
        if conn.caeiros_audio is not None:
            conn.caeiros_audio.invalidate('connection_released')
        if self._connections.get(conn.peer_id) is conn:
            del self._connections[conn.peer_id]

    def active_inbound_call(
        self,
        target: str,
    ) -> CtpConnection | None:
        """Return an active inbound call for ``target``, if present."""
        for conn in self._connections.values():
            if conn.failed or conn.event is None:
                continue

            # Para uma chamada proveniente do posto exterior,
            # event.origin contém o endereço ViP da entrada.
            if conn.event.origin == target:
                return conn

        return None

    async def open_door_on_active_inbound_call(
        self,
        target: str,
        relay: int = 1,
    ) -> bool:
        """Open a door using the active inbound call connection.

        A 6741W refuses a second CTP transaction while the entrance
        panel is ringing. Reuse the CTP connection created by the
        inbound INVITE instead.

        Return True when an active inbound call was used.
        """
        if not 0 <= relay <= 0xFF:
            raise ValueError("relay must fit in one byte")

        if self._ctpp_handle is None:
            raise ViperError("CTPP channel is not open")

        conn = self.active_inbound_call(target)

        if conn is None:
            return False

        body = (
            struct.pack(">H", OP_OPEN_DOOR)
            + encode_logaddr(target)
            + bytes((relay,))
        )

        try:
            # CAEIROS_6741W_FIRST_FRAME_V3
            #
            # Evita reutilizar o mesmo CTP sequence simultaneamente
            # com SETUP_ACK / VIDEO_OFFER do first-frame.
            async with conn.control_lock:
                await conn.send(body, FLAG_DATA)

        except ViperConnectionError:
            # A chamada pode ter terminado exactamente entre a
            # deteção acima e o envio. Nesse caso deixa o caller
            # tentar o percurso normal.
            return False

        self.log.debug(
            "opened %s relay %d through active inbound CTP connection",
            target,
            relay,
        )

        return True

    async def open_door(self, target: str, relay: int = 1, *, timeout: float = CTP_TIMEOUT) -> int:
        """Open ``relay`` on ``target``; return the release cause, 0 on success."""
        if not 0 <= relay <= 0xFF:
            raise ValueError("relay must fit in one byte")
        if self._ctpp_handle is None:
            raise ViperError("CTPP channel is not open")
        conn = self._new_connection(destination=target)
        try:
            body = struct.pack(">H", OP_OPEN_DOOR) + encode_logaddr(target) + bytes((relay,))
            await conn.send(body, FLAG_SYN)
            release = await conn.wait(opcode=OP_RELEASE, timeout=timeout)
            await conn.fin()
        finally:
            self.release_connection(conn)
        cause = release.release_cause
        if cause != 0:
            raise ViperRefusedError(cause)
        return 0

    # CAEIROS_6741W_ACTUATOR_V31
    async def open_actuator(
        self,
        target: str,
        module: int,
        output: int = 1,
        *,
        timeout: float = CTP_TIMEOUT,
    ) -> int:
        """Fire an actuator using OP_OPEN_ACTUATOR 0x0020."""
        if not 0 <= module <= 0xFF:
            raise ValueError(
                "module must fit in one byte"
            )

        if not 0 <= output <= 0xFF:
            raise ValueError(
                "output must fit in one byte"
            )

        if self._ctpp_handle is None:
            raise ViperError(
                "CTPP channel is not open"
            )

        body = struct.pack(
            ">HBB",
            OP_OPEN_ACTUATOR,
            module,
            output,
        )

        conn = self._new_connection(
            destination=target
        )

        try:
            await conn.send(
                body,
                FLAG_SYN,
            )

            release = await conn.wait(
                opcode=OP_RELEASE,
                timeout=timeout,
            )

            await conn.fin()

        finally:
            self.release_connection(
                conn
            )

        cause = release.release_cause

        if cause != 0:
            raise ViperRefusedError(
                cause
            )

        return 0

    def new_call_connection(self, target: str) -> CtpConnection:
        """Create the connection for an outgoing call."""
        return self._new_connection(destination=target)
