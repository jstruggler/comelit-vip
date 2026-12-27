"""Offline regression tests for the experimental ring-bound audio transport."""

import asyncio
import unittest
from types import SimpleNamespace

from custom_components.comelit_vip.viper.caeiros_audio import (
    ANSWER,
    FRAME,
    RELEASE,
    SILENCE,
    RingAudio,
    audio_offer,
    rtp_frame,
)
from custom_components.comelit_vip.viper.ctp import FLAG_ACK, FLAG_DATA, CtpPacket
from custom_components.comelit_vip.viper.errors import ViperError
from custom_components.comelit_vip.viper.rtp import parse_rtp_packet


class FakeConnection:
    """A synthetic entrance with no device, socket or access-control operations."""

    def __init__(self):
        self.event = SimpleNamespace(tag=b"PP", origin="12345678")
        self.control_lock = asyncio.Lock()
        self.session = SimpleNamespace(_ctpp_handle=12)
        self.sequence = 20
        self.failed = False
        self.live = True
        self.commands = []
        self.media = []
        self.media_ready = asyncio.Event()
        self.audio = RingAudio(
            self,
            "test-ring",
            13,
            lambda: self.live,
            asyncio.get_running_loop().time() + 30,
            self.send_media,
        )

    @staticmethod
    def packet(body, ack=0, flags=FLAG_DATA):
        return CtpPacket(flags, b"xx", 0, ack, body, "source", "dest")

    async def send(self, body, flags):
        self.commands.append((body, flags))
        self.sequence = (self.sequence + 1) & 255
        if body == ANSWER:
            self.audio.observe(self.packet(ANSWER, self.sequence))
        if body == audio_offer(13):
            self.audio.observe(self.packet(audio_offer(12)))
            self.audio.observe(self.packet(audio_offer(14)))

    async def send_media(self, handle, body):
        self.media.append((handle, body))
        self.media_ready.set()


class TestRingAudio(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.conn = FakeConnection()
        self.audio = self.conn.audio

    async def asyncTearDown(self):
        self.audio.invalidate("test_cleanup")
        if self.audio.tx_task is not None:
            await asyncio.gather(self.audio.tx_task, return_exceptions=True)

    async def test_no_automatic_answer(self):
        await asyncio.sleep(0.03)
        self.assertEqual(self.conn.commands, [])
        self.assertEqual(self.conn.media, [])
        self.assertFalse(self.audio.push_mic("test-ring", b"x" * FRAME))

    async def test_wrong_ring_and_floor_call_are_rejected(self):
        with self.assertRaises(ViperError):
            await self.audio.answer("old-ring")
        self.conn.event.tag = b"FF"
        with self.assertRaises(ViperError):
            await self.audio.answer("test-ring")
        self.assertEqual(self.conn.commands, [])

    async def test_peer_handle_and_explicit_answer(self):
        self.audio.forbidden_handles.add(14)
        self.audio.state = "answering"
        self.audio.answer_ack = 21
        self.audio.observe(self.conn.packet(audio_offer(12)))
        self.audio.observe(self.conn.packet(audio_offer(14)))
        self.assertIsNone(self.audio.tx_handle)
        self.audio.observe(self.conn.packet(audio_offer(15)))
        self.assertEqual(self.audio.tx_handle, 15)

    async def test_probe_only_sends_silence_and_counts_packets(self):
        self.audio.probe_only = True
        await self.audio.answer("test-ring")
        self.assertTrue(self.audio.owner)
        self.assertEqual(self.audio.tx_handle, 14)
        self.assertFalse(self.audio.push_mic("test-ring", b"x" * FRAME))
        packet = parse_rtp_packet(rtp_frame(5, 0, 7, b"x" * FRAME, True))
        self.assertTrue(self.audio.receive(packet))
        self.assertEqual(self.audio.rx_packets, 1)
        self.assertTrue(self.audio.rx.empty())
        await asyncio.wait_for(self.conn.media_ready.wait(), timeout=1)
        handle, raw = self.conn.media[0]
        self.assertEqual(handle, 14)
        self.assertEqual(parse_rtp_packet(raw).payload, SILENCE)

    async def test_release_is_sent_once_only_by_owner(self):
        await self.audio.answer("test-ring")
        await self.audio.hangup("test-ring")
        await self.audio.hangup("test-ring")
        self.assertEqual(sum(body == RELEASE for body, _ in self.conn.commands), 1)
        self.assertEqual(self.audio.state, "closed")

    async def test_diagnostic_metadata_is_bounded_and_cleanup_continues(self):
        self.audio.probe_only = True
        await self.audio.answer("test-ring")
        original = list(self.audio.diagnostic)
        stages = {event["stage"] for event in original}
        self.assertTrue({"answer_started", "rx_control", "wait_begin", "wait_result"} <= stages)
        self.assertEqual([event["ms"] for event in original], sorted(event["ms"] for event in original))
        allowed = {
            "ms",
            "stage",
            "op",
            "locked",
            "sequence",
            "expected_ack",
            "flags",
            "seq",
            "ack",
            "phase",
            "received",
            "ended",
            "medium",
            "transport",
        }
        self.assertTrue(all(set(event) <= allowed for event in original))
        self.assertTrue(all(not isinstance(value, bytes) for event in original for value in event.values()))

        for _ in range(100):
            self.audio._diag("test")
        self.assertEqual(len(self.audio.diagnostic), 64)
        self.assertEqual(self.audio.diagnostic[: len(original)], original)

        await self.audio.hangup("test-ring")
        self.assertEqual(self.audio.state, "closed")
        self.assertTrue(self.audio.ended.is_set())
        self.assertEqual(sum(body == RELEASE for body, _ in self.conn.commands), 1)
        self.assertEqual(len(self.audio.diagnostic), 64)

    async def test_peer_release_stops_media_without_local_release(self):
        await self.audio.answer("test-ring")
        self.audio.observe(self.conn.packet(RELEASE, flags=0x60))
        await self.audio.hangup("test-ring")
        self.assertFalse(any(body == RELEASE for body, _ in self.conn.commands))
        self.assertFalse(self.audio.push_mic("test-ring", b"x" * FRAME))
        self.assertEqual(self.audio.state, "closed")

    async def test_displaced_ring_stops_media_without_release(self):
        await self.audio.answer("test-ring")
        self.conn.live = False
        await self.audio.hangup("test-ring")
        self.assertFalse(any(body == RELEASE for body, _ in self.conn.commands))
        self.assertFalse(self.audio.push_mic("test-ring", b"x" * FRAME))


class MediaProbeConnection(FakeConnection):
    """Simulate a peer that only acknowledges transport, not call ownership."""

    def __init__(self, *, answer_ack_offset=0, peer_handle=14, peer_ack_offset=0, offer_ack=True, late_answer=False):
        super().__init__()
        self.answer_ack_offset = answer_ack_offset
        self.peer_handle = peer_handle
        self.peer_ack_offset = peer_ack_offset
        self.offer_ack = offer_ack
        self.late_answer = late_answer
        self.allowed = True
        self.revoke_on_answer = False
        self.revoke_on_offer = False
        self.audio.probe_only = True
        self.audio.probe_policy = lambda: self.allowed

        real_wait = self.audio._wait

        async def shorter_wait(event, seconds, *, allow_timeout=False):
            return await real_wait(event, min(seconds, 0.02), allow_timeout=allow_timeout)

        self.audio._wait = shorter_wait

    async def send(self, body, flags):
        self.commands.append((body, flags))
        self.sequence = (self.sequence + 1) & 255
        if body == ANSWER:
            if self.answer_ack_offset is not None:
                self.audio.observe(self.packet(b"", (self.sequence + self.answer_ack_offset) & 255, FLAG_ACK))
            if self.revoke_on_answer:
                self.allowed = False
        elif body == audio_offer(13):
            if self.offer_ack:
                self.audio.observe(self.packet(b"", self.sequence, FLAG_ACK))
            if self.late_answer:
                self.audio.observe(self.packet(ANSWER, self.sequence))
            if self.peer_handle is not None:
                self.audio.observe(self.packet(audio_offer(self.peer_handle), (self.sequence + self.peer_ack_offset) & 255))
            if self.revoke_on_offer:
                self.allowed = False


class TestMediaProbe(unittest.IsolatedAsyncioTestCase):
    async def cleanup_audio(self, audio):
        audio.invalidate("test_cleanup")
        if audio.tx_task is not None:
            await asyncio.gather(audio.tx_task, return_exceptions=True)

    def connection(self, **kwargs):
        conn = MediaProbeConnection(**kwargs)
        self.addAsyncCleanup(self.cleanup_audio, conn.audio)
        return conn

    def assert_closed_unowned(self, conn, reason, bodies):
        audio = conn.audio
        self.assertEqual(audio.reason, reason)
        self.assertEqual(audio.state, "closed")
        self.assertTrue(audio.ended.is_set())
        self.assertFalse(audio.owner)
        self.assertFalse(audio.confirmed.is_set())
        self.assertIsNone(audio.tx_handle)
        self.assertIsNone(audio.tx_task)
        self.assertFalse(audio.push_mic("test-ring", b"x" * FRAME))
        self.assertEqual([body for body, _ in conn.commands], bodies)
        self.assertEqual(conn.media, [])

    async def test_matching_ack_allows_one_offer_without_claiming_call(self):
        conn = self.connection(late_answer=True)
        await conn.audio.answer("test-ring")
        self.assertTrue(conn.audio.answer_transport_acked.is_set())
        self.assertTrue(conn.audio.probe_offer_acked.is_set())
        self.assertTrue(conn.audio.probe_peer_ready.is_set())
        self.assert_closed_unowned(conn, "media_probe_peer_handle", [ANSWER, audio_offer(13)])
        await conn.audio.hangup("test-ring")
        with self.assertRaises(ViperError):
            await conn.audio.answer("test-ring")
        self.assertEqual([body for body, _ in conn.commands], [ANSWER, audio_offer(13)])

    async def test_only_matching_transport_ack_authorizes_offer(self):
        for offset in (None, 1):
            with self.subTest(offset=offset):
                conn = self.connection(answer_ack_offset=offset)
                with self.assertRaises(ViperError):
                    await conn.audio.answer("test-ring")
                self.assert_closed_unowned(conn, "negotiation_failed", [ANSWER])

    async def test_fallback_requires_explicit_probe_policy(self):
        conn = self.connection()
        conn.audio.probe_policy = None
        with self.assertRaises(ViperError):
            await conn.audio.answer("test-ring")
        self.assert_closed_unowned(conn, "negotiation_failed", [ANSWER])

    async def test_policy_revocation_blocks_or_ends_offer(self):
        conn = self.connection()
        conn.revoke_on_answer = True
        with self.assertRaises(ViperError):
            await conn.audio.answer("test-ring")
        self.assert_closed_unowned(conn, "negotiation_failed", [ANSWER])

        conn = self.connection()
        conn.revoke_on_offer = True
        with self.assertRaises(ViperError):
            await conn.audio.answer("test-ring")
        self.assert_closed_unowned(conn, "negotiation_failed", [ANSWER, audio_offer(13)])

    async def test_stale_ack_or_control_channel_cannot_mark_peer_ready(self):
        for handle, offset in ((None, 0), (12, 0), (14, 1)):
            with self.subTest(handle=handle, offset=offset):
                conn = self.connection(peer_handle=handle, peer_ack_offset=offset)
                await conn.audio.answer("test-ring")
                self.assertFalse(conn.audio.probe_peer_ready.is_set())
                self.assert_closed_unowned(conn, "media_probe_ack_only", [ANSWER, audio_offer(13)])

    async def test_no_offer_ack_or_peer_handle_ends_without_release(self):
        conn = self.connection(peer_handle=None, offer_ack=False)
        await conn.audio.answer("test-ring")
        self.assertFalse(conn.audio.probe_offer_acked.is_set())
        self.assert_closed_unowned(conn, "media_probe_no_ack", [ANSWER, audio_offer(13)])
