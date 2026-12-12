"""GoLiveWatcherConnection: Manages a Discord stream watcher connection.

Discreetly sends Opcode 20 (STREAM_WATCH) and Opcode 22 (STREAM_SET_PAUSED: false)
to capture video RTP sample bursts from a target user's Go Live stream without
triggering telemetry flags.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import socket
import struct
import time
from typing import Optional

import discord
try:
    from discord.gateway import DiscordVoiceWebSocket
except ImportError:
    DiscordVoiceWebSocket = getattr(discord.gateway, "DiscordVoiceWebSocket", None)
try:
    from discord.voice_state import SocketReader
except ImportError:
    SocketReader = None

from . import davey_compat
from .receiver import StreamSnapshotReceiver

log = logging.getLogger(__name__)

_OP_STREAM_WATCH = 20
_OP_STREAM_SET_PAUSED = 22

_rtp_listeners: set = set()


def register_rtp_listener(callback) -> None:
    _rtp_listeners.add(callback)


def unregister_rtp_listener(callback) -> None:
    _rtp_listeners.discard(callback)


def dispatch_rtp_packet(data: bytes) -> None:
    for cb in list(_rtp_listeners):
        try:
            cb(data)
        except Exception:
            pass


async def _send_gateway_json(ws, data: dict) -> bool:
    """Safely sends a JSON opcode dictionary over any Discord Gateway WebSocket type."""
    if ws is None:
        return False
    payload_str = json.dumps(data)

    # Check for send_as_json first
    send_as_json_fn = getattr(ws, "send_as_json", None)
    if send_as_json_fn is not None and callable(send_as_json_fn):
        try:
            res = send_as_json_fn(data)
            if inspect.isawaitable(res):
                await res
            return True
        except Exception as exc:
            log.debug("[WATCHER] send_as_json failed: %s", exc)

    # Check for send method
    send_fn = getattr(ws, "send", None)
    if send_fn is not None and callable(send_fn):
        try:
            res = send_fn(payload_str)
            if inspect.isawaitable(res):
                await res
            return True
        except Exception as exc:
            log.debug("[WATCHER] send failed: %s", exc)

    # Check for send_str method (aiohttp)
    send_str_fn = getattr(ws, "send_str", None)
    if send_str_fn is not None and callable(send_str_fn):
        try:
            res = send_str_fn(payload_str)
            if inspect.isawaitable(res):
                await res
            return True
        except Exception:
            pass

async def _wait_for_gateway_event(target, event_name: str, predicate, timeout: float = 8.0) -> Optional[dict]:
    ws = getattr(target, "ws", None) or target
    if ws and hasattr(ws, "wait_for"):
        try:
            fut = ws.wait_for(event_name, predicate=predicate)
            data = await asyncio.wait_for(fut, timeout=timeout)
            log.info("[WATCHER-GW] Received gateway event %s: %s", event_name, data)
            return data if isinstance(data, dict) else {}
        except Exception as exc:
            log.debug("[WATCHER-GW] ws.wait_for(%s) timed out or failed: %s", event_name, exc)
            return None
    return None


class GoLiveWatcherConnection:
    """Manages a discrete stream watcher connection for taking video snapshots."""

    def __init__(
        self,
        bot,
        guild_id: int,
        channel_id: int,
        target_user_id: int,
        vc: discord.VoiceClient,
    ) -> None:
        self._bot = bot
        self.guild_id = guild_id
        self.channel_id = channel_id
        self.target_user_id = target_user_id
        self._regular_vc = vc

        self.server_id: Optional[int] = None
        self._stream_key: str = f"guild:{guild_id}:{channel_id}:{target_user_id}"

        self.endpoint: Optional[str] = None
        self.token: Optional[str] = None
        self.ssrc: int = getattr(vc, "ssrc", 0)
        self.voice_port: Optional[int] = None
        self.endpoint_ip: Optional[str] = None
        self.ip: Optional[str] = None
        self.port: Optional[int] = None
        self.mode: str = ""
        self.secret_key: list[int] = []

        self.socket: Optional[socket.socket] = None
        self.ws: Optional[DiscordVoiceWebSocket] = None
        self._socket_reader: Optional[SocketReader] = None
        self._poll_task: Optional[asyncio.Task] = None

        self.dave_protocol_version: int = 0
        self.dave_pending_transitions: dict = {}
        self.dave_downgraded: bool = False

        self.dave_session = None
        self.receiver = StreamSnapshotReceiver()
        self._connected = False

    @property
    def session_id(self) -> Optional[str]:
        return self._regular_vc.session_id

    @property
    def user(self):
        return self._regular_vc.user

    @property
    def voice_client(self) -> discord.VoiceClient:
        return self._regular_vc

    @property
    def supported_modes(self):
        return type(self._regular_vc).supported_modes

    @property
    def max_dave_protocol_version(self) -> int:
        try:
            from . import davey_compat
            return davey_compat.DAVE_PROTOCOL_VERSION
        except Exception:
            return 1

    @property
    def can_encrypt(self) -> bool:
        return (
            self.dave_protocol_version != 0
            and self.dave_session is not None
            and getattr(self.dave_session, "ready", False)
        )

    async def reinit_dave_session(self, force: bool = False) -> None:
        if self.dave_protocol_version > 0 and self.server_id:
            dave_channel_id = self.server_id - 1
            if self.dave_session is not None:
                self.dave_session.reinit(
                    self.dave_protocol_version, self.user.id, dave_channel_id
                )
            else:
                try:
                    from . import davey_compat
                    self.dave_session = davey_compat.DaveSession(
                        self.dave_protocol_version, self.user.id, dave_channel_id
                    )
                    self.dave_session._voice_state = self
                except Exception as exc:
                    log.warning("[WATCHER] DaveSession init error: %s", exc)
            if self.dave_session is not None and self.ws:
                try:
                    from discord.gateway import DiscordVoiceWebSocket
                    await self.ws.send_binary(
                        DiscordVoiceWebSocket.MLS_KEY_PACKAGE,
                        self.dave_session.get_serialized_key_package(),
                    )
                except Exception as exc:
                    log.warning("[WATCHER] Could not send MLS_KEY_PACKAGE: %s", exc)
        elif self.dave_session:
            self.dave_session.reset()
            self.dave_session.set_passthrough_mode(True, 10)

    async def _recover_from_invalid_commit(self, transition_id: int) -> None:
        if self.ws:
            await self.ws.send_as_json(
                {
                    "op": DiscordVoiceWebSocket.MLS_INVALID_COMMIT_WELCOME,
                    "d": {"transition_id": transition_id},
                }
            )
            await self.reinit_dave_session(force=True)

    async def _execute_transition(self, transition_id: int) -> None:
        if transition_id not in self.dave_pending_transitions:
            return
        old_version = self.dave_protocol_version
        self.dave_protocol_version = self.dave_pending_transitions.pop(transition_id)
        if old_version != self.dave_protocol_version and self.dave_protocol_version == 0:
            self.dave_downgraded = True
        elif transition_id > 0 and self.dave_downgraded:
            self.dave_downgraded = False
            if self.dave_session:
                self.dave_session.set_passthrough_mode(True, 10)

    def add_socket_listener(self, callback) -> None:
        if self._socket_reader is not None:
            self._socket_reader.register(callback)

    def remove_socket_listener(self, callback) -> None:
        if self._socket_reader is not None:
            self._socket_reader.unregister(callback)

    def send_packet(self, packet: bytes) -> None:
        if self.socket:
            try:
                self.socket.sendall(packet)
            except OSError:
                pass

    async def connect(self, timeout: float = 20.0) -> bool:
        """Discreetly sends STREAM_WATCH and STREAM_SET_PAUSED to trigger stream packet flow."""
        main_ws = self._bot.ws
        if not main_ws:
            log.warning("[WATCHER] bot.ws is None — cannot connect stream watcher")
            return False

        stream_key = self._stream_key
        server_fut = asyncio.create_task(
            _wait_for_gateway_event(
                main_ws,
                "STREAM_SERVER_UPDATE",
                lambda d: str(self.target_user_id) in str(d.get("stream_key", "")) and bool(d.get("endpoint")),
                timeout=5.0,
            )
        )
        create_fut = asyncio.create_task(
            _wait_for_gateway_event(
                main_ws,
                "STREAM_CREATE",
                lambda d: str(self.target_user_id) in str(d.get("stream_key", "")),
                timeout=5.0,
            )
        )

        log.info(
            "[WATCHER] Requesting STREAM_WATCH for stream_key=%s",
            self._stream_key,
        )

        try:
            # 1. Send Opcode 20 (STREAM_WATCH)
            await _send_gateway_json(
                main_ws,
                {
                    "op": _OP_STREAM_WATCH,
                    "d": {
                        "stream_key": self._stream_key,
                        "video_codec": "H264",
                    },
                },
            )

            # 2. Send Opcode 22 (STREAM_SET_PAUSED: false) on Gateway WS
            await _send_gateway_json(
                main_ws,
                {
                    "op": _OP_STREAM_SET_PAUSED,
                    "d": {
                        "stream_key": self._stream_key,
                        "paused": False,
                    },
                },
            )

            # 3. Send Opcode 22 (STREAM_SET_PAUSED: false) on Voice WS if available
            voice_ws = getattr(self._regular_vc, "ws", None) or getattr(getattr(self._regular_vc, "_connection", None), "ws", None)
            if voice_ws:
                await _send_gateway_json(
                    voice_ws,
                    {
                        "op": 22,
                        "d": {
                            "stream_key": self._stream_key,
                            "paused": False,
                        },
                    },
                )

            # 4. Connect dedicated stream WebSocket & UDP socket if STREAM_SERVER_UPDATE is received
            try:
                cached_server = None
                updates = getattr(self._bot, "_active_stream_updates", {})
                for k, v in updates.items():
                    if isinstance(v, dict) and str(self.target_user_id) in str(k) and v.get("endpoint"):
                        cached_server = v
                        break

                if cached_server:
                    log.info("[WATCHER] Using cached STREAM_SERVER_UPDATE for target_user=%s: endpoint=%s", self.target_user_id, cached_server.get("endpoint"))
                    server_fut.cancel()
                    server_data = cached_server
                else:
                    server_data = await server_fut

                if not server_data:
                    create_fut.cancel()
                    raise asyncio.TimeoutError("STREAM_SERVER_UPDATE timed out")
                endpoint = server_data.get("endpoint", "")
                if endpoint.startswith("wss://"):
                    endpoint = endpoint[6:]
                self.endpoint = endpoint
                self.token = server_data.get("token")
                log.info("[WATCHER] Received STREAM_SERVER_UPDATE: endpoint=%s", self.endpoint)

                cached_create = None
                for k, v in updates.items():
                    if isinstance(v, dict) and str(self.target_user_id) in str(k) and v.get("rtc_server_id"):
                        cached_create = v
                        break

                if cached_create:
                    create_fut.cancel()
                    create_data = cached_create
                else:
                    create_data = await create_fut
                if create_data and "rtc_server_id" in create_data:
                    self.server_id = int(create_data["rtc_server_id"])
                else:
                    self.server_id = self.guild_id

                if self.endpoint and DiscordVoiceWebSocket is not None:
                    self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                    self.socket.setblocking(False)
                    self._socket_reader = SocketReader(self, start_paused=False)
                    self._socket_reader.register(self._on_stream_udp_packet)
                    self._socket_reader.start()

                    self.ws = await DiscordVoiceWebSocket.from_connection_state(
                        self, resume=False
                    )
                    while not getattr(self, "ip", None) and not getattr(self.ws, "ip", None):
                        await self.ws.poll_event()

                    endpoint_ip = getattr(self, "endpoint_ip", None) or getattr(self.ws, "endpoint_ip", None)
                    voice_port = getattr(self, "voice_port", None) or getattr(self.ws, "voice_port", None) or getattr(self.ws, "port", None)

                    if endpoint_ip and voice_port:
                        self.socket.connect((endpoint_ip, voice_port))

                    while not getattr(self, "secret_key", None) and not getattr(self.ws, "secret_key", None):
                        await self.ws.poll_event()

                    self.mode = getattr(self, "mode", "") or getattr(self.ws, "mode", "") or "aead_xchacha20_poly1305_rtpsize"
                    self.secret_key = getattr(self, "secret_key", None) or getattr(self.ws, "secret_key", None) or []

                    await self.ws.client_connect()
                    loop = asyncio.get_event_loop()
                    self._poll_task = loop.create_task(self._poll_ws(), name="watcher-ws-poll")
                    log.info("[WATCHER] Dedicated stream socket connection established to %s (mode=%s)", self.endpoint, self.mode)
            except Exception as exc:
                log.info("[WATCHER] Dedicated stream connection note: %s (using main voice listener fallback)", exc)

            self._connected = True
            log.info("[WATCHER] STREAM_WATCH signal sent (status=True)")
            return True
        except Exception as exc:
            log.error("[WATCHER] Failed to send STREAM_WATCH: %s", exc, exc_info=True)
            return False

    async def _poll_ws(self) -> None:
        """Continuously poll the stream WebSocket to handle heartbeats."""
        try:
            while self.ws:
                await self.ws.poll_event()
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            log.warning("[WATCHER] Stream WS poller ended: %s", exc)

    def _decrypt_transport_rtp(self, data: bytes) -> Optional[bytes]:
        """Decrypt Discord RTP transport encryption on packets from the dedicated stream socket."""
        if len(data) < 16:
            return None
        key = bytes(self.secret_key) if self.secret_key else b""
        if len(key) != 32:
            return data

        mode = self.mode or "aead_xchacha20_poly1305_rtpsize"
        byte0 = data[0]
        csrc_count = byte0 & 0x0F
        has_ext = bool((byte0 >> 4) & 0x01)
        base_hdr_len = 12 + (csrc_count * 4)
        if len(data) < base_hdr_len:
            return None

        try:
            import nacl.secret

            if mode == "aead_xchacha20_poly1305_rtpsize":
                if len(data) < base_hdr_len + 4 + 16 + 4:
                    return None
                aad_len = base_hdr_len + (4 if has_ext else 0)
                if len(data) < aad_len + 20:
                    return None
                aad = data[:aad_len]
                nonce_buf = bytearray(24)
                nonce_buf[:4] = data[-4:]
                ct = data[aad_len:-4]
                plaintext = nacl.secret.Aead(key).decrypt(ct, aad, bytes(nonce_buf))
                if has_ext:
                    ext_words = struct.unpack("!H", data[base_hdr_len + 2 : base_hdr_len + 4])[0]
                    ext_body_len = ext_words * 4
                    payload = plaintext[ext_body_len:]
                else:
                    payload = plaintext
                clean_hdr = bytes([byte0 & ~0x10]) + data[1:base_hdr_len]
                return clean_hdr + payload

            box = nacl.secret.SecretBox(key)
            if mode == "xsalsa20_poly1305":
                nonce_buf = bytearray(24)
                nonce_buf[:12] = data[:12]
                plaintext = box.decrypt(data[12:], bytes(nonce_buf))
                return data[:12] + plaintext
            if mode == "xsalsa20_poly1305_suffix":
                if len(data) < 12 + 24:
                    return None
                plaintext = box.decrypt(data[12:-24], data[-24:])
                return data[:12] + plaintext
            if mode == "xsalsa20_poly1305_lite":
                if len(data) < 12 + 4:
                    return None
                nonce_buf = bytearray(24)
                nonce_buf[:4] = data[-4:]
                plaintext = box.decrypt(data[12:-4], bytes(nonce_buf))
                return data[:12] + plaintext
        except Exception as exc:
            if not hasattr(self, "_transport_dec_err_count"):
                self._transport_dec_err_count = 0
            self._transport_dec_err_count += 1
            if self._transport_dec_err_count <= 5:
                log.warning("[WATCHSTREAM] RTP transport decrypt failed (%s): %s", mode, exc)
            return None
        return data

    def _on_stream_udp_packet(self, data: bytes) -> None:
        """Callback for raw UDP packets from the dedicated stream SocketReader."""
        if not data or len(data) < 12:
            return
        raw_pt = data[1]
        if 200 <= raw_pt <= 206 or 72 <= raw_pt <= 76:
            return
        pt = raw_pt & 0x7F
        if pt in (120, 111, 121, 77, 102, 96):
            return
        decrypted = self._decrypt_transport_rtp(data)
        if decrypted:
            self._on_udp_packet(decrypted)

    def _on_udp_packet(self, data: bytes) -> None:
        """UDP Socket callback for incoming RTP packets."""
        if not data or len(data) < 12:
            return

        if not hasattr(self, "_total_udp_count"):
            self._total_udp_count = 0
        self._total_udp_count += 1
        if self._total_udp_count <= 25:
            pt = data[1] & 0x7F if len(data) > 1 else -1
            ssrc = struct.unpack("!I", data[8:12])[0] if len(data) >= 12 else -1
            log.info("[WATCHSTREAM-DEBUG] Packet #%d: len=%d PT=%d SSRC=%d hex=%s", self._total_udp_count, len(data), pt, ssrc, data[:20].hex())

        # Check payload type — skip Opus audio (120, 111, 121, 77), RTCP (72-76, 200-206), and RTX/FEC (102, 96)
        raw_pt = data[1]
        if 200 <= raw_pt <= 206 or 72 <= raw_pt <= 76:
            return

        pt = raw_pt & 0x7F
        if pt in (120, 111, 121, 77, 102, 96):
            return

        # Extract SSRC from 12-byte RTP header (bytes 8..11)
        ssrc = struct.unpack("!I", data[8:12])[0]
        self.video_ssrc = ssrc
        self.receiver.ssrc = ssrc

        if not hasattr(self, "_packet_count"):
            self._packet_count = 0
        self._packet_count += 1
        if self._packet_count == 1 or self._packet_count % 100 == 0:
            log.info(
                "[WATCHSTREAM] Video RTP packet #%d (PT=%d, SSRC=%d, len=%d, hex_hdr=%s)",
                self._packet_count, pt, ssrc, len(data), data[:16].hex()
            )

        if not hasattr(self, "_payload_debug_count"):
            self._payload_debug_count = 0
        self._payload_debug_count += 1
        if self._payload_debug_count <= 10:
            payload_hex = data[12:32].hex() if len(data) >= 12 else ""
            log.info("[WATCHSTREAM-PAYLOAD] Video payload #%d: len=%d hex=%s", self._payload_debug_count, len(data[12:]), payload_hex)

        dave_sess = getattr(self, "dave_session", None) or getattr(self._regular_vc, "dave_session", None)
        self.receiver.process_rtp_packet(
            rtp_data=data,
            dave_session=dave_sess,
            ssrc=ssrc,
            user_id=self.target_user_id,
        )

    async def capture_snapshot(
        self,
        duration_sec: float = 6.0,
        filename: str = "latest_snapshot.jpg",
        max_wait_sec: float = 15.0,
    ) -> Optional[str]:
        """Captures a burst of RTP video packets for duration_sec seconds after waiting for stream handshake."""
        log.info(
            "[WATCHSTREAM] Initiating stream snapshot capture for target_user=%s (stream_key=%s)",
            self.target_user_id,
            self._stream_key,
        )
        # Bind listener to VoiceRecvClient reader thread (_reader._socket_listeners)
        register_rtp_listener(self._on_udp_packet)
        vc_conn = getattr(self._regular_vc, "_connection", None) or self._regular_vc
        reader = (
            getattr(self._regular_vc, "_reader", None)
            or getattr(vc_conn, "_reader", None)
            or getattr(vc_conn, "_socket_reader", None)
        )

        if reader is not None:
            if hasattr(reader, "add_socket_listener") and callable(reader.add_socket_listener):
                reader.add_socket_listener(self._on_udp_packet)
            elif hasattr(reader, "_socket_listeners") and isinstance(reader._socket_listeners, list):
                if self._on_udp_packet not in reader._socket_listeners:
                    reader._socket_listeners.append(self._on_udp_packet)
            elif hasattr(reader, "register") and callable(reader.register):
                reader.register(self._on_udp_packet)
        elif hasattr(vc_conn, "add_socket_listener"):
            vc_conn.add_socket_listener(self._on_udp_packet)

        # Always re-announce stream watch & unpause to ensure media server routing
        main_ws = self._bot.ws
        if main_ws:
            await _send_gateway_json(
                main_ws,
                {
                    "op": _OP_STREAM_WATCH,
                    "d": {
                        "stream_key": self._stream_key,
                        "video_codec": "H264",
                    },
                },
            )
            await _send_gateway_json(
                main_ws,
                {
                    "op": _OP_STREAM_SET_PAUSED,
                    "d": {
                        "stream_key": self._stream_key,
                        "paused": False,
                    },
                },
            )

        voice_ws = getattr(self._regular_vc, "ws", None) or getattr(getattr(self._regular_vc, "_connection", None), "ws", None)
        if voice_ws:
            await _send_gateway_json(
                voice_ws,
                {
                    "op": 22,
                    "d": {
                        "stream_key": self._stream_key,
                        "paused": False,
                    },
                },
            )

        if not self._connected:
            ok = await self.connect()
            if not ok:
                log.warning("[WATCHSTREAM] connect() failed — aborting capture_snapshot")
                unregister_rtp_listener(self._on_udp_packet)
                return None

        if self.dave_session is not None and hasattr(self.dave_session, "set_passthrough_mode"):
            try:
                if getattr(self.dave_session, "ready", False):
                    self.dave_session.set_passthrough_mode(False)
                else:
                    self.dave_session.set_passthrough_mode(True, 10)
            except Exception as e:
                log.debug("[WATCHSTREAM] set_passthrough_mode note: %s", e)

        self.receiver.start_capture()
        if self.dave_session is not None and not getattr(self.dave_session, "ready", False):
            for _ in range(15):
                if getattr(self.dave_session, "ready", False):
                    break
                await asyncio.sleep(0.1)

        if self.ws is not None:
            await _send_gateway_json(self.ws, {"op": 15, "d": {"any": 100}})

        log.info("[WATCHSTREAM] Waiting for initial stream packets (up to %.1fs)...", max_wait_sec)

        # Wait until video packets start arriving from Discord Gateway (handshake sync)
        start_wait = time.monotonic()
        video_started = False
        last_pli_time = 0.0
        pli_nonce = 1

        sock = getattr(self, "socket", None) or getattr(vc_conn, "socket", None)

        while time.monotonic() - start_wait < max_wait_sec:
            now = time.monotonic()
            if now - last_pli_time >= 1.0:
                last_pli_time = now
                try:
                    target_ssrcs = set()
                    if getattr(self, "video_ssrc", None):
                        target_ssrcs.add(self.video_ssrc)
                    if getattr(self.receiver, "ssrc", None):
                        target_ssrcs.add(self.receiver.ssrc)

                    # Lookup SSRCs from regular_vc mapping
                    ssrc_map = getattr(self._regular_vc, "_ssrc_to_id", {}) or getattr(self._regular_vc, "ssrc_user_map", {}) or {}
                    for s_code, u_id in ssrc_map.items():
                        if str(u_id) == str(self.target_user_id):
                            target_ssrcs.add(s_code)
                            target_ssrcs.add(s_code + 1)
                            target_ssrcs.add(s_code + 2)

                    if not target_ssrcs:
                        target_ssrcs.add(1)

                    sender_ssrc = getattr(self._regular_vc, "ssrc", 1) or getattr(self, "ssrc", 1) or 1
                    key = bytes(self.secret_key) if self.secret_key else b""
                    for s_code in target_ssrcs:
                        pli_pkt = struct.pack("!BBHII", 0x81, 206, 2, sender_ssrc, s_code)
                        if len(key) == 32 and (self.mode or "").startswith("aead_xchacha20"):
                            try:
                                import nacl.secret
                                aad = pli_pkt[:8]
                                nonce_buf = bytearray(24)
                                struct.pack_into(">I", nonce_buf, 0, pli_nonce)
                                pli_nonce += 1
                                ct = nacl.secret.Aead(key).encrypt(pli_pkt[8:], aad, bytes(nonce_buf)).ciphertext
                                pli_pkt = aad + ct + bytes(nonce_buf[:4])
                            except Exception:
                                pass
                        if sock and hasattr(sock, "sendall"):
                            sock.sendall(pli_pkt)
                    log.info("[WATCHSTREAM] Sent RTCP PLI keyframe requests for SSRCs %s", list(target_ssrcs))
                except Exception as e:
                    log.debug("[WATCHSTREAM] RTCP PLI request note: %s", e)

            if (
                len(self.receiver._raw_nal_buffer) >= 15000
                and self.receiver._sps_nal
                and self.receiver._pps_nal
                and self.receiver._nal_counts.get(5, 0) > 0
            ):
                video_started = True
                log.info(
                    "[WATCHSTREAM] Stream video packets detected! Initial buffer: %d bytes. Collecting sample burst for %.1fs...",
                    len(self.receiver._raw_nal_buffer),
                    duration_sec,
                )
                break
            await asyncio.sleep(0.3)

        if not video_started and len(self.receiver._raw_nal_buffer) > 0:
            log.info(
                "[WATCHSTREAM] Proceeding with available buffer (%d bytes) after wait...",
                len(self.receiver._raw_nal_buffer),
            )

        # Collect sample burst for duration_sec
        await asyncio.sleep(duration_sec)
        self.receiver.stop_capture()

        # Unregister listener
        unregister_rtp_listener(self._on_udp_packet)
        if hasattr(vc_conn, "remove_socket_listener"):
            vc_conn.remove_socket_listener(self._on_udp_packet)
        elif reader and hasattr(reader, "unregister"):
            reader.unregister(self._on_udp_packet)

        log.info(
            "[WATCHSTREAM] Sample burst finished. Collected %d bytes of raw NAL data. Extracting snapshot...",
            len(self.receiver._raw_nal_buffer),
        )

        # Extract snapshot JPEG: prioritize stream's own READY DAVE session
        vc_ds = getattr(self._regular_vc, "dave_session", None)
        if self.dave_session and getattr(self.dave_session, "ready", False):
            ds = self.dave_session
        elif vc_ds is not None and getattr(vc_ds, "ready", False):
            ds = vc_ds
        else:
            ds = self.dave_session or vc_ds

        ssrc = getattr(self, "video_ssrc", None) or getattr(self.receiver, "ssrc", None) or getattr(self, "_target_ssrc", None)
        snapshot_path = await asyncio.to_thread(
            self.receiver.extract_snapshot,
            filename=filename,
            dave_session=ds,
            ssrc=ssrc,
            user_id=self.target_user_id,
        )
        log.info("[WATCHSTREAM] Snapshot extraction result: %s", snapshot_path)
        return snapshot_path

    async def record_and_decode_stream(
        self,
        duration_sec: float = 10.0,
        h264_filename: str = "recorded_stream.h264",
        mp4_filename: str = "recorded_stream.mp4",
        max_wait_sec: float = 12.0,
    ) -> Optional[str]:
        """Captures a 10-second burst of RTP video packets and converts them into an MP4 video file."""
        log.info(
            "[WATCHSTREAM] Initiating 10s video recording for target_user=%s (stream_key=%s)",
            self.target_user_id,
            self._stream_key,
        )
        # Bind listener to VoiceRecvClient reader thread (_reader._socket_listeners)
        register_rtp_listener(self._on_udp_packet)
        vc_conn = getattr(self._regular_vc, "_connection", None) or self._regular_vc
        reader = (
            getattr(self._regular_vc, "_reader", None)
            or getattr(vc_conn, "_reader", None)
            or getattr(vc_conn, "_socket_reader", None)
        )

        if reader is not None:
            if hasattr(reader, "add_socket_listener") and callable(reader.add_socket_listener):
                reader.add_socket_listener(self._on_udp_packet)
            elif hasattr(reader, "_socket_listeners") and isinstance(reader._socket_listeners, list):
                if self._on_udp_packet not in reader._socket_listeners:
                    reader._socket_listeners.append(self._on_udp_packet)
            elif hasattr(reader, "register") and callable(reader.register):
                reader.register(self._on_udp_packet)
        elif hasattr(vc_conn, "add_socket_listener"):
            vc_conn.add_socket_listener(self._on_udp_packet)

        if not self._connected:
            ok = await self.connect()
            if not ok:
                log.warning("[WATCHSTREAM] connect() failed — aborting record_and_decode_stream")
                unregister_rtp_listener(self._on_udp_packet)
                return None

        self.receiver.start_capture()
        log.info("[WATCHSTREAM] Waiting for initial stream packets (up to %.1fs)...", max_wait_sec)

        start_wait = time.monotonic()
        video_started = False
        while time.monotonic() - start_wait < max_wait_sec:
            if (
                self.receiver._seen_keyframe
                and self.receiver._sps_nal
                and self.receiver._pps_nal
                and len(self.receiver._raw_nal_buffer) >= 15000
            ):
                video_started = True
                log.info(
                    "[WATCHSTREAM] Stream video packets detected! Initial buffer: %d bytes. Recording sample for %.1fs...",
                    len(self.receiver._raw_nal_buffer),
                    duration_sec,
                )
                break
            await asyncio.sleep(0.3)

        if not video_started:
            if self.receiver._seen_keyframe and len(self.receiver._raw_nal_buffer) > 0:
                log.info(
                    "[WATCHSTREAM] Proceeding with keyframe buffer (%d bytes) after wait...",
                    len(self.receiver._raw_nal_buffer),
                )
            else:
                log.warning("[WATCHSTREAM] Keyframe (SPS+PPS+IDR) was not received within %.1fs timeout", max_wait_sec)

        await asyncio.sleep(duration_sec)
        self.receiver.stop_capture()

        unregister_rtp_listener(self._on_udp_packet)
        if hasattr(vc_conn, "remove_socket_listener"):
            vc_conn.remove_socket_listener(self._on_udp_packet)
        elif reader and hasattr(reader, "unregister"):
            reader.unregister(self._on_udp_packet)

        log.info(
            "[WATCHSTREAM] Recording burst finished. Collected %d bytes of raw NAL data. Decoding to MP4...",
            len(self.receiver._raw_nal_buffer),
        )

        mp4_path = await asyncio.to_thread(
            self.receiver.convert_sample_to_mp4,
            h264_filename=h264_filename,
            mp4_filename=mp4_filename,
        )
        log.info("[WATCHSTREAM] MP4 video recording result: %s", mp4_path)
        return mp4_path

    async def disconnect(self) -> None:
        """Sends STREAM_SET_PAUSED: true to stop stream packet flow cleanly."""
        if self._poll_task and not self._poll_task.done():
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass

        try:
            if self.ws:
                await self.ws.close()
        except Exception:
            pass

        if self._socket_reader is not None:
            self._socket_reader.stop()
            self._socket_reader = None

        if self.socket:
            try:
                self.socket.close()
            except Exception:
                pass

        if not self._connected:
            return

        main_ws = self._bot.ws
        if main_ws:
            try:
                await _send_gateway_json(
                    main_ws,
                    {
                        "op": _OP_STREAM_SET_PAUSED,
                        "d": {
                            "stream_key": self._stream_key,
                            "paused": True,
                        },
                    },
                )
                log.info("[WATCHER] Sent STREAM_SET_PAUSED: true for %s", self._stream_key)
            except Exception as exc:
                log.warning("[WATCHER] Error disconnecting watcher: %s", exc)

        self._connected = False


class CameraSnapshotWatcher:
    """Captures a video snapshot from a user's camera (self_video) on the main voice connection."""

    def __init__(
        self,
        guild_id: int,
        channel_id: int,
        target_user_id: int,
        vc: discord.VoiceClient,
    ) -> None:
        self.guild_id = guild_id
        self.channel_id = channel_id
        self.target_user_id = target_user_id
        self._vc = vc
        self.video_ssrc: Optional[int] = None
        self.receiver = StreamSnapshotReceiver(output_dir="data/camera_rx")
        self._packet_count = 0

    def _state(self):
        return getattr(self._vc, "_connection", None) or self._vc

    def _is_target_ssrc(self, ssrc: int) -> bool:
        state = self._state()
        v_map = getattr(state, "_video_ssrc_to_id", None) or getattr(self._vc, "_video_ssrc_to_id", None) or {}
        if ssrc in v_map:
            return int(v_map[ssrc]) == int(self.target_user_id)

        id_to_v = getattr(state, "_id_to_video_ssrc", None) or getattr(self._vc, "_id_to_video_ssrc", None) or {}
        known_v = id_to_v.get(self.target_user_id)
        if known_v is not None:
            return int(known_v) == int(ssrc)

        ssrc_map = (
            getattr(self._vc, "_ssrc_to_id", None)
            or getattr(self._vc, "ssrc_user_map", None)
            or getattr(state, "_ssrc_to_id", None)
            or {}
        )
        if ssrc in ssrc_map:
            return int(ssrc_map[ssrc]) == int(self.target_user_id)
        for offset in (1, 2, -1, -2):
            if (ssrc - offset) in ssrc_map:
                return int(ssrc_map[ssrc - offset]) == int(self.target_user_id)

        channel = getattr(self._vc, "channel", None)
        if channel is not None:
            cam_ids = [
                m.id
                for m in (getattr(channel, "members", None) or [])
                if not getattr(m, "bot", False)
                and getattr(getattr(m, "voice", None), "self_video", False)
            ]
            if cam_ids == [self.target_user_id]:
                return True
        return False

    def _candidate_ssrcs(self) -> set[int]:
        state = self._state()
        ssrcs: set[int] = set()
        if self.video_ssrc:
            ssrcs.add(self.video_ssrc)
        id_to_v = getattr(state, "_id_to_video_ssrc", None) or getattr(self._vc, "_id_to_video_ssrc", None) or {}
        if self.target_user_id in id_to_v:
            ssrcs.add(int(id_to_v[self.target_user_id]))
        v_map = getattr(state, "_video_ssrc_to_id", None) or getattr(self._vc, "_video_ssrc_to_id", None) or {}
        for s_code, u_id in v_map.items():
            if int(u_id) == int(self.target_user_id):
                ssrcs.add(int(s_code))
        ssrc_map = (
            getattr(self._vc, "_ssrc_to_id", None)
            or getattr(self._vc, "ssrc_user_map", None)
            or getattr(state, "_ssrc_to_id", None)
            or {}
        )
        for s_code, u_id in ssrc_map.items():
            if int(u_id) == int(self.target_user_id):
                ssrcs.add(int(s_code) + 1)
                ssrcs.add(int(s_code) + 2)
        return ssrcs

    def _on_udp_packet(self, data: bytes) -> None:
        if not data or len(data) < 12:
            return
        raw_pt = data[1]
        if 200 <= raw_pt <= 206 or 72 <= raw_pt <= 76:
            return
        pt = raw_pt & 0x7F
        if pt in (120, 111, 121, 77, 102, 96):
            return
        ssrc = struct.unpack("!I", data[8:12])[0]
        if not self._is_target_ssrc(ssrc):
            return
        self.video_ssrc = ssrc
        self.receiver.ssrc = ssrc
        self._packet_count += 1
        if self._packet_count == 1 or self._packet_count % 100 == 0:
            log.info(
                "[WATCHCAMERA] Video RTP packet #%d (PT=%d, SSRC=%d, len=%d)",
                self._packet_count, pt, ssrc, len(data),
            )
        state = self._state()
        dave_sess = getattr(state, "dave_session", None) or getattr(self._vc, "dave_session", None)
        self.receiver.process_rtp_packet(
            rtp_data=data,
            dave_session=dave_sess,
            ssrc=ssrc,
            user_id=self.target_user_id,
        )

    async def capture_snapshot(
        self,
        duration_sec: float = 2.5,
        filename: str = "latest_camera_snapshot.jpg",
        max_wait_sec: float = 10.0,
    ) -> Optional[str]:
        """Captures a burst of camera RTP packets on the main voice connection and extracts a JPEG."""
        log.info(
            "[WATCHCAMERA] Initiating camera snapshot capture for target_user=%s (guild=%s)",
            self.target_user_id,
            self.guild_id,
        )
        state = self._state()
        register_rtp_listener(self._on_udp_packet)
        self.receiver.start_capture()
        try:
            voice_ws = getattr(self._vc, "ws", None) or getattr(state, "ws", None)
            if voice_ws is not None:
                await _send_gateway_json(voice_ws, {"op": 15, "d": {"any": 100}})

            start_wait = time.monotonic()
            last_pli_time = 0.0
            pli_nonce = 1
            sock = getattr(state, "socket", None) or getattr(self._vc, "socket", None)
            secret_key = getattr(state, "secret_key", None) or getattr(self._vc, "secret_key", None)
            mode = getattr(state, "mode", None) or getattr(self._vc, "mode", "") or ""
            sender_ssrc = getattr(state, "ssrc", None) or getattr(self._vc, "ssrc", 1) or 1

            while time.monotonic() - start_wait < max_wait_sec:
                now = time.monotonic()
                if now - last_pli_time >= 1.0:
                    last_pli_time = now
                    try:
                        target_ssrcs = self._candidate_ssrcs()
                        key = bytes(secret_key) if secret_key else b""
                        for s_code in target_ssrcs:
                            pli_pkt = struct.pack("!BBHII", 0x81, 206, 2, sender_ssrc, s_code)
                            if len(key) == 32 and mode.startswith("aead_xchacha20"):
                                try:
                                    import nacl.secret
                                    aad = pli_pkt[:8]
                                    nonce_buf = bytearray(24)
                                    struct.pack_into(">I", nonce_buf, 0, pli_nonce)
                                    pli_nonce += 1
                                    ct = nacl.secret.Aead(key).encrypt(pli_pkt[8:], aad, bytes(nonce_buf)).ciphertext
                                    pli_pkt = aad + ct + bytes(nonce_buf[:4])
                                except Exception:
                                    pass
                            if sock and hasattr(sock, "sendall"):
                                sock.sendall(pli_pkt)
                    except Exception as exc:
                        log.debug("[WATCHCAMERA] RTCP PLI note: %s", exc)

                if (
                    len(self.receiver._raw_nal_buffer) >= 5000
                    and self.receiver._sps_nal
                    and self.receiver._pps_nal
                    and self.receiver._nal_counts.get(5, 0) > 0
                ):
                    log.info(
                        "[WATCHCAMERA] Camera keyframe detected (%d bytes); collecting %.1fs burst...",
                        len(self.receiver._raw_nal_buffer),
                        duration_sec,
                    )
                    break
                await asyncio.sleep(0.25)

            await asyncio.sleep(duration_sec)
        finally:
            self.receiver.stop_capture()
            unregister_rtp_listener(self._on_udp_packet)

        dave_sess = getattr(state, "dave_session", None) or getattr(self._vc, "dave_session", None)
        ssrc = self.video_ssrc or getattr(self.receiver, "ssrc", None)
        snapshot_path = await asyncio.to_thread(
            self.receiver.extract_snapshot,
            filename=filename,
            dave_session=dave_sess,
            ssrc=ssrc,
            user_id=self.target_user_id,
        )
        log.info("[WATCHCAMERA] Snapshot extraction result: %s", snapshot_path)
        return snapshot_path

