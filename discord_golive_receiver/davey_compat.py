"""
davey_compat.py – Compatibility shim for discord.py-self's DAVE/E2EE support.

Wraps dave.py (DisnakeDev's Python bindings for Discord's official C++ libdave)
to expose the same API that discord.py-self expects from the "davey" package.

discord.py-self 2.1.0 imports davey in voice_state.py and gateway.py. By
replacing those module-level references with this shim, the working libdave
implementation is used instead of davey's broken Rust binding.

Applied in bot.py before any voice connections are made:
    import discord.voice_state, discord.gateway
    import davey_compat
    discord.voice_state.davey = davey_compat
    discord.gateway.davey     = davey_compat
    davey_compat.patch_reinit(discord.voice_state)
"""

from __future__ import annotations

import logging
import dave

log = logging.getLogger(__name__)

# ── Protocol version ──────────────────────────────────────────────────────────

DAVE_PROTOCOL_VERSION: int = dave.get_max_supported_protocol_version()


# ── ProposalsOperationType ────────────────────────────────────────────────────
# gateway.py passes davey.ProposalsOperationType.append / .revoke as the first
# argument to dave_session.process_proposals(). Values are 0 / 1.


class ProposalsOperationType:
    append = 0
    revoke = 1


# ── CommitWelcome ─────────────────────────────────────────────────────────────
# gateway.py does:
#   if isinstance(result, davey.CommitWelcome):
#       await send_binary(result.commit + (result.welcome or b''))


class CommitWelcome:
    __slots__ = ("commit", "welcome")

    def __init__(self, data: bytes) -> None:
        self.commit = data  # dave.py returns combined commit(+welcome) bytes
        self.welcome = None  # already concatenated into .commit


# ── Fake stats wrapper ────────────────────────────────────────────────────────


class _EncryptionStats:
    __slots__ = ("attempts", "successes", "failures")

    def __init__(self, s) -> None:
        self.attempts = getattr(s, "encrypt_attempts", 0)
        self.successes = getattr(s, "encrypt_success_count", 0)
        self.failures = getattr(s, "encrypt_failure_count", 0)


# ── SessionStatus ─────────────────────────────────────────────────────────────


class SessionStatus:
    inactive = 0
    pending = 1
    active = 3


# ── DaveSession ───────────────────────────────────────────────────────────────


class DaveSession:
    """
    Drop-in replacement for davey.DaveSession, backed by dave.py (libdave).

    Constructed the same way discord.py-self does:
        DaveSession(protocol_version, user_id, channel_id)
    """

    # Fixed SSRC=0 for our single outgoing audio stream.
    _SSRC: int = 0

    def __init__(self, protocol_version: int, user_id: int, channel_id: int) -> None:
        self._protocol_version = protocol_version
        self._user_id = user_id
        self._channel_id = channel_id

        # Injected by patch_reinit() so we can read channel.members for
        # recognized_user_ids. None until the patch runs.
        self._voice_state = None

        self._session = dave.Session(mls_failure_callback=self._on_mls_failure)
        self._encryptor = dave.Encryptor()
        self._assigned_audio_ssrc: int = self._SSRC
        self._encryptor.assign_ssrc_to_codec(self._SSRC, dave.Codec.opus)
        self._encryptor.set_passthrough_mode(True)  # passthrough until key ready

        self._decryptor = dave.Decryptor()
        self._decryptor.transition_to_passthrough_mode(True)
        self._active_decryptor_user_id: str | None = None

        self._audio_decryptors: dict[str, dave.Decryptor] = {}
        self._audio_decryptor_epochs: dict[str, int] = {}
        self._video_decryptors: dict[str, dave.Decryptor] = {}
        self._video_decryptor_epochs: dict[str, int] = {}

        self._ready = False
        self._epoch: int | None = None
        self.status = SessionStatus.inactive
        self.voice_privacy_code: str | None = None

        self._do_init()

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _on_mls_failure(self, reason: str, detail: str) -> None:
        log.error("[DAVE] MLS failure: %s – %s", reason, detail)

    def _do_init(self) -> None:
        self._session.init(
            self._protocol_version,
            self._channel_id,  # group_id == voice channel id
            str(self._user_id),  # libdave expects user_id as str
        )
        self.status = SessionStatus.pending

    def _get_or_create_audio_decryptor(self, target_uid_str: str) -> dave.Decryptor:
        current_epoch = self._epoch if self._epoch is not None else -1
        dec = self._audio_decryptors.get(target_uid_str)
        if dec is None:
            dec = dave.Decryptor()
            ratchet = self._session.get_key_ratchet(target_uid_str)
            if ratchet is not None:
                try:
                    dec.transition_to_key_ratchet(ratchet)
                    dec.transition_to_passthrough_mode(False)
                    self._audio_decryptor_epochs[target_uid_str] = current_epoch
                except Exception as exc:
                    log.warning("[DAVE] transition_to_key_ratchet error for uid=%s: %s", target_uid_str, exc)
                    self._audio_decryptor_epochs[target_uid_str] = -1
            else:
                dec.transition_to_passthrough_mode(True)
                self._audio_decryptor_epochs[target_uid_str] = -1
            self._audio_decryptors[target_uid_str] = dec
        elif self._audio_decryptor_epochs.get(target_uid_str) != current_epoch or self._audio_decryptor_epochs.get(target_uid_str) == -1:
            ratchet = self._session.get_key_ratchet(target_uid_str)
            if ratchet is not None:
                try:
                    dec.transition_to_key_ratchet(ratchet)
                    dec.transition_to_passthrough_mode(False)
                    self._audio_decryptor_epochs[target_uid_str] = current_epoch
                except Exception as exc:
                    log.warning("[DAVE] ratchet epoch transition error for uid=%s: %s", target_uid_str, exc)
        return dec

    def _get_or_create_video_decryptor(self, key_str: str) -> dave.Decryptor:
        current_epoch = self._epoch if self._epoch is not None else -1
        dec = self._video_decryptors.get(key_str)
        if dec is None:
            dec = dave.Decryptor()
            ratchet = self._session.get_key_ratchet(key_str)
            if ratchet is not None:
                try:
                    dec.transition_to_key_ratchet(ratchet)
                    dec.transition_to_passthrough_mode(False)
                    self._video_decryptor_epochs[key_str] = current_epoch
                except Exception as exc:
                    log.warning("[DAVE-VIDEO] transition_to_key_ratchet error for key=%s: %s", key_str, exc)
                    self._video_decryptor_epochs[key_str] = -1
            else:
                dec.transition_to_passthrough_mode(True)
                self._video_decryptor_epochs[key_str] = -1
            self._video_decryptors[key_str] = dec
        elif self._video_decryptor_epochs.get(key_str) != current_epoch or self._video_decryptor_epochs.get(key_str) == -1:
            ratchet = self._session.get_key_ratchet(key_str)
            if ratchet is not None:
                try:
                    dec.transition_to_key_ratchet(ratchet)
                    dec.transition_to_passthrough_mode(False)
                    self._video_decryptor_epochs[key_str] = current_epoch
                except Exception as exc:
                    log.warning("[DAVE-VIDEO] ratchet epoch transition error for key=%s: %s", key_str, exc)
        return dec

    def _get_recognized_users(self) -> set:
        """
        Build the set of string user IDs that libdave should trust.
        Always includes the bot itself; adds current voice-channel members
        when a back-reference to VoiceConnectionState is available.
        """
        users = {str(self._user_id)}
        if self._voice_state is not None:
            try:
                vc = getattr(self._voice_state, "voice_client", None)
                channel = getattr(vc, "channel", None) if vc else None
                if channel is not None:
                    for member in getattr(channel, "members", []):
                        users.add(str(member.id))
                    voice_states = getattr(channel, "voice_states", None)
                    if isinstance(voice_states, dict):
                        users.update(str(uid) for uid in voice_states.keys())
                    guild = getattr(channel, "guild", None)
                    if guild is not None:
                        g_states = getattr(guild, "voice_states", None)
                        if isinstance(g_states, dict):
                            users.update(str(uid) for uid in g_states.keys())
                        for member in getattr(guild, "members", []):
                            users.add(str(member.id))
            except Exception as exc:
                log.warning("[DAVE] Could not read channel members: %s", exc)
        return users

    def _refresh_key(self) -> None:
        """Pull key ratchets from the MLS session → give them to Encryptor and Decryptor."""
        ratchet_enc = self._session.get_key_ratchet(str(self._user_id))
        if ratchet_enc is not None:
            self._encryptor.set_key_ratchet(ratchet_enc)
            self._encryptor.set_passthrough_mode(False)

        current_epoch = self._epoch if self._epoch is not None else -1

        # Refresh all active audio decryptors with their new epoch ratchets
        for uid_str, dec in list(self._audio_decryptors.items()):
            ratchet = self._session.get_key_ratchet(uid_str)
            if ratchet is not None:
                try:
                    dec.transition_to_key_ratchet(ratchet)
                    dec.transition_to_passthrough_mode(False)
                    self._audio_decryptor_epochs[uid_str] = current_epoch
                except Exception as exc:
                    log.warning("[DAVE] decryptor ratchet refresh error for %s: %s", uid_str, exc)

        # Refresh all active video decryptors
        for key_str, dec in list(self._video_decryptors.items()):
            ratchet = self._session.get_key_ratchet(key_str)
            if ratchet is not None:
                try:
                    dec.transition_to_key_ratchet(ratchet)
                    dec.transition_to_passthrough_mode(False)
                    self._video_decryptor_epochs[key_str] = current_epoch
                except Exception as exc:
                    log.warning("[DAVE-VIDEO] decryptor ratchet refresh error for %s: %s", key_str, exc)

        ratchet_dec = self._session.get_key_ratchet(str(self._user_id))
        if ratchet_dec is not None:
            try:
                self._decryptor.transition_to_key_ratchet(ratchet_dec)
                self._decryptor.transition_to_passthrough_mode(False)
            except Exception as exc:
                log.warning("[DAVE] fallback decryptor ratchet transition warning: %s", exc)

        if ratchet_enc is not None or ratchet_dec is not None:
            if not self._ready:
                log.info("[DAVE] Key ratchet established — session READY")
            self._ready = True
            self.status = SessionStatus.active
        else:
            log.warning("[DAVE] WARNING: get_key_ratchet returned None (user_id=%s, ready=%s)", self._user_id, self._ready)

    # ── Public API (mirrors davey.DaveSession) ────────────────────────────────

    @property
    def ready(self) -> bool:
        """Return True if the DAVE key ratchet is established."""
        return self._ready

    def reinit(self, protocol_version: int, user_id: int, channel_id: int) -> None:
        self._protocol_version = protocol_version
        self._user_id = user_id
        self._channel_id = channel_id
        self._session.reset()
        self._ready = False
        self._epoch = None
        self.status = SessionStatus.inactive
        self._encryptor.set_key_ratchet(None)
        self._encryptor.set_passthrough_mode(True)
        self._decryptor.transition_to_passthrough_mode(True)
        self._audio_decryptors.clear()
        self._audio_decryptor_epochs.clear()
        self._video_decryptors.clear()
        self._video_decryptor_epochs.clear()
        self._active_decryptor_user_id = None
        self._assigned_audio_ssrc = self._SSRC
        self._encryptor.assign_ssrc_to_codec(self._SSRC, dave.Codec.opus)
        self._do_init()

    def reset(self) -> None:
        self._session.reset()
        self._ready = False
        self._epoch = None
        self.status = SessionStatus.inactive
        self._encryptor.set_key_ratchet(None)
        self._encryptor.set_passthrough_mode(True)
        self._decryptor.transition_to_passthrough_mode(True)
        self._audio_decryptors.clear()
        self._audio_decryptor_epochs.clear()
        self._video_decryptors.clear()
        self._video_decryptor_epochs.clear()
        self._active_decryptor_user_id = None
        self._assigned_audio_ssrc = self._SSRC
        self._encryptor.assign_ssrc_to_codec(self._SSRC, dave.Codec.opus)

    def get_serialized_key_package(self) -> bytes:
        """Returns the MLS key package to send to Discord (opcode MLS_KEY_PACKAGE)."""
        return self._session.get_marshalled_key_package()

    def set_external_sender(self, data: bytes) -> None:
        self._session.set_external_sender(data)

    def set_passthrough_mode(self, passthrough: bool, transition_expiry=None) -> None:
        self._encryptor.set_passthrough_mode(passthrough)
        self._decryptor.transition_to_passthrough_mode(passthrough)
        for dec in self._audio_decryptors.values():
            try:
                dec.transition_to_passthrough_mode(passthrough)
            except Exception:
                pass
        for dec in self._video_decryptors.values():
            try:
                dec.transition_to_passthrough_mode(passthrough)
            except Exception:
                pass

    def process_proposals(self, optype, proposals: bytes):
        """
        Called by gateway.py with (ProposalsOperationType, msg[4:]).

        discord.py-self extracts the proposals_op_type byte from msg[3] and
        passes msg[4:] here. libdave's process_proposals expects msg[3:] — the
        op-type byte must be RE-PREPENDED before handing to libdave.
        """
        optype_byte = bytes([0 if optype == ProposalsOperationType.append else 1])
        full_data = optype_byte + proposals
        recognized = self._get_recognized_users()
        try:
            result = self._session.process_proposals(full_data, recognized)
        except Exception as exc:
            log.error("[DAVE] process_proposals FAILED: %s", exc)
            return None
        if result is not None:
            return CommitWelcome(result)
        return None

    def process_commit(self, commit: bytes) -> None:
        """Called by gateway.py. Raises on rejection so gateway can recover."""
        log.info("[DAVE] Processing MLS commit (size=%d)", len(commit))
        try:
            result = self._session.process_commit(commit)
            if isinstance(result, dave.RejectType):
                log.warning("[DAVE] Commit REJECTED: %s — raising for gateway recovery", result.name)
                raise RuntimeError(f"MLS commit rejected: {result.name}")
            if isinstance(result, dict) and result:
                self._epoch = max(result.keys())
                log.info("[DAVE] Commit processed OK, epoch=%s", self._epoch)
            self._refresh_key()
        except Exception as exc:
            log.warning("[DAVE] process_commit error: %s — raising for gateway recovery", exc)
            raise

    def process_welcome(self, welcome: bytes) -> None:
        """Process incoming DAVE Welcome message. Raises on rejection so gateway can recover."""
        log.info("[DAVE] Processing MLS welcome (size=%d)", len(welcome))
        recognized = self._get_recognized_users()
        try:
            result = self._session.process_welcome(welcome, recognized)
            if result is None:
                log.warning("[DAVE] Welcome REJECTED by libdave — raising for gateway recovery")
                raise RuntimeError("MLS welcome rejected by libdave")
            if isinstance(result, dict) and result:
                self._epoch = max(result.keys())
                log.info("[DAVE] Welcome processed OK, epoch=%s", self._epoch)
            self._refresh_key()
        except Exception as exc:
            log.warning("[DAVE] process_welcome error: %s — raising for gateway recovery", exc)
            raise

    def _get_audio_ssrc(self) -> int:
        if self._voice_state is not None:
            vc = getattr(self._voice_state, "voice_client", None)
            if vc is not None:
                ssrc = getattr(vc, "ssrc", None)
                if ssrc:
                    return ssrc
        return self._SSRC

    def _ensure_audio_ssrc(self, ssrc: int) -> None:
        if ssrc != getattr(self, "_assigned_audio_ssrc", None):
            try:
                self._encryptor.assign_ssrc_to_codec(ssrc, dave.Codec.opus)
                self._assigned_audio_ssrc = ssrc
            except Exception as exc:
                log.warning("[DAVE] assign_ssrc_to_codec(%s) failed: %s", ssrc, exc)

    def encrypt_opus(self, data: bytes) -> bytes:
        """DAVE-encrypt an Opus frame before transport encryption."""
        ssrc = self._get_audio_ssrc()
        self._ensure_audio_ssrc(ssrc)
        result = self._encryptor.encrypt(dave.MediaType.audio, ssrc, data)
        if result is None:
            return data  # passthrough (no key yet)
        return result

    def register_video_ssrc(self, video_ssrc: int) -> None:
        """Register a video SSRC with the H.264 codec so DAVE can encrypt it."""
        try:
            self._encryptor.assign_ssrc_to_codec(video_ssrc, dave.Codec.h264)
        except Exception as exc:
            log.warning("[DAVE] register_video_ssrc(%s) failed: %s", video_ssrc, exc)

    def encrypt_h264(self, video_ssrc: int, data: bytes) -> bytes:
        """DAVE-encrypt an H.264 RTP payload before transport encryption."""
        result = self._encryptor.encrypt(dave.MediaType.video, video_ssrc, data)
        if result is None:
            return data  # passthrough (no key yet)
        return result

    def decrypt(self, user_id: int, media_type, packet: bytes) -> bytes:
        """DAVE-decrypt an incoming media packet for a specific user ID."""
        target_uid_str = str(user_id) if user_id is not None else str(self._user_id)

        is_video = (
            media_type == 1
            or media_type == getattr(dave, "MediaType", None).video
            or str(media_type).lower() == "video"
        )

        if is_video:
            dec = self._get_or_create_video_decryptor(target_uid_str)
            m_type = dave.MediaType.video
        else:
            dec = self._get_or_create_audio_decryptor(target_uid_str)
            m_type = dave.MediaType.audio

        try:
            res = dec.decrypt(m_type, packet)
            if res is not None:
                return res
        except Exception:
            pass

        # If decryption failed, check if this user's ratchet can be refreshed from the session
        current_epoch = self._epoch if self._epoch is not None else -1
        epochs_map = self._video_decryptor_epochs if is_video else self._audio_decryptor_epochs
        if epochs_map.get(target_uid_str) != current_epoch or epochs_map.get(target_uid_str) == -1:
            ratchet = self._session.get_key_ratchet(target_uid_str)
            if ratchet is not None:
                try:
                    dec.transition_to_key_ratchet(ratchet)
                    dec.transition_to_passthrough_mode(False)
                    epochs_map[target_uid_str] = current_epoch
                    res = dec.decrypt(m_type, packet)
                    if res is not None:
                        return res
                except Exception:
                    pass

        return packet

    def decrypt_h264(self, ssrc: int, data: bytes, user_id: int | None = None) -> bytes:
        """DAVE-decrypt an incoming H.264 RTP payload after transport decryption."""
        target_uid_str = str(user_id) if user_id else (str(ssrc) if ssrc else None)
        active_key = target_uid_str or str(self._user_id)

        dec = self._get_or_create_video_decryptor(active_key)
        try:
            res = dec.decrypt(dave.MediaType.video, data)
            if res is not None:
                return res
            st = dec.get_stats(dave.MediaType.video)
            log.warning(
                "[DAVE-VIDEO] decrypt returned None (len=%d, attempts=%d, success=%d, fail=%d, missing_key=%d, invalid_nonce=%d, pass=%d)",
                len(data),
                st.decrypt_attempts,
                st.decrypt_success_count,
                st.decrypt_failure_count,
                st.decrypt_missing_key_count,
                st.decrypt_invalid_nonce_count,
                st.passthrough_count,
            )
        except Exception as ex:
            log.warning("[DAVE-VIDEO] decrypt_h264 exception for ssrc=%s user_id=%s: %s", ssrc, user_id, ex)

        return data

    def __repr__(self) -> str:
        return (
            f"<DaveSession(libdave) epoch={self._epoch} ready={self._ready} "
            f"status={self.status}>"
        )


# ── Patch helper ──────────────────────────────────────────────────────────────


def patch_reinit(voice_state_module) -> None:
    """
    Monkey-patch VoiceConnectionState.reinit_dave_session so that every
    freshly-created DaveSession gets a back-reference (_voice_state) to the
    VoiceConnectionState that owns it. This lets _get_recognized_users() read
    the current voice-channel member list.

    Also monkey-patches VoiceConnectionState._inner_connect so that upon
    unexpected voice websocket drops (code 4015 or network drop), self_state.state
    is reset to set_guild_voice_state rather than staying in 'connected'. This
    allows gateway VOICE_STATE_UPDATE and VOICE_SERVER_UPDATE events to advance
    the state machine to got_both_voice_updates and resume cleanly instead of
    timing out after 20s and forcing a disconnect.

    Call once from bot.py after patching discord.voice_state.davey:
        davey_compat.patch_reinit(discord.voice_state)
    """
    original = voice_state_module.VoiceConnectionState.reinit_dave_session

    async def _patched(self_state):
        await original(self_state)
        ds = self_state.dave_session
        if ds is not None and isinstance(ds, DaveSession):
            ds._voice_state = self_state

    voice_state_module.VoiceConnectionState.reinit_dave_session = _patched

    original_inner_connect = getattr(voice_state_module.VoiceConnectionState, "_inner_connect", None)
    if original_inner_connect is not None:
        async def _patched_inner_connect(self_state, *args, **kwargs):
            if getattr(self_state, "state", None) is not voice_state_module.ConnectionFlowState.disconnected:
                self_state.state = voice_state_module.ConnectionFlowState.set_guild_voice_state
            return await original_inner_connect(self_state, *args, **kwargs)

        voice_state_module.VoiceConnectionState._inner_connect = _patched_inner_connect

    original_poll_ws = getattr(voice_state_module.VoiceConnectionState, "_poll_voice_ws", None)
    if original_poll_ws is not None:
        async def _patched_poll_voice_ws(self_state, reconnect: bool):
            while True:
                try:
                    await original_poll_ws(self_state, reconnect)
                except Exception as exc:
                    log.warning("[DAVE] _poll_voice_ws uncaught exception: %s", exc)
                # If _poll_voice_ws broke out due to code 4000 (keepalive timeout) or similar unhandled close code,
                # but we're still expecting to stay connected:
                if reconnect and getattr(self_state, "state", None) is not voice_state_module.ConnectionFlowState.disconnected:
                    log.info("[DAVE] voice websocket poll loop terminated unexpectedly; attempting reconnect...")
                    try:
                        successful = await self_state._potential_reconnect()
                        if not successful:
                            if getattr(self_state, "state", None) is not voice_state_module.ConnectionFlowState.disconnected:
                                await self_state.disconnect()
                            break
                    except Exception as e:
                        log.warning("[DAVE] reconnect attempt after poll exit failed: %s", e)
                        break
                else:
                    break

        voice_state_module.VoiceConnectionState._poll_voice_ws = _patched_poll_voice_ws
