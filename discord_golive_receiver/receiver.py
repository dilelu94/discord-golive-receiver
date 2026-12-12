"""StreamSnapshotReceiver: Captures raw RTP video samples and extracts JPEG snapshots."""

from __future__ import annotations

import os
import time
import struct
import subprocess
import logging
from typing import Optional, List

from .depacketizer import H264RTPDepacketizer

log = logging.getLogger(__name__)


class StreamSnapshotReceiver:
    """Captures incoming H.264 RTP packets, decrypts them, reassembles Annex-B NAL units,

    and converts sample bursts into JPEG image snapshots for AI vision processing.
    """

    def __init__(self, output_dir: str = "data") -> None:
        self.output_dir = output_dir
        os.makedirs(self.output_dir, exist_ok=True)
        self.depacketizer = H264RTPDepacketizer()
        self._raw_nal_buffer: bytearray = bytearray()
        self._sps_nal: Optional[bytes] = None
        self._pps_nal: Optional[bytes] = None
        self._sample_start_time: Optional[float] = None
        self._is_capturing: bool = False
        self._seen_keyframe: bool = False
        self._pending_frame_nals: list[bytes] = []
        self._current_frame_ts: Optional[int] = None

    def start_capture(self) -> None:
        self.depacketizer.reset()
        self._raw_nal_buffer.clear()
        self._pending_frame_nals.clear()
        self._current_frame_ts = None
        self._sps_nal = None
        self._pps_nal = None
        self._sample_start_time = time.monotonic()
        self._is_capturing = True
        self._seen_keyframe = False
        self._nal_counts = {7: 0, 8: 0, 5: 0, 1: 0, 28: 0, "other": 0}
        log.info("[RECEIVER] Started video snapshot sample capture")

    def stop_capture(self) -> None:
        self._is_capturing = False
        log.info(
            "[RECEIVER] Stopped video capture: %d bytes buffered (SPS=%d, PPS=%d, IDR=%d, Slices=%d, FU-A=%d)",
            len(self._raw_nal_buffer),
            self._nal_counts.get(7, 0),
            self._nal_counts.get(8, 0),
            self._nal_counts.get(5, 0),
            self._nal_counts.get(1, 0),
            self._nal_counts.get(28, 0),
        )

    def _flush_frame(self, dave_session=None, ssrc: Optional[int] = None, user_id: Optional[int] = None) -> None:
        """DAVE-decrypt a complete reassembled Annex-B access unit and append its NALs."""
        if not self._pending_frame_nals:
            return
        frame_bytes = b"".join(self._pending_frame_nals)
        self._pending_frame_nals.clear()

        dave_ready = bool(dave_session is not None and getattr(dave_session, "ready", False))
        decrypted_ok = True
        if dave_session is not None:
            try:
                if hasattr(dave_session, "decrypt_h264"):
                    decrypted = dave_session.decrypt_h264(ssrc=ssrc or 0, data=frame_bytes, user_id=user_id)
                    if dave_ready and decrypted is frame_bytes:
                        decrypted_ok = False
                    frame_bytes = decrypted
                elif hasattr(dave_session, "decrypt"):
                    decrypted = dave_session.decrypt(user_id=user_id or 0, media_type=1, packet=frame_bytes)
                    if dave_ready and decrypted is frame_bytes:
                        decrypted_ok = False
                    frame_bytes = decrypted
            except Exception as exc:
                log.warning("[RECEIVER] DAVE decrypt_h264 exception: %s", exc)
                if dave_ready:
                    decrypted_ok = False

        if not decrypted_ok:
            return

        for raw_nal in frame_bytes.split(b"\x00\x00\x00\x01"):
            if not raw_nal:
                continue
            nal = b"\x00\x00\x00\x01" + raw_nal
            nal_type = raw_nal[0] & 0x1F
            if nal_type in self._nal_counts:
                self._nal_counts[nal_type] += 1
            else:
                self._nal_counts["other"] += 1

            if nal_type == 7:
                self._sps_nal = nal
            elif nal_type == 8:
                self._pps_nal = nal

            if not self._seen_keyframe:
                if nal_type in (5, 7, 8):
                    self._seen_keyframe = True
                    if self._sps_nal and self._sps_nal not in self._raw_nal_buffer:
                        self._raw_nal_buffer.extend(self._sps_nal)
                    if self._pps_nal and self._pps_nal not in self._raw_nal_buffer:
                        self._raw_nal_buffer.extend(self._pps_nal)
                    log.info("[RECEIVER] Synchronized to H.264 frame boundary (NAL type %d)", nal_type)

            if self._seen_keyframe:
                self._raw_nal_buffer.extend(nal)

    def process_rtp_packet(
        self,
        rtp_data: bytes,
        dave_session=None,
        ssrc: Optional[int] = None,
        user_id: Optional[int] = None,
    ) -> None:
        if not self._is_capturing or not rtp_data or len(rtp_data) < 12:
            return

        marker = bool(rtp_data[1] & 0x80)
        rtp_ts = struct.unpack("!I", rtp_data[4:8])[0]

        if self._current_frame_ts is not None and rtp_ts != self._current_frame_ts:
            self._flush_frame(dave_session=dave_session, ssrc=ssrc, user_id=user_id)
        self._current_frame_ts = rtp_ts

        # Depacketize transport-decrypted RTP -> Annex-B NAL units (still DAVE-encrypted)
        for nal in self.depacketizer.depacketize(rtp_data):
            self._pending_frame_nals.append(nal)

        if marker and not self.depacketizer._fu_in_progress:
            self._flush_frame(dave_session=dave_session, ssrc=ssrc, user_id=user_id)

    def extract_snapshot(
        self,
        duration_sec: float = 6.0,
        filename: str = "latest_snapshot.jpg",
        dave_session=None,
        ssrc: Optional[int] = None,
        user_id: Optional[int] = None,
    ) -> Optional[str]:
        """Saves collected NAL units to disk and extracts a JPEG frame using FFmpeg."""
        if not self._raw_nal_buffer:
            log.warning("[RECEIVER] No NAL units collected in buffer")
            return None

        jpg_path = os.path.join(self.output_dir, filename)
        h264_path = os.path.join(self.output_dir, "sample_stream.h264")

        try:
            final_buffer = bytearray()
            if self._sps_nal and self._sps_nal not in self._raw_nal_buffer:
                final_buffer.extend(self._sps_nal)
            if self._pps_nal and self._pps_nal not in self._raw_nal_buffer:
                final_buffer.extend(self._pps_nal)
            final_buffer.extend(self._raw_nal_buffer)

            decrypted_buffer = bytes(final_buffer)
            if os.path.exists(jpg_path):
                os.remove(jpg_path)
            with open(h264_path, "wb") as f:
                f.write(decrypted_buffer)
            log.info("[RECEIVER] Saved %d bytes of raw H.264 bitstream to %s", len(decrypted_buffer), h264_path)

            # Direct JPEG extraction from raw H.264 bitstream using FFmpeg.
            # Prefer thumbnail=15 so we don't grab an initial blank/gray frame.
            for vf_args in (["-vf", "thumbnail=15", "-frames:v", "1"], ["-vframes", "1"]):
                cmd = [
                    "ffmpeg",
                    "-y",
                    "-loglevel",
                    "error",
                    "-f",
                    "h264",
                    "-i",
                    h264_path,
                    *vf_args,
                    "-q:v",
                    "2",
                    jpg_path,
                ]
                subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10.0)
                if os.path.exists(jpg_path) and os.path.getsize(jpg_path) > 100:
                    log.info("[RECEIVER] Snapshot extracted successfully: %s (%d bytes)", jpg_path, os.path.getsize(jpg_path))
                    return os.path.abspath(jpg_path)

            # Fallback to MP4 conversion
            mp4_path = self.convert_sample_to_mp4(h264_filename="sample_stream.h264", mp4_filename="snapshot_stream.mp4")
            if mp4_path and os.path.exists(mp4_path) and os.path.getsize(mp4_path) > 100:
                cmd = [
                    "ffmpeg",
                    "-y",
                    "-loglevel",
                    "error",
                    "-i",
                    mp4_path,
                    "-vframes",
                    "1",
                    "-q:v",
                    "2",
                    jpg_path,
                ]
                subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10.0)
                if os.path.exists(jpg_path) and os.path.getsize(jpg_path) > 100:
                    log.info("[RECEIVER] Snapshot extracted from MP4 successfully: %s (%d bytes)", jpg_path, os.path.getsize(jpg_path))
                    return os.path.abspath(jpg_path)

            log.warning("[RECEIVER] FFmpeg snapshot extraction failed")
            return None
        except Exception as exc:
            log.error("[RECEIVER] Failed to extract snapshot: %s", exc)
            return None

    def convert_sample_to_mp4(
        self,
        h264_filename: str = "recorded_stream.h264",
        mp4_filename: str = "recorded_stream.mp4",
    ) -> Optional[str]:
        """Encodes collected NAL units into an MP4 video file and returns its path."""
        if not self._raw_nal_buffer:
            log.warning("[RECEIVER] No NAL units collected in buffer to convert to MP4")
            return None

        h264_path = os.path.join(self.output_dir, h264_filename)
        mp4_path = os.path.join(self.output_dir, mp4_filename)

        try:
            final_buffer = bytearray()
            if self._sps_nal and self._sps_nal not in self._raw_nal_buffer:
                final_buffer.extend(self._sps_nal)
            if self._pps_nal and self._pps_nal not in self._raw_nal_buffer and self._pps_nal not in final_buffer:
                final_buffer.extend(self._pps_nal)
            final_buffer.extend(self._raw_nal_buffer)

            with open(h264_path, "wb") as f:
                f.write(final_buffer)
            log.info("[RECEIVER] Saved %d bytes of raw H.264 bitstream to %s", len(final_buffer), h264_path)

            cmd = [
                "ffmpeg",
                "-y",
                "-loglevel",
                "info",
                "-f",
                "h264",
                "-i",
                h264_path,
                "-c:v",
                "copy",
                mp4_path,
            ]
            res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30.0)
            stderr_out = res.stderr.decode("utf-8", errors="ignore")

            if os.path.exists(mp4_path) and os.path.getsize(mp4_path) > 1000:
                mp4_size = os.path.getsize(mp4_path)
                log.info(
                    "[RECEIVER] MP4 video encoded successfully: %s (%d bytes). FFmpeg log summary:\n%s",
                    mp4_path,
                    mp4_size,
                    "\n".join(stderr_out.splitlines()[-6:]),
                )
                return os.path.abspath(mp4_path)
            else:
                log.warning("[RECEIVER] FFmpeg MP4 encoding failed (rc=%d):\n%s", res.returncode, stderr_out)
                return None
        except Exception as exc:
            log.error("[RECEIVER] Failed to convert sample to MP4: %s", exc)
            return None
