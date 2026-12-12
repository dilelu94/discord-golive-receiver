# discord-golive-receiver

Headless Discord **Go Live (screenshare)** receiver in Python — connects directly via Discord's Gateway + secondary stream WebSocket/UDP, decrypts RTP transport and **DAVE (MLS E2EE)** video frames, depacketizes H.264 Annex-B NAL units, and extracts JPEG snapshots via FFmpeg **without a browser or GUI**.

> **Note / Disclaimer:** This repository was extracted from a working production bot and **has not been tested standalone** yet. The core protocol, DAVE E2EE decryption, and H.264 depacketization logic run in production; it is published here as a reference and starting point for anyone building headless Discord stream receivers.

---

## How It Works

Receiving a Discord Go Live stream headlessly requires a strict pipeline order:

1. **Gateway Signaling (`GoLiveWatcherConnection.connect`)**
   - Sends `op 20` (`STREAM_WATCH`, `video_codec="H264"`) and `op 22` (`STREAM_SET_PAUSED: false`) on the main Gateway WebSocket (`bot.ws`).
   - Waits for `STREAM_SERVER_UPDATE` and `STREAM_CREATE` via `main_ws.wait_for(..., predicate=...)`.
2. **Secondary Stream Voice Handshake**
   - Opens a dedicated `DiscordVoiceWebSocket` and UDP socket (`SocketReader`) to the `endpoint` returned by `STREAM_SERVER_UPDATE`, completing IP discovery and `SESSION_DESCRIPTION`.
3. **Isolated DAVE (MLS E2EE) Session**
   - `GoLiveWatcherConnection` maintains its own `dave_session` (using `davey_compat` over `libdave` / `dave.py`), **never** aliasing the main voice connection's `vc.dave_session`, so watching a stream does not break main voice audio.
4. **RTP Transport Decryption**
   - Decrypts incoming UDP packets with `aead_xchacha20_poly1305_rtpsize` (PyNaCl), handling `0xBEDE` RTP header extensions and clearing the `X` bit.
5. **RTX / FEC Filtering**
   - Drops RTX (`PT=102`) and FEC (`PT=96`) packets before depacketization.
6. **H.264 Depacketization *Before* DAVE Decryption (`H264RTPDepacketizer` + `StreamSnapshotReceiver`)**
   - Discord DAVE encrypts H.264 at the **access unit (full Annex-B frame)** level rather than per RTP packet.
   - `H264RTPDepacketizer` reassembles `Single NAL`, `STAP-A`, and `FU-A` packets (RFC 6184) grouped by RTP timestamp until the `Marker` bit (`M=1`), and **then** calls `dave_session.decrypt_h264(ssrc, frame_bytes, user_id)`.
7. **Frame Extraction**
   - `StreamSnapshotReceiver` feeds the decrypted H.264 Annex-B bitstream to FFmpeg (`-vf thumbnail=15 -frames:v 1`, with `-vframes 1` fallback) to produce a clean JPEG snapshot.

---

## Project Structure

```text
discord_golive_receiver/
├── __init__.py        # Public exports & patch_discord_dave() helper
├── watcher.py         # GoLiveWatcherConnection & CameraSnapshotWatcher
├── receiver.py        # StreamSnapshotReceiver (frame assembly + FFmpeg JPEG extraction)
├── depacketizer.py    # H264RTPDepacketizer (RFC 6184: Single NAL, STAP-A, FU-A)
└── davey_compat.py    # libdave (dave.py) compatibility shim for discord.py-self video E2EE
example_bot.py         # Minimal standalone userbot to test !watch
requirements.txt
.env.example
```

---

## Requirements

- **Python 3.10+**
- **`ffmpeg`** available in `PATH`
- Python packages (`requirements.txt`):
  - `discord.py-self` (`v2.1.0`)
  - `PyNaCl>=1.5.0`
  - `dave.py>=0.1.0` & `davey>=0.1.0`
  - `python-dotenv>=1.0.0`

---

## Quickstart (Testing with Any Userbot)

> **Warning:** Automating user accounts ("selfbots" / userbots) violates Discord's Terms of Service. Use at your own risk on test accounts.

1. **Clone & install dependencies:**
   ```bash
   git clone https://github.com/dilelu94/discord-golive-receiver.git
   cd discord-golive-receiver
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Configure environment:**
   ```bash
   cp .env.example .env
   ```
   Edit `.env` and set:
   - `DISCORD_TOKEN`: your userbot token
   - `ALLOWED_USER_ID` *(optional, use at your own risk)*: your main Discord user ID so you can trigger `!watch` from your main account instead of the userbot account

3. **Run the example bot:**
   ```bash
   python3 example_bot.py
   ```

4. **Test it:**
   - Join a Discord voice channel and start a **Go Live** screenshare.
   - In any text channel of that server, send:
     - `!watch` (captures your own Go Live stream)
     - `!watch @user` or `!watch <user_id>` (captures another user's Go Live stream)
     - `!leave` (disconnects the userbot from voice)

---

## Library Usage

```python
from discord_golive_receiver import GoLiveWatcherConnection, patch_discord_dave

# Call once before connecting to voice
patch_discord_dave()

# Inside an async handler where `vc` is an active VoiceClient:
watcher = GoLiveWatcherConnection(
    bot=client,
    guild_id=guild_id,
    channel_id=voice_channel_id,
    target_user_id=target_user_id,
    vc=vc,
)
try:
    jpg_path = await watcher.capture_snapshot(duration_sec=4.0)
finally:
    await watcher.disconnect()
```
