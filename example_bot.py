"""Minimal standalone userbot example to test discord-golive-receiver.

Usage:
    1. Copy .env.example to .env and set DISCORD_TOKEN (and optionally ALLOWED_USER_ID).
    2. Start a Go Live screenshare in a Discord voice channel.
    3. From the userbot account (or ALLOWED_USER_ID), send:
         !watch          -> captures a snapshot from your own Go Live stream
         !watch @user    -> captures a snapshot from @user's Go Live stream
         !watch 123456   -> captures a snapshot from user ID 123456
         !leave          -> disconnects the userbot from the voice channel
"""

import asyncio
import logging
import os

import discord
from dotenv import load_dotenv

from discord_golive_receiver import GoLiveWatcherConnection, patch_discord_dave

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("example_bot")

# Must be called before connecting to voice so discord.py-self uses libdave for video E2EE.
patch_discord_dave()

load_dotenv()
TOKEN = os.getenv("DISCORD_TOKEN", "").strip()
ALLOWED_USER_ID = os.getenv("ALLOWED_USER_ID", "").strip()

client = discord.Client()
_watch_lock = asyncio.Lock()


def _is_authorized(author_id: int) -> bool:
    if ALLOWED_USER_ID and str(author_id) == ALLOWED_USER_ID:
        return True
    return client.user is not None and author_id == client.user.id


def _resolve_target_user_id(message: discord.Message, arg: str) -> int:
    if message.mentions:
        return message.mentions[0].id
    cleaned = arg.strip().strip("<@!>")
    if cleaned.isdigit():
        return int(cleaned)
    return message.author.id


async def _ensure_voice(guild: discord.Guild, channel: discord.VoiceChannel) -> discord.VoiceClient:
    vc = guild.voice_client
    if vc and vc.is_connected():
        if vc.channel.id != channel.id:
            await vc.move_to(channel)
        return vc
    return await channel.connect(self_deaf=True, self_mute=True)


@client.event
async def on_ready():
    log.info("Logged in as %s (ID: %s)", client.user, client.user.id)


@client.event
async def on_message(message: discord.Message):
    if not message.guild or not _is_authorized(message.author.id):
        return

    content = message.content.strip()
    if content == "!leave":
        vc = message.guild.voice_client
        if vc and vc.is_connected():
            await vc.disconnect(force=True)
            await message.channel.send("Disconnected from voice.")
        return

    if not content.startswith("!watch"):
        return

    arg = content[len("!watch"):].strip()
    target_user_id = _resolve_target_user_id(message, arg)

    # Determine which voice channel to join: target user's VC, author's VC, or current VC.
    target_member = message.guild.get_member(target_user_id)
    voice_channel = (
        (target_member.voice.channel if target_member and target_member.voice else None)
        or (message.author.voice.channel if message.author.voice else None)
        or (message.guild.voice_client.channel if message.guild.voice_client else None)
    )
    if voice_channel is None:
        await message.channel.send("Target user is not in a voice channel.")
        return

    async with _watch_lock:
        vc = await _ensure_voice(message.guild, voice_channel)
        watcher = GoLiveWatcherConnection(
            bot=client,
            guild_id=message.guild.id,
            channel_id=voice_channel.id,
            target_user_id=target_user_id,
            vc=vc,
        )
        try:
            jpg_path = await watcher.capture_snapshot(duration_sec=4.0)
        finally:
            await watcher.disconnect()

    if jpg_path and os.path.exists(jpg_path):
        await message.channel.send(
            content=f"Captured Go Live snapshot for <@{target_user_id}>:",
            file=discord.File(jpg_path),
        )
    else:
        await message.channel.send(
            "Failed to capture a video frame. Make sure the target user has an active Go Live stream."
        )


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit("Missing DISCORD_TOKEN in environment or .env file.")
    client.run(TOKEN)
