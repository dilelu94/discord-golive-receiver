"""Headless Discord Go Live (screenshare) receiver with DAVE E2EE and H.264 depacketization."""

from . import davey_compat
from .depacketizer import H264RTPDepacketizer
from .receiver import StreamSnapshotReceiver
from .watcher import CameraSnapshotWatcher, GoLiveWatcherConnection


def patch_discord_dave() -> None:
    """Patch discord.py-self's voice_state and gateway to use libdave (dave.py) for video E2EE."""
    import discord.gateway
    import discord.voice_state

    discord.voice_state.davey = davey_compat
    discord.gateway.davey = davey_compat
    davey_compat.patch_reinit(discord.voice_state)


__all__ = [
    "CameraSnapshotWatcher",
    "GoLiveWatcherConnection",
    "H264RTPDepacketizer",
    "StreamSnapshotReceiver",
    "davey_compat",
    "patch_discord_dave",
]
