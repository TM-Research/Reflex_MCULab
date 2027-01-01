"""Shared application state.

The single Hub() singleton plus the websocket snapshot broadcast, factored out of main.py so
route modules (backend/app/routers/) can share them without importing the FastAPI app (avoids a
circular import). main.py imports `hub`/`push_snapshot` from here.
"""
from __future__ import annotations

from .hub import Hub

hub = Hub()


async def push_snapshot() -> None:
    await hub.broadcast({"type": "snapshot", "status": hub.full_status()})
