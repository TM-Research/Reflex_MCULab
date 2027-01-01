"""Relay control + status routes."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException

from ..config import settings
from ..models import RelayBulkRequest, RelayRenameRequest, RelaySetRequest
from ..state import hub, push_snapshot

router = APIRouter(tags=["relays"])


@router.get("/api/status")
async def get_status():
    return hub.full_status()


@router.get("/api/relays")
async def get_relays():
    return hub.relay.describe()


@router.post("/api/relays/all_off")
async def relays_all_off():
    hub.relay.all_off()
    await push_snapshot()
    return hub.relay.describe()


@router.post("/api/relays/bulk")
async def relays_bulk(req: RelayBulkRequest):
    try:
        hub.relay.set_many({int(k): bool(v) for k, v in req.states.items()})
    except KeyError as exc:
        raise HTTPException(400, str(exc))
    await push_snapshot()
    return hub.relay.describe()


@router.post("/api/relays/rename")
async def relays_rename(req: RelayRenameRequest):
    settings.save_relay_names({int(k): str(v) for k, v in req.names.items()})
    await push_snapshot()
    return hub.relay.describe()


@router.post("/api/relays/{channel}")
async def set_relay(channel: int, req: RelaySetRequest):
    try:
        hub.relay.set(channel, req.on)
    except KeyError as exc:
        raise HTTPException(404, str(exc))
    await push_snapshot()
    return hub.relay.describe()


@router.get("/api/host")
async def host_diagnostics():
    from .. import bank_map
    import platform
    from pathlib import Path

    def read(path):
        try:
            return Path(path).read_text().strip().strip("\x00")
        except OSError:
            return ""

    thermal = read("/sys/class/thermal/thermal_zone0/temp")
    uptime = read("/proc/uptime")
    return {
        "meter_usb": bank_map.detected(),
        "model": read("/proc/device-tree/model") or platform.system(),
        "host": platform.node(),
        "uptime": float(uptime.split()[0]) if uptime else 0,
        "temp": int(thermal) / 1000 if thermal.lstrip("-").isdigit() else None,
        "usb": [read(p) for p in Path("/sys/bus/usb/devices").glob("[0-9]*-*/product")],
    }
