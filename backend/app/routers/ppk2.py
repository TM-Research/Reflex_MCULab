"""PPK2 (Power Profiler Kit II) control routes."""
from __future__ import annotations

import asyncio

from fastapi import APIRouter, HTTPException, Request

from ..models import PPK2ConfigRequest, PPK2DUTRequest
from ..state import hub, push_snapshot

router = APIRouter(tags=["ppk2"])


def meter(request: Request):
    return hub.second if request.url.path.startswith("/api/ppk2_b") else hub.ppk


@router.get("/api/ppk2_b")
@router.get("/api/ppk2")
async def get_ppk2(request: Request):
    return meter(request).status()


@router.post("/api/ppk2_b/connect")
@router.post("/api/ppk2/connect")
async def ppk2_connect(request: Request, port: str | None = None):
    try:
        await asyncio.to_thread(meter(request).connect, port)
    except Exception as exc:
        raise HTTPException(400, str(exc))
    await push_snapshot()
    return meter(request).status()


@router.post("/api/ppk2_b/disconnect")
@router.post("/api/ppk2/disconnect")
async def ppk2_disconnect(request: Request):
    await asyncio.to_thread(meter(request).disconnect)
    await push_snapshot()
    return meter(request).status()


@router.post("/api/ppk2_b/config")
@router.post("/api/ppk2/config")
async def ppk2_config(request: Request, req: PPK2ConfigRequest):
    try:
        await asyncio.to_thread(meter(request).configure, req.mode, req.source_voltage_mv)
    except Exception as exc:
        raise HTTPException(400, str(exc))
    await push_snapshot()
    return meter(request).status()


@router.post("/api/ppk2_b/dut")
@router.post("/api/ppk2/dut")
async def ppk2_dut(request: Request, req: PPK2DUTRequest):
    try:
        await asyncio.to_thread(meter(request).set_dut_power, req.on)
    except Exception as exc:
        raise HTTPException(400, str(exc))
    await push_snapshot()
    return meter(request).status()


@router.post("/api/ppk2_b/start")
@router.post("/api/ppk2/start")
async def ppk2_start(request: Request):
    try:
        await asyncio.to_thread(meter(request).start_measuring)
    except Exception as exc:
        raise HTTPException(400, str(exc))
    await push_snapshot()
    return meter(request).status()


@router.post("/api/ppk2_b/stop")
@router.post("/api/ppk2/stop")
async def ppk2_stop(request: Request):
    await asyncio.to_thread(meter(request).stop_measuring)
    await push_snapshot()
    return meter(request).status()


@router.post("/api/ppk2/assign")
async def assign_meter(bank: str, serial: str):
    from .. import bank_map
    if bank not in ("A", "B") or hub.ppk.binding is None:
        raise HTTPException(400, "Invalid bank")
    if any(hub.relay.states().values()) or hub.experiment.running:
        raise HTTPException(409, "Turn off all relays and finish jobs first")
    try:
        bank_map.assign(bank, serial, {"A": hub.ppk, "B": hub.second})
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    await push_snapshot()
    return hub.full_status()
