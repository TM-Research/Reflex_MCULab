"""Shared application state and the bridge from worker threads to WebSockets.

The PPK2 sampler and the experiment runner live on background threads. They
hand messages to the asyncio event loop via ``call_soon_threadsafe`` into an
``asyncio.Queue`` that a broadcaster task drains and fans out to all
connected WebSocket clients.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Optional, Set

from fastapi import WebSocket

from . import bank_map
from .boot import BootController
from .device import DeviceManager
from .experiment import ExperimentRunner
from .jobs import JobStore
from .ppk2 import PPK2Controller
from .relay import RelayController
from .serialhub import SerialManager

log = logging.getLogger("hub")

# Nominal simulated load per energised relay (microamps).
SIM_UA_PER_RELAY = 15_000.0


class Hub:
    def __init__(self) -> None:
        self.relay = RelayController()
        self.boot = BootController()
        a = os.getenv("PRM_BANK_A", "")
        b = os.getenv("PRM_BANK_B")
        if a is not None or b is not None:
            a, b = a or "", b or ""
            config = bank_map.read()
            if "A" in config: a = bank_map.port(config["A"])
            if "B" in config: b = bank_map.port(config["B"])
            if a and a == b:
                raise ValueError("A and B must use different PPK2 serials")
        self.ppk = PPK2Controller(a)
        self.second = PPK2Controller(b or "")
        self.second.set_live_callback(lambda p: self._enqueue({"type":"sample_b", **p}))
        self.jobs = JobStore()
        self.serial = SerialManager(self._on_serial)
        self.devices = DeviceManager(self.relay, self.boot, self.serial, self.ppk)
        self.experiment = ExperimentRunner(self.relay, self.ppk, self.serial, self.devices, self.jobs)

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._queue: Optional[asyncio.Queue] = None
        self._clients: Set[WebSocket] = set()
        self._broadcaster: Optional[asyncio.Task] = None
        self._startup_reconciliation: dict | None = None

        self.ppk.set_live_callback(self._on_live)
        self.ppk.sim_current_provider = self._sim_current
        self.second.sim_current_provider = lambda: self._sim_current(True)
        self.experiment.set_status_callback(self._on_status)
        self.experiment.set_output_callback(self._on_experiment_output)
        self.devices.set_callbacks(self._on_devices, self._on_flash)

    # -- lifecycle ---------------------------------------------------------
    def attach_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._queue = asyncio.Queue(maxsize=2000)
        self._broadcaster = loop.create_task(self._run_broadcaster())
        recovered = self.jobs.recover_stale()
        if recovered:
            log.warning("Recovered %d interrupted job(s)", recovered)
        self._startup_reconciliation = self._reconcile_startup_hardware(recovered)

    def _write_startup_reconciliation(self, evidence: dict) -> None:
        self.jobs.root.mkdir(parents=True, exist_ok=True)
        latest = self.jobs.root / "startup-hardware-reconciliation.latest.json"
        latest_tmp = latest.with_suffix(".tmp")
        latest_tmp.write_text(json.dumps(evidence, indent=2, sort_keys=True), encoding="utf-8")
        latest_tmp.replace(latest)
        log_path = self.jobs.root / "startup-hardware-reconciliation.jsonl"
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(evidence, sort_keys=True))
            fh.write("\n")

    def _reconcile_startup_hardware(self, recovered_jobs: int) -> dict:
        try:
            evidence = self.devices.reconcile_startup_hardware()
        except Exception as exc:  # pragma: no cover - defensive startup guard
            log.exception("Startup hardware reconciliation failed")
            evidence = {
                "schema_id": "startup-hardware-reconciliation.v1",
                "status": "partial",
                "errors": [{"name": "startup_hardware_reconciliation", "error": str(exc)}],
                "actions": [],
                "safe_state": {},
            }
        evidence["recovered_interrupted_jobs"] = recovered_jobs
        try:
            evidence["event_log"] = {
                "latest_file": "startup-hardware-reconciliation.latest.json",
                "jsonl_file": "startup-hardware-reconciliation.jsonl",
                "written": True,
            }
            self._write_startup_reconciliation(evidence)
        except Exception as exc:  # pragma: no cover - disk issue
            evidence["event_log"] = {"written": False, "error": str(exc)}
            evidence["status"] = "partial"
            evidence.setdefault("errors", []).append({"name": "startup_reconciliation_event_log", "error": str(exc)})
        self._enqueue({"type": "startup_reconciliation", "evidence": evidence})
        return evidence

    async def shutdown(self) -> None:
        if self._broadcaster:
            self._broadcaster.cancel()
        for closer in (self.serial.close_all, self.ppk.close, self.second.close, self.boot.close, self.relay.close):
            try:
                closer()
            except Exception:
                pass

    # -- simulation hook ---------------------------------------------------
    def _sim_current(self, second=False) -> float:
        states = self.relay.states()
        return SIM_UA_PER_RELAY * sum(1 for ch, v in states.items() if v and (ch > 4) == second)

    # -- thread -> loop bridge --------------------------------------------
    def _on_live(self, point: dict) -> None:
        self._enqueue({"type": "sample", **point})

    def _on_status(self, status: dict) -> None:
        self._enqueue({"type": "experiment", "status": status})
        if status.get("job_id"):
            self._enqueue({"type": "job", "job": {"job_id": status.get("job_id"), "status": status.get("state"), "experiment": status}})

    def _on_experiment_output(self, msg: dict) -> None:
        payload = {**msg, "type": "job_log", "stream": msg.get("stream") or "workload"}
        self._enqueue(payload)

    def _on_devices(self, msg: dict) -> None:
        self._enqueue(msg)
        self._enqueue({"type": "snapshot", "status": self.full_status()})

    def _on_flash(self, device_id: str, text: str) -> None:
        self._enqueue({"type": "flash", "device": device_id, "text": text})

    def _on_serial(self, device_id: str, text: str) -> None:
        self._enqueue({"type": "serial", "device": device_id, "text": text})

    def _enqueue(self, msg: dict) -> None:
        if self._loop is None or self._queue is None:
            return
        try:
            self._loop.call_soon_threadsafe(self._safe_put, msg)
        except RuntimeError:
            pass

    def _safe_put(self, msg: dict) -> None:
        assert self._queue is not None
        try:
            self._queue.put_nowait(msg)
        except asyncio.QueueFull:
            pass

    async def _run_broadcaster(self) -> None:
        assert self._queue is not None
        try:
            while True:
                msg = await self._queue.get()
                await self.broadcast(msg)
        except asyncio.CancelledError:
            pass

    # -- websocket clients -------------------------------------------------
    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.add(ws)
        # Send a snapshot immediately so a fresh client is in sync.
        await ws.send_json({"type": "snapshot", "status": self.full_status()})

    def disconnect(self, ws: WebSocket) -> None:
        self._clients.discard(ws)

    async def broadcast(self, msg: dict) -> None:
        dead = []
        for ws in list(self._clients):
            try:
                await ws.send_json(msg)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._clients.discard(ws)

    # -- aggregate status --------------------------------------------------
    def full_status(self) -> dict:
        return {
            "relays": self.relay.describe(),
            "relay_simulated": self.relay.simulated,
            "boot_simulated": self.boot.simulated,
            "ppk2": self.ppk.status(),
            "ppk2_b": self.second.status(),
            "meter_usb": bank_map.detected(),
            "experiment": self.experiment.status(),
            "jobs": self.jobs.list(limit=20),
            "devices": self.devices.status_all(),
            "startup_reconciliation": self._startup_reconciliation,
        }
