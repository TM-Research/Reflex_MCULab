"""High-level per-board orchestration.

Ties together the relay (power), BOOT GPIO, USB-TTL console and the flasher so
the dashboard can power, reset, enter the bootloader, flash and monitor each
ESP32 board with single actions. Power-cycle timing is used both for plain
resets and for entering download mode.
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from . import flasher
from .config import DATA_DIR, Device, settings
from .serialhub import SerialManager

log = logging.getLogger("device")

POWER_CYCLE_OFF_S = 0.4   # relay off time during a power cycle
BOOT_SETTLE_S = 0.25      # time for the ROM bootloader to come up

# Candidate console baud rates, most-likely first.
BAUD_CANDIDATES = [115200, 74880, 9600, 19200, 38400, 57600, 230400, 460800, 921600]


def _now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _printable_ratio(data: bytes) -> float:
    if not data:
        return 0.0
    ok = sum(1 for b in data if b in (9, 10, 13) or 32 <= b <= 126)
    return ok / len(data)


class DeviceManager:
    def __init__(self, relay, boot, serial: SerialManager, ppk=None) -> None:
        self._relay = relay
        self._boot = boot
        self._serial = serial
        self._ppk = ppk
        self._locks: dict[str, threading.RLock] = {d.id: threading.RLock() for d in settings.devices}
        self._flashing: set[str] = set()
        self._last_flash: dict[str, dict] = {}
        self._automapping = False
        self._detecting = False
        self._last_report: Optional[Path] = None
        self._on_status: Optional[Callable[[dict], None]] = None
        self._on_flash: Optional[Callable[[str, str], None]] = None

    def set_callbacks(self, on_status, on_flash) -> None:
        self._on_status = on_status
        self._on_flash = on_flash

    # -- helpers -----------------------------------------------------------
    def _dev(self, device_id: str) -> Device:
        d = settings.device(device_id)
        if d is None:
            raise KeyError(f"Unknown device: {device_id}")
        return d

    def _emit_status(self) -> None:
        if self._on_status:
            try:
                self._on_status({"type": "devices", "devices": self.status_all()})
            except Exception:
                pass

    def _set_boot_high(self, d: Device, high: bool) -> None:
        self._boot.set_high(d.boot_gpio, high if settings.boot_run_high else not high)

    def _power(self, d: Device, on: bool) -> None:
        self._relay.set(d.power_channel, on)

    def _ensure_supply(self, note=None) -> None:
        """Make sure the boards can actually receive power. The PPK2 (source
        meter) feeds the relays, so its DUT output must be ON."""
        p = self._ppk
        if p is None or not getattr(p, "connected", False):
            if note:
                note("  (PPK2 not connected — boards must be powered externally)\n")
            return
        try:
            if getattr(p, "mode", "source") == "source":
                p.set_dut_power(True)
                if note:
                    note(f"  (PPK2 DUT power ON @ {getattr(p, 'source_voltage_mv', '?')} mV)\n")
            elif note:
                note("  (PPK2 in ampere mode — boards use an external supply)\n")
        except Exception as exc:
            if note:
                note(f"  (warning: could not enable PPK2 DUT power: {exc})\n")

    def _require_serial_free(self, d: Device, action: str, *, allowed_owner: str | None = None) -> None:
        owner = self._serial.owner(d)
        if owner and owner.get("owner") not in {"console", allowed_owner}:
            detail = f": {owner.get('detail')}" if owner.get("detail") else ""
            raise RuntimeError(f"Cannot {action} while serial is owned by {owner.get('owner')}{detail}")

    def reconcile_startup_hardware(self) -> dict[str, Any]:
        """Force a crash-recovery-safe bench state and return durable evidence."""
        evidence: dict[str, Any] = {
            "schema_id": "startup-hardware-reconciliation.v1",
            "started_at": _now_iso(),
            "finished_at": None,
            "status": "ok",
            "actions": [],
            "errors": [],
        }

        def action(name: str, attempted: bool, ok: bool, **fields: Any) -> None:
            item = {"name": name, "attempted": attempted, "ok": ok, **fields}
            evidence["actions"].append(item)
            if attempted and not ok:
                evidence["errors"].append({"name": name, "error": fields.get("error")})

        try:
            self._serial.close_all()
            action("serial_console_close_all", True, True)
        except Exception as exc:
            action("serial_console_close_all", True, False, error=str(exc))

        cleanup_locks = None
        try:
            cleanup_locks = self._serial.cleanup_stale_port_locks()
            action(
                "serial_stale_lock_cleanup",
                True,
                True,
                removed_count=cleanup_locks.get("removed_count"),
                live_count=cleanup_locks.get("live_count"),
                malformed_count=cleanup_locks.get("malformed_count"),
            )
        except Exception as exc:
            action("serial_stale_lock_cleanup", True, False, error=str(exc))

        ppk = self._ppk
        if ppk is not None:
            try:
                ppk.set_consumer(None)
                action("ppk_consumer_detach", True, True)
            except Exception as exc:
                action("ppk_consumer_detach", True, False, error=str(exc))
            try:
                was_measuring = bool(getattr(ppk, "measuring", False))
                if was_measuring:
                    ppk.stop_measuring()
                action("ppk_stop_measuring", was_measuring, True, reason=None if was_measuring else "not_measuring")
            except Exception as exc:
                action("ppk_stop_measuring", True, False, error=str(exc))
            try:
                connected = bool(getattr(ppk, "connected", False))
                if connected and getattr(ppk, "mode", "source") == "source":
                    ppk.set_dut_power(False)
                    action("dut_power_off", True, True, policy="startup_safe_source_mode")
                else:
                    action(
                        "dut_power_off",
                        False,
                        True,
                        reason="ppk_not_connected_or_ampere_mode",
                        connected=connected,
                        mode=getattr(ppk, "mode", None),
                    )
            except Exception as exc:
                action("dut_power_off", True, False, error=str(exc))
        else:
            action("ppk_consumer_detach", False, True, reason="ppk_controller_unavailable")
            action("ppk_stop_measuring", False, True, reason="ppk_controller_unavailable")
            action("dut_power_off", False, True, reason="ppk_controller_unavailable")

        for d in settings.devices:
            with self._locks[d.id]:
                try:
                    self._power(d, False)
                    action("relay_power_off", True, True, device=d.id, channel=d.power_channel)
                except Exception as exc:
                    action("relay_power_off", True, False, device=d.id, channel=d.power_channel, error=str(exc))
                try:
                    self._set_boot_high(d, False)
                    action("boot_line_low", True, True, device=d.id, gpio=d.boot_gpio)
                except Exception as exc:
                    action("boot_line_low", True, False, device=d.id, gpio=d.boot_gpio, error=str(exc))

        try:
            owners = self._serial.owners()
        except Exception:
            owners = []
        relay_states = self._relay.states()
        boot_states = {d.id: self._boot.is_high(d.boot_gpio) for d in settings.devices}
        evidence["safe_state"] = {
            "relays_off": all(not bool(value) for value in relay_states.values()),
            "boot_lines_low": all(not bool(value) for value in boot_states.values()),
            "ppk_consumer_detached": any(
                item["name"] == "ppk_consumer_detach" and item["ok"] for item in evidence["actions"]
            ),
            "measurement_stopped_if_started": any(
                item["name"] == "ppk_stop_measuring" and item["ok"] for item in evidence["actions"]
            ),
            "dut_power_policy_applied": any(item["name"] == "dut_power_off" and item["ok"] for item in evidence["actions"]),
            "serial_consoles_closed": any(
                item["name"] == "serial_console_close_all" and item["ok"] for item in evidence["actions"]
            ),
            "serial_dead_locks_removed": cleanup_locks.get("removed_count") if isinstance(cleanup_locks, dict) else None,
            "serial_live_external_locks": cleanup_locks.get("live_count") if isinstance(cleanup_locks, dict) else None,
            "serial_in_process_owners": len(owners),
        }
        evidence["relay_states"] = relay_states
        evidence["boot_states"] = boot_states
        evidence["serial_owners"] = owners
        evidence["serial_lock_cleanup"] = cleanup_locks
        evidence["finished_at"] = _now_iso()
        evidence["status"] = "ok" if not evidence["errors"] else "partial"
        self._emit_status()
        return evidence

    # -- power / reset -----------------------------------------------------
    def power(self, device_id: str, on: bool) -> dict:
        d = self._dev(device_id)
        with self._locks[device_id]:
            self._require_serial_free(d, "change power")
            if on:
                self._ensure_supply()
                self._set_boot_high(d, True)     # run mode
                self._power(d, True)
            else:
                self._power(d, False)
                self._set_boot_high(d, False)    # release line while unpowered
        self._emit_status()
        return self.status(device_id)

    def boot(self, device_id: str, high: bool) -> dict:
        d = self._dev(device_id)
        with self._locks[device_id]:
            self._require_serial_free(d, "change boot mode")
            self._set_boot_high(d, high)
        self._emit_status()
        return self.status(device_id)

    def reset(self, device_id: str, bootloader: bool = False, *, allowed_serial_owner: str | None = None) -> dict:
        d = self._dev(device_id)
        with self._locks[device_id]:
            self._require_serial_free(d, "reset", allowed_owner=allowed_serial_owner)
            self._ensure_supply()
            self._set_boot_high(d, not bootloader)  # LOW for bootloader, HIGH for run
            self._power(d, False)
            time.sleep(POWER_CYCLE_OFF_S)
            self._power(d, True)
            time.sleep(BOOT_SETTLE_S)
        self._emit_status()
        return self.status(device_id)

    def enter_bootloader(self, device_id: str) -> dict:
        return self.reset(device_id, bootloader=True)

    # -- console -----------------------------------------------------------
    def open_console(self, device_id: str, baud: Optional[int] = None) -> dict:
        d = self._dev(device_id)
        self._serial.open(d, baud)
        self._emit_status()
        return self.status(device_id)

    def close_console(self, device_id: str) -> dict:
        self._serial.close(self._dev(device_id))
        self._emit_status()
        return self.status(device_id)

    def write_console(self, device_id: str, data: str, newline: bool = True) -> None:
        self._serial.write(self._dev(device_id), data, newline)

    def acquire_serial_owner(
        self,
        device_id: str,
        owner: str,
        detail: str = "",
        *,
        preempt_console: bool = False,
    ) -> str:
        d = self._dev(device_id)
        lease_id = self._serial.acquire(d, owner, detail, preempt_console=preempt_console)
        self._emit_status()
        return lease_id

    def release_serial_owner(self, device_id: str, owner: str, lease_id: str | None = None) -> None:
        d = self._dev(device_id)
        self._serial.release(d, owner, lease_id)
        self._emit_status()

    # -- configuration -----------------------------------------------------
    def assign_port(self, device_id: str, port: Optional[str]) -> dict:
        d = self._dev(device_id)
        with self._locks[device_id]:
            self._require_serial_free(d, "assign port")
            if port:
                for other in settings.devices:
                    if other.id != d.id and other.serial_port == port:
                        raise RuntimeError(f"Serial port {port} is already assigned to {other.name}")
            if self._serial.is_open(device_id):
                self._serial.close(d)
            d.serial_port = port or None
            settings.save_devices()
        self._emit_status()
        return self.status(device_id)

    def update(self, device_id: str, name=None, baud=None, runner_baud=None, flash_baud=None) -> dict:
        d = self._dev(device_id)
        if name is not None:
            d.name = name
        if baud is not None:
            d.baud = int(baud)
        if runner_baud is not None:
            d.runner_baud = int(runner_baud)
        if flash_baud is not None:
            d.flash_baud = int(flash_baud)
        settings.save_devices()
        self._emit_status()
        return self.status(device_id)

    # -- flashing ----------------------------------------------------------
    def flash(self, device_id: str, images: list[tuple[str, str]], baud: Optional[int] = None) -> None:
        d = self._dev(device_id)
        if device_id in self._flashing:
            raise RuntimeError("Already flashing this device")
        if not d.serial_port:
            raise RuntimeError("Assign a serial port first")
        self._last_flash[d.id] = {
            "status": "running",
            "message": "flash started",
            "started_at": datetime.now().isoformat(timespec="seconds"),
            "finished_at": None,
        }
        self._flashing.add(d.id)
        self._emit_status()
        threading.Thread(
            target=self._flash_worker, args=(d, images, baud), name=f"flash-{device_id}", daemon=True
        ).start()

    def flash_sync(
        self,
        device_id: str,
        images: list[tuple[str, str]],
        baud: Optional[int] = None,
        stop_event: Optional[threading.Event] = None,
        on_output: Optional[Callable[[str], None]] = None,
    ) -> dict:
        d = self._dev(device_id)
        if device_id in self._flashing:
            raise RuntimeError("Already flashing this device")
        if not d.serial_port:
            raise RuntimeError("Assign a serial port first")

        self._last_flash[d.id] = {
            "status": "running",
            "message": "flash started",
            "started_at": datetime.now().isoformat(timespec="seconds"),
            "finished_at": None,
        }
        out = on_output or (lambda _text: None)
        self._flashing.add(d.id)
        self._emit_status()
        was_open = self._serial.is_open(d.id)
        console = self._serial.console(d)
        saved_baud = console.baud
        ok = False
        msg = "flash not started"
        serial_acquired = False
        lease_id: str | None = None
        reset_timing: dict[str, float | str] = {}
        try:
            with self._locks[d.id]:
                if was_open:
                    out("[closing console for flashing]\n")
                lease_id = self._serial.acquire(d, "flash", "dashboard flash", preempt_console=True)
                serial_acquired = True
                self._emit_status()
                self._ensure_supply(out)
                out("[entering download mode: BOOT low + power-cycle]\n")
                t_reset = time.monotonic()
                self._set_boot_high(d, False)
                self._power(d, False)
                time.sleep(POWER_CYCLE_OFF_S)
                self._power(d, True)
                time.sleep(BOOT_SETTLE_S)
                reset_timing["bootloader_entry_s"] = round(time.monotonic() - t_reset, 3)

                ok, msg = flasher.run_flash(d, images, out, stop_event=stop_event, baud=baud)

                out("[returning to run mode: BOOT high + power-cycle]\n")
                t_run = time.monotonic()
                self._set_boot_high(d, True)
                self._power(d, False)
                time.sleep(POWER_CYCLE_OFF_S)
                self._power(d, True)
                reset_timing["run_mode_return_s"] = round(time.monotonic() - t_run, 3)
            if serial_acquired:
                self._serial.release(d, "flash", lease_id)
                serial_acquired = False
                self._emit_status()
            if was_open:
                time.sleep(BOOT_SETTLE_S)
                try:
                    self._serial.open(d, saved_baud)
                    out("[console reopened]\n")
                except Exception as exc:
                    out(f"[could not reopen console: {exc}]\n")
            result = {
                "status": "stopped" if stop_event and stop_event.is_set() else ("ok" if ok else "failed"),
                "message": msg,
                "serial_lease_id": lease_id,
                "reset_timing": reset_timing,
                "flash_command": flasher.flash_command(d, images, baud),
                "esptool_version": flasher.esptool_version(),
            }
            self._last_flash[d.id] = {
                **self._last_flash.get(d.id, {}),
                **result,
                "finished_at": datetime.now().isoformat(timespec="seconds"),
            }
            if not ok and not (stop_event and stop_event.is_set()):
                raise RuntimeError(msg)
            return result
        finally:
            if serial_acquired:
                self._serial.release(d, "flash", lease_id)
            self._flashing.discard(d.id)
            self._emit_status()

    def flash_attestation_sync(
        self,
        device_id: str,
        images: list[tuple[str, str]],
        baud: Optional[int] = None,
        stop_event: Optional[threading.Event] = None,
        on_output: Optional[Callable[[str], None]] = None,
    ) -> dict:
        d = self._dev(device_id)
        if not d.serial_port:
            raise RuntimeError("Assign a serial port first")
        out = on_output or (lambda _text: None)
        was_open = self._serial.is_open(d.id)
        console = self._serial.console(d)
        saved_baud = console.baud
        serial_acquired = False
        lease_id: str | None = None
        reset_timing: dict[str, float | str] = {}
        try:
            with self._locks[d.id]:
                if was_open:
                    out("[closing console for flash attestation]\n")
                lease_id = self._serial.acquire(d, "flash_attest", "dashboard flash attestation", preempt_console=True)
                serial_acquired = True
                self._emit_status()
                self._ensure_supply(out)
                out("[entering download mode for flash readback]\n")
                t_reset = time.monotonic()
                self._set_boot_high(d, False)
                self._power(d, False)
                time.sleep(POWER_CYCLE_OFF_S)
                self._power(d, True)
                time.sleep(BOOT_SETTLE_S)
                reset_timing["bootloader_entry_s"] = round(time.monotonic() - t_reset, 3)

                result = flasher.run_flash_readback_digest(
                    d,
                    images,
                    out,
                    stop_event=stop_event,
                    baud=baud,
                )

                out("[returning to run mode after flash attestation]\n")
                t_run = time.monotonic()
                self._set_boot_high(d, True)
                self._power(d, False)
                time.sleep(POWER_CYCLE_OFF_S)
                self._power(d, True)
                reset_timing["run_mode_return_s"] = round(time.monotonic() - t_run, 3)
            if serial_acquired:
                self._serial.release(d, "flash_attest", lease_id)
                serial_acquired = False
                self._emit_status()
            if was_open:
                time.sleep(BOOT_SETTLE_S)
                try:
                    self._serial.open(d, saved_baud)
                    out("[console reopened]\n")
                except Exception as exc:
                    out(f"[could not reopen console: {exc}]\n")
            return {
                **result,
                "serial_lease_id": lease_id,
                "reset_timing": reset_timing,
            }
        finally:
            if serial_acquired:
                self._serial.release(d, "flash_attest", lease_id)
            self._emit_status()

    def _flash_worker(self, d: Device, images: list[tuple[str, str]], baud: Optional[int]) -> None:
        was_open = self._serial.is_open(d.id)
        console = self._serial.console(d)
        saved_baud = console.baud
        serial_acquired = False
        lease_id: str | None = None

        def out(text: str):
            if self._on_flash:
                try:
                    self._on_flash(d.id, text)
                except Exception:
                    pass

        try:
            with self._locks[d.id]:
                if was_open:
                    out("[closing console for flashing]\n")
                lease_id = self._serial.acquire(d, "flash", "dashboard flash", preempt_console=True)
                serial_acquired = True
                self._emit_status()
                self._ensure_supply(out)
                out("[entering download mode: BOOT low + power-cycle]\n")
                self._set_boot_high(d, False)
                self._power(d, False)
                time.sleep(POWER_CYCLE_OFF_S)
                self._power(d, True)
                time.sleep(BOOT_SETTLE_S)

                ok, msg = flasher.run_flash(d, images, out, baud=baud)
                self._last_flash[d.id] = {
                    **self._last_flash.get(d.id, {}),
                    "status": "ok" if ok else "failed",
                    "message": msg,
                    "finished_at": datetime.now().isoformat(timespec="seconds"),
                }

                out("[returning to run mode: BOOT high + power-cycle]\n")
                self._set_boot_high(d, True)
                self._power(d, False)
                time.sleep(POWER_CYCLE_OFF_S)
                self._power(d, True)
            if serial_acquired:
                self._serial.release(d, "flash", lease_id)
                serial_acquired = False
                self._emit_status()
            if was_open:
                time.sleep(BOOT_SETTLE_S)
                try:
                    self._serial.open(d, saved_baud)
                    out("[console reopened]\n")
                except Exception as exc:
                    out(f"[could not reopen console: {exc}]\n")
        except Exception as exc:  # pragma: no cover
            out(f"[flash error: {exc}]\n")
            self._last_flash[d.id] = {
                **self._last_flash.get(d.id, {}),
                "status": "failed",
                "message": str(exc),
                "finished_at": datetime.now().isoformat(timespec="seconds"),
            }
        finally:
            if serial_acquired:
                self._serial.release(d, "flash", lease_id)
            self._flashing.discard(d.id)
            self._emit_status()

    # -- auto-map ports ----------------------------------------------------
    def automap(self) -> None:
        if getattr(self, "_automapping", False):
            raise RuntimeError("Auto-map already running")
        threading.Thread(target=self._automap_worker, name="automap", daemon=True).start()

    def _automap_worker(self) -> None:
        """Identify each board's CH348 port by powering boards one at a time and
        watching which port emits the ESP ROM boot banner (power-on == reset)."""
        import serial

        from .serialhub import list_serial_ports

        self._automapping = True
        note, lines = self._logger("automap")

        try:
            ports = [p["device"] for p in list_serial_ports() if "CH9344" in p["device"]]
            note(f"=== Auto-map: {len(ports)} CH348 ports found ===\n")
            if not ports:
                note("No CH348 ports — is the pink board plugged in and the driver loaded?\n")
                return

            # Close any open consoles so we can own the ports.
            for d in settings.devices:
                if self._serial.is_open(d.id):
                    self._serial.close(d)

            # Make sure the supply is live (PPK2 powers the boards).
            self._ensure_supply(note)

            # Everything off, boot lines released.
            for d in settings.devices:
                self._power(d, False)
                self._set_boot_high(d, False)
            time.sleep(0.6)

            available = list(ports)
            for d in settings.devices:
                note(f"\n{d.name}: powering on (relay ch{d.power_channel})…\n")
                handles = {}
                for p in available:
                    try:
                        s = serial.Serial(p, 115200, timeout=0)
                        s.reset_input_buffer()
                        handles[p] = s
                    except Exception as exc:
                        note(f"  (cannot open {p}: {exc})\n")

                # Cold power-on = reset -> ROM prints its banner.
                self._set_boot_high(d, True)
                self._power(d, True)

                counts = {p: 0 for p in handles}
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    for p, s in handles.items():
                        try:
                            n = s.in_waiting
                            if n:
                                counts[p] += len(s.read(n))
                        except Exception:
                            pass
                    ordered = sorted(counts.values(), reverse=True)
                    if ordered and ordered[0] >= 16 and (len(ordered) < 2 or ordered[0] > ordered[1]):
                        break
                    time.sleep(0.05)

                winner = None
                if counts:
                    p, best = max(counts.items(), key=lambda kv: kv[1])
                    if best >= 12:
                        winner = p
                for s in handles.values():
                    try:
                        s.close()
                    except Exception:
                        pass

                # Power back off, release boot line.
                self._power(d, False)
                self._set_boot_high(d, False)

                if winner:
                    d.serial_port = winner
                    available.remove(winner)
                    note(f"  -> {winner}  ({counts[winner]} bytes)\n")
                else:
                    note("  -> NOT DETECTED (no UART output on power-up)\n")
                self._emit_status()
                time.sleep(0.3)

            settings.save_devices()
            mapped = sum(1 for d in settings.devices if d.serial_port)
            note(f"\n=== Auto-map complete: {mapped}/{len(settings.devices)} boards mapped ===\n")
            path = self._write_report("Port auto-map", lines)
            note(f"Report saved: {path.name}\n")
            self._emit_status()
        except Exception as exc:  # pragma: no cover
            note(f"\n[auto-map error: {exc}]\n")
        finally:
            self._automapping = False

    # -- baud detection ----------------------------------------------------
    def detect_baud(self) -> None:
        if self._detecting:
            raise RuntimeError("Baud detection already running")
        if not any(d.serial_port for d in settings.devices):
            raise RuntimeError("No ports assigned — run Auto-map first")
        threading.Thread(target=self._detect_baud_worker, name="detect-baud", daemon=True).start()

    def _detect_baud_worker(self) -> None:
        """For each board with an assigned port, power-cycle it and pick the
        baud that decodes to the most printable ASCII (the ESP ROM banner and
        most app firmware appears on power-up)."""
        self._detecting = True
        note, lines = self._logger("automap")
        try:
            note("=== Baud detection ===\n")
            self._ensure_supply(note)
            for d in settings.devices:
                self._power(d, False)
                self._set_boot_high(d, False)
            time.sleep(0.5)

            for d in settings.devices:
                if not d.serial_port:
                    continue
                note(f"\n{d.name} ({d.serial_port}):\n")

                # The ESP ROM banner is always emitted at 115200 on power-up;
                # retry a few times to ride out a flaky power-on reset.
                ratio = n = 0
                sample = ""
                for attempt in range(3):
                    ratio, sample, n, err = self._capture_at_baud(d, 115200)
                    if err:
                        note(f"  115200: error {err}\n")
                        continue
                    if n >= 12:
                        break
                    note(f"  115200: no output (attempt {attempt + 1}/3)\n")

                if n >= 12 and ratio >= 0.85:
                    d.baud = 115200
                    note(f"  115200: {n} bytes {ratio*100:.0f}% printable\n")
                    note(f"  -> 115200 baud   {sample.strip()[:70]!r}\n")
                elif n >= 12:
                    # Data present but garbled at 115200 -> sweep other bauds.
                    note(f"  115200: {n} bytes but only {ratio*100:.0f}% printable — sweeping…\n")
                    best = (115200, ratio, sample)
                    for baud in [b for b in BAUD_CANDIDATES if b != 115200]:
                        r, s, nn, err = self._capture_at_baud(d, baud)
                        if err:
                            continue
                        note(f"  {baud:>7}: {nn:4d} bytes  {r*100:3.0f}% printable\n")
                        if nn >= 12 and r > best[1]:
                            best = (baud, r, s)
                    d.baud = best[0]
                    note(f"  -> {best[0]} baud   {best[2].strip()[:70]!r}\n")
                else:
                    note("  -> no output on power-up (check power/wiring)\n")
                self._emit_status()

            settings.save_devices()
            note("\n=== Baud detection complete ===\n")
            path = self._write_report("Baud detection", lines)
            note(f"Report saved: {path.name}\n")
            self._emit_status()
        except Exception as exc:  # pragma: no cover
            note(f"\n[baud detection error: {exc}]\n")
        finally:
            self._detecting = False

    def _capture_at_baud(self, d: Device, baud: int, secs: float = 2.0, off_s: float = 0.7):
        """Power-cycle the board and capture UART at `baud`. A longer off-time
        ensures the rail fully discharges for a clean power-on reset."""
        import serial

        self._power(d, False)
        self._set_boot_high(d, False)
        time.sleep(off_s)
        try:
            s = serial.Serial(d.serial_port, baud, timeout=0)
            s.reset_input_buffer()
        except Exception as exc:
            self._power(d, False)
            return 0.0, "", 0, str(exc)
        buf = b""
        self._set_boot_high(d, True)
        self._power(d, True)
        deadline = time.monotonic() + secs
        while time.monotonic() < deadline:
            try:
                n = s.in_waiting
                if n:
                    buf += s.read(n)
            except Exception:
                break
            time.sleep(0.03)
        try:
            s.close()
        except Exception:
            pass
        self._power(d, False)
        return _printable_ratio(buf), buf.decode("utf-8", "replace"), len(buf), ""

    # -- reporting ---------------------------------------------------------
    def _logger(self, channel: str):
        lines: list[str] = []

        def note(text: str):
            lines.append(text)
            if self._on_flash:
                try:
                    self._on_flash(channel, text)
                except Exception:
                    pass

        return note, lines

    def _mapping_table(self) -> list[str]:
        rows = ["Board      Chip      Relay  BootGPIO  TTLch  Port                     Baud"]
        for d in settings.devices:
            rows.append(
                f"{d.name:<10} {d.chip:<9} {d.power_channel:^5}  {d.boot_gpio:^8}  "
                f"{d.ttl_channel:^5}  {str(d.serial_port or '-'):<24} {d.baud}"
            )
        return rows

    def _write_report(self, title: str, lines: list[str]) -> Path:
        run_id = datetime.now().strftime("%Y%m%d-%H%M%S")
        path = DATA_DIR / f"devices-{run_id}.txt"
        head = [f"# {title}", f"# {datetime.now().isoformat(timespec='seconds')}", ""]
        body = ["".join(lines).rstrip(), "", "Summary:"] + self._mapping_table()
        path.write_text("\n".join(head + body) + "\n")
        self._last_report = path
        return path

    def last_report(self) -> dict:
        path = self._last_report
        if path is None or not path.exists():
            reports = sorted(DATA_DIR.glob("devices-*.txt"), reverse=True)
            path = reports[0] if reports else None
        if path is None:
            return {"file": None, "text": "No report yet. Run Auto-map or Detect baud."}
        return {"file": path.name, "text": path.read_text()}

    # -- status ------------------------------------------------------------
    def status(self, device_id: str) -> dict:
        d = self._dev(device_id)
        return {
            "id": d.id,
            "name": d.name,
            "chip": d.chip,
            "boot_gpio": d.boot_gpio,
            "power_channel": d.power_channel,
            "ttl_channel": d.ttl_channel,
            "serial_port": d.serial_port,
            "baud": d.baud,
            "runner_baud": d.runner_baud,
            "flash_baud": d.flash_baud,
            "uart_tx_pin": d.uart_tx_pin,
            "uart_rx_pin": d.uart_rx_pin,
            "notes": d.notes,
            "powered": self._relay.is_on(d.power_channel),
            "boot_high": self._boot.is_high(d.boot_gpio),
            "console_open": self._serial.is_open(d.id),
            "serial_owner": self._serial.owner(d),
            "flashing": d.id in self._flashing,
            "last_flash": self._last_flash.get(d.id),
        }

    def status_all(self) -> list[dict]:
        return [self.status(d.id) for d in settings.devices]
