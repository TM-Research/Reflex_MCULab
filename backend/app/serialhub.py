"""USB-TTL serial console management.

One :class:`SerialConsole` per board streams the board's UART output to the
browser (and optionally tees it to a timestamped log file during experiments).
The :class:`SerialManager` owns all consoles, lists available ports, and hands
exclusive access to the flasher when needed (esptool must own the port alone).
"""
from __future__ import annotations

import glob
import hashlib
import json
import logging
import os
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any, Callable, Optional

from .config import DATA_DIR, Device

log = logging.getLogger("serial")

# Callback: (device_id, text_chunk)
LineCallback = Callable[[str, str], None]

# pyserial's Linux enumeration only globs a fixed set of /dev name patterns and
# does NOT include vendor drivers like the CH9344/CH348. Add those explicitly.
EXTRA_PORT_GLOBS = [
    "/dev/ttyCH9344USB*",   # WCH CH9344 / CH348 (the pink 8-port board)
    "/dev/ttyCH343USB*",    # WCH CH343 / CH9102
    "/dev/ttyWCH*",
]


class SerialPortLock:
    """PID-backed lock file for one physical serial port.

    The in-memory owner table protects threads inside this dashboard process.
    This lock protects against independent processes such as verifier scripts,
    esptool invocations, and the Rust sidecar.
    """

    def __init__(self, root: Path, port: str, owner: str, detail: str, lease_id: str) -> None:
        self.root = root
        self.port = str(Path(port).expanduser().resolve(strict=False))
        self.owner = owner
        self.detail = detail
        self.lease_id = lease_id
        digest = hashlib.sha256(self.port.encode("utf-8")).hexdigest()[:24]
        self.path = root / f"{digest}.json"

    @staticmethod
    def alive(pid: Any) -> bool:
        try:
            pid_int = int(pid)
        except (TypeError, ValueError):
            return False
        if pid_int <= 0:
            return False
        try:
            os.kill(pid_int, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True

    def _record(self) -> dict[str, Any]:
        return {
            "schema_id": "serial-port-lock.v1",
            "schema_version": 1,
            "pid": os.getpid(),
            "port": self.port,
            "owner": self.owner,
            "detail": self.detail,
            "lease_id": self.lease_id,
            "created_at_unix": time.time(),
        }

    def _read_existing(self) -> dict[str, Any]:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except Exception:
            return {}
        return data if isinstance(data, dict) else {}

    @staticmethod
    def record_for_path(path: Path) -> dict[str, Any]:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            data = {}
        record = data if isinstance(data, dict) else {}
        pid = record.get("pid")
        digest = path.stem
        alive = SerialPortLock.alive(pid)
        return {
            "schema_id": "serial-port-lock-admin-record.v1",
            "lock_id": digest,
            "path": str(path),
            "pid": pid,
            "pid_alive": alive,
            "port": record.get("port"),
            "owner": record.get("owner"),
            "detail": record.get("detail"),
            "lease_id": record.get("lease_id"),
            "created_at_unix": record.get("created_at_unix"),
            "malformed": not bool(record),
        }

    def acquire(self) -> dict[str, Any]:
        self.root.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(self._record(), indent=2, sort_keys=True)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        while True:
            try:
                fd = os.open(self.path, flags, 0o600)
            except FileExistsError:
                existing = self._read_existing()
                if not self.alive(existing.get("pid")):
                    try:
                        self.path.unlink()
                    except FileNotFoundError:
                        pass
                    continue
                return {
                    "acquired": False,
                    "path": str(self.path),
                    "existing": existing,
                }
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
                fh.write("\n")
            return {
                "acquired": True,
                "path": str(self.path),
                "record": self._record(),
            }

    def release(self) -> None:
        existing = self._read_existing()
        if (
            existing.get("pid") == os.getpid()
            and existing.get("lease_id") == self.lease_id
            and existing.get("port") == self.port
        ):
            try:
                self.path.unlink()
            except FileNotFoundError:
                pass


def _describe_extra(dev: str) -> str:
    name = dev.rsplit("/", 1)[-1]
    if "CH9344" in name:
        idx = name.split("USB")[-1]  # trailing port index
        return f"CH348/CH9344 port {idx}"
    return name


def list_serial_ports() -> list[dict]:
    """All usable serial ports, excluding the PPK2 (Nordic VID 0x1915)."""
    seen: dict[str, dict] = {}
    try:
        from serial.tools import list_ports

        for p in list_ports.comports():
            if (p.vid == 0x1915) or ("PPK2" in (p.product or "")):
                continue
            seen[p.device] = {
                "device": p.device,
                "description": p.description or "",
                "hwid": p.hwid or "",
                "vid": p.vid,
                "pid": p.pid,
                "serial_number": p.serial_number or "",
            }
    except Exception:  # pragma: no cover
        pass

    for pattern in EXTRA_PORT_GLOBS:
        for dev in glob.glob(pattern):
            if dev in seen:
                continue
            seen[dev] = {
                "device": dev,
                "description": _describe_extra(dev),
                "hwid": "",
                "vid": None,
                "pid": None,
                "serial_number": "",
            }
    return sorted(seen.values(), key=lambda x: x["device"])


class SerialConsole:
    def __init__(self, device: Device, on_chunk: LineCallback) -> None:
        self.device = device
        self._on_chunk = on_chunk
        self._ser = None
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._lock = threading.RLock()
        self.open = False
        self.baud = device.baud
        self.ring: deque[str] = deque(maxlen=300)   # recent chunks for new clients
        self._logfh = None
        self._linebuf = ""
        self._t0 = 0.0

    def start(self, baud: Optional[int] = None) -> None:
        with self._lock:
            if self.open:
                return
            if not self.device.serial_port:
                raise RuntimeError(f"No serial port assigned to {self.device.name}")
            import serial  # local import so missing pyserial degrades gracefully

            self.baud = baud or self.device.baud
            self._ser = serial.Serial(self.device.serial_port, self.baud, timeout=0.1)
            self._stop.clear()
            self._t0 = time.monotonic()
            self.open = True
            self._thread = threading.Thread(
                target=self._reader, name=f"serial-{self.device.id}", daemon=True
            )
            self._thread.start()
            log.info("Console open: %s @ %d (%s)", self.device.name, self.baud, self.device.serial_port)

    def stop(self) -> None:
        with self._lock:
            if not self.open:
                return
            self._stop.set()
            t = self._thread
        if t is not None:
            t.join(timeout=2)
        with self._lock:
            self.detach_log()
            if self._ser is not None:
                try:
                    self._ser.close()
                except Exception:
                    pass
                self._ser = None
            self.open = False
            self._thread = None
        log.info("Console closed: %s", self.device.name)

    def write(self, data: str, newline: bool = True) -> None:
        with self._lock:
            if not self.open or self._ser is None:
                raise RuntimeError("Console not open")
            payload = data + ("\r\n" if newline else "")
            self._ser.write(payload.encode("utf-8", "replace"))

    # -- logging (used during experiments) --------------------------------
    def attach_log(self, path: Path) -> None:
        with self._lock:
            self.detach_log()
            self._logfh = path.open("a", buffering=1)
            self._logfh.write(f"# UART log {self.device.name} @ {self.baud} baud\n")

    def detach_log(self) -> None:
        if self._logfh is not None:
            try:
                self._logfh.flush()
                self._logfh.close()
            except Exception:
                pass
            self._logfh = None

    # -- reader thread -----------------------------------------------------
    def _reader(self) -> None:
        while not self._stop.is_set():
            try:
                n = self._ser.in_waiting or 1  # type: ignore[union-attr]
                data = self._ser.read(n)        # type: ignore[union-attr]
            except Exception as exc:  # pragma: no cover - serial hiccup/unplug
                self._emit(f"\n[serial error: {exc}]\n")
                break
            if not data:
                continue
            text = data.decode("utf-8", "replace")
            self._emit(text)
            self._log(text)

    def _emit(self, text: str) -> None:
        self.ring.append(text)
        try:
            self._on_chunk(self.device.id, text)
        except Exception:  # pragma: no cover
            pass

    def _log(self, text: str) -> None:
        if self._logfh is None:
            return
        self._linebuf += text
        while "\n" in self._linebuf:
            line, self._linebuf = self._linebuf.split("\n", 1)
            ts = time.monotonic() - self._t0
            try:
                self._logfh.write(f"[{ts:9.3f}] {line.rstrip()}\n")
            except Exception:
                break

    def recent(self) -> str:
        return "".join(self.ring)


class SerialManager:
    def __init__(self, on_chunk: LineCallback, *, lock_root: Path | None = None) -> None:
        self._on_chunk = on_chunk
        self._consoles: dict[str, SerialConsole] = {}
        self._owners: dict[str, dict[str, Any]] = {}
        self._port_locks: dict[str, SerialPortLock] = {}
        self._lock_root = lock_root or (DATA_DIR / "serial_locks")
        self._lock = threading.RLock()

    def _resource(self, target: Device | str) -> str:
        if isinstance(target, Device):
            if target.serial_port:
                return f"port:{Path(target.serial_port).expanduser().resolve(strict=False)}"
            return f"device:{target.id}"
        return f"device:{target}"

    def _busy_message(self, label: str, current: dict[str, Any]) -> str:
        detail = f": {current.get('detail')}" if current.get("detail") else ""
        return f"Serial port for {label} is busy: {current.get('owner')}{detail}"

    def _port_lock_for(self, target: Device | str, owner: str, detail: str, lease_id: str) -> SerialPortLock | None:
        if not isinstance(target, Device) or not target.serial_port:
            return None
        return SerialPortLock(self._lock_root, target.serial_port, owner, detail, lease_id)

    def console(self, device: Device) -> SerialConsole:
        with self._lock:
            c = self._consoles.get(device.id)
            if c is None:
                c = SerialConsole(device, self._on_chunk)
                self._consoles[device.id] = c
            return c

    def is_open(self, device_id: str) -> bool:
        c = self._consoles.get(device_id)
        return bool(c and c.open)

    def owner(self, target: Device | str) -> dict[str, Any] | None:
        with self._lock:
            current = self._owners.get(self._resource(target))
            if current:
                return dict(current)
            if isinstance(target, Device) and target.serial_port:
                probe = SerialPortLock(self._lock_root, target.serial_port, "probe", "", "probe")
                if probe.path.exists():
                    existing = probe._read_existing()
                    if SerialPortLock.alive(existing.get("pid")):
                        return {
                            "lease_id": existing.get("lease_id"),
                            "resource": self._resource(target),
                            "owner": existing.get("owner"),
                            "detail": existing.get("detail"),
                            "serial_port": target.serial_port,
                            "pid": existing.get("pid"),
                            "lock_id": probe.path.stem,
                            "lock_file": str(probe.path),
                            "cross_process": True,
                        }
                    try:
                        probe.path.unlink()
                    except FileNotFoundError:
                        pass
            return None

    def owners(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(item) for item in self._owners.values()]

    def cleanup_stale_port_locks(self) -> dict[str, Any]:
        """Remove dead-PID cross-process serial locks without touching live owners."""
        self._lock_root.mkdir(parents=True, exist_ok=True)
        removed: list[dict[str, Any]] = []
        live: list[dict[str, Any]] = []
        malformed: list[str] = []
        for path in sorted(self._lock_root.glob("*.json")):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                malformed.append(str(path))
                continue
            if not isinstance(data, dict):
                malformed.append(str(path))
                continue
            entry = {
                "path": str(path),
                "pid": data.get("pid"),
                "port": data.get("port"),
                "owner": data.get("owner"),
                "lease_id": data.get("lease_id"),
            }
            if SerialPortLock.alive(data.get("pid")):
                live.append(entry)
                continue
            try:
                path.unlink()
                removed.append(entry)
            except FileNotFoundError:
                pass
        return {
            "schema_id": "serial-port-lock-cleanup.v1",
            "removed_count": len(removed),
            "live_count": len(live),
            "malformed_count": len(malformed),
            "removed": removed,
            "live": live,
            "malformed": malformed,
        }

    def serial_lock_report(self) -> dict[str, Any]:
        self._lock_root.mkdir(parents=True, exist_ok=True)
        locks = [SerialPortLock.record_for_path(path) for path in sorted(self._lock_root.glob("*.json"))]
        in_process = self.owners()
        return {
            "schema_id": "serial-port-lock-report.v1",
            "lock_root": str(self._lock_root),
            "lock_count": len(locks),
            "live_external_count": sum(1 for item in locks if item.get("pid_alive")),
            "stale_external_count": sum(1 for item in locks if not item.get("pid_alive")),
            "malformed_count": sum(1 for item in locks if item.get("malformed")),
            "in_process_owner_count": len(in_process),
            "locks": locks,
            "in_process_owners": in_process,
        }

    def force_release_port_lock(self, lock_id: str, *, force_live: bool = False, reason: str = "") -> dict[str, Any]:
        safe_id = "".join(ch for ch in str(lock_id) if ch.isalnum() or ch in "-_")
        if safe_id != lock_id or not safe_id:
            raise ValueError("Invalid serial lock id")
        path = (self._lock_root / f"{safe_id}.json").resolve()
        root = self._lock_root.resolve()
        if not path.is_relative_to(root):
            raise ValueError("Invalid serial lock path")
        if not path.exists():
            return {
                "schema_id": "serial-port-lock-admin-release.v1",
                "status": "missing",
                "lock_id": safe_id,
                "released": False,
                "reason": reason,
            }
        record = SerialPortLock.record_for_path(path)
        if record.get("pid_alive") and not force_live:
            return {
                "schema_id": "serial-port-lock-admin-release.v1",
                "status": "live_lock_not_released",
                "lock_id": safe_id,
                "released": False,
                "force_live_required": True,
                "record": record,
                "reason": reason,
            }
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        return {
            "schema_id": "serial-port-lock-admin-release.v1",
            "status": "released_live" if record.get("pid_alive") else "released_stale",
            "lock_id": safe_id,
            "released": True,
            "forced_live": bool(record.get("pid_alive")),
            "record": record,
            "reason": reason,
        }

    def acquire(
        self,
        target: Device | str,
        owner: str,
        detail: str = "",
        *,
        preempt_console: bool = False,
    ) -> str:
        with self._lock:
            resource = self._resource(target)
            current = self._owners.get(resource)
            label = target.name if isinstance(target, Device) else str(target)
            if current:
                if current.get("owner") == "console" and preempt_console and isinstance(target, Device):
                    console_id = current.get("device_id") or target.id
                    console = self._consoles.get(str(console_id))
                    if console:
                        console.stop()
                    self._owners.pop(resource, None)
                    port_lock = self._port_locks.pop(resource, None)
                    if port_lock:
                        port_lock.release()
                elif current.get("owner") == owner == "console":
                    return str(current["lease_id"])
                else:
                    raise RuntimeError(self._busy_message(label, current))
            lease_id = uuid.uuid4().hex
            port_lock = self._port_lock_for(target, owner, detail, lease_id)
            if port_lock is not None:
                lock_result = port_lock.acquire()
                if not lock_result.get("acquired"):
                    existing = lock_result.get("existing", {})
                    busy = {
                        "owner": existing.get("owner") or "external",
                        "detail": existing.get("detail") or f"pid {existing.get('pid')}",
                    }
                    raise RuntimeError(self._busy_message(label, busy))
            record = {
                "lease_id": lease_id,
                "resource": resource,
                "owner": owner,
                "detail": detail,
                "since_monotonic": time.monotonic(),
                "since_unix": time.time(),
            }
            if isinstance(target, Device):
                record["device_id"] = target.id
                record["serial_port"] = target.serial_port
            if port_lock is not None:
                record["pid"] = os.getpid()
                record["lock_id"] = port_lock.path.stem
                record["lock_file"] = str(port_lock.path)
                record["cross_process"] = True
                self._port_locks[resource] = port_lock
            self._owners[resource] = record
            return lease_id

    def release(self, target: Device | str, owner: str, lease_id: str | None = None) -> None:
        with self._lock:
            resource = self._resource(target)
            current = self._owners.get(resource)
            if not current or current.get("owner") != owner:
                return
            if lease_id is not None and current.get("lease_id") != lease_id:
                return
            self._owners.pop(resource, None)
            port_lock = self._port_locks.pop(resource, None)
            if port_lock:
                port_lock.release()

    def open(self, device: Device, baud: Optional[int] = None) -> None:
        with self._lock:
            current = self._owners.get(self._resource(device))
            if current and current.get("owner") != "console":
                raise RuntimeError(self._busy_message(device.name, current))
            lease_id = self.acquire(device, "console", "dashboard UART")
        try:
            self.console(device).start(baud)
        except Exception:
            self.release(device, "console", lease_id)
            raise

    def close(self, target: Device | str) -> None:
        device_id = target.id if isinstance(target, Device) else target
        c = self._consoles.get(device_id)
        if c:
            c.stop()
        self.release(target, "console")

    def write(self, target: Device | str, data: str, newline: bool = True) -> None:
        device_id = target.id if isinstance(target, Device) else target
        current = self.owner(target)
        if current and current.get("owner") != "console":
            raise RuntimeError(f"Serial port is busy: {current.get('owner')}")
        c = self._consoles.get(device_id)
        if not c or not c.open:
            raise RuntimeError("Console not open")
        c.write(data, newline)

    def recent(self, device_id: str) -> str:
        c = self._consoles.get(device_id)
        return c.recent() if c else ""

    def close_all(self) -> None:
        for c in list(self._consoles.values()):
            c.stop()
        with self._lock:
            for resource, current in list(self._owners.items()):
                if current.get("owner") == "console":
                    self._owners.pop(resource, None)
                    port_lock = self._port_locks.pop(resource, None)
                    if port_lock:
                        port_lock.release()
