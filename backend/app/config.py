"""Application configuration.

Settings come from (in order of precedence):
  1. Environment variables (prefixed ``PRM_``)
  2. ``config.json`` next to the project root (optional, for relay labels)
  3. The defaults defined here.

Legacy wiring when no relay.local.json profile is present:

    IN1=GPIO5  IN2=GPIO6  IN3=GPIO13 IN4=GPIO19
    IN5=GPIO26 IN6=GPIO16 IN7=GPIO20 IN8=GPIO21
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

# Project layout -----------------------------------------------------------
BACKEND_DIR = Path(__file__).resolve().parent.parent
PROJECT_ROOT = BACKEND_DIR.parent
FRONTEND_DIR = PROJECT_ROOT / "frontend"
DATA_DIR = Path(os.environ.get("PRM_DATA_DIR", PROJECT_ROOT / "data"))
FIRMWARE_DIR = Path(os.environ.get("PRM_FIRMWARE_DIR", PROJECT_ROOT / "firmware"))
RELAY_PROFILE = PROJECT_ROOT / "relay.local.json"
CONFIG_FILE = (PROJECT_ROOT / "labels.local.json" if RELAY_PROFILE.exists()
               else Path(os.environ.get("PRM_CONFIG_FILE", PROJECT_ROOT / "labels.local.json")))
DEVICES_FILE = Path(os.environ.get("PRM_DEVICES_FILE", PROJECT_ROOT / "devices.json"))

# Hard-wired channel -> BCM GPIO mapping (matches the physical wiring).
DEFAULT_RELAY_PINS = {
    1: 5,
    2: 6,
    3: 13,
    4: 19,
    5: 26,
    6: 16,
    7: 20,
    8: 21,
}

# ESP32 test boards on the bench. Each board has:
#   boot_gpio     - Pi BCM GPIO wired to the board's BOOT/IO0 pin
#   power_channel - relay channel that switches the board's power
#   ttl_channel   - channel on the 8-port USB-TTL board used for UART
#   chip          - esptool chip identifier
# serial_port / name are user-assignable and persisted to devices.json.
DEFAULT_DEVICES = [
    # id,         name,        chip,       boot, power, ttl
    ("esp32-c6", "ESP32-C6",  "esp32c6",   17,   3,     4),
    ("esp32-s3", "ESP32-S3",  "esp32s3",   27,   2,     3),
    ("esp32-p4", "ESP32-P4",  "esp32p4",   22,   1,     2),
    ("esp32-c3", "ESP32-C3",  "esp32c3",   10,   5,     1),
    ("esp32-c2", "ESP32-C2",  "esp32c2",   9,    4,     5),
]


def _env_bool(name: str, default: bool) -> bool:
    val = os.environ.get(name)
    if val is None:
        return default
    return val.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    val = os.environ.get(name)
    try:
        return int(val) if val is not None else default
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    val = os.environ.get(name)
    try:
        return float(val) if val is not None else default
    except ValueError:
        return default


@dataclass
class RelayChannel:
    channel: int
    pin: int
    name: str


@dataclass
class Device:
    id: str
    name: str
    chip: str
    boot_gpio: int
    power_channel: int
    ttl_channel: int
    serial_port: Optional[str] = None  # assigned /dev/tty*, persisted
    baud: int = 115200                 # console baud
    runner_baud: int = 2000000         # fast workload/data-stream baud
    flash_baud: int = 460800
    uart_tx_pin: Optional[str] = None
    uart_rx_pin: Optional[str] = None
    notes: Optional[str] = None

    def to_dict(self) -> dict:
        data = {
            "id": self.id,
            "name": self.name,
            "chip": self.chip,
            "boot_gpio": self.boot_gpio,
            "power_channel": self.power_channel,
            "ttl_channel": self.ttl_channel,
            "serial_port": self.serial_port,
            "baud": self.baud,
            "runner_baud": self.runner_baud,
            "flash_baud": self.flash_baud,
        }
        if self.uart_tx_pin:
            data["uart_tx_pin"] = self.uart_tx_pin
        if self.uart_rx_pin:
            data["uart_rx_pin"] = self.uart_rx_pin
        if self.notes:
            data["notes"] = self.notes
        return data


@dataclass
class Settings:
    # --- Relays -----------------------------------------------------------
    # Most 8-channel relay boards are ACTIVE LOW (GPIO low -> relay energised).
    # Set PRM_RELAY_ACTIVE_HIGH=1 if your board is active high.
    relay_active_high: bool = field(
        default_factory=lambda: _env_bool("PRM_RELAY_ACTIVE_HIGH", False)
    )
    relays: list[RelayChannel] = field(default_factory=list)

    # --- Devices (ESP32 boards) ------------------------------------------
    # BOOT/IO0 logic: assert LOW to enter the ROM download mode, drive HIGH
    # for normal run. Set PRM_BOOT_ACTIVE_HIGH=0 only if your level shifter
    # inverts the signal (rare).
    boot_run_high: bool = field(
        default_factory=lambda: _env_bool("PRM_BOOT_RUN_HIGH", True)
    )
    devices: list[Device] = field(default_factory=list)

    # --- PPK2 -------------------------------------------------------------
    # Fixed internal sample rate of the Power Profiler Kit II.
    ppk2_sample_rate_hz: int = 100_000
    # Auto-connect to the PPK2 on startup.
    ppk2_autoconnect: bool = field(
        default_factory=lambda: _env_bool("PRM_PPK2_AUTOCONNECT", False)
    )
    # Bound startup so a slow PPK2 calibration read cannot keep the dashboard
    # API offline. Manual connect remains available from the UI/API.
    ppk2_autoconnect_timeout_s: float = field(
        default_factory=lambda: _env_float("PRM_PPK2_AUTOCONNECT_TIMEOUT_S", 5.0)
    )
    # Optional explicit serial port; empty -> auto-detect.
    ppk2_port: Optional[str] = field(
        default_factory=lambda: os.environ.get("PRM_PPK2_PORT") or None
    )
    # Default source-meter output voltage (mV). The ESP boards are fed 5 V on
    # VIN, so default to 5000. Override with PRM_PPK2_VOLTAGE_MV.
    ppk2_default_voltage_mv: int = field(
        default_factory=lambda: _env_int("PRM_PPK2_VOLTAGE_MV", 3300)
    )

    # --- Live streaming ---------------------------------------------------
    # How many aggregated points per second to push to the browser.
    live_update_hz: int = field(
        default_factory=lambda: _env_int("PRM_LIVE_UPDATE_HZ", 25)
    )

    # --- Recording --------------------------------------------------------
    # Raw samples are averaged into bins before being written to disk so
    # that recordings stay a sensible size. Effective rows/sec written.
    default_log_rate_hz: int = field(
        default_factory=lambda: _env_int("PRM_LOG_RATE_HZ", 1000)
    )

    # --- Hardware / simulation -------------------------------------------
    # Force simulation mode even if hardware libraries are importable.
    simulate: bool = field(default_factory=lambda: _env_bool("PRM_SIMULATE", True))

    # --- Server -----------------------------------------------------------
    host: str = field(default_factory=lambda: os.environ.get("PRM_HOST", "0.0.0.0"))
    port: int = field(default_factory=lambda: _env_int("PRM_PORT", 8000))

    def __post_init__(self) -> None:
        # Relay-only benches must never claim the legacy ESP boot lines.
        profile = RELAY_PROFILE
        if not profile.exists():
            if not self.simulate:
                raise RuntimeError("Configure relay.local.json before hardware mode")
            profile = PROJECT_ROOT / "relay.example.json"
        if profile.exists():
            pins = json.loads(profile.read_text())["bcm_pins"]
            if (not isinstance(pins, list) or len(pins) != 8
                    or any(type(pin) is not int or not 2 <= pin <= 27 for pin in pins)
                    or len(set(pins)) != 8):
                raise ValueError("Expected eight distinct BCM GPIO numbers in relay.local.json")
            self.devices = []
            labels = self._load_relay_names()
            self.relays = [RelayChannel(ch, pin, labels.get(ch, f"IN{ch}"))
                           for ch, pin in enumerate(pins, 1)]
            return
        self.devices = self._load_devices()
        # Default relay labels follow the board wired to each power channel.
        board_by_channel = {d.power_channel: d.name for d in self.devices}
        names = self._load_relay_names()
        self.relays = [
            RelayChannel(
                channel=ch,
                pin=pin,
                name=names.get(ch, board_by_channel.get(ch, f"Relay {ch}")),
            )
            for ch, pin in sorted(DEFAULT_RELAY_PINS.items())
        ]

    @staticmethod
    def _load_devices() -> list[Device]:
        overrides: dict[str, dict] = {}
        if DEVICES_FILE.exists():
            try:
                raw = json.loads(DEVICES_FILE.read_text())
                for item in raw.get("devices", []):
                    overrides[str(item.get("id"))] = item
            except (json.JSONDecodeError, OSError):
                pass
        devices = []
        default_ids = set()
        for did, name, chip, boot, power, ttl in DEFAULT_DEVICES:
            default_ids.add(did)
            ov = overrides.get(did, {})
            devices.append(
                Device(
                    id=did,
                    name=ov.get("name", name),
                    chip=chip,
                    boot_gpio=boot,
                    power_channel=power,
                    ttl_channel=ttl,
                    serial_port=ov.get("serial_port"),
                    baud=int(ov.get("baud", 115200)),
                    runner_baud=int(ov.get("runner_baud", 921600 if did == "esp32-c2" else 2000000)),
                    flash_baud=int(ov.get("flash_baud", 460800)),
                    uart_tx_pin=ov.get("uart_tx_pin"),
                    uart_rx_pin=ov.get("uart_rx_pin"),
                    notes=ov.get("notes"),
                )
            )
        for did in sorted(set(overrides) - default_ids):
            ov = overrides[did]
            try:
                devices.append(
                    Device(
                        id=did,
                        name=str(ov.get("name") or did),
                        chip=str(ov.get("chip") or "unknown"),
                        boot_gpio=int(ov.get("boot_gpio", -1)),
                        power_channel=int(ov["power_channel"]),
                        ttl_channel=int(ov["ttl_channel"]),
                        serial_port=ov.get("serial_port"),
                        baud=int(ov.get("baud", 115200)),
                        runner_baud=int(ov.get("runner_baud", ov.get("baud", 115200))),
                        flash_baud=int(ov.get("flash_baud", ov.get("baud", 115200))),
                        uart_tx_pin=ov.get("uart_tx_pin"),
                        uart_rx_pin=ov.get("uart_rx_pin"),
                        notes=ov.get("notes"),
                    )
                )
            except (KeyError, TypeError, ValueError):
                continue
        return devices

    def device(self, device_id: str) -> Optional[Device]:
        return next((d for d in self.devices if d.id == device_id), None)

    def save_devices(self) -> None:
        DEVICES_FILE.write_text(
            json.dumps({"devices": [d.to_dict() for d in self.devices]}, indent=2)
        )

    @staticmethod
    def _load_relay_names() -> dict[int, str]:
        if not CONFIG_FILE.exists() and not (PROJECT_ROOT / "labels.example.json").exists():
            return {}
        try:
            raw = json.loads((CONFIG_FILE if CONFIG_FILE.exists() else PROJECT_ROOT / "labels.example.json").read_text())
        except (json.JSONDecodeError, OSError):
            return {}
        names: dict[int, str] = {}
        for item in raw.get("relays", []):
            try:
                names[int(item["channel"])] = str(item["name"])
            except (KeyError, ValueError, TypeError):
                continue
        return names

    def save_relay_names(self, names: dict[int, str]) -> None:
        """Persist user-edited relay labels to config.json."""
        data = {"relays": [{"channel": ch, "name": name} for ch, name in sorted(names.items())]}
        CONFIG_FILE.write_text(json.dumps(data, indent=2))
        for r in self.relays:
            if r.channel in names:
                r.name = names[r.channel]


settings = Settings()
DATA_DIR.mkdir(parents=True, exist_ok=True)
FIRMWARE_DIR.mkdir(parents=True, exist_ok=True)
