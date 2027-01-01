"""BOOT/IO0 line controller for the ESP32 boards.

Each board's BOOT pin is wired to a Pi GPIO. To enter the ROM download mode
the line is held LOW while the chip is reset (we reset by power-cycling the
relay). For normal operation the line is driven HIGH.

Because the boards are powered through relays, we keep the BOOT line LOW while
a board is unpowered so we never source 3.3 V into an unpowered pin. The
caller (DeviceManager) sequences boot level and relay power together.

Falls back to simulation when GPIO is unavailable, mirroring RelayController.
"""
from __future__ import annotations

import logging
import threading

from .config import settings

log = logging.getLogger("boot")


class BootController:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._devices: dict[int, object] = {}          # gpio -> OutputDevice
        self._state: dict[int, bool] = {}              # gpio -> driven HIGH?
        self.simulated = settings.simulate
        gpios = sorted({d.boot_gpio for d in settings.devices if d.boot_gpio >= 0})
        self._state = {g: False for g in gpios}
        self._init_hardware(gpios)

    def _init_hardware(self, gpios: list[int]) -> None:
        if settings.simulate:
            self.simulated = True
            log.warning("Boot controller running in SIMULATION mode")
            return
        try:
            from gpiozero import OutputDevice  # type: ignore

            for g in gpios:
                # active_high=True: on() -> HIGH (run), off() -> LOW (download).
                # Start LOW so we don't drive an unpowered board.
                self._devices[g] = OutputDevice(g, active_high=True, initial_value=False)
            self.simulated = False
            log.info("Boot controller ready on GPIO %s", gpios)
        except Exception as exc:  # pragma: no cover - hardware dependent
            log.warning("GPIO unavailable for boot pins (%s); SIMULATION", exc)
            self._devices.clear()
            self.simulated = True

    def set_high(self, gpio: int, high: bool) -> None:
        """Drive a boot line HIGH (run) or LOW (download/idle)."""
        if gpio < 0:
            log.debug("BOOT GPIO disabled -> ignoring %s", "HIGH" if high else "LOW")
            return
        with self._lock:
            if gpio not in self._state:
                raise KeyError(f"Unknown boot GPIO: {gpio}")
            if not self.simulated and gpio in self._devices:
                dev = self._devices[gpio]
                dev.on() if high else dev.off()  # type: ignore[attr-defined]
            self._state[gpio] = high
        log.debug("BOOT GPIO%d -> %s", gpio, "HIGH" if high else "LOW")

    def is_high(self, gpio: int) -> bool:
        if gpio < 0:
            return False
        return bool(self._state.get(gpio, False))

    def close(self) -> None:
        with self._lock:
            for dev in self._devices.values():
                try:
                    dev.off()    # type: ignore[attr-defined]
                    dev.close()  # type: ignore[attr-defined]
                except Exception:  # pragma: no cover
                    pass
            self._devices.clear()
