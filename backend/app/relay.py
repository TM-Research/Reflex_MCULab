"""8-channel relay controller.

Uses gpiozero (lgpio backend) on the Raspberry Pi. If the GPIO libraries
are unavailable, or PRM_SIMULATE=1 is set, it transparently falls back to a
software simulation so the dashboard remains fully usable for development.

Relay boards are typically ACTIVE LOW: driving the GPIO low energises the
relay. gpiozero's ``active_high=False`` handles that inversion for us, so
``device.on()`` always means "relay ON" regardless of board polarity.
"""
from __future__ import annotations

import logging
import threading

from .config import settings

log = logging.getLogger("relay")


class RelayController:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._devices: dict[int, object] = {}
        self._sim_state: dict[int, bool] = {r.channel: False for r in settings.relays}
        self.simulated = settings.simulate
        self._init_hardware()

    # -- setup -------------------------------------------------------------
    def _init_hardware(self) -> None:
        if settings.simulate:
            log.warning("Relay controller running in SIMULATION mode (PRM_SIMULATE=1)")
            self.simulated = True
            return
        try:
            from gpiozero import OutputDevice  # type: ignore

            for r in settings.relays:
                # initial_value=False -> relay starts OFF (safe default).
                self._devices[r.channel] = OutputDevice(
                    r.pin,
                    active_high=settings.relay_active_high,
                    initial_value=False,
                )
            self.simulated = False
            log.info(
                "Relay controller ready on GPIO (active_%s)",
                "high" if settings.relay_active_high else "low",
            )
        except Exception as exc:  # pragma: no cover - hardware dependent
            log.warning("GPIO unavailable (%s); falling back to SIMULATION", exc)
            self._devices.clear()
            self.simulated = True

    # -- control -----------------------------------------------------------
    def set(self, channel: int, on: bool) -> bool:
        if channel not in self._sim_state:
            raise KeyError(f"Unknown relay channel: {channel}")
        with self._lock:
            if self.simulated:
                self._sim_state[channel] = on
            else:
                dev = self._devices[channel]
                dev.on() if on else dev.off()  # type: ignore[attr-defined]
                self._sim_state[channel] = on
        log.debug("Relay %d -> %s", channel, "ON" if on else "OFF")
        return on

    def set_many(self, states: dict[int, bool]) -> dict[int, bool]:
        with self._lock:
            for ch, on in states.items():
                self.set(ch, on)
        return self.states()

    def all_off(self) -> dict[int, bool]:
        return self.set_many({ch: False for ch in self._sim_state})

    def is_on(self, channel: int) -> bool:
        return bool(self._sim_state.get(channel, False))

    def states(self) -> dict[int, bool]:
        with self._lock:
            return dict(self._sim_state)

    def describe(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "channel": r.channel,
                    "pin": r.pin,
                    "name": r.name,
                    "on": self._sim_state[r.channel],
                }
                for r in settings.relays
            ]

    # -- teardown ----------------------------------------------------------
    def close(self) -> None:
        with self._lock:
            for dev in self._devices.values():
                try:
                    dev.off()  # type: ignore[attr-defined]
                    dev.close()  # type: ignore[attr-defined]
                except Exception:  # pragma: no cover
                    pass
            self._devices.clear()
