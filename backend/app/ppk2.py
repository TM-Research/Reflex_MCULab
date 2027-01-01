"""Power Profiler Kit II controller.

Wraps the ``ppk2-api`` serial protocol and runs a dedicated sampler thread
that continuously drains the device buffer while measuring. Samples are:

  * aggregated into low-rate "live points" for the dashboard chart, and
  * forwarded to an optional recording consumer (the experiment runner).

When the hardware or library is unavailable (or PRM_SIMULATE=1) a synthetic
signal is generated instead, driven by the relay states so the dashboard is
fully demonstrable without hardware connected.
"""
from __future__ import annotations

import json
import logging
import math
import threading
import time
from pathlib import Path
from typing import Callable, Optional

from .config import DATA_DIR, settings

log = logging.getLogger("ppk2")

# A consumer receives (start_sample_index, list_of_current_uA, sample_rate_hz).
SampleConsumer = Callable[[int, list, int], None]
# A live-point callback receives an aggregated dict.
LiveCallback = Callable[[dict], None]

PPK2_PORT_HINT = DATA_DIR / "ppk2-port-hint.json"


def _unique_ports(candidates: list[str | None]) -> list[str]:
    seen: set[str] = set()
    ports: list[str] = []
    for candidate in candidates:
        if not candidate:
            continue
        port = str(candidate)
        if port in seen:
            continue
        seen.add(port)
        ports.append(port)
    return ports


def _read_port_hint(path: Path | None = None) -> str | None:
    path = path or PPK2_PORT_HINT
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    port = data.get("port") if isinstance(data, dict) else None
    return str(port) if port else None


def _write_port_hint(port: str, path: Path | None = None) -> None:
    path = path or PPK2_PORT_HINT
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps({"port": port}, indent=2) + "\n", encoding="utf-8")
        tmp.replace(path)
    except Exception:
        log.debug("Could not persist PPK2 port hint for %s", port, exc_info=True)


class PPK2Controller:
    def __init__(self, binding: str | None = None) -> None:
        self.binding = binding
        self._lock = threading.RLock()
        self.rate = settings.ppk2_sample_rate_hz

        self.connected = False
        self.simulated = settings.simulate
        self.port: Optional[str] = None
        self.mode = "source"
        self.source_voltage_mv = settings.ppk2_default_voltage_mv
        self.dut_power = False
        self.measuring = False

        self._ppk = None
        self._sampler: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._sample_index = 0
        self._t0 = 0.0

        # Latest aggregated reading for /status.
        self.last_current_ua: Optional[float] = None

        self._consumer: Optional[SampleConsumer] = None
        self._live_cb: Optional[LiveCallback] = None
        # Returns nominal load current (uA) for simulation, set by the hub.
        self.sim_current_provider: Optional[Callable[[], float]] = None

    # -- wiring ------------------------------------------------------------
    def set_live_callback(self, cb: Optional[LiveCallback]) -> None:
        self._live_cb = cb

    def set_consumer(self, consumer: Optional[SampleConsumer]) -> None:
        with self._lock:
            self._consumer = consumer

    # -- connection --------------------------------------------------------
    def connect(self, port: Optional[str] = None) -> None:
        with self._lock:
            if self.connected:
                return
            if settings.simulate:
                self.simulated = True
                self.connected = True
                self.port = "SIMULATED"
                log.warning("PPK2 running in SIMULATION mode")
                return
            if self.binding is not None:
                if not self.binding or (port and port != self.binding):
                    raise RuntimeError("Check PPK2 bank assignment")
                if not Path(self.binding).exists():
                    raise RuntimeError("Assigned PPK2 absent from USB")
                port = self.binding
            try:
                from ppk2_api.ppk2_api import PPK2_API, PPK2_Command  # type: ignore
            except Exception as exc:  # pragma: no cover
                if self.binding is not None:
                    raise RuntimeError("PPK2 driver unavailable") from exc
                log.warning("ppk2-api unavailable (%s); SIMULATION mode", exc)
                self.simulated = True
                self.connected = True
                self.port = "SIMULATED"
                return

            configured_port = port or settings.ppk2_port
            if configured_port:
                candidates = [configured_port]
            else:
                try:
                    detected = list(PPK2_API.list_devices())
                except Exception:
                    detected = []
                candidates = _unique_ports([_read_port_hint(), *detected])
            if not candidates:
                raise RuntimeError("No PPK2 device found on USB")

            last_err: Optional[Exception] = None
            for reset_pass in range(2):
                for cand in candidates:
                    dev = None
                    try:
                        dev = PPK2_API(cand, timeout=1, write_timeout=1, exclusive=True)
                        # Recover from a previous unclean exit that left the device
                        # streaming: stop it and drain stale bytes before reading
                        # the calibration (otherwise get_modifiers sees binary junk).
                        try:
                            dev.stop_measuring()
                        except Exception:
                            pass
                        mods = None
                        for _attempt in range(12):
                            try:
                                dev.ser.reset_input_buffer()
                            except Exception:
                                pass
                            try:
                                mods = dev.get_modifiers()
                            except UnicodeDecodeError as exc:
                                last_err = exc
                                mods = None
                            except Exception as exc:
                                last_err = exc
                                mods = None
                            if mods:
                                break
                            try:
                                dev.stop_measuring()
                            except Exception:
                                pass
                            time.sleep(0.5)
                        if not mods:
                            raise RuntimeError("no calibration data (wrong port?)")
                        self._ppk = dev
                        self.port = cand
                        self.connected = True
                        self.simulated = False
                        if self.binding is None:
                            _write_port_hint(cand)
                        log.info("Connected to PPK2 on %s", cand)
                        self._apply_mode_locked()
                        if self.binding is not None:
                            dev.toggle_DUT_power("OFF")
                        return
                    except Exception as exc:  # try next candidate
                        self.connected = self.dut_power = False
                        self._ppk = self.port = None
                        last_err = exc
                        if dev is not None:
                            try:
                                dev.stop_measuring()
                            except Exception:
                                pass
                            try:
                                dev.ser.close()
                            except Exception:
                                pass
                if self.binding is not None:
                    break
                if reset_pass == 0:
                    self._reset_ppk2_candidates(PPK2_API, PPK2_Command, candidates)
                    try:
                        refreshed = list(PPK2_API.list_devices())
                    except Exception:
                        refreshed = []
                    if refreshed and not configured_port:
                        candidates = _unique_ports([_read_port_hint(), *refreshed])
            raise RuntimeError(f"Could not open PPK2: {last_err}")

    def _reset_ppk2_candidates(self, api_cls, command_cls, candidates: list[str]) -> None:
        """Best-effort reset for a PPK2 stuck streaming binary data on ACM."""
        sent = False
        for cand in candidates:
            dev = None
            try:
                dev = api_cls(cand, timeout=1, write_timeout=1, exclusive=False)
                dev._write_serial((command_cls.RESET,))
                log.warning("Sent PPK2 reset command to %s after calibration read failure", cand)
                sent = True
            except Exception:
                pass
            finally:
                if dev is not None:
                    try:
                        dev.ser.close()
                    except Exception:
                        pass
        if sent:
            time.sleep(3.0)

    def disconnect(self) -> None:
        self.stop_measuring()
        with self._lock:
            if self._ppk is not None:
                try:
                    self._ppk.toggle_DUT_power("OFF")
                except Exception:
                    pass
                try:
                    self._ppk.stop_measuring()
                except Exception:
                    pass
                self._ppk = None
            self.connected = False
            self.dut_power = False
            self.port = None
            log.info("PPK2 disconnected")

    # -- configuration -----------------------------------------------------
    def configure(self, mode: str, source_voltage_mv: int) -> None:
        if self.binding is not None and (mode != "source" or source_voltage_mv != 3300):
            raise ValueError("Dual bench requires 3.3 V source mode")
        with self._lock:
            self.mode = mode
            self.source_voltage_mv = int(source_voltage_mv)
            self._apply_mode_locked()

    def _apply_mode_locked(self) -> None:
        if self.simulated or self._ppk is None:
            return
        if self.mode == "source":
            self._ppk.set_source_voltage(self.source_voltage_mv)
            self._ppk.use_source_meter()
        else:
            self._ppk.use_ampere_meter()

    def set_dut_power(self, on: bool) -> None:
        with self._lock:
            if self.simulated:
                self.dut_power = on
                return
            if self._ppk is None:
                if on:
                    raise RuntimeError("PPK2 disconnected")
                return
            if self.mode == "source":
                self._ppk.set_source_voltage(self.source_voltage_mv)
            self._ppk.toggle_DUT_power("ON" if on else "OFF")
            self.dut_power = on

    # -- measuring ---------------------------------------------------------
    def start_measuring(self) -> None:
        with self._lock:
            if self.measuring:
                return
            if not self.connected:
                raise RuntimeError("PPK2 not connected")
            if not self.simulated and self._ppk is not None:
                self._ppk.start_measuring()
            self._stop.clear()
            self._sample_index = 0
            self._t0 = time.monotonic()
            self.measuring = True
            self._sampler = threading.Thread(
                target=self._run, name="ppk2-sampler", daemon=True
            )
            self._sampler.start()
            log.info("PPK2 measurement started (%s mode)", self.mode)

    def stop_measuring(self) -> None:
        sampler = None
        with self._lock:
            if not self.measuring:
                return
            self._stop.set()
            self.measuring = False
            sampler = self._sampler
            self._sampler = None
        if sampler is not None:
            sampler.join(timeout=2)
        with self._lock:
            if not self.simulated and self._ppk is not None:
                try:
                    self._ppk.stop_measuring()
                except Exception:
                    pass
            self.last_current_ua = None
        log.info("PPK2 measurement stopped")

    # -- sampler thread ----------------------------------------------------
    def _run(self) -> None:
        if self.simulated:
            self._run_sim()
        else:
            self._run_real()

    def _run_real(self) -> None:
        window = max(1, self.rate // max(1, settings.live_update_hz))
        acc_sum = acc_min = acc_max = 0.0
        acc_n = 0
        acc_min = math.inf
        acc_max = -math.inf
        dev = self._ppk
        while not self._stop.is_set():
            try:
                data = dev.get_data()
            except Exception as exc:
                log.error("Lost PPK2 stream, output state unknown: %s", exc)
                with self._lock:
                    if self._ppk is not dev or self._stop.is_set():
                        return
                    self._stop.set()
                    self._sampler = self._ppk = self.port = None
                    self.measuring = self.connected = self.dut_power = False
                    self.last_current_ua = None
                    try:
                        dev.ser.close()
                    except Exception:
                        log.warning("Unable to close lost PPK2 port")
                return
            if not data:
                time.sleep(0.002)
                continue
            try:
                samples, _ = self._ppk.get_samples(data)  # type: ignore[union-attr]
            except Exception:
                continue
            if not samples:
                continue
            start_idx = self._sample_index
            self._sample_index += len(samples)
            consumer = self._consumer
            if consumer is not None:
                try:
                    consumer(start_idx, samples, self.rate)
                except Exception as exc:  # pragma: no cover
                    log.error("recorder consumer error: %s", exc)
            # Aggregate for live view.
            for s in samples:
                acc_sum += s
                acc_n += 1
                if s < acc_min:
                    acc_min = s
                if s > acc_max:
                    acc_max = s
                if acc_n >= window:
                    self._emit_live(start_idx, acc_sum / acc_n, acc_min, acc_max, acc_n)
                    acc_sum = 0.0
                    acc_n = 0
                    acc_min = math.inf
                    acc_max = -math.inf

    def _run_sim(self) -> None:
        window = max(1, self.rate // max(1, settings.live_update_hz))
        last = time.monotonic()
        phase = 0.0
        acc_sum = 0.0
        acc_n = 0
        acc_min = math.inf
        acc_max = -math.inf
        while not self._stop.is_set():
            now = time.monotonic()
            dt = now - last
            last = now
            n = min(int(dt * self.rate), self.rate)  # cap at 1s worth
            if n <= 0:
                time.sleep(0.005)
                continue
            base = 0.0
            if self.dut_power:
                base = self.sim_current_provider() if self.sim_current_provider else 5000.0
                base += 200.0  # quiescent draw
            samples = []
            for i in range(n):
                phase += 0.0006
                ripple = 0.0
                if base > 0:
                    ripple = 0.04 * base * math.sin(phase) + 0.02 * base * math.sin(phase * 7.3)
                noise = ((i * 2654435761) & 0xFFFF) / 0xFFFF - 0.5
                val = max(0.0, base + ripple + noise * 50.0)
                samples.append(val)
            start_idx = self._sample_index
            self._sample_index += n
            consumer = self._consumer
            if consumer is not None:
                try:
                    consumer(start_idx, samples, self.rate)
                except Exception:
                    pass
            for s in samples:
                acc_sum += s
                acc_n += 1
                if s < acc_min:
                    acc_min = s
                if s > acc_max:
                    acc_max = s
                if acc_n >= window:
                    self._emit_live(start_idx, acc_sum / acc_n, acc_min, acc_max, acc_n)
                    acc_sum = 0.0
                    acc_n = 0
                    acc_min = math.inf
                    acc_max = -math.inf
            time.sleep(1.0 / max(1, settings.live_update_hz))

    def _emit_live(self, idx: int, avg: float, lo: float, hi: float, n: int) -> None:
        self.last_current_ua = avg
        if self._live_cb is None:
            return
        t = idx / self.rate
        point = {
            "t": round(t, 4),
            "interval_s": n / self.rate,
            "source_mv": self.voltage_mv(),
            "current_ua": round(avg, 3),
            "min_ua": round(lo, 3),
            "max_ua": round(hi, 3),
        }
        try:
            self._live_cb(point)
        except Exception:  # pragma: no cover
            pass

    # -- status ------------------------------------------------------------
    def voltage_mv(self) -> Optional[float]:
        if self.mode == "source" and self.dut_power:
            return float(self.source_voltage_mv)
        return None

    def status(self) -> dict:
        cur = self.last_current_ua
        volt = self.voltage_mv()
        power = None
        if cur is not None and volt is not None:
            power = (cur / 1000.0) * (volt / 1000.0)  # mA * V = mW
        return {
            "binding": self.binding,
            "present": bool(self.binding and Path(self.binding).exists()),
            "connected": self.connected,
            "simulated": self.simulated,
            "port": self.port,
            "mode": self.mode,
            "source_voltage_mv": self.source_voltage_mv,
            "dut_power": self.dut_power,
            "measuring": self.measuring,
            "sample_rate_hz": self.rate,
            "current_ua": round(cur, 3) if cur is not None else None,
            "voltage_mv": volt,
            "power_mw": round(power, 4) if power is not None else None,
        }

    def close(self) -> None:
        self.disconnect()
