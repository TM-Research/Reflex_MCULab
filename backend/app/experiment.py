"""Experiment runner + recorder.

A recording subscribes to the PPK2 sampler as a *consumer*: raw samples are
averaged into fixed-size bins (``log_rate_hz``) and written as CSV rows,
each annotated with the experiment step and the live relay states. This keeps
files a sensible size while preserving full timing fidelity.

An experiment is an ordered list of steps. Each step sets relay states and
holds for a duration. The runner drives the relays, advances steps on a
background thread, and can be stopped at any time.
"""
from __future__ import annotations

import csv
import json
import logging
import math
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from .config import DATA_DIR, settings
from .models import ExperimentDefinition

log = logging.getLogger("experiment")
WORKLOAD_RUNTIME_PHASES = {"ready", "train", "infer", "analysis", "reset", "save"}


def _sample_std(n: int, total: float, sq_total: float) -> float | None:
    if n <= 1:
        return 0.0 if n == 1 else None
    variance = max(0.0, (sq_total - (total * total / n)) / (n - 1))
    return math.sqrt(variance)


def _now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _run_id() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")


def _parse_phase_label(label: str) -> dict[str, Any]:
    base = label
    bracket = None
    if label.endswith("]") and " [" in label:
        base, raw = label.rsplit(" [", 1)
        bracket = raw[:-1]

    parts = base.split(":") if base else []
    device = parts[0] if parts else None
    stage = None
    data_pipeline = None
    dataset = None
    transport = None
    model = None
    known_pipelines = {"host_preprocessed", "onchip_online_preproc"}
    if len(parts) == 2:
        stage = parts[1]
    elif len(parts) >= 3 and parts[1] in known_pipelines and parts[2] == "smoke":
        data_pipeline = parts[1]
        stage = "smoke"
        model = parts[3] if len(parts) >= 4 else None
    elif len(parts) >= 5 and parts[1] in known_pipelines:
        data_pipeline = parts[1]
        stage = "study"
        dataset = parts[2]
        transport = parts[3]
        model = ":".join(parts[4:])
    elif len(parts) >= 3 and parts[1] == "smoke":
        stage = "smoke"
        model = parts[2] if len(parts) >= 3 else None
    elif len(parts) >= 4:
        stage = "study"
        dataset = parts[1]
        transport = parts[2]
        model = ":".join(parts[3:])
    elif len(parts) >= 3:
        stage = "study"
        dataset = parts[1]
        transport = parts[2]

    subphase = bracket if bracket in WORKLOAD_RUNTIME_PHASES else None
    progress = bracket if bracket and subphase is None else None
    return {
        "base_label": base,
        "device": device,
        "stage": stage,
        "data_pipeline": data_pipeline,
        "dataset": dataset,
        "transport": transport,
        "model": model,
        "phase": subphase or stage,
        "subphase": subphase,
        "progress": progress,
    }


class Recorder:
    """Bins raw PPK2 samples and writes annotated CSV rows."""

    def __init__(self, csv_path: Path, log_rate_hz: int, rate: int, relay_ctrl) -> None:
        self.path = csv_path
        self.bin = max(1, rate // max(1, log_rate_hz))
        self.rate = rate
        self._relay = relay_ctrl
        self._fh = csv_path.open("w", newline="")
        self._w = csv.writer(self._fh)
        self._channels = [r.channel for r in settings.relays]
        header = ["time_s", "current_uA", "voltage_mV", "power_mW", "step", "step_label"]
        header += [f"r{ch}" for ch in self._channels]
        self._w.writerow(header)
        self.rows = 0

        self._cur_bin: Optional[int] = None
        self._sum = 0.0
        self._cnt = 0
        self._lock = threading.Lock()
        self._base_idx: Optional[int] = None
        self._phase_stats: dict[str, dict[str, Any]] = {}

        # Annotation updated by the runner as steps advance.
        self.step_index = 0
        self.step_label = ""
        # Source voltage used for power calc (None in ampere mode w/o known V).
        self.voltage_mv: Optional[float] = None

    def set_annotation(self, step_index: int, step_label: str) -> None:
        self.step_index = step_index
        self.step_label = step_label

    def consume(self, start_idx: int, samples: list, rate: int) -> None:
        n = len(samples)
        if n == 0:
            return
        with self._lock:
            i = 0
            if self._base_idx is None:
                self._base_idx = start_idx
            while i < n:
                local_i = start_idx + i - self._base_idx
                b = local_i // self.bin
                if self._cur_bin is None:
                    self._cur_bin = b
                # number of samples until this bin's boundary or batch end
                bin_end_local = (b + 1) * self.bin
                take = min(n - i, bin_end_local - local_i)
                seg = samples[i : i + take]
                self._sum += float(sum(seg))
                self._cnt += take
                self._cur_bin = b
                i += take
                if start_idx + i - self._base_idx >= bin_end_local:
                    self._flush_locked()

    def _flush_locked(self) -> None:
        if self._cnt == 0 or self._cur_bin is None:
            return
        avg = self._sum / self._cnt
        dt_s = self._cnt / self.rate
        t = (self._cur_bin * self.bin) / self.rate
        volt = self.voltage_mv
        power_current_uA = max(0.0, avg)
        power = (power_current_uA / 1000.0) * (volt / 1000.0) if volt is not None else ""
        relay_states = self._relay.states()
        row = [
            round(t, 6),
            round(avg, 3),
            round(volt, 3) if volt is not None else "",
            round(power, 5) if power != "" else "",
            self.step_index,
            self.step_label,
        ]
        row += [1 if relay_states.get(ch) else 0 for ch in self._channels]
        self._w.writerow(row)
        self.rows += 1
        self._accumulate_phase(avg, volt, power, dt_s)
        self._sum = 0.0
        self._cnt = 0
        self._cur_bin = None

    def _accumulate_phase(self, current_uA: float, voltage_mV: Optional[float], power_mW: float | str, dt_s: float) -> None:
        key = f"{self.step_index}:{self.step_label}"
        item = self._phase_stats.setdefault(
            key,
            {
                "step": self.step_index,
                "label": self.step_label,
                "rows": 0,
                "duration_s": 0.0,
                "current_uA_sum": 0.0,
                "current_uA_sq_sum": 0.0,
                "current_uA_min": None,
                "current_uA_max": None,
                "voltage_mV_sum": 0.0,
                "voltage_mV_sq_sum": 0.0,
                "voltage_rows": 0,
                "power_mW_sum": 0.0,
                "power_mW_sq_sum": 0.0,
                "power_rows": 0,
                "energy_mJ": 0.0,
                "charge_uC": 0.0,
            },
        )
        item["rows"] += 1
        item["duration_s"] += dt_s
        item["current_uA_sum"] += current_uA
        item["current_uA_sq_sum"] += current_uA * current_uA
        item["charge_uC"] += max(0.0, current_uA) * dt_s
        item["current_uA_min"] = current_uA if item["current_uA_min"] is None else min(item["current_uA_min"], current_uA)
        item["current_uA_max"] = current_uA if item["current_uA_max"] is None else max(item["current_uA_max"], current_uA)
        if voltage_mV is not None:
            item["voltage_mV_sum"] += voltage_mV
            item["voltage_mV_sq_sum"] += voltage_mV * voltage_mV
            item["voltage_rows"] += 1
        if isinstance(power_mW, (int, float)):
            item["power_mW_sum"] += float(power_mW)
            item["power_mW_sq_sum"] += float(power_mW) * float(power_mW)
            item["power_rows"] += 1
            item["energy_mJ"] += float(power_mW) * dt_s

    def phase_summaries(self) -> list[dict[str, Any]]:
        out = []
        for item in self._phase_stats.values():
            rows = item["rows"]
            power_rows = item["power_rows"]
            voltage_rows = item["voltage_rows"]
            summary = {
                "step": item["step"],
                "label": item["label"],
                "rows": rows,
                "duration_s": round(item["duration_s"], 6),
                "current_uA_mean": item["current_uA_sum"] / rows if rows else None,
                "current_uA_std": _sample_std(rows, item["current_uA_sum"], item["current_uA_sq_sum"]),
                "current_uA_min": item["current_uA_min"],
                "current_uA_max": item["current_uA_max"],
                "voltage_mV_mean": item["voltage_mV_sum"] / voltage_rows if voltage_rows else None,
                "voltage_mV_std": _sample_std(voltage_rows, item["voltage_mV_sum"], item["voltage_mV_sq_sum"]),
                "power_mW_mean": item["power_mW_sum"] / power_rows if power_rows else None,
                "power_mW_std": _sample_std(power_rows, item["power_mW_sum"], item["power_mW_sq_sum"]),
                "energy_mJ": item["energy_mJ"] if power_rows else None,
                "charge_uC": item["charge_uC"],
            }
            summary.update(_parse_phase_label(item["label"]))
            out.append(summary)
        return out

    def finalize(self) -> None:
        with self._lock:
            self._flush_locked()
            self._fh.flush()
            self._fh.close()


class ExperimentRunner:
    def __init__(self, relay_ctrl, ppk2, serial=None, devices=None, job_store=None) -> None:
        self._relay = relay_ctrl
        self._ppk = ppk2
        self._serial = serial
        self._devices = devices
        self._jobs = job_store
        self._lock = threading.RLock()
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._recorder: Optional[Recorder] = None
        self._status_cb = None
        self._output_cb: Optional[Callable[[dict[str, Any]], None]] = None
        self._active_job_id: Optional[str] = None
        self._reset_status()

    def set_status_callback(self, cb) -> None:
        self._status_cb = cb

    def set_output_callback(self, cb: Callable[[dict[str, Any]], None]) -> None:
        self._output_cb = cb

    def _reset_status(self) -> None:
        self._status = {
            "state": "idle",
            "name": None,
            "run_id": None,
            "current_step": 0,
            "total_steps": 0,
            "step_label": "",
            "step_elapsed_s": 0.0,
            "step_duration_s": 0.0,
            "elapsed_s": 0.0,
            "samples_written": 0,
            "message": "",
            "csv_file": None,
            "meta_file": None,
            "job_id": None,
        }

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def status(self) -> dict:
        with self._lock:
            st = dict(self._status)
            if self._recorder is not None:
                st["samples_written"] = self._recorder.rows
        return st

    def _push_status(self) -> None:
        if self._status_cb:
            try:
                self._status_cb(self.status())
            except Exception:
                pass

    def _push_output(self, msg: dict[str, Any]) -> None:
        if self._output_cb:
            try:
                self._output_cb(msg)
            except Exception:
                pass

    # -- lifecycle ---------------------------------------------------------
    def start(self, definition: ExperimentDefinition, *, job_id: str | None = None) -> dict:
        with self._lock:
            if self.running:
                raise RuntimeError("An experiment is already running")
            if not definition.steps and definition.workload is None:
                raise RuntimeError("Experiment has no steps or workload")
            self._stop.clear()
            self._active_job_id = job_id
            # Reflect "running" immediately so the HTTP response is accurate
            # (the worker thread fills in the rest).
            self._status.update(
                state="running",
                name=definition.name,
                run_id=None,
                total_steps=len(definition.steps) + (1 if definition.workload is not None else 0),
                current_step=0,
                step_label="",
                step_elapsed_s=0.0,
                step_duration_s=0.0,
                elapsed_s=0.0,
                message="starting",
                csv_file=None,
                meta_file=None,
                job_id=job_id,
                samples_written=0,
            )
            self._thread = threading.Thread(
                target=self._run, args=(definition, job_id), name="experiment", daemon=True
            )
            self._thread.start()
            if self._jobs is not None and job_id:
                self._jobs.update(job_id, status="running", message="Experiment thread started")
        return self.status()

    def stop(self) -> dict:
        self._stop.set()
        t = self._thread
        if t is not None:
            t.join(timeout=10)
        return self.status()

    # -- main loop ---------------------------------------------------------
    def _run(self, definition: ExperimentDefinition, job_id: str | None = None) -> None:
        run_id = _run_id()
        safe_name = "".join(c if c.isalnum() or c in "-_" else "_" for c in definition.name)[:40]
        base = f"{run_id}_{safe_name}"
        csv_path = DATA_DIR / f"{base}.csv"
        meta_path = DATA_DIR / f"{base}.json"
        started = _now_iso()
        t_start = time.monotonic()

        with self._lock:
            self._status.update(
                state="running",
                name=definition.name,
                run_id=run_id,
                total_steps=len(definition.steps) + (1 if definition.workload is not None else 0),
                current_step=0,
                message="starting",
                csv_file=csv_path.name,
                meta_file=meta_path.name,
                job_id=job_id,
                samples_written=0,
            )
        if self._jobs is not None and job_id:
            self._jobs.update(
                job_id,
                status="running",
                message="Experiment started",
                run_id=run_id,
                run_base=base,
                recording={"csv_file": csv_path.name, "meta_file": meta_path.name},
            )
            if hasattr(self._jobs, "record_workload_artifacts"):
                self._jobs.record_workload_artifacts(
                    job_id,
                    run_id=run_id,
                    run_base=base,
                    csv_file=csv_path.name,
                    meta_file=meta_path.name,
                    uart_log_file=f"{base}.uart.log" if definition.monitor_device else None,
                )
        self._push_status()

        recorder: Optional[Recorder] = None
        error: Optional[str] = None
        workload_report = None
        uart_console = None
        uart_opened: Optional[str] = None
        workload_dir: Optional[Path] = None
        started_measuring = False
        workload_log_parts: list[str] = []
        workload_log_bytes = 0
        workload_log_last_flush = time.monotonic()
        ppk_consumer_detached_after_workload = False
        ppk_measurement_stopped_after_workload = False
        cleanup_evidence: dict[str, Any] = {
            "schema_id": "experiment-cleanup-evidence.v1",
            "schema_version": 1,
            "status": "pending",
            "started_at": None,
            "finished_at": None,
            "actions": [],
            "errors": [],
        }

        def job_heartbeat(phase: str, message: str | None = None, details: dict[str, Any] | None = None) -> None:
            if self._jobs is None or not job_id or not hasattr(self._jobs, "heartbeat"):
                return
            try:
                self._jobs.heartbeat(job_id, phase=phase, message=message, status="running", details=details)
                if hasattr(self._jobs, "append_log"):
                    self._jobs.append_log(job_id, "runner", f"[{phase}] {message or 'heartbeat'}\n")
                self._push_output(
                    {
                        "type": "runner_event",
                        "job_id": job_id,
                        "run_id": run_id,
                        "stream": "runner",
                        "label": phase,
                        "text": f"[{phase}] {message or 'heartbeat'}\n",
                    }
                )
            except Exception:
                log.warning("Could not persist job heartbeat for %s phase %s", job_id, phase, exc_info=True)

        def output_stream_for_label(label: str) -> str:
            safe_label = (label or "").strip().lower()
            if safe_label.endswith(":flash") or safe_label == "flash":
                return "flash"
            if safe_label.endswith(":power") or safe_label == "power":
                return "power"
            if safe_label.endswith(":serial") or safe_label.endswith(":uart") or safe_label in {"serial", "uart"}:
                return "device"
            return "stdout"

        def flush_workload_log() -> dict[str, Any] | None:
            nonlocal workload_log_bytes, workload_log_last_flush
            if not workload_log_parts:
                return None
            text = "".join(workload_log_parts)
            workload_log_parts.clear()
            workload_log_bytes = 0
            workload_log_last_flush = time.monotonic()
            if self._jobs is None or not job_id:
                return None
            return self._jobs.append_log(job_id, "workload", text)

        try:
            job_heartbeat("preflight", "Configuring measurement and recorder")
            # Apply PPK2 configuration.
            if definition.ppk2 is not None:
                self._ppk.configure(definition.ppk2.mode, definition.ppk2.source_voltage_mv)
            recorder = Recorder(csv_path, definition.log_rate_hz, self._ppk.rate, self._relay)
            recorder.set_annotation(0, "experiment_start")
            recorder.voltage_mv = self._ppk.voltage_mv()
            with self._lock:
                self._recorder = recorder

            # Make sure the PPK2 is powering/measuring.
            if definition.dut_power:
                self._ppk.set_dut_power(True)
                recorder.voltage_mv = self._ppk.voltage_mv()
            if not self._ppk.measuring:
                self._ppk.start_measuring()
                started_measuring = True
            self._ppk.set_consumer(recorder.consume)
            job_heartbeat(
                "measuring",
                "PPK2 measurement active",
                {"sample_rate_hz": self._ppk.rate, "dut_power": definition.dut_power},
            )

            # Optionally capture a board's UART to <base>.uart.log.
            if definition.monitor_device and self._serial is not None:
                from .config import settings as _settings

                dev = _settings.device(definition.monitor_device)
                if dev is not None and dev.serial_port:
                    try:
                        if not self._serial.is_open(dev.id):
                            self._serial.open(dev)
                            uart_opened = dev.id
                        self._serial.console(dev).attach_log(DATA_DIR / f"{base}.uart.log")
                        uart_console = self._serial.console(dev)
                    except Exception as exc:
                        log.warning("UART monitor failed: %s", exc)

            # Execute fixed relay steps.
            for idx, step in enumerate(definition.steps, start=1):
                if self._stop.is_set():
                    break
                job_heartbeat(
                    "step",
                    f"Running step {idx}/{len(definition.steps)}",
                    {"step_index": idx, "label": step.label, "duration_s": step.duration_s},
                )
                if step.relays:
                    self._relay.set_many({int(k): bool(v) for k, v in step.relays.items()})
                recorder.set_annotation(idx, step.label)
                with self._lock:
                    self._status.update(
                        current_step=idx,
                        step_label=step.label,
                        step_duration_s=step.duration_s,
                        step_elapsed_s=0.0,
                        message=f"step {idx}/{len(definition.steps)}",
                    )
                self._push_status()
                step_start = time.monotonic()
                while not self._stop.is_set():
                    elapsed = time.monotonic() - step_start
                    if elapsed >= step.duration_s:
                        break
                    with self._lock:
                        self._status["step_elapsed_s"] = round(elapsed, 2)
                        self._status["elapsed_s"] = round(time.monotonic() - t_start, 2)
                    self._push_status()
                    time.sleep(min(0.25, step.duration_s - elapsed))

            if definition.workload is not None and not self._stop.is_set():
                if self._devices is None:
                    raise RuntimeError("Project workloads require DeviceManager")
                from .project_workloads import run_esp32_paper

                workload_idx = len(definition.steps) + 1
                job_heartbeat("workload", "Preparing ESP32 workload")

                def on_workload_phase(label: str, progress: str) -> None:
                    display_label = label if not progress else f"{label} [{progress}]"
                    phase_info = _parse_phase_label(display_label)
                    recorder.set_annotation(workload_idx, display_label)
                    with self._lock:
                        self._status.update(
                            current_step=workload_idx,
                            total_steps=max(self._status.get("total_steps", 0), workload_idx),
                            step_label=label,
                            step_duration_s=0.0,
                            step_elapsed_s=0.0,
                            elapsed_s=round(time.monotonic() - t_start, 2),
                            message=f"workload {progress}" if progress else "workload",
                        )
                    if self._jobs is not None and job_id:
                        heartbeat_at = _now_iso()
                        self._jobs.update(
                            job_id,
                            current_phase={
                                "label": label,
                                "progress": progress,
                                "parsed": phase_info,
                                "samples_written": recorder.rows,
                                "last_heartbeat_at": heartbeat_at,
                            },
                            heartbeat_at=heartbeat_at,
                            last_heartbeat_at=heartbeat_at,
                            lifecycle={
                                "phase": "workload",
                                "message": f"workload {progress}" if progress else "workload",
                                "updated_at": heartbeat_at,
                                "heartbeat_at": heartbeat_at,
                                "details": {
                                    "label": label,
                                    "progress": progress,
                                    "parsed": phase_info,
                                    "samples_written": recorder.rows,
                                },
                            },
                        )
                    self._push_status()

                def on_workload_output(label: str, text: str) -> None:
                    chunk = None
                    stream_chunk = None
                    stream = output_stream_for_label(label)
                    if self._jobs is not None and job_id:
                        nonlocal workload_log_bytes, workload_log_last_flush
                        workload_log_parts.append(text)
                        workload_log_bytes += len(text.encode("utf-8", errors="replace"))
                        stream_chunk = self._jobs.append_log(job_id, stream, text)
                        if workload_log_bytes >= 16_384 or time.monotonic() - workload_log_last_flush >= 0.25:
                            chunk = flush_workload_log()
                    self._push_output(
                        {
                            "type": "workload_output",
                            "job_id": job_id,
                            "run_id": run_id,
                            "stream": stream,
                            "label": label,
                            "text": text,
                            "offset": stream_chunk.get("offset") if stream_chunk else (chunk.get("offset") if chunk else None),
                            "next_offset": stream_chunk.get("next_offset") if stream_chunk else (chunk.get("next_offset") if chunk else None),
                            "workload_offset": chunk.get("offset") if chunk else None,
                            "workload_next_offset": chunk.get("next_offset") if chunk else None,
                        }
                    )

                def on_workload_snapshot(report: dict) -> None:
                    if self._jobs is None or not job_id:
                        return
                    try:
                        self._jobs.write_workload_report(job_id, report)
                    except Exception:
                        log.warning("Could not persist workload report snapshot for %s", job_id, exc_info=True)

                def on_workload_terminal(report: dict) -> None:
                    nonlocal ppk_consumer_detached_after_workload, ppk_measurement_stopped_after_workload
                    status = report.get("status") if isinstance(report, dict) else None
                    job_heartbeat(
                        "finalizing",
                        "Stopping PPK2 capture after workload terminal status",
                        {"stage": "workload_terminal_ppk_stop", "workload_status": status},
                    )
                    if not ppk_consumer_detached_after_workload:
                        try:
                            self._ppk.set_consumer(None)
                            ppk_consumer_detached_after_workload = True
                        except Exception:
                            log.warning("Could not detach PPK2 consumer after workload terminal status", exc_info=True)
                    if started_measuring and not ppk_measurement_stopped_after_workload:
                        try:
                            self._ppk.stop_measuring()
                            ppk_measurement_stopped_after_workload = True
                        except Exception:
                            log.warning("Could not stop PPK2 measurement after workload terminal status", exc_info=True)

                workload_dir = DATA_DIR / f"{base}.workload"
                if self._jobs is not None and job_id:
                    try:
                        job_record = self._jobs.get(job_id)
                        requested_workload_dir = job_record.get("workload_run_dir")
                        if isinstance(requested_workload_dir, str) and requested_workload_dir:
                            candidate = (DATA_DIR / requested_workload_dir).resolve()
                            if candidate.is_relative_to(DATA_DIR.resolve()):
                                workload_dir = candidate
                    except Exception:
                        log.warning("Could not resolve workload resume directory for %s", job_id, exc_info=True)
                workload_dir.mkdir(parents=True, exist_ok=True)
                if self._jobs is not None and job_id:
                    try:
                        self._jobs.update(
                            job_id,
                            workload_run_dir=workload_dir.name,
                            message=f"Workload directory: {workload_dir.name}",
                        )
                        if hasattr(self._jobs, "record_workload_artifacts"):
                            self._jobs.record_workload_artifacts(
                                job_id,
                                run_id=run_id,
                                run_base=base,
                                csv_file=csv_path.name,
                                meta_file=meta_path.name,
                                uart_log_file=f"{base}.uart.log" if definition.monitor_device else None,
                                workload_run_dir=workload_dir.name,
                            )
                    except Exception:
                        log.warning("Could not persist workload directory for %s", job_id, exc_info=True)
                workload_report = run_esp32_paper(
                    definition.workload,
                    device_manager=self._devices,
                    stop_event=self._stop,
                    run_dir=workload_dir,
                    on_phase=on_workload_phase,
                    on_output=on_workload_output,
                    on_snapshot=on_workload_snapshot,
                    on_terminal=on_workload_terminal,
                )
                flush_workload_log()

            final_state = "cancelled" if self._stop.is_set() else "finished"
        except Exception as exc:  # pragma: no cover
            log.exception("experiment failed")
            workload_report = getattr(exc, "report", workload_report)
            error = str(exc)
            final_state = "failed"
        finally:
            job_heartbeat("cleanup", "Cleaning up measurement resources")
            cleanup_evidence["started_at"] = _now_iso()

            def cleanup_action(name: str, attempted: bool, ok: bool, **fields: Any) -> None:
                action = {"name": name, "attempted": attempted, "ok": ok, **fields}
                cleanup_evidence["actions"].append(action)
                if attempted and not ok:
                    cleanup_evidence["errors"].append({"name": name, "error": fields.get("error")})

            try:
                flush_workload_log()
                cleanup_action("workload_log_flush", True, True)
            except Exception:
                cleanup_action("workload_log_flush", True, False, error="flush_failed")
                log.warning("Could not flush buffered workload log", exc_info=True)
            if ppk_consumer_detached_after_workload:
                cleanup_action("ppk_consumer_detach", False, True, reason="already_detached_after_workload")
            else:
                try:
                    self._ppk.set_consumer(None)
                    cleanup_action("ppk_consumer_detach", True, True)
                except Exception as exc:
                    cleanup_action("ppk_consumer_detach", True, False, error=str(exc))
            if ppk_measurement_stopped_after_workload:
                cleanup_action("ppk_stop_measuring", False, True, reason="already_stopped_after_workload")
            elif started_measuring:
                try:
                    self._ppk.stop_measuring()
                    cleanup_action("ppk_stop_measuring", True, True)
                except Exception:
                    cleanup_action("ppk_stop_measuring", True, False, error="stop_failed")
            else:
                cleanup_action("ppk_stop_measuring", False, True, reason="not_started_by_runner")
            if uart_console is not None:
                try:
                    uart_console.detach_log()
                    cleanup_action("uart_log_detach", True, True)
                except Exception as exc:
                    cleanup_action("uart_log_detach", True, False, error=str(exc))
            else:
                cleanup_action("uart_log_detach", False, True, reason="not_attached")
            if uart_opened and self._serial is not None:
                try:
                    self._serial.close(uart_opened)
                    cleanup_action("uart_console_close", True, True, device=uart_opened)
                except Exception as exc:
                    cleanup_action("uart_console_close", True, False, error=str(exc), device=uart_opened)
            else:
                cleanup_action("uart_console_close", False, True, reason="not_opened_by_runner")
            if recorder is not None:
                try:
                    job_heartbeat(
                        "cleanup",
                        "Finalizing PPK2 recorder",
                        {"stage": "recorder_finalize", "samples_written": recorder.rows},
                    )
                    recorder.finalize()
                    job_heartbeat(
                        "cleanup",
                        "PPK2 recorder finalized",
                        {"stage": "recorder_finalize", "samples_written": recorder.rows},
                    )
                    cleanup_action("recorder_finalize", True, True)
                except Exception as exc:
                    cleanup_action("recorder_finalize", True, False, error=str(exc))
            else:
                cleanup_action("recorder_finalize", False, True, reason="not_created")
            if definition.all_off_on_finish:
                try:
                    self._relay.all_off()
                    cleanup_action("relay_all_off", True, True)
                except Exception:
                    cleanup_action("relay_all_off", True, False, error="all_off_failed")
                if definition.dut_power:
                    try:
                        self._ppk.set_dut_power(False)
                        cleanup_action("dut_power_off", True, True)
                    except Exception:
                        cleanup_action("dut_power_off", True, False, error="dut_power_off_failed")
                else:
                    cleanup_action("dut_power_off", False, True, reason="dut_power_not_managed")
            else:
                cleanup_action("relay_all_off", False, True, reason="all_off_on_finish_disabled")
                cleanup_action("dut_power_off", False, True, reason="all_off_on_finish_disabled")
            cleanup_evidence["finished_at"] = _now_iso()
            cleanup_evidence["status"] = "ok" if not cleanup_evidence["errors"] else "partial"
            cleanup_evidence["safe_state"] = {
                "ppk_consumer_detached": any(
                    action["name"] == "ppk_consumer_detach" and action["ok"]
                    for action in cleanup_evidence["actions"]
                ),
                "measurement_stopped_if_started": any(
                    action["name"] == "ppk_stop_measuring" and action["ok"]
                    for action in cleanup_evidence["actions"]
                ),
                "uart_log_detached_if_attached": any(
                    action["name"] == "uart_log_detach" and action["ok"]
                    for action in cleanup_evidence["actions"]
                ),
                "uart_closed_if_opened": any(
                    action["name"] == "uart_console_close" and action["ok"]
                    for action in cleanup_evidence["actions"]
                ),
                "recorder_finalized_if_created": any(
                    action["name"] == "recorder_finalize" and action["ok"]
                    for action in cleanup_evidence["actions"]
                ),
                "relays_off_policy_applied": any(
                    action["name"] == "relay_all_off" and action["ok"]
                    for action in cleanup_evidence["actions"]
                ),
                "dut_power_policy_applied": any(
                    action["name"] == "dut_power_off" and action["ok"]
                    for action in cleanup_evidence["actions"]
                ),
            }

        duration = round(time.monotonic() - t_start, 3)
        rows = recorder.rows if recorder is not None else 0
        lifecycle_phase = {
            "finished": "complete",
            "cancelled": "stopped",
            "failed": "error",
        }.get(final_state, final_state)
        job_heartbeat("finalizing", "Building phase power summaries", {"stage": "phase_summaries", "samples_written": rows})
        power_summary = recorder.phase_summaries() if recorder is not None else []
        job_heartbeat(
            "finalizing",
            "Finalizing experiment artifacts",
            {"stage": "artifact_finalization", "samples_written": rows, "power_phase_count": len(power_summary)},
        )
        if workload_report is not None:
            try:
                from .project_workloads import attach_bench_power_summary

                job_heartbeat(
                    "finalizing",
                    "Attaching PPK2 power evidence",
                    {"stage": "attach_bench_power_summary", "power_phase_count": len(power_summary)},
                )
                attach_bench_power_summary(workload_report, power_summary)
            except Exception as exc:
                log.warning("Could not attach bench power summary to workload report: %s", exc)
            else:
                if self._jobs is not None and job_id:
                    try:
                        job_heartbeat(
                            "finalizing",
                            "Persisting power-enriched workload report",
                            {"stage": "write_workload_report", "samples_written": rows},
                        )
                        self._jobs.write_workload_report(job_id, workload_report)
                    except Exception:
                        log.warning("Could not persist final power-enriched workload report for %s", job_id, exc_info=True)
        meta = {
            "schema_version": 1,
            "run_id": run_id,
            "job_id": job_id,
            "name": definition.name,
            "notes": definition.notes,
            "started_at": started,
            "finished_at": _now_iso(),
            "duration_s": duration,
            "state": final_state,
            "log_rate_hz": definition.log_rate_hz,
            "sample_rate_hz": self._ppk.rate,
            "ppk2": definition.ppk2.model_dump() if definition.ppk2 else None,
            "dut_power": definition.dut_power,
            "samples": rows,
            "csv_file": csv_path.name,
            "uart_file": f"{base}.uart.log" if uart_console is not None else None,
            "monitor_device": definition.monitor_device,
            "steps": [s.model_dump() for s in definition.steps],
            "workload": definition.workload.model_dump() if definition.workload else None,
            "workload_report": workload_report,
            "power_summary": power_summary,
            "relay_map": {r.channel: {"pin": r.pin, "name": r.name} for r in settings.relays},
            "cleanup_evidence": cleanup_evidence,
            "error": error,
        }
        job_heartbeat("finalizing", "Writing experiment metadata", {"stage": "write_metadata", "samples_written": rows})
        meta_path.write_text(json.dumps(meta, indent=2))
        if self._jobs is not None and job_id:
            final_heartbeat_at = _now_iso()
            if uart_console is not None:
                uart_path = DATA_DIR / f"{base}.uart.log"
                try:
                    job_heartbeat("finalizing", "Importing UART monitor log", {"stage": "import_uart_log"})
                    existing_device_log = self._jobs.read_log(job_id, "device", offset=0, limit=1)
                    if existing_device_log.get("size_bytes", 0) == 0 and uart_path.exists():
                        self._jobs.append_log(job_id, "device", uart_path.read_text(encoding="utf-8", errors="replace"))
                except Exception:
                    log.warning("Could not import UART monitor log into job device stream for %s", job_id, exc_info=True)
            try:
                if hasattr(self._jobs, "record_workload_artifacts"):
                    job_heartbeat("finalizing", "Indexing experiment artifacts", {"stage": "record_workload_artifacts"})
                    self._jobs.record_workload_artifacts(
                        job_id,
                        run_id=run_id,
                        run_base=base,
                        csv_file=csv_path.name,
                        meta_file=meta_path.name,
                        uart_log_file=f"{base}.uart.log" if uart_console is not None else None,
                        workload_run_dir=workload_dir.name if workload_dir is not None else None,
                        execution_ledger_artifact=workload_report.get("execution_ledger_artifact")
                        if isinstance(workload_report, dict)
                        and isinstance(workload_report.get("execution_ledger_artifact"), dict)
                        else None,
                    )
            except Exception:
                log.warning("Could not persist final workload artifact index for %s", job_id, exc_info=True)
            existing_result = {}
            try:
                existing_result = self._jobs.get(job_id).get("result", {})
            except Exception:
                existing_result = {}
            job_heartbeat("finalizing", "Persisting final job result", {"stage": "final_job_update", "samples_written": rows})
            self._jobs.update(
                job_id,
                status=final_state,
                message=error or final_state,
                heartbeat_at=final_heartbeat_at,
                last_heartbeat_at=final_heartbeat_at,
                lifecycle={
                    "phase": lifecycle_phase,
                    "message": error or final_state,
                    "updated_at": final_heartbeat_at,
                    "heartbeat_at": final_heartbeat_at,
                    "details": {
                        "duration_s": duration,
                        "samples_written": rows,
                        "workload_status": workload_report.get("status") if isinstance(workload_report, dict) else None,
                        "cleanup_status": cleanup_evidence.get("status"),
                    },
                },
                result={
                    **existing_result,
                    "run_id": run_id,
                    "state": final_state,
                    "csv_file": csv_path.name,
                    "meta_file": meta_path.name,
                    "workload_status": workload_report.get("status") if isinstance(workload_report, dict) else None,
                    "cleanup_evidence": cleanup_evidence,
                    "error": error,
                },
            )

        with self._lock:
            self._status.update(
                state=final_state,
                message=error or final_state,
                elapsed_s=duration,
                samples_written=rows,
            )
            self._recorder = None
            self._active_job_id = None
        self._push_status()
        log.info("Experiment %s %s (%d rows)", run_id, final_state, rows)
