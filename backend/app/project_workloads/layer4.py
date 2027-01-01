"""Auto-split layer 4 of project_workloads (topological)."""
from __future__ import annotations
import hashlib
import csv
import json
import logging
import os
import platform
import re
import shlex
import shutil
import signal
import statistics
import struct
import subprocess
import sys
import threading
import time
import fcntl
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional
from ..config import DATA_DIR, FIRMWARE_DIR, PROJECT_ROOT, settings
from ..models import ESP32PaperWorkload, ESP32_PAPER_FAULT_DRILLS, SUPPORTED_ESP32_PAPER_MODELS
from ..report_schemas import VERIFICATION_CACHE_SCHEMA_ID, WORKLOAD_REPORT_SCHEMA_ID, canonical_esp32_device_ids, device_profiles_schema_record, firmware_contract_schema_record, metric_catalog_schema_record, requirement_trace_manifest, requirement_trace_manifest_sha256, requirement_trace_schema_sha256, requirement_trace_schema_record, transport_abi_manifest, transport_abi_schema_record, publication_workload_report_schema_record, validate_device_profiles, validate_metric_catalog, validate_workload_report_shape, validate_publication_workload_report, validate_requirement_trace, validate_transport_abi_manifest, verification_cache_schema_record, workload_report_schema_record
from ..serialhub import list_serial_ports
import sys as _sys  # noqa: E402

from .layer3 import *  # noqa: F401,F403
from .layer3 import _execution_cell, _ledger_cell, _pw, _FLASH_BUDGET_CACHE, _PLATFORMIO_CAPABILITY_CACHE, _parse_platformio_integer, _present, _iso_elapsed_s, _duration_value  # noqa: F401

def sidecar_dataset_payload_frame_rows(plan: dict[str, Any]) -> list[tuple[int, int, bool, bytes]] | None:
    split_index = plan.get("dataset_split_index") if isinstance(plan.get("dataset_split_index"), dict) else None
    if not split_index or split_index.get("status") != "ok":
        return None
    dataset = split_index.get("dataset") or plan.get("dataset")
    path = esp32_paper_dataset_csv_path(str(dataset) if dataset else None)
    if path is None:
        return None
    try:
        import numpy as np  # type: ignore
    except Exception:
        return None

    total_rows = int(split_index.get("row_count") or 0)
    nfeat = int(split_index.get("feature_count") or plan.get("nfeat") or 0)
    samples = int(plan.get("sample_count") or 0)
    if total_rows <= 0 or nfeat <= 0 or samples <= 0:
        return None

    train_count = int(split_index.get("train_count") or int(total_rows * 0.8))
    rng = np.random.default_rng(int(split_index.get("split_seed") or 42))
    indices = np.arange(total_rows)
    rng.shuffle(indices)
    phase = str(plan.get("phase") or "train")
    phase_indices = indices[:train_count] if phase == "train" else indices[train_count:]
    selected = [int(item) for item in phase_indices[:samples]]
    if len(selected) != samples:
        return None
    selected_order = {row_index: order for order, row_index in enumerate(selected)}
    selected_rows: list[list[str] | None] = [None] * samples
    label_values: list[str] = []
    with path.open("r", encoding="utf-8", errors="ignore", newline="") as fh:
        reader = csv.reader(fh)
        next(reader, None)
        for row_index, row in enumerate(reader):
            if not row or not any(str(cell).strip() for cell in row):
                continue
            label = row[-1]
            if label not in label_values:
                label_values.append(label)
            order = selected_order.get(row_index)
            if order is not None:
                selected_rows[order] = row

    if any(row is None for row in selected_rows):
        return None
    label_map = {value: idx for idx, value in enumerate(label_values[:2])}

    payload_format = str(plan.get("payload_format") or "bitpack")
    if payload_format == "raw":
        frames: list[tuple[int, int, bool, bytes]] = []
        for row in selected_rows:
            assert row is not None
            label = sidecar_binary_label(row[-1], label_map)
            payload = bytearray(struct.pack("<HBB", nfeat, label, 1))
            for cell in row[:nfeat]:
                payload.extend(struct.pack("<f", sidecar_float(cell)))
            frames.append((SIDECAR_FRAME_TYPE_RAW_SAMPLE, 1, True, bytes(payload)))
        return frames

    batch_records = max(1, int(plan.get("batch_records") or 1))
    packed_bytes = (nfeat + 7) // 8
    frames = []
    for start in range(0, samples, batch_records):
        chunk = selected_rows[start : start + batch_records]
        payload = bytearray(struct.pack("<HH", len(chunk), nfeat))
        for row in chunk:
            assert row is not None
            payload.append(sidecar_binary_label(row[-1], label_map))
            bits = [1 if sidecar_float(cell) > 0.0 else 0 for cell in row[:nfeat]]
            packed = bytearray()
            current = 0
            used = 0
            for bit in bits:
                current = ((current << 1) | bit) & 0xFF
                used += 1
                if used == 8:
                    packed.append(current)
                    current = 0
                    used = 0
            if used:
                packed.append((current << (8 - used)) & 0xFF)
            if len(packed) != packed_bytes:
                return None
            payload.extend(packed)
        frames.append((SIDECAR_FRAME_TYPE_BATCH_BITPACK, len(chunk), True, bytes(payload)))
    return frames

def run_mcu_transport_phase_contract_checks(
    mcu_transport: dict[str, Any],
    devices: dict[str, dict[str, Any]],
    *,
    device_manager=None,
    dry_run: bool = True,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "schema": "esp32-paper-sidecar-phase-contract-checks.v1",
        "backend": mcu_transport.get("backend"),
        "status": "not_applicable",
        "policy": "run dry-run train/test phase requests before any hardware delegation is allowed; non-dry delegation remains blocked until lease and ingestion paths are certified",
        "checks": {},
        "ok_count": 0,
        "failed_count": 0,
        "skipped_count": 0,
        "errors": [],
    }
    if mcu_transport.get("backend") != "rust":
        return result
    binary = mcu_transport.get("binary")
    if not binary:
        result.update({"status": "skipped", "errors": ["sidecar_binary_missing"]})
        result["skipped_count"] = len(devices) * 2
        return result
    preflight = mcu_transport.get("preflight")
    if not isinstance(preflight, dict) or preflight.get("status") == "unparseable":
        result.update({"status": "skipped", "errors": ["sidecar_preflight_not_parseable"]})
        result["skipped_count"] = len(devices) * 2
        return result
    if preflight.get("phase_delegation_enabled") is not True:
        result.update({"status": "skipped", "errors": ["phase_delegation_disabled"]})
        result["skipped_count"] = len(devices) * 2
        return result
    for device, cfg in devices.items():
        port = str(cfg.get("serial_port") or "")
        baud = int(cfg.get("runner_baud") or cfg.get("baud") or 0)
        device_checks: dict[str, Any] = {}
        for phase_name in ("train", "test"):
            lease_evidence = (
                sidecar_delegation_serial_lease_probe(
                    device_manager,
                    cfg,
                    device=device,
                    phase_name=phase_name,
                    dry_run=dry_run,
                )
                if device_manager is not None
                else {
                    "schema": "esp32-paper-sidecar-delegation-serial-lease.v1",
                    "status": "not_probed",
                    "device": device,
                    "phase": phase_name,
                    "owner": "workload",
                    "detail": f"{device}:rust:{phase_name}:sidecar",
                    "preempt_console": True,
                    "cleanup_policy": "release in finally on success, error, cancellation, timeout, or sidecar subprocess failure",
                    "released": None,
                }
            )
            request = {
                "schema_id": "esp32-streamer.phase-request.v1",
                "device": device,
                "phase": phase_name,
                "port": port,
                "baud": baud,
                "window": int(cfg.get("runner_window") or 64),
                "queue_capacity": firmware_queue_capacity_for_drill(cfg),
                "samples": 0,
                "dry_run": True,
                "serial_lease": lease_evidence.get("request_fields"),
            }
            try:
                check = run_mcu_transport_phase_check(binary, request)
            finally:
                if device_manager is not None:
                    lease_evidence = release_sidecar_delegation_serial_lease(device_manager, cfg, lease_evidence)
            check.update({"device": device, "phase": phase_name, "serial_port": port, "runner_baud": baud})
            check["serial_lease"] = lease_evidence
            if lease_evidence.get("status") in {"failed", "release_failed"} or lease_evidence.get("released") is False:
                check["status"] = "failed"
                check.setdefault("errors", []).extend(lease_evidence.get("errors") or ["serial_lease_not_released"])
            if check["status"] in {"ok", "dry_run"}:
                result["ok_count"] += 1
            else:
                result["failed_count"] += 1
                result["errors"].extend(f"{device}:{phase_name}:{error}" for error in check.get("errors", []))
            device_checks[phase_name] = check
        result["checks"][device] = device_checks
    total = len(devices) * 2
    if result["failed_count"]:
        result["status"] = "failed"
    elif result["ok_count"] == total and total:
        result["status"] = "ok"
    elif result["skipped_count"]:
        result["status"] = "skipped"
    else:
        result["status"] = "missing"
    return result

def transport_counter_value(transport: dict[str, Any], keys: tuple[str, ...]) -> tuple[float | None, str | None]:
    for key in keys:
        value = stat_mean_value(transport.get(key))
        if value is not None:
            return value, key
    raw = transport.get("raw_protocol_statistics") if isinstance(transport.get("raw_protocol_statistics"), dict) else {}
    for key in keys:
        value = stat_mean_value(raw.get(key))
        if value is not None:
            return value, f"raw_protocol_statistics.{key}"
    return None, None

def derived_transport_frame_count(transport: dict[str, Any], category: str) -> tuple[float | None, str | None]:
    if category == "command":
        command_count = stat_mean_value(transport.get("python_command_copy_count"))
        if command_count is None:
            raw = transport.get("raw_protocol_statistics") if isinstance(transport.get("raw_protocol_statistics"), dict) else {}
            command_count = stat_mean_value(raw.get("python_command_copy_count"))
        if command_count is not None:
            return command_count, "python_command_copy_count"
    if category == "data":
        frame_count = stat_mean_value(transport.get("python_frame_copy_count"))
        if frame_count is None:
            raw = transport.get("raw_protocol_statistics") if isinstance(transport.get("raw_protocol_statistics"), dict) else {}
            frame_count = stat_mean_value(raw.get("python_frame_copy_count"))
        if frame_count is not None:
            return frame_count, "python_frame_copy_count"
        frames_valid = stat_mean_value(transport.get("frames_valid"))
        if frames_valid is None:
            frames_valid = stat_mean_value(transport.get("frames_received"))
        if frames_valid is None:
            return None, None
        reserved = 0.0
        for other in ("ack", "done", "stats", "telemetry", "command", "sync", "retries", "invalid"):
            value, _ = transport_counter_value(transport, FRAME_ACCOUNTING_CATEGORIES[other]["count_keys"])
            if value is not None:
                reserved += value
        return max(0.0, frames_valid - reserved), "frames_valid_minus_control_frames"
    if category == "retries":
        values = [
            stat_mean_value(transport.get(key))
            for key in ("ack_timeout_count", "backoff_count", "sync_timeout_count", "sync_incomplete_retries", "write_timeout_count")
        ]
        present = [value for value in values if value is not None]
        return (sum(present), "retry_timeout_backoff_counters") if present else (None, None)
    if category == "invalid":
        values = [
            stat_mean_value(transport.get(key))
            for key in ("rejected_size", "rejected_checksum", "rejected_format", "bad_type_count", "incomplete_count", "overflow_count", "decoder_overflow_count")
        ]
        present = [value for value in values if value is not None]
        return (sum(present), "reject_decoder_error_counters") if present else (None, None)
    return None, None

def transport_frame_accounting(transport: dict[str, Any]) -> dict[str, Any]:
    """Build row-level frame-aware serial efficiency evidence."""
    categories: dict[str, dict[str, Any]] = {}
    total_frames = 0.0
    checked_frames = 0.0
    unchecked_frames = 0.0
    overhead_bytes = 0.0
    payload_bytes = 0.0
    wire_bytes = 0.0
    missing: list[str] = []
    derived: list[str] = []
    for name, spec in FRAME_ACCOUNTING_CATEGORIES.items():
        count, count_source = transport_counter_value(transport, spec["count_keys"])
        source_kind = "explicit"
        if count is None:
            count, count_source = derived_transport_frame_count(transport, name)
            source_kind = "derived" if count_source else "missing"
        checked = bool(spec["checked"])
        overhead_per_frame = transport_frame_overhead_bytes(checked=checked)
        category_overhead = float(count) * overhead_per_frame if count is not None else None
        category_wire, wire_source = transport_counter_value(transport, spec["byte_keys"])
        category_payload, payload_source = transport_counter_value(transport, spec["payload_keys"])
        if name == "command" and category_wire is None:
            category_wire, wire_source = transport_counter_value(transport, ("python_command_copy_bytes",))
        if name == "data" and category_wire is None:
            category_wire, wire_source = transport_counter_value(transport, ("python_frame_copy_bytes",))
        if category_payload is None and category_wire is not None and category_overhead is not None:
            category_payload = max(0.0, category_wire - category_overhead)
            payload_source = "wire_bytes_minus_category_overhead"
        if name == "data" and category_payload is None:
            category_payload, payload_source = transport_counter_value(transport, ("protocol_payload_bytes",))
        if category_wire is None and category_payload is not None and category_overhead is not None:
            category_wire = category_payload + category_overhead
            wire_source = "payload_bytes_plus_category_overhead"
        if count is None:
            missing.append(name)
        elif source_kind == "derived":
            derived.append(name)
        if count is not None:
            total_frames += float(count)
            if checked:
                checked_frames += float(count)
            else:
                unchecked_frames += float(count)
        if category_overhead is not None:
            overhead_bytes += category_overhead
        if category_payload is not None:
            payload_bytes += float(category_payload)
        if category_wire is not None:
            wire_bytes += float(category_wire)
        categories[name] = {
            "frames": count,
            "frames_source": count_source,
            "source_kind": source_kind,
            "checked": checked,
            "overhead_bytes_per_frame": overhead_per_frame,
            "overhead_bytes": category_overhead,
            "payload_bytes": category_payload,
            "payload_bytes_source": payload_source,
            "wire_bytes": category_wire,
            "wire_bytes_source": wire_source,
        }
    observed_wire = stat_mean_value(transport.get("host_tx_bytes"))
    if observed_wire is None:
        observed_wire = stat_mean_value(transport.get("firmware_rx_bytes"))
    if observed_wire is None:
        observed_wire = stat_mean_value(transport.get("firmware_uart_bytes_read"))
    payload_efficiency = payload_bytes / wire_bytes if wire_bytes > 0 else None
    observed_payload_efficiency = payload_bytes / observed_wire if observed_wire and observed_wire > 0 else None
    return {
        "schema": "esp32-paper-frame-accounting.v1",
        "status": "ok" if not missing else "partial",
        "categories": categories,
        "category_count": len(categories),
        "missing_categories": missing,
        "derived_categories": derived,
        "total_frames": total_frames,
        "checked_frames": checked_frames,
        "unchecked_frames": unchecked_frames,
        "checked_overhead_bytes_per_frame": transport_frame_overhead_bytes(checked=True),
        "unchecked_overhead_bytes_per_frame": transport_frame_overhead_bytes(checked=False),
        "overhead_bytes": overhead_bytes,
        "payload_bytes": payload_bytes,
        "wire_bytes": wire_bytes if wire_bytes else None,
        "observed_wire_bytes": observed_wire,
        "payload_efficiency": payload_efficiency,
        "observed_payload_efficiency": observed_payload_efficiency,
        "efficiency_formula": "payload_bytes / wire_bytes",
        "observed_efficiency_formula": "payload_bytes / observed_wire_bytes",
    }

def transport_optimality_certificate(transport: dict[str, Any]) -> dict[str, Any]:
    """Summarize measured transport distance from the UART/payload line-rate limit."""
    theoretical_payload = stat_mean_value(transport.get("theoretical_payload_bps"))
    effective_payload = stat_mean_value(transport.get("effective_payload_bps"))
    payload_gap_ratio = stat_mean_value(transport.get("payload_bps_gap_ratio"))
    theoretical_uart = stat_mean_value(transport.get("theoretical_uart_bps"))
    effective_uart = stat_mean_value(transport.get("effective_uart_bps"))
    uart_gap_ratio = stat_mean_value(transport.get("uart_gap_ratio"))
    protocol_efficiency = stat_mean_value(transport.get("protocol_payload_efficiency"))
    physics_invalid = bool(transport.get("throughput_physics_status") == "invalid")
    if (
        isinstance(theoretical_uart, (int, float))
        and theoretical_uart > 0
        and isinstance(effective_uart, (int, float))
        and float(effective_uart) > float(theoretical_uart) * 1.001
    ):
        physics_invalid = True
    if (
        isinstance(theoretical_payload, (int, float))
        and theoretical_payload > 0
        and isinstance(effective_payload, (int, float))
        and float(effective_payload) > float(theoretical_payload) * 1.001
    ):
        physics_invalid = True
    measured = (
        not physics_invalid
        and
        isinstance(theoretical_payload, (int, float))
        and theoretical_payload > 0
        and isinstance(effective_payload, (int, float))
        and isinstance(payload_gap_ratio, (int, float))
    )
    gap_ratio = float(payload_gap_ratio) if isinstance(payload_gap_ratio, (int, float)) else None
    if physics_invalid:
        gap_class = "invalid_physics"
        limiting_factor = "measured UART or payload throughput exceeds configured line-rate limit"
    elif gap_ratio is None:
        gap_class = "unmeasured"
        limiting_factor = "missing timing or payload limit evidence"
    elif gap_ratio <= 0.05:
        gap_class = "near_theoretical"
        limiting_factor = "protocol framing and unavoidable USB-UART scheduling"
    elif gap_ratio <= 0.20:
        gap_class = "measured_gap"
        limiting_factor = "host/device synchronization or USB-UART scheduling gap"
    else:
        gap_class = "large_measured_gap"
        limiting_factor = "host/device transport gap requires bench optimization"
    formulas = transport_theoretical_limit_evidence()
    return {
        "status": "partial" if physics_invalid else ("ok" if measured else "missing"),
        "schema": "esp32-paper-transport-optimality.v1",
        "limit_model": "configured_uart_8n1_payload_line_rate",
        "theoretical_payload_bps": theoretical_payload,
        "effective_payload_bps": effective_payload,
        "payload_bps_gap": stat_mean_value(transport.get("payload_bps_gap")),
        "payload_bps_gap_ratio": gap_ratio,
        "payload_utilization": (1.0 - gap_ratio) if isinstance(gap_ratio, float) else None,
        "theoretical_uart_bps": theoretical_uart,
        "effective_uart_bps": effective_uart,
        "uart_gap_ratio": uart_gap_ratio,
        "protocol_payload_efficiency": protocol_efficiency,
        "gap_class": gap_class,
        "near_theoretical": bool(isinstance(gap_ratio, float) and gap_ratio <= 0.05),
        "limiting_factor": limiting_factor,
        "blocking_reasons": ["throughput_physics"] if physics_invalid else [],
        "throughput_physics_status": "invalid" if physics_invalid else ("ok" if measured else "missing"),
        "theoretical_limit_assumption": formulas["theoretical_limit_assumption"],
        "payload_bps_gap_ratio_formula": formulas["payload_bps_gap_ratio_formula"],
        "theoretical_payload_bps_formula": formulas["theoretical_payload_bps_formula"],
        "protocol_payload_efficiency_formula": formulas["protocol_payload_efficiency_formula"],
    }

def serial_adapter_benchmark_certificate(benchmark: Any) -> dict[str, Any]:
    """Certify that adapter buffer/timeout/drain settings were swept on real hardware."""
    blockers: list[str] = []
    if not isinstance(benchmark, dict) or not benchmark:
        return {
            "schema": "esp32-paper-serial-adapter-benchmark.v1",
            "status": "missing",
            "blockers": ["serial_adapter_benchmark_missing"],
            "required_dimensions": list(SERIAL_ADAPTER_BENCHMARK_DIMENSIONS),
            "required_metrics": list(SERIAL_ADAPTER_BENCHMARK_METRICS),
            "policy": "actual USB-UART adapter sweeps must justify selected buffer sizes, timeouts, and drain behavior",
        }
    for key in ("adapter_id", "port", "baud", "sweep_sha256", "selected_config"):
        if not benchmark.get(key):
            blockers.append(f"{key}_missing")
    selected = benchmark.get("selected_config") if isinstance(benchmark.get("selected_config"), dict) else {}
    for key in SERIAL_ADAPTER_BENCHMARK_DIMENSIONS:
        if selected.get(key) in (None, ""):
            blockers.append(f"selected_{key}_missing")
    sweep_points = benchmark.get("sweep_points")
    if not isinstance(sweep_points, list) or len(sweep_points) < 2:
        blockers.append("sweep_points_lt_2")
    for key in SERIAL_ADAPTER_BENCHMARK_METRICS:
        if stat_mean_value(benchmark.get(key)) is None and stat_mean_value(selected.get(key)) is None:
            blockers.append(f"{key}_missing")
    faults = benchmark.get("fault_counters") if isinstance(benchmark.get("fault_counters"), dict) else {}
    nonzero_faults = {
        str(key): value
        for key, value in faults.items()
        if isinstance(value, (int, float)) and float(value) != 0.0
    }
    if nonzero_faults:
        blockers.append("fault_counters_nonzero")
    return {
        "schema": "esp32-paper-serial-adapter-benchmark.v1",
        "status": "ok" if not blockers else "partial",
        "adapter_id": benchmark.get("adapter_id"),
        "port": benchmark.get("port"),
        "baud": benchmark.get("baud"),
        "sweep_sha256": benchmark.get("sweep_sha256"),
        "sweep_points": len(sweep_points) if isinstance(sweep_points, list) else 0,
        "selected_config": selected,
        "required_dimensions": list(SERIAL_ADAPTER_BENCHMARK_DIMENSIONS),
        "required_metrics": list(SERIAL_ADAPTER_BENCHMARK_METRICS),
        "nonzero_fault_counters": nonzero_faults,
        "blockers": sorted(set(blockers)),
        "policy": "actual USB-UART adapter sweeps must justify selected buffer sizes, timeouts, and drain behavior",
    }

def build_serial_adapter_benchmark_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    status_counts: dict[str, int] = {}
    blockers: dict[str, int] = {}
    measured_rows = 0
    adapter_ids: dict[str, int] = {}
    selected_configs: list[dict[str, Any]] = []
    for row in rows:
        transport = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
        certificate = serial_adapter_benchmark_certificate(transport.get("serial_adapter_benchmark"))
        status = str(certificate.get("status") or "missing")
        status_counts[status] = status_counts.get(status, 0) + 1
        if status != "missing":
            measured_rows += 1
        adapter_id = certificate.get("adapter_id")
        if adapter_id:
            adapter_ids[str(adapter_id)] = adapter_ids.get(str(adapter_id), 0) + 1
        selected = certificate.get("selected_config")
        if isinstance(selected, dict) and selected:
            selected_configs.append(selected)
        for blocker in certificate.get("blockers", []) if isinstance(certificate.get("blockers"), list) else []:
            blockers[str(blocker)] = blockers.get(str(blocker), 0) + 1
    return {
        "schema": "esp32-paper-serial-adapter-benchmark-summary.v1",
        "status": "ok" if rows and status_counts.get("ok", 0) == len(rows) else "partial" if measured_rows else "missing",
        "rows": len(rows),
        "measured_rows": measured_rows,
        "status_counts": status_counts,
        "adapter_ids": adapter_ids,
        "selected_configs": selected_configs,
        "required_dimensions": list(SERIAL_ADAPTER_BENCHMARK_DIMENSIONS),
        "required_metrics": list(SERIAL_ADAPTER_BENCHMARK_METRICS),
        "blocking_reasons": blockers,
        "policy": "publication transport claims require real adapter sweeps for buffer size, timeout, and drain settings",
    }

def payload_transfer_uart_bps(
    transport: dict[str, Any],
    configured_baud: Any = None,
    fallback_wire_bps: Any = None,
) -> tuple[float | None, str | None]:
    """Estimate payload-transfer UART bps without mixing in device compute time."""
    configured = stat_mean_value(configured_baud)
    for key in ("effective_uart_bps", "uart_effective_bps"):
        value = stat_mean_value(transport.get(key))
        if value is not None:
            return float(value), key
    host_write = stat_mean_value(transport.get("host_write_uart_bps"))
    if host_write is not None:
        if isinstance(configured, (int, float)) and configured > 0:
            return min(float(host_write), float(configured)), (
                "host_write_time_capped_to_configured_baud"
                if float(host_write) > float(configured)
                else "host_write_time"
            )
        return float(host_write), "host_write_time"
    fallback = stat_mean_value(fallback_wire_bps)
    if fallback is not None:
        return float(fallback), "host_bytes_over_run_duration"
    firmware = stat_mean_value(transport.get("firmware_uart_bps"))
    if firmware is not None:
        return float(firmware), "firmware_rx_elapsed_includes_device_compute"
    return None, None

def serial_adapter_benchmark_from_points(
    *,
    device: str,
    cfg: dict[str, Any],
    points: list[dict[str, Any]],
    result_path: Path | None = None,
) -> dict[str, Any]:
    normalized: list[dict[str, Any]] = []
    dimension_keys = tuple(SERIAL_ADAPTER_BENCHMARK_SWEEP[0].keys())
    def stability_rank(point: dict[str, Any]) -> int:
        policy = str(point.get("drain_policy") or "")
        if policy == "none":
            return 0
        if policy == "tcdrain_after_phase":
            return 1
        if policy == "tcdrain_after_batch":
            return 2
        return 3

    for index, point in enumerate(points, start=1):
        transport = point.get("transport") if isinstance(point.get("transport"), dict) else {}
        config = point.get("config") if isinstance(point.get("config"), dict) else {}
        metrics = {key: stat_mean_value(transport.get(key)) for key in SERIAL_ADAPTER_BENCHMARK_METRICS}
        if metrics["effective_uart_bps"] is None:
            metrics["effective_uart_bps"], _ = payload_transfer_uart_bps(
                transport,
                first_number(config.get("baud"), transport.get("configured_runner_baud"), transport.get("configured_baud")),
            )
        if metrics["uart_utilization"] is None:
            configured = first_number(config.get("baud"), transport.get("configured_runner_baud"), transport.get("configured_baud"))
            metrics["uart_utilization"] = (
                float(metrics["effective_uart_bps"]) / float(configured)
                if isinstance(metrics.get("effective_uart_bps"), (int, float))
                and isinstance(configured, (int, float))
                and configured > 0
                else stat_mean_value(transport.get("host_uart_utilization"))
            )
        faults = {
            key: int(transport.get(key) or 0)
            for key in SERIAL_ADAPTER_BENCHMARK_FAULTS
            if transport.get(key) is not None
        }
        fault_total = sum(int(value or 0) for value in faults.values())
        normalized.append(
            {
                "index": index,
                **{key: config.get(key) for key in dimension_keys},
                "metrics": metrics,
                "fault_counters": faults,
                "fault_total": fault_total,
                "result_files": list(point.get("result_files") or []),
                "tag_prefix": point.get("tag_prefix"),
                "status": "ok" if fault_total == 0 and metrics["effective_uart_bps"] is not None else "partial",
            }
        )
    candidates = [point for point in normalized if point.get("status") == "ok"]
    selected = min(
        candidates or normalized,
        key=lambda point: (
            stability_rank(point),
            int(point.get("fault_total") or 0),
            -float(point.get("metrics", {}).get("effective_uart_bps") or -1.0),
            float(point.get("metrics", {}).get("drain_latency_ms") or 0.0),
        ),
        default=None,
    )
    selected_config: dict[str, Any] = {}
    fault_counters: dict[str, int] = {}
    if selected:
        selected_config = {key: selected.get(key) for key in dimension_keys}
        for key, value in selected.get("metrics", {}).items():
            selected_config[key] = stats([float(value)]) if isinstance(value, (int, float)) else stats([])
        selected_config["selected_reason"] = (
            "most stable zero-fault adapter policy; throughput is a secondary tie-breaker"
            if candidates
            else "best available point; all measured points had missing metrics or faults"
        )
        fault_counters = dict(selected.get("fault_counters") or {})
    artifact = {
        "schema": "esp32-paper-serial-adapter-benchmark.v1",
        "status": "ok" if selected and selected.get("status") == "ok" and len(normalized) >= 2 else "partial",
        "device": device,
        "adapter_id": serial_adapter_id(device, cfg),
        "port": cfg.get("serial_port"),
        "baud": cfg.get("runner_baud"),
        "sweep_sha256": stable_json_sha256(normalized),
        "sweep_points": normalized,
        "selected_config": selected_config,
        "fault_counters": fault_counters,
        "result_path": rel(result_path) if result_path else None,
        "selection_policy": "choose the fastest zero-fault micro-sweep candidate, then certify it only if the bounded repeat-bearing study passes with that configuration",
        "wall_clock_policy": "run this fast sweep before the all-device publication matrix; reuse the selected candidate in full runs and persist study certification evidence",
    }
    if result_path is not None:
        result_path.parent.mkdir(parents=True, exist_ok=True)
        result_path.write_text(json.dumps(artifact, indent=2, sort_keys=True), encoding="utf-8")
        artifact["artifact"] = artifact_record(result_path)
    return artifact

def serial_adapter_certification_from_study(
    *,
    selected_tuning: dict[str, Any] | None,
    device: str,
    dataset: str,
    transport: str,
    models: list[str],
    requested_runs: int,
    io_limits: dict[str, Any] | None,
    run_record: dict[str, Any],
    result_bundle: dict[str, Any],
    repetition_summary: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if not isinstance(selected_tuning, dict):
        return None
    requested_models = [normalized_model_name(model) for model in models if str(model).strip()]
    metrics = [metric for metric in result_bundle.get("metrics", []) if isinstance(metric, dict)]
    blockers: list[str] = []
    if run_record.get("returncode") not in (0, None) or run_record.get("status") == "failed":
        blockers.append("study_command_failed")
    if result_bundle.get("discovery") != "tag_prefix":
        blockers.append("non_certifying_result_attribution")
    if not metrics:
        blockers.append("study_metrics_missing")
    if isinstance(repetition_summary, dict) and repetition_summary.get("status") not in {"ok", "dry_run"}:
        blockers.append("repetition_evidence_incomplete")

    raw_attestation: list[dict[str, Any]] = []
    if transport == "raw":
        for metric in metrics:
            configuration = metric.get("configuration") if isinstance(metric.get("configuration"), dict) else {}
            model = normalized_model_name(
                metric.get("model") or metric.get("model_name") or configuration.get("model")
            ) or "unknown"
            metric_blockers = raw_onchip_metric_blockers(metric)
            if metric_blockers:
                blockers.append(f"{model.lower()}_raw_onchip_attestation")
            metric_transport = metric.get("transport") if isinstance(metric.get("transport"), dict) else {}
            raw_attestation.append(
                {
                    "model": model,
                    "status": "ok" if not metric_blockers else "partial",
                    "blockers": metric_blockers,
                    "protocol_stats_source": metric_transport.get("protocol_stats_source"),
                }
            )

    per_model: list[dict[str, Any]] = []
    repetition_by_model = {
        str(item.get("model")): item
        for item in (repetition_summary or {}).get("per_model", [])
        if isinstance(item, dict)
    }
    for model in requested_models:
        rep = repetition_by_model.get(model, {})
        if rep:
            missing = int(rep.get("missing") or 0)
            failed = int(rep.get("failed") or 0)
            successful = int(rep.get("successful") or 0)
            if missing:
                blockers.append(f"{model.lower()}_missing_successful_runs")
            if failed:
                blockers.append(f"{model.lower()}_failed_runs")
            per_model.append(
                {
                    "model": model,
                    "requested": requested_runs,
                    "successful": successful,
                    "failed": failed,
                    "missing": missing,
                    "observed_run_indices": rep.get("observed_run_indices", []),
                    "missing_run_indices": rep.get("missing_run_indices", []),
                }
            )
            continue
        counts = {"successful": 0, "failed": 0, "total": 0}
        for metric in metrics:
            configuration = metric.get("configuration") if isinstance(metric.get("configuration"), dict) else {}
            if normalized_model_name(metric.get("model") or metric.get("model_name") or configuration.get("model")) != model:
                continue
            stats_node = metric.get("raw_statistics") if isinstance(metric.get("raw_statistics"), dict) else {}
            counts["successful"] += int(stats_node.get("successful_runs") or stats_node.get("runs_ok") or 0)
            counts["failed"] += int(stats_node.get("failed_runs") or 0)
            counts["total"] += int(stats_node.get("total_runs") or 0)
        missing = max(0, int(requested_runs) - counts["successful"])
        if missing:
            blockers.append(f"{model.lower()}_missing_successful_runs")
        if counts["failed"]:
            blockers.append(f"{model.lower()}_failed_runs")
        per_model.append({"model": model, "requested": requested_runs, "missing": missing, **counts})

    return {
        "schema": "esp32-paper-serial-adapter-study-certification.v1",
        "status": "ok" if requested_models and not blockers else "partial",
        "device": device,
        "dataset": dataset,
        "transport": transport,
        "models": requested_models,
        "requested_runs": requested_runs,
        "certified_study_io_limits": io_limits,
        "source": selected_tuning.get("source"),
        "benchmark_sha256": selected_tuning.get("benchmark_sha256"),
        "selected_config": selected_tuning.get("selected_config"),
        "args": selected_tuning.get("args"),
        "result_discovery": result_bundle.get("discovery"),
        "result_files": result_bundle.get("result_files", []),
        "per_model": per_model,
        "raw_onchip_attestation": raw_attestation,
        "blockers": sorted(set(blockers)),
        "policy": "adapter tuning is certifying only after the selected configuration passes the bounded repeat-bearing study workload with firmware-backed raw/on-chip attestation when raw transport is requested",
    }

def transport_efficiency_threshold_certificate(transport: dict[str, Any]) -> dict[str, Any]:
    """Certify transport efficiency against explicit publication thresholds."""
    thresholds = dict(TRANSPORT_EFFICIENCY_THRESHOLDS)
    uart_utilization = stat_mean_value(transport.get("uart_utilization"))
    payload_gap_ratio = stat_mean_value(transport.get("payload_bps_gap_ratio"))
    serial_fault_count = stat_mean_value(transport.get("serial_fault_count"))
    if serial_fault_count is None:
        faults = transport.get("uart_fault_metrics") if isinstance(transport.get("uart_fault_metrics"), dict) else {}
        serial_fault_count = sum(float(value or 0) for value in faults.values() if isinstance(value, (int, float)))
    backoff_timeout_count = sum(
        float(value or 0)
        for value in (
            stat_mean_value(transport.get("ack_timeout_count")),
            stat_mean_value(transport.get("sync_timeout_count")),
            stat_mean_value(transport.get("write_timeout_count")),
            stat_mean_value(transport.get("backoff_count")),
            stat_mean_value(transport.get("train_ack_timeout_count")),
            stat_mean_value(transport.get("test_ack_timeout_count")),
            stat_mean_value(transport.get("train_sync_timeout_count")),
            stat_mean_value(transport.get("test_sync_timeout_count")),
            stat_mean_value(transport.get("train_write_timeout_count")),
            stat_mean_value(transport.get("test_write_timeout_count")),
            stat_mean_value(transport.get("train_backoff_count")),
            stat_mean_value(transport.get("test_backoff_count")),
        )
        if isinstance(value, (int, float))
    )
    decoder_resync_bytes = stat_mean_value(transport.get("decoder_resync_bytes"))
    decoder_overflow_count = stat_mean_value(transport.get("decoder_overflow_count"))
    if decoder_overflow_count is None:
        decoder_overflow_count = stat_mean_value(transport.get("overflow_count"))
    sync_done_matched = stat_mean_value(transport.get("sync_done_matched"))
    sync_done_unmatched = stat_mean_value(transport.get("sync_done_unmatched"))

    blockers: list[str] = []
    if not isinstance(uart_utilization, (int, float)) or uart_utilization < thresholds["min_uart_utilization"]:
        blockers.append("uart_utilization_below_threshold")
    if not isinstance(payload_gap_ratio, (int, float)) or payload_gap_ratio > thresholds["max_payload_bps_gap_ratio"]:
        blockers.append("payload_bps_gap_ratio_above_threshold")
    if not isinstance(serial_fault_count, (int, float)) or serial_fault_count > thresholds["max_serial_fault_count"]:
        blockers.append("serial_fault_count_above_threshold")
    if backoff_timeout_count > thresholds["max_backoff_timeout_count"]:
        blockers.append("backoff_timeout_count_above_threshold")
    if isinstance(decoder_resync_bytes, (int, float)) and decoder_resync_bytes > thresholds["max_decoder_resync_bytes"]:
        blockers.append("decoder_resync_bytes_above_threshold")
    if isinstance(decoder_overflow_count, (int, float)) and decoder_overflow_count > thresholds["max_decoder_overflow_count"]:
        blockers.append("decoder_overflow_count_above_threshold")
    if not isinstance(sync_done_matched, (int, float)) or sync_done_matched < thresholds["required_sync_done_matched_min"]:
        blockers.append("sync_done_matched_below_threshold")
    if not zero_or_missing(sync_done_unmatched):
        blockers.append("sync_done_unmatched_above_threshold")

    return {
        "schema": "esp32-paper-transport-efficiency-thresholds.v1",
        "status": "ok" if not blockers else "partial",
        "thresholds": thresholds,
        "observed": {
            "uart_utilization": uart_utilization,
            "payload_bps_gap_ratio": payload_gap_ratio,
            "serial_fault_count": serial_fault_count,
            "backoff_timeout_count": backoff_timeout_count,
            "decoder_resync_bytes": decoder_resync_bytes,
            "decoder_overflow_count": decoder_overflow_count,
            "sync_done_matched": sync_done_matched,
            "sync_done_unmatched": sync_done_unmatched,
        },
        "blocking_reasons": sorted(set(blockers)),
    }

def resource_contract_certificate(memory: dict[str, Any], firmware: dict[str, Any] | None = None) -> dict[str, Any]:
    """Summarize RAM/flash resource pressure with explicit blocking evidence."""
    firmware = firmware if isinstance(firmware, dict) else {}
    model_memory = stat_mean_value(memory.get("model_memory_bytes"))
    free_heap = stat_mean_value(memory.get("free_heap"))
    max_alloc = stat_mean_value(memory.get("max_alloc"))
    fragmentation = stat_mean_value(memory.get("fragmentation"))
    peak_allocated = stat_mean_value(memory.get("peak_allocated"))
    stack_reserve = stat_mean_value(memory.get("stack_high_watermark"))
    train_alloc = stat_mean_value(memory.get("malloc_calls_during_training"))
    test_alloc = stat_mean_value(memory.get("malloc_calls_during_testing"))
    no_heap_raw = memory.get("no_heap_after_init")
    no_heap_after_init = (
        bool(no_heap_raw)
        if isinstance(no_heap_raw, bool)
        else (
            bool(train_alloc == 0 and test_alloc == 0)
            if isinstance(train_alloc, (int, float)) and isinstance(test_alloc, (int, float))
            else None
        )
    )
    firmware_size = stat_mean_value(firmware.get("size_bytes"))
    flash_budget = stat_mean_value(firmware.get("flash_budget_bytes"))
    flash_utilization = stat_mean_value(firmware.get("flash_utilization"))
    flash_spare = stat_mean_value(firmware.get("flash_spare_bytes"))
    heap_pressure = (
        float(peak_allocated) / (float(peak_allocated) + float(free_heap))
        if isinstance(peak_allocated, (int, float))
        and peak_allocated >= 0
        and isinstance(free_heap, (int, float))
        and free_heap > 0
        else None
    )
    max_alloc_to_free = (
        float(max_alloc) / float(free_heap)
        if isinstance(max_alloc, (int, float))
        and max_alloc >= 0
        and isinstance(free_heap, (int, float))
        and free_heap > 0
        else None
    )
    required = {
        "model_memory_bytes": model_memory,
        "free_heap_bytes": free_heap,
        "max_alloc_bytes": max_alloc,
        "fragmentation": fragmentation,
        "peak_allocated_bytes": peak_allocated,
        "stack_high_watermark_bytes": stack_reserve,
        "malloc_calls_during_training": train_alloc,
        "malloc_calls_during_testing": test_alloc,
        "no_heap_after_init": no_heap_after_init if no_heap_after_init else None,
        "firmware_size_bytes": firmware_size,
        "firmware_flash_budget_bytes": flash_budget,
        "firmware_flash_utilization": flash_utilization,
        "firmware_flash_spare_bytes": flash_spare,
    }
    blocking = sorted(key for key, value in required.items() if value is None)
    pressure_candidates = {
        "heap_pressure": heap_pressure,
        "fragmentation": fragmentation,
        "flash_utilization": flash_utilization,
        "max_alloc_to_free_heap": max_alloc_to_free,
    }
    limiting_resource = "unmeasured"
    measured_candidates = {
        key: float(value)
        for key, value in pressure_candidates.items()
        if isinstance(value, (int, float))
    }
    if measured_candidates:
        limiting_resource = max(measured_candidates, key=measured_candidates.get)
    status = "ok" if not blocking else "partial" if len(blocking) < len(required) else "missing"
    return {
        "status": status,
        "schema": "esp32-paper-resource-contract.v1",
        "blocking_fields": blocking,
        "model_memory_bytes": model_memory,
        "free_heap_bytes": free_heap,
        "max_alloc_bytes": max_alloc,
        "fragmentation": fragmentation,
        "peak_allocated_bytes": peak_allocated,
        "stack_high_watermark_bytes": stack_reserve,
        "malloc_calls_during_training": train_alloc,
        "malloc_calls_during_testing": test_alloc,
        "no_heap_after_init": no_heap_after_init,
        "heap_pressure_ratio": heap_pressure,
        "max_alloc_to_free_heap_ratio": max_alloc_to_free,
        "firmware_size_bytes": firmware_size,
        "firmware_flash_budget_bytes": flash_budget,
        "firmware_flash_spare_bytes": flash_spare,
        "firmware_flash_utilization": flash_utilization,
        "limiting_resource": limiting_resource,
        **resource_efficiency_contract_evidence(),
    }

def extract_result_metrics(path: Path) -> dict[str, Any]:
    data = load_json(path)
    runs = data.get("runs", [])
    ok_runs = [r for r in runs if not r.get("summary", {}).get("failed", False)]
    summaries = [r.get("summary", {}) for r in ok_runs]
    observed_run_indices = [
        int(r.get("run_number"))
        for r in ok_runs
        if isinstance(r.get("run_number"), int)
    ]
    configuration = data.get("configuration", {}) if isinstance(data.get("configuration"), dict) else {}
    metadata = data.get("metadata", {}) if isinstance(data.get("metadata"), dict) else {}
    base_shuffle_seed = first_number(
        configuration.get("shuffle_seed"),
        data.get("shuffle_seed"),
        metadata.get("shuffle_seed"),
    )
    no_run_shuffle = bool(configuration.get("no_run_shuffle") or data.get("no_run_shuffle"))
    provenance = data.get("provenance", {}) if isinstance(data.get("provenance"), dict) else {}
    dataset_sha256 = data.get("dataset_sha256") or provenance.get("dataset_sha256")
    split_sha256 = data.get("split_sha256") or provenance.get("split_sha256")
    run_lineage: list[dict[str, Any]] = []
    # `summary` is consumed below (memory/no-heap fields) as the representative ok-run
    # summary. Initialize it so a result file with no ok runs (e.g. a fully failed
    # cell) does not raise UnboundLocalError; with no ok runs the memory fields fall
    # back to None, which is the honest answer for an uncertified row.
    summary: dict[str, Any] = {}
    for run in ok_runs:
        run_number = run.get("run_number")
        if not isinstance(run_number, int):
            continue
        summary = run.get("summary", {}) if isinstance(run.get("summary"), dict) else {}
        explicit_seed = first_number(run.get("run_seed"), summary.get("run_seed"))
        inferred_seed = (
            int(base_shuffle_seed) if no_run_shuffle else int(base_shuffle_seed) + int(run_number)
        ) if isinstance(base_shuffle_seed, (int, float)) else None
        run_lineage.append(
            {
                "run_index": run_number,
                "local_run_number": run.get("local_run_number"),
                "run_index_start": run.get("run_index_start") or configuration.get("run_index_start"),
                "shuffle_seed": first_number(run.get("shuffle_seed"), summary.get("shuffle_seed"), base_shuffle_seed),
                "run_seed": explicit_seed if explicit_seed is not None else inferred_seed,
                "run_seed_source": "artifact" if explicit_seed is not None else "derived_shuffle_seed_plus_run_index" if inferred_seed is not None else None,
                "no_run_shuffle": no_run_shuffle,
                "dataset_sha256": run.get("dataset_sha256") or summary.get("dataset_sha256") or dataset_sha256,
                "split_sha256": run.get("split_sha256") or summary.get("split_sha256") or split_sha256,
            }
        )

    final_train = numbers([s.get("final_train_accuracy") for s in summaries])
    final_test = numbers([s.get("final_test_accuracy") for s in summaries])
    best = numbers([s.get("best_accuracy") for s in summaries])
    throughput = numbers([s.get("avg_throughput_sps") for s in summaries])
    duration = numbers([s.get("total_duration_sec") for s in summaries])
    train_throughput = numbers([s.get("train_throughput_sps") for s in summaries])
    test_throughput = numbers([s.get("test_throughput_sps") for s in summaries])
    train_duration = numbers([s.get("train_duration_sec") or s.get("training_time_s") for s in summaries])
    test_duration = numbers([s.get("test_duration_sec") or s.get("testing_time_s") for s in summaries])
    train_latency = numbers([s.get("train_latency_ms") for s in summaries])
    test_latency = numbers([s.get("test_latency_ms") for s in summaries])
    train_latency_p95 = numbers([s.get("train_latency_p95_ms") for s in summaries])
    test_latency_p95 = numbers([s.get("test_latency_p95_ms") for s in summaries])
    train_latency_p99 = numbers([s.get("train_latency_p99_ms") for s in summaries])
    test_latency_p99 = numbers([s.get("test_latency_p99_ms") for s in summaries])
    train_latency_jitter = numbers([s.get("train_latency_jitter_ms") for s in summaries])
    test_latency_jitter = numbers([s.get("test_latency_jitter_ms") for s in summaries])
    train_cycles_per_sample = numbers([s.get("train_cycles_per_sample") for s in summaries])
    test_cycles_per_sample = numbers([s.get("test_cycles_per_sample") for s in summaries])
    latency_p95 = numbers(
        [
            s.get("latency_p95_ms")
            or s.get("inference_latency_p95_ms")
            or s.get("test_latency_p95_ms")
            for s in summaries
        ]
    )
    latency_p99 = numbers(
        [
            s.get("latency_p99_ms")
            or s.get("inference_latency_p99_ms")
            or s.get("test_latency_p99_ms")
            for s in summaries
        ]
    )
    latency_jitter = numbers(
        [
            s.get("latency_jitter_ms")
            or s.get("inference_latency_jitter_ms")
            or s.get("test_latency_jitter_ms")
            for s in summaries
        ]
    )
    if not latency_p95:
        latency_p95 = [v / 1000.0 for v in numbers([s.get("inference_latency_us_p95") for s in summaries])]
    if not latency_p99:
        latency_p99 = [v / 1000.0 for v in numbers([s.get("inference_latency_us_p99") for s in summaries])]
    if not latency_jitter:
        latency_jitter = [v / 1000.0 for v in numbers([s.get("latency_jitter_us") for s in summaries])]
    latency_tail_source = "firmware"
    train_energy = numbers([s.get("train_energy_uj_per_sample") for s in summaries])
    test_energy = numbers([s.get("test_energy_uj_per_sample") for s in summaries])
    train_power = numbers([s.get("train_power_mean_w") for s in summaries])
    test_power = numbers([s.get("test_power_mean_w") for s in summaries])
    train_power_p95 = numbers([s.get("train_power_p95_w") for s in summaries])
    test_power_p95 = numbers([s.get("test_power_p95_w") for s in summaries])
    train_power_p99 = numbers([s.get("train_power_p99_w") for s in summaries])
    test_power_p99 = numbers([s.get("test_power_p99_w") for s in summaries])
    train_power_max = numbers([s.get("train_power_max_w") for s in summaries])
    test_power_max = numbers([s.get("test_power_max_w") for s in summaries])
    train_current = numbers([s.get("train_current_mean_a") for s in summaries])
    test_current = numbers([s.get("test_current_mean_a") for s in summaries])
    train_current_p95 = numbers([s.get("train_current_p95_a") for s in summaries])
    test_current_p95 = numbers([s.get("test_current_p95_a") for s in summaries])
    train_current_p99 = numbers([s.get("train_current_p99_a") for s in summaries])
    test_current_p99 = numbers([s.get("test_current_p99_a") for s in summaries])
    train_current_max = numbers([s.get("train_current_max_a") for s in summaries])
    test_current_max = numbers([s.get("test_current_max_a") for s in summaries])
    train_voltage = numbers([s.get("train_voltage_mean_v") for s in summaries])
    test_voltage = numbers([s.get("test_voltage_mean_v") for s in summaries])
    phase_voltage = train_voltage + test_voltage
    inferred_rail_mV = statistics.mean(phase_voltage) * 1000.0 if phase_voltage else None
    bytes_sent = numbers([s.get("total_bytes_sent") for s in summaries])
    samples_sent = numbers([s.get("total_samples_sent") for s in summaries])
    train_host_tx_bytes = numbers([s.get("train_host_tx_bytes") for s in summaries])
    test_host_tx_bytes = numbers([s.get("test_host_tx_bytes") for s in summaries])
    train_host_uart_bps = numbers([s.get("train_host_uart_bps") for s in summaries])
    test_host_uart_bps = numbers([s.get("test_host_uart_bps") for s in summaries])
    train_ack_timeout = numbers([s.get("train_ack_timeout_count") for s in summaries])
    test_ack_timeout = numbers([s.get("test_ack_timeout_count") for s in summaries])
    train_backoff = numbers([s.get("train_backoff_count") for s in summaries])
    test_backoff = numbers([s.get("test_backoff_count") for s in summaries])
    train_sync_timeout = numbers([s.get("train_sync_timeout_count") for s in summaries])
    test_sync_timeout = numbers([s.get("test_sync_timeout_count") for s in summaries])
    train_write_timeout = numbers([s.get("train_write_timeout_count") for s in summaries])
    test_write_timeout = numbers([s.get("test_write_timeout_count") for s in summaries])
    wire_bps = []
    for summary in summaries:
        b = summary.get("total_bytes_sent")
        d = summary.get("total_duration_sec")
        if isinstance(b, (int, float)) and isinstance(d, (int, float)) and d > 0:
            # UART 8N1 uses 10 line bits for each byte carried over the serial link.
            wire_bps.append(float(b) * 10.0 / float(d))
    latency = []
    for s in summaries:
        lat = s.get("avg_latency_ms")
        thr = s.get("avg_throughput_sps")
        if isinstance(lat, (int, float)) and float(lat) > 0:
            latency.append(float(lat))
        elif isinstance(thr, (int, float)) and float(thr) > 0:
            latency.append(1000.0 / float(thr))
    if not latency_p95 and test_latency:
        p95 = percentile(test_latency, 95.0)
        latency_p95 = [p95] if p95 is not None else []
        latency_tail_source = "repeat_test_latency"
    if not latency_p99 and test_latency:
        p99 = percentile(test_latency, 99.0)
        latency_p99 = [p99] if p99 is not None else []
        latency_tail_source = "repeat_test_latency"
    if not latency_jitter:
        jitter_values = test_latency or latency
        if len(jitter_values) > 1:
            latency_jitter = [statistics.stdev(jitter_values)]
            latency_tail_source = "repeat_test_latency"

    raw_stats = data.get("statistics", {})
    raw_stats = raw_stats if isinstance(raw_stats, dict) else {}
    comprehensive = data.get("comprehensive_analysis") if isinstance(data.get("comprehensive_analysis"), dict) else {}
    perf = comprehensive.get("performance_benchmarks", {}) if isinstance(comprehensive, dict) else {}
    mem = comprehensive.get("memory_efficiency", {}) if isinstance(comprehensive, dict) else {}
    proto = comprehensive.get("protocol_statistics", {}) if isinstance(comprehensive, dict) else {}
    perf = perf if isinstance(perf, dict) else {}
    mem = mem if isinstance(mem, dict) else {}
    proto = proto if isinstance(proto, dict) else {}
    serial_adapter_benchmark = None
    for candidate in (
        proto.get("serial_adapter_benchmark"),
        comprehensive.get("serial_adapter_benchmark") if isinstance(comprehensive, dict) else None,
        data.get("serial_adapter_benchmark"),
    ):
        if isinstance(candidate, dict):
            serial_adapter_benchmark = candidate
            break
    if not isinstance(serial_adapter_benchmark, dict):
        serial_adapter_benchmark = None
    if not train_cycles_per_sample:
        train_cycles_per_sample = numbers([perf.get("train_cycles_per_sample")])
    if not test_cycles_per_sample:
        test_cycles_per_sample = numbers([perf.get("test_cycles_per_sample")])
    proto_source = (
        proto.get("source")
        or comprehensive.get("protocol_stats_source")
        or ("firmware_v6" if isinstance(proto.get("stats_version"), (int, float)) and proto.get("stats_version") >= 6 else None)
        or ("firmware_v5" if isinstance(proto.get("stats_version"), (int, float)) and proto.get("stats_version") >= 5 else None)
        or ("firmware_v4" if isinstance(proto.get("stats_version"), (int, float)) and proto.get("stats_version") >= 4 else None)
        or ("firmware_v3" if isinstance(proto.get("stats_version"), (int, float)) and proto.get("stats_version") >= 3 else None)
        or ("firmware_v2" if isinstance(proto.get("stats_version"), (int, float)) and proto.get("stats_version") >= 2 else None)
        or ("firmware_legacy" if proto.get("frames_received") is not None else None)
        or ("host_only" if proto.get("host_tx_bytes") is not None or proto.get("host_write_calls") is not None else None)
        or "missing"
    )
    uart_driver_fault_count = proto.get("uart_driver_fault_count")
    if uart_driver_fault_count is None:
        uart_fault_values = [
            proto.get("uart_rx_fifo_overflow_count"),
            proto.get("uart_rx_buffer_full_count"),
            proto.get("uart_rx_break_count"),
            proto.get("uart_parity_error_count"),
            proto.get("uart_frame_error_count"),
        ]
        if any(value is not None for value in uart_fault_values):
            uart_driver_fault_count = sum(int(value or 0) for value in uart_fault_values)
    uart_fault_metrics = {
        key: (uart_driver_fault_count if key == "uart_driver_fault_count" else proto.get(key))
        for key in UART_FAULT_COUNTERS
        if key == "uart_driver_fault_count" or proto.get(key) is not None
    }
    host_write_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("host_write_latency_ms", "host_write_ms", "serial_write_latency_ms"),
        ("host_write_latency_ms", "host_write_ms", "serial_write_latency_ms"),
    )
    host_read_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("host_read_latency_ms", "host_read_ms", "serial_read_latency_ms"),
        ("host_read_latency_ms", "host_read_ms", "serial_read_latency_ms"),
    )
    train_host_write_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("train_host_write_latency_ms", "train_host_write_ms", "train_serial_write_latency_ms"),
        ("train_host_write_latency_ms", "train_host_write_ms"),
    )
    test_host_write_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("test_host_write_latency_ms", "test_host_write_ms", "test_serial_write_latency_ms"),
        ("test_host_write_latency_ms", "test_host_write_ms"),
    )
    train_host_read_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("train_host_read_latency_ms", "train_host_read_ms", "train_serial_read_latency_ms"),
        ("train_host_read_latency_ms", "train_host_read_ms"),
    )
    test_host_read_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("test_host_read_latency_ms", "test_host_read_ms", "test_serial_read_latency_ms"),
        ("test_host_read_latency_ms", "test_host_read_ms"),
    )
    ack_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("ack_latency_ms", "ack_roundtrip_ms", "ack_elapsed_ms"),
        ("ack_latency_ms", "ack_roundtrip_ms", "ack_elapsed_ms"),
    )
    done_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("done_latency_ms", "done_wait_ms", "done_elapsed_ms", "sync_done_latency_ms"),
        ("done_latency_ms", "done_wait_ms", "done_elapsed_ms", "sync_done_latency_ms"),
    )
    ack_to_done_latency = summary_or_proto_stats(
        summaries,
        proto,
        ("ack_to_done_ms", "ack_done_ms", "ack_to_done_latency_ms"),
        ("ack_to_done_ms", "ack_done_ms", "ack_to_done_latency_ms"),
    )
    contention_events = sum(
        int(value or 0)
        for value in [
            proto.get("queue_full_count"),
            proto.get("ack_timeout_count"),
            proto.get("sync_timeout_count"),
            proto.get("write_timeout_count"),
            proto.get("backoff_count"),
            max(train_ack_timeout) if train_ack_timeout else None,
            max(test_ack_timeout) if test_ack_timeout else None,
            max(train_sync_timeout) if train_sync_timeout else None,
            max(test_sync_timeout) if test_sync_timeout else None,
            max(train_write_timeout) if train_write_timeout else None,
            max(test_write_timeout) if test_write_timeout else None,
            max(train_backoff) if train_backoff else None,
            max(test_backoff) if test_backoff else None,
        ]
        if isinstance(value, (int, float))
    )
    serial_fault_count = sum(float(value or 0) for value in uart_fault_metrics.values() if isinstance(value, (int, float)))
    metadata = data.get("metadata", {}) if isinstance(data.get("metadata"), dict) else {}
    configured_runner_baud = first_number(metadata.get("baud"), proto.get("configured_baud"))
    uart_bits_per_byte = int(
        (
            transport_abi_manifest()
            .get("optimization_contract", {})
            .get("throughput_formula", {})
            .get("uart_bits_per_byte")
        )
        or UART_BITS_PER_BYTE
    )
    uart_theoretical_bps = configured_runner_baud
    effective_uart_bps, effective_uart_bps_source = payload_transfer_uart_bps(
        proto,
        configured_runner_baud,
        statistics.mean(wire_bps) if wire_bps else None,
    )
    throughput_physics_invalid = (
        isinstance(effective_uart_bps, (int, float))
        and isinstance(uart_theoretical_bps, (int, float))
        and uart_theoretical_bps > 0
        and float(effective_uart_bps) > float(uart_theoretical_bps) * 1.001
    )
    uart_limit_measured = (
        not throughput_physics_invalid
        and isinstance(effective_uart_bps, (int, float))
        and isinstance(uart_theoretical_bps, (int, float))
        and uart_theoretical_bps > 0
    )
    uart_utilization = (
        float(effective_uart_bps) / float(uart_theoretical_bps)
        if uart_limit_measured
        else None if throughput_physics_invalid else proto.get("host_uart_utilization")
    )
    uart_gap_bps = (
        float(uart_theoretical_bps) - float(effective_uart_bps)
        if uart_limit_measured
        else None
    )
    uart_gap_ratio = (
        max(0.0, 1.0 - float(uart_utilization))
        if isinstance(uart_utilization, (int, float))
        else None
    )
    wire_bytes_for_efficiency = first_number(
        proto.get("host_tx_bytes"),
        proto.get("firmware_rx_bytes"),
        proto.get("firmware_uart_bytes_read"),
        max(bytes_sent) if bytes_sent else None,
    )
    frames_for_efficiency = first_number(proto.get("frames_valid"), proto.get("frames_received"))
    protocol_efficiency = transport_payload_efficiency(wire_bytes_for_efficiency, frames_for_efficiency)
    payload_efficiency = protocol_efficiency.get("protocol_payload_efficiency")
    effective_payload_bps = (
        (float(effective_uart_bps) / float(uart_bits_per_byte)) * float(payload_efficiency)
        if not throughput_physics_invalid
        and isinstance(effective_uart_bps, (int, float))
        and isinstance(payload_efficiency, (int, float))
        and uart_bits_per_byte > 0
        else None
    )
    theoretical_payload_bps = (
        (float(uart_theoretical_bps) / float(uart_bits_per_byte)) * float(payload_efficiency)
        if isinstance(uart_theoretical_bps, (int, float)) and isinstance(payload_efficiency, (int, float))
        and uart_bits_per_byte > 0
        else None
    )
    payload_bps_gap = (
        float(theoretical_payload_bps) - float(effective_payload_bps)
        if isinstance(theoretical_payload_bps, (int, float)) and isinstance(effective_payload_bps, (int, float))
        else None
    )
    payload_bps_gap_ratio = (
        max(0.0, 1.0 - (float(effective_payload_bps) / float(theoretical_payload_bps)))
        if isinstance(theoretical_payload_bps, (int, float))
        and theoretical_payload_bps > 0
        and isinstance(effective_payload_bps, (int, float))
        else None
    )
    service_frame_budget = transport_runtime_bound_value("transport_service_frame_budget")
    sync_resend_interval_ms = transport_runtime_bound_value("sync_silence_resend_interval_ms")
    sync_incomplete_backoff_ms = transport_runtime_bound_value("sync_incomplete_backoff_ms")
    theoretical_limit_evidence = transport_theoretical_limit_evidence()
    copy_budget_evidence = transport_copy_budget_evidence()
    python_copy_budget = {
        "schema": "python_runner_transport_copy_budget.v1",
        "status": proto.get("copy_budget_status"),
        "source": proto.get("copy_budget_source"),
        "policy": proto.get("copy_budget_policy"),
        "frame_copy_bytes": proto.get("python_frame_copy_bytes"),
        "frame_copy_count": proto.get("python_frame_copy_count"),
        "borrowed_payload_frames": proto.get("python_borrowed_payload_frames"),
        "coalesced_write_bytes": proto.get("python_coalesced_write_bytes"),
        "coalesced_write_count": proto.get("python_coalesced_write_count"),
        "command_copy_bytes": proto.get("python_command_copy_bytes"),
        "command_copy_count": proto.get("python_command_copy_count"),
        "writev_available": proto.get("python_writev_available"),
        "writev_limiting_factor": proto.get("python_writev_limiting_factor"),
    }
    if all(value is None for key, value in python_copy_budget.items() if key not in {"schema"}):
        python_copy_budget = None
    optimality_evidence = transport_optimality_certificate(
        {
            "theoretical_payload_bps": theoretical_payload_bps,
            "effective_payload_bps": effective_payload_bps,
            "payload_bps_gap": payload_bps_gap,
            "payload_bps_gap_ratio": payload_bps_gap_ratio,
            "theoretical_uart_bps": uart_theoretical_bps,
            "effective_uart_bps": effective_uart_bps,
            "uart_gap_ratio": uart_gap_ratio,
            "protocol_payload_efficiency": payload_efficiency,
            "throughput_physics_status": "invalid" if throughput_physics_invalid else None,
        }
    )
    threshold_evidence = transport_efficiency_threshold_certificate(
        {
            "uart_utilization": uart_utilization,
            "payload_bps_gap_ratio": payload_bps_gap_ratio,
            "serial_fault_count": serial_fault_count,
            "uart_fault_metrics": uart_fault_metrics,
            "ack_timeout_count": proto.get("ack_timeout_count"),
            "sync_timeout_count": proto.get("sync_timeout_count"),
            "write_timeout_count": proto.get("write_timeout_count"),
            "backoff_count": proto.get("backoff_count"),
            "train_ack_timeout_count": max(train_ack_timeout) if train_ack_timeout else None,
            "test_ack_timeout_count": max(test_ack_timeout) if test_ack_timeout else None,
            "train_sync_timeout_count": max(train_sync_timeout) if train_sync_timeout else None,
            "test_sync_timeout_count": max(test_sync_timeout) if test_sync_timeout else None,
            "train_write_timeout_count": max(train_write_timeout) if train_write_timeout else None,
            "test_write_timeout_count": max(test_write_timeout) if test_write_timeout else None,
            "train_backoff_count": max(train_backoff) if train_backoff else None,
            "test_backoff_count": max(test_backoff) if test_backoff else None,
            "decoder_resync_bytes": proto.get("decoder_resync_bytes"),
            "decoder_overflow_count": proto.get("decoder_overflow_count"),
            "overflow_count": proto.get("overflow_count"),
            "sync_done_matched": proto.get("sync_done_matched"),
            "sync_done_unmatched": proto.get("sync_done_unmatched"),
        }
    )

    def stat_mean(key: str) -> Any:
        summary_values = numbers([s.get(key) for s in summaries])
        if summary_values:
            return statistics.mean(summary_values)
        node = raw_stats.get(key)
        if isinstance(node, dict):
            value = node.get("mean")
            if value is not None:
                return value
        elif node is not None:
            return node
        return perf.get(key)

    def stat_mean_any(*keys: str) -> Any:
        for key in keys:
            value = stat_mean(key)
            if value is not None:
                return value
        return None

    def first_present(*items: Any) -> Any:
        for item in items:
            if item is not None:
                return item
        return None

    preprocessing_cache = data.get("preprocessing_cache")
    if isinstance(preprocessing_cache, dict):
        cache_events = [
            event for event in preprocessing_cache.get("events", [])
            if isinstance(event, dict)
        ]
        cache_status_counts: dict[str, int] = {}
        for event in cache_events:
            status = str(event.get("status") or "unknown")
            cache_status_counts[status] = cache_status_counts.get(status, 0) + 1
        preprocessing_cache_evidence = {
            "schema": preprocessing_cache.get("schema") or "esp32-paper-preprocess-cache.v1",
            "enabled": bool(preprocessing_cache.get("enabled")),
            "directory": preprocessing_cache.get("directory"),
            "event_count": len(cache_events),
            "status_counts": cache_status_counts,
            "events": cache_events,
        }
    else:
        preprocessing_cache_evidence = None

    summary_confusion = [s.get("confusion_matrix") for s in summaries if s.get("confusion_matrix") is not None]
    confusion_matrix = first_present(
        summary_confusion[0] if summary_confusion else None,
        data.get("confusion_matrix"),
        comprehensive.get("confusion_matrix") if isinstance(comprehensive, dict) else None,
        perf.get("confusion_matrix"),
        raw_stats.get("confusion_matrix"),
    )

    return {
        "file": rel(path),
        "artifact": artifact_record(path),
        "metadata": data.get("metadata", {}),
        "configuration": data.get("configuration", {}),
        "preprocessing_cache": preprocessing_cache_evidence,
        "runs": {"total": len(runs), "successful": len(ok_runs), "failed": len(runs) - len(ok_runs)},
        "run_indices": {
            "observed": sorted(observed_run_indices),
            "min": min(observed_run_indices) if observed_run_indices else None,
            "max": max(observed_run_indices) if observed_run_indices else None,
        },
        "run_lineage": run_lineage,
        "accuracy": {
            "best": stats(best),
            "final_train": stats(final_train),
            "final_test": stats(final_test),
            "generalization_gap_mean": (
                statistics.mean(final_train) - statistics.mean(final_test)
                if final_train and final_test
                else None
            ),
            "precision": stat_mean("precision"),
            "recall": stat_mean("recall"),
            "f1_score": stat_mean("f1_score"),
            "balanced_accuracy": stat_mean_any("balanced_accuracy", "balanced_acc"),
            "confusion_matrix": confusion_matrix,
            "false_positive_rate": stat_mean_any("false_positive_rate", "fpr"),
            "false_negative_rate": stat_mean_any("false_negative_rate", "fnr"),
            "specificity": stat_mean_any("specificity", "true_negative_rate", "tnr"),
            "mcc": stat_mean_any("mcc", "matthews_corrcoef"),
        },
        "timing": {
            "duration_s": stats(duration),
            "train_duration_s": stats(train_duration),
            "test_duration_s": stats(test_duration),
            "throughput_samples_s": stats(throughput),
            "latency_ms": stats(latency),
            "train_throughput_samples_s": stats(train_throughput),
            "test_throughput_samples_s": stats(test_throughput),
            "train_latency_ms": stats(train_latency),
            "test_latency_ms": stats(test_latency),
            "train_latency_p95_ms": stats(train_latency_p95),
            "test_latency_p95_ms": stats(test_latency_p95),
            "train_latency_p99_ms": stats(train_latency_p99),
            "test_latency_p99_ms": stats(test_latency_p99),
            "train_latency_jitter_ms": stats(train_latency_jitter),
            "test_latency_jitter_ms": stats(test_latency_jitter),
            "latency_p95_ms": stats(latency_p95),
            "latency_p99_ms": stats(latency_p99),
            "latency_jitter_ms": stats(latency_jitter),
            "train_cycles_per_sample": stats(train_cycles_per_sample),
            "test_cycles_per_sample": stats(test_cycles_per_sample),
            "latency_tail_source": latency_tail_source if latency_p95 or latency_p99 or latency_jitter else None,
        },
        "transport": {
            "protocol_stats_source": proto_source,
            "firmware_stats_present": str(proto_source).startswith("firmware_"),
            "samples_sent": max(samples_sent) if samples_sent else None,
            "bytes_sent": max(bytes_sent) if bytes_sent else None,
            "bytes_per_sample": (max(bytes_sent) / max(samples_sent)) if bytes_sent and samples_sent and max(samples_sent) else None,
            "frames_received": proto.get("frames_received"),
            "frames_valid": proto.get("frames_valid"),
            "rejected_size": proto.get("rejected_size"),
            "rejected_checksum": proto.get("rejected_checksum"),
            "rejected_format": proto.get("rejected_format"),
            "rejection_rate": proto.get("rejection_rate"),
            "stats_version": proto.get("stats_version"),
            "sequence_gaps": proto.get("sequence_gaps"),
            "duplicate_sequences": proto.get("duplicate_sequences"),
            "out_of_order_sequences": proto.get("out_of_order_sequences"),
            "ack_count": proto.get("ack_count") or proto.get("ack_frames"),
            "queue_high_watermark": proto.get("queue_high_watermark"),
            "queue_capacity": proto.get("queue_capacity"),
            "firmware_rx_bytes": proto.get("firmware_rx_bytes"),
            "firmware_rx_elapsed_ms": proto.get("firmware_rx_elapsed_ms"),
            "firmware_uart_bps": proto.get("firmware_uart_bps"),
            "last_rx_seq": proto.get("last_rx_seq"),
            "expected_seq": proto.get("expected_seq"),
            "bad_type_count": proto.get("bad_type_count"),
            "incomplete_count": proto.get("incomplete_count"),
            "overflow_count": proto.get("overflow_count"),
            "queue_full_count": proto.get("queue_full_count"),
            "batch_frame_count": proto.get("batch_frame_count"),
            "batch_record_count": proto.get("batch_record_count"),
            "uart_rx_fifo_overflow_count": proto.get("uart_rx_fifo_overflow_count"),
            "uart_rx_buffer_full_count": proto.get("uart_rx_buffer_full_count"),
            "uart_rx_break_count": proto.get("uart_rx_break_count"),
            "uart_parity_error_count": proto.get("uart_parity_error_count"),
            "uart_frame_error_count": proto.get("uart_frame_error_count"),
            "uart_pattern_detect_count": proto.get("uart_pattern_detect_count"),
            "uart_driver_fault_count": uart_driver_fault_count,
            "uart_fault_metrics": uart_fault_metrics,
            "firmware_uart_bytes_read": proto.get("firmware_uart_bytes_read"),
            "firmware_uart_bytes_written": proto.get("firmware_uart_bytes_written"),
            "command_frame_count": proto.get("command_frame_count"),
            "command_wire_bytes": proto.get("command_wire_bytes"),
            "sync_frame_count": proto.get("sync_frame_count"),
            "sync_wire_bytes": proto.get("sync_wire_bytes"),
            "data_frame_count": proto.get("data_frame_count"),
            "data_wire_bytes": proto.get("data_wire_bytes"),
            "stats_frame_count": proto.get("stats_frame_count"),
            "stats_wire_bytes": proto.get("stats_wire_bytes"),
            "telemetry_frame_count": proto.get("telemetry_frame_count"),
            "telemetry_wire_bytes": proto.get("telemetry_wire_bytes"),
            "raw_protocol_statistics": proto,
            "serial_adapter_benchmark": serial_adapter_benchmark,
            "python_copy_budget": python_copy_budget,
            "python_frame_copy_bytes": proto.get("python_frame_copy_bytes"),
            "python_frame_copy_count": proto.get("python_frame_copy_count"),
            "python_borrowed_payload_frames": proto.get("python_borrowed_payload_frames"),
            "python_coalesced_write_bytes": proto.get("python_coalesced_write_bytes"),
            "python_coalesced_write_count": proto.get("python_coalesced_write_count"),
            "python_command_copy_bytes": proto.get("python_command_copy_bytes"),
            "python_command_copy_count": proto.get("python_command_copy_count"),
            "python_writev_available": proto.get("python_writev_available"),
            "python_writev_limiting_factor": proto.get("python_writev_limiting_factor"),
            "firmware_config_count": proto.get("firmware_config_count"),
            "firmware_input_real": proto.get("firmware_input_real"),
            "firmware_preproc_id": proto.get("firmware_preproc_id"),
            "firmware_preproc": proto.get("firmware_preproc"),
            "firmware_preproc_param0": proto.get("firmware_preproc_param0"),
            "firmware_model_id": proto.get("firmware_model_id"),
            "firmware_model": proto.get("firmware_model"),
            "configured_runner_baud": configured_runner_baud,
            "theoretical_uart_bps": uart_theoretical_bps,
            "uart_bits_per_byte": uart_bits_per_byte,
            "theoretical_limit_source": "configured_runner_baud" if configured_runner_baud else None,
            **theoretical_limit_evidence,
            "host_tx_bytes": wire_bytes_for_efficiency,
            "host_write_elapsed_s": proto.get("host_write_elapsed_s"),
            "host_write_calls": proto.get("host_write_calls"),
            "host_uart_utilization": uart_utilization,
            "uart_utilization": uart_utilization,
            "uart_gap_bps": uart_gap_bps,
            "uart_gap_ratio": uart_gap_ratio,
            "protocol_overhead_bytes_per_frame": protocol_efficiency.get("protocol_overhead_bytes_per_frame"),
            "protocol_overhead_bytes": protocol_efficiency.get("protocol_overhead_bytes"),
            "protocol_payload_bytes": protocol_efficiency.get("protocol_payload_bytes"),
            "protocol_payload_efficiency": payload_efficiency,
            "protocol_payload_efficiency_source": (
                "observed_wire_bytes_minus_abi_frame_overhead"
                if protocol_efficiency
                else None
            ),
            "effective_payload_bps": effective_payload_bps,
            "theoretical_payload_bps": theoretical_payload_bps,
            "payload_bps_gap": payload_bps_gap,
            "payload_bps_gap_ratio": payload_bps_gap_ratio,
            "transport_optimality": optimality_evidence,
            "efficiency_thresholds": threshold_evidence,
            "host_write_latency_ms": host_write_latency,
            "host_read_latency_ms": host_read_latency,
            "train_host_write_latency_ms": train_host_write_latency,
            "test_host_write_latency_ms": test_host_write_latency,
            "train_host_read_latency_ms": train_host_read_latency,
            "test_host_read_latency_ms": test_host_read_latency,
            "ack_latency_ms": ack_latency,
            "done_latency_ms": done_latency,
            "ack_to_done_latency_ms": ack_to_done_latency,
            "train_host_tx_bytes": max(train_host_tx_bytes) if train_host_tx_bytes else None,
            "test_host_tx_bytes": max(test_host_tx_bytes) if test_host_tx_bytes else None,
            "train_host_uart_bps": statistics.mean(train_host_uart_bps) if train_host_uart_bps else None,
            "test_host_uart_bps": statistics.mean(test_host_uart_bps) if test_host_uart_bps else None,
            "train_ack_timeout_count": max(train_ack_timeout) if train_ack_timeout else None,
            "test_ack_timeout_count": max(test_ack_timeout) if test_ack_timeout else None,
            "train_backoff_count": max(train_backoff) if train_backoff else None,
            "test_backoff_count": max(test_backoff) if test_backoff else None,
            "train_sync_timeout_count": max(train_sync_timeout) if train_sync_timeout else None,
            "test_sync_timeout_count": max(test_sync_timeout) if test_sync_timeout else None,
            "train_write_timeout_count": max(train_write_timeout) if train_write_timeout else None,
            "test_write_timeout_count": max(test_write_timeout) if test_write_timeout else None,
            "done_count": proto.get("done_count") or proto.get("done_frames"),
            "error_count": proto.get("error_count") or proto.get("error_frames"),
            "error_codes": proto.get("error_codes"),
            "ack_timeout_count": proto.get("ack_timeout_count"),
            "backoff_count": proto.get("backoff_count"),
            "sync_timeout_count": proto.get("sync_timeout_count"),
            "sync_incomplete_retries": proto.get("sync_incomplete_retries"),
            "sync_silence_retries": proto.get("sync_silence_retries"),
            "sync_phase_base_retries": proto.get("sync_phase_base_retries"),
            "sync_done_matched": proto.get("sync_done_matched"),
            "sync_done_unmatched": proto.get("sync_done_unmatched"),
            "unsolicited_done_frames": proto.get("unsolicited_done_frames"),
            "ack_progress_frame_count": proto.get("ack_progress_frame_count"),
            "write_timeout_count": proto.get("write_timeout_count"),
            "transport_service_frame_budget": service_frame_budget,
            "sync_silence_resend_interval_ms": sync_resend_interval_ms,
            "sync_incomplete_backoff_ms": sync_incomplete_backoff_ms,
            "effective_uart_bps": effective_uart_bps,
            "throughput_physics_status": "invalid" if throughput_physics_invalid else "ok" if uart_limit_measured else "missing",
            "throughput_physics_blocker": (
                "effective_uart_bps_exceeds_configured_baud" if throughput_physics_invalid else None
            ),
            "effective_uart_bps_source": effective_uart_bps_source,
            "contention_events": contention_events,
            "serial_fault_count": serial_fault_count,
            "transport_optimization_evidence": {
                "status": "clean" if contention_events == 0 and serial_fault_count == 0 else "contended",
                "host_timing_present": any(
                    stat_n(node) > 0
                    for node in (
                        host_write_latency,
                        host_read_latency,
                        ack_latency,
                        done_latency,
                        ack_to_done_latency,
                    )
                ),
                "ack_done_timing_present": stat_n(ack_latency) > 0 or stat_n(done_latency) > 0 or stat_n(ack_to_done_latency) > 0,
                "contention_events": contention_events,
                "serial_fault_count": serial_fault_count,
                **theoretical_limit_evidence,
                **copy_budget_evidence,
                "effective_uart_bps": effective_uart_bps,
                "throughput_physics_status": "invalid" if throughput_physics_invalid else "ok" if uart_limit_measured else "missing",
                "throughput_physics_blocker": (
                    "effective_uart_bps_exceeds_configured_baud" if throughput_physics_invalid else None
                ),
                "theoretical_uart_bps": uart_theoretical_bps,
                "uart_utilization": uart_utilization,
                "uart_gap_bps": uart_gap_bps,
                "uart_gap_ratio": uart_gap_ratio,
                "protocol_payload_efficiency": payload_efficiency,
                "effective_payload_bps": effective_payload_bps,
                "theoretical_payload_bps": theoretical_payload_bps,
                "payload_bps_gap": payload_bps_gap,
                "payload_bps_gap_ratio": payload_bps_gap_ratio,
                "transport_optimality": optimality_evidence,
                "efficiency_thresholds": threshold_evidence,
                "transport_service_frame_budget": service_frame_budget,
                "sync_silence_resend_interval_ms": sync_resend_interval_ms,
                "sync_incomplete_backoff_ms": sync_incomplete_backoff_ms,
            },
            **copy_budget_evidence,
        },
        "power": {
            "train_energy_uj_per_sample": stats(train_energy),
            "test_energy_uj_per_sample": stats(test_energy),
            "train_power_mean_w": stats(train_power),
            "test_power_mean_w": stats(test_power),
            "train_power_p95_w": stats(train_power_p95),
            "test_power_p95_w": stats(test_power_p95),
            "train_power_p99_w": stats(train_power_p99),
            "test_power_p99_w": stats(test_power_p99),
            "train_power_max_w": stats(train_power_max),
            "test_power_max_w": stats(test_power_max),
            "train_current_mean_a": stats(train_current),
            "test_current_mean_a": stats(test_current),
            "train_current_p95_a": stats(train_current_p95),
            "test_current_p95_a": stats(test_current_p95),
            "train_current_p99_a": stats(train_current_p99),
            "test_current_p99_a": stats(test_current_p99),
            "train_current_max_a": stats(train_current_max),
            "test_current_max_a": stats(test_current_max),
            "train_voltage_mean_v": stats(train_voltage),
            "test_voltage_mean_v": stats(test_voltage),
            "source": "esp32_paper_joulescope" if train_energy or test_energy else None,
        },
        "memory": {
            "model_memory_bytes": perf.get("tm_core_memory") or mem.get("tm_memory"),
            "free_heap": mem.get("free_heap"),
            "max_alloc": mem.get("max_alloc"),
            "fragmentation": mem.get("fragmentation"),
            "peak_allocated": mem.get("peak_allocated"),
            "memory_efficiency": mem.get("memory_efficiency"),
            "psram_used": mem.get("psram_used") or mem.get("psram_used_B"),
            "internal_sram_used": mem.get("internal_sram_used") or mem.get("internal_sram_used_B"),
            "stack_high_watermark": mem.get("stack_high_watermark") or mem.get("stack_high_watermark_B"),
            "malloc_calls_during_init": summary.get("malloc_calls_during_init")
            if isinstance(summary, dict)
            else mem.get("malloc_calls_during_init"),
            "malloc_calls_during_training": summary.get("malloc_calls_during_training")
            if isinstance(summary, dict)
            else mem.get("malloc_calls_during_training"),
            "malloc_calls_during_testing": summary.get("malloc_calls_during_testing")
            if isinstance(summary, dict)
            else mem.get("malloc_calls_during_testing"),
            "no_heap_after_init": summary.get("no_heap_after_init")
            if isinstance(summary, dict)
            else mem.get("no_heap_after_init"),
        },
        "provenance": {
            "dataset_sha256": dataset_sha256,
            "split_sha256": split_sha256,
            "class_distribution": data.get("class_distribution"),
            "firmware_sha256": data.get("firmware_sha256"),
        },
        "environment": {
            "rail_voltage_mV": data.get("rail_voltage_mV") or inferred_rail_mV,
            "rail_voltage_source": (
                "result_metadata"
                if data.get("rail_voltage_mV") is not None
                else "joulescope_phase_mean"
                if inferred_rail_mV is not None
                else None
            ),
            "cpu_frequency_mhz": data.get("cpu_frequency_mhz"),
            "clock_source": "result_metadata" if data.get("cpu_frequency_mhz") is not None else None,
            "temperature_c": data.get("temperature_c"),
            "temperature_source": "result_metadata" if data.get("temperature_c") is not None else None,
            "psram_mode": data.get("psram_mode"),
            "psram_source": "result_metadata" if data.get("psram_mode") is not None else None,
        },
        "raw_statistics": raw_stats,
    }

def result_metrics_for_phase(
    before: set[str],
    dry_run: bool,
    tag_prefix: str,
    *,
    allow_delta_fallback: bool = True,
) -> dict[str, Any]:
    if dry_run or not _pw.RESULTS_DIR.exists():
        return {
            "discovery": "dry_run",
            "tag_prefix": tag_prefix,
            "result_files": [],
            "metrics": [],
            "certifying_result_attribution": bool(dry_run),
        }
    tagged = result_files_for_tag(tag_prefix)
    if tagged:
        files = tagged
        discovery = "tag_prefix"
        certifying = True
        warning = None
    elif allow_delta_fallback:
        files = sorted(p for p in _pw.RESULTS_DIR.glob("experiment_*.json") if p.name not in before)
        discovery = "delta_fallback"
        certifying = False
        warning = "tag_prefix_missing_delta_fallback_non_certifying"
    else:
        files = []
        discovery = "tag_prefix_missing"
        certifying = False
        warning = "tag_prefix_result_required_for_certifying_run"
    return {
        "discovery": discovery,
        "tag_prefix": tag_prefix,
        "result_files": [rel(p) for p in files],
        "metrics": [extract_result_metrics(p) for p in files],
        "certifying_result_attribution": certifying,
        **({"warning": warning} if warning else {}),
    }

def refresh_metric_from_file(metric: dict[str, Any]) -> dict[str, Any]:
    rel_file = metric.get("file")
    if not isinstance(rel_file, str):
        return metric
    path = PROJECT_ROOT / rel_file
    if not path.exists():
        return metric
    try:
        fresh = extract_result_metrics(path)
    except Exception:
        return metric
    merged = dict(metric)
    for key, value in fresh.items():
        if value is not None:
            merged[key] = value
    original_transport = metric.get("transport") if isinstance(metric.get("transport"), dict) else {}
    if original_transport.get("transport_certification_source_result"):
        merged["transport"] = {
            **(fresh.get("transport") if isinstance(fresh.get("transport"), dict) else {}),
            **original_transport,
        }
    if isinstance(metric.get("transport_certification_result_files"), list):
        merged["transport_certification_result_files"] = list(metric["transport_certification_result_files"])
    return merged

def hydrate_phase_metrics_from_tag(record: dict[str, Any]) -> None:
    if not isinstance(record, dict):
        return
    tag_prefix = record.get("tag_prefix")
    if not isinstance(tag_prefix, str) or not tag_prefix:
        return
    if record.get("metrics"):
        return
    files = result_files_for_tag(tag_prefix)
    if not files:
        return
    metrics: list[dict[str, Any]] = []
    for path in files:
        try:
            metrics.append(extract_result_metrics(path))
        except Exception:
            continue
    if not metrics:
        return
    record["result_discovery"] = "tag_prefix_recovery"
    record["result_files"] = [rel(path) for path in files]
    record["metrics"] = metrics

def hydrate_report_results(report: dict[str, Any]) -> None:
    devices = report.get("devices", {})
    if not isinstance(devices, dict):
        return
    for device_report in devices.values():
        if not isinstance(device_report, dict):
            continue
        smoke = device_report.get("smoke")
        if isinstance(smoke, dict):
            hydrate_phase_metrics_from_tag(smoke)
        for record in device_report.get("study_runs", []) or []:
            if isinstance(record, dict):
                hydrate_phase_metrics_from_tag(record)

def build_command(
    workload: ESP32PaperWorkload,
    cfg: dict[str, Any],
    dataset: str,
    transport: str,
    smoke: bool,
    tag_prefix: str,
    mcu_transport: Optional[dict[str, Any]] = None,
    runs_override: int | None = None,
    run_index_start_override: int | None = None,
    serial_tuning: dict[str, Any] | None = None,
) -> list[str]:
    effective_transport = effective_transports(workload)[0] if workload.data_pipeline == "onchip_online_preproc" else transport
    io_limits = certified_workload_io_limits(cfg, effective_transport)
    serial_args = [
        "-p",
        str(cfg["serial_port"]),
        "-b",
        str(cfg["runner_baud"]),
        "--upload-port",
        str(cfg["serial_port"]),
    ]
    if smoke:
        cmd = [
            PYTHON,
            "run_all_models.py",
            *serial_args,
            "--models",
            "TM_BO",
            "--transport",
            effective_transport,
            "--board-profile",
            cfg["run_all_profile"],
            "--dataset",
            "UKMNCT_IIoT_FDIA",
            "--runs",
            "1",
            "--run-index-start",
            "1",
            "--epochs",
            "1",
            "--train-samples",
            "32",
            "--test-samples",
            "16",
            "--window",
            str(io_limits["window"]),
            "--batch-records",
            str(io_limits["batch_records"]),
            "--safe-data-checksum",
            "--firmware-abi",
            firmware_framework_abi(cfg),
        ]
    else:
        cmd = [
            PYTHON,
            "run_all_models.py",
            *serial_args,
            "--models",
            ",".join(workload.models),
            "--transport",
            effective_transport,
            "--board-profile",
            cfg["run_all_profile"],
            "--dataset",
            dataset,
            "--runs",
            str(runs_override if runs_override is not None else workload.runs),
            "--run-index-start",
            str(run_index_start_override if run_index_start_override is not None else workload.run_index_start),
            "--seed-mode",
            "fixed",
            "--base-seed",
            str(workload.seed),
            "--fairness",
            workload.fairness,
            "--fair-epochs",
            str(workload.fair_epochs),
            "--firmware-abi",
            firmware_framework_abi(cfg),
        ]
        if workload.epochs is not None:
            cmd += ["--epochs", str(workload.epochs)]
        else:
            cmd += ["--tree-epochs", str(workload.tree_epochs), "--nn-epochs", str(workload.nn_epochs)]
        if workload.train_samples is not None:
            cmd += ["--train-samples", str(workload.train_samples)]
        if workload.test_samples is not None:
            cmd += ["--test-samples", str(workload.test_samples)]
        cmd += ["--window", str(io_limits["window"]), "--batch-records", str(io_limits["batch_records"])]
        cmd.append("--safe-data-checksum" if workload.safe_checksum else "--unsafe-no-data-checksum")
        if workload.js_power:
            cmd.append("--js-power")
        if workload.js_serial:
            cmd += ["--js-serial", workload.js_serial]
        if workload.js_poll_ms:
            cmd += ["--js-poll-ms", str(workload.js_poll_ms)]

    if workload.data_pipeline == "onchip_online_preproc":
        cmd.append("--input-real")
    if workload.mcu_transport != "python":
        cmd += ["--mcu-transport", workload.mcu_transport]
        if mcu_transport and mcu_transport.get("binary"):
            cmd += ["--mcu-transport-bin", str(mcu_transport["binary"])]

    cmd += ["--skip-flash", "--no-qa-log", "--tag-prefix"]
    cmd.append(tag_prefix)
    cmd += ["--", "--shuffle-seed", str(workload.seed)]
    if isinstance(serial_tuning, dict) and isinstance(serial_tuning.get("args"), list):
        cmd += [str(arg) for arg in serial_tuning["args"]]
    if workload.data_pipeline == "onchip_online_preproc":
        preproc = effective_online_preproc(workload)
        cmd.append("--no-host-standardize")
        cmd += ["--online-preproc", preproc]
        if preproc == "twine":
            cmd += ["--twine-bits", str(workload.twine_bits)]
        if preproc == "thermometer":
            cmd += ["--thermometer-bits", str(getattr(workload, "thermometer_bits", 6))]
    return cmd

def transport_fault_counter_value(transport: dict[str, Any], keys: tuple[str, ...]) -> tuple[float | None, list[str]]:
    values: list[float] = []
    sources: list[str] = []
    raw = transport.get("raw_protocol_statistics") if isinstance(transport.get("raw_protocol_statistics"), dict) else {}
    for key in keys:
        value = stat_mean_value(transport.get(key))
        if value is None:
            value = stat_mean_value(raw.get(key))
            source = f"raw_protocol_statistics.{key}"
        else:
            source = key
        if value is not None:
            values.append(value)
            sources.append(source)
    if not values:
        return None, []
    return sum(values), sources

def transport_fault_counter_evidence(transport: Any) -> dict[str, Any]:
    if not isinstance(transport, dict):
        return {
            "schema": "esp32-paper-transport-fault-counters.v1",
            "status": "missing",
            "counters": {},
            "missing_counters": sorted(TRANSPORT_FAULT_COUNTERS),
            "nonzero_counters": {},
            "total_fault_count": None,
        }
    counters: dict[str, dict[str, Any]] = {}
    missing: list[str] = []
    nonzero: dict[str, float] = {}
    total = 0.0
    for name, keys in TRANSPORT_FAULT_COUNTERS.items():
        value, sources = transport_fault_counter_value(transport, keys)
        if value is None:
            missing.append(name)
        else:
            total += float(value)
            if float(value) != 0.0:
                nonzero[name] = float(value)
        counters[name] = {
            "value": value,
            "status": "missing" if value is None else "ok" if float(value) == 0.0 else "fault",
            "sources": sources,
            "source_keys": list(keys),
        }
    return {
        "schema": "esp32-paper-transport-fault-counters.v1",
        "status": "ok" if not missing and not nonzero else "partial",
        "counters": counters,
        "missing_counters": missing,
        "nonzero_counters": nonzero,
        "total_fault_count": total if not missing else None,
        "required_counters": sorted(TRANSPORT_FAULT_COUNTERS),
        "policy": "all_required_fault_counters_present_and_zero",
    }

def transport_serial_certificate(transport: Any) -> dict[str, Any]:
    if not isinstance(transport, dict):
        return {
            "status": "missing",
            "blocking_counters": ["transport_health"],
            "source": None,
            "source_version": None,
            "source_schema": None,
            "uart_fault_metrics": {},
            "fault_counters": transport_fault_counter_evidence(transport),
        }

    blockers: list[str] = []
    uart_fault_metrics = transport.get("uart_fault_metrics")
    if not isinstance(uart_fault_metrics, dict):
        uart_fault_metrics = {
            key: transport.get(key)
            for key in UART_FAULT_COUNTERS
            if transport.get(key) is not None
        }
    fault_counters = transport_fault_counter_evidence(transport)

    def require_present(key: str) -> None:
        if transport.get(key) is None:
            blockers.append(key)

    def require_positive(key: str) -> None:
        value = transport.get(key)
        if not isinstance(value, (int, float)) or value <= 0:
            blockers.append(key)

    def require_zero(key: str) -> None:
        if not zero_value(transport.get(key)):
            blockers.append(key)

    def require_zero_or_missing(key: str) -> None:
        if not zero_or_missing(transport.get(key)):
            blockers.append(key)

    stats_version = transport.get("stats_version")
    if not str(transport.get("protocol_stats_source", "")).startswith("firmware_"):
        blockers.append("protocol_stats_source")
    if not isinstance(stats_version, (int, float)) or stats_version < 6:
        blockers.append("stats_version")

    for key in (
        "sequence_gaps",
        "duplicate_sequences",
        "out_of_order_sequences",
        "bad_type_count",
        "incomplete_count",
        "overflow_count",
        "uart_driver_fault_count",
        "uart_rx_fifo_overflow_count",
        "uart_rx_buffer_full_count",
        "uart_rx_break_count",
        "uart_parity_error_count",
        "uart_frame_error_count",
    ):
        require_zero(key)

    for key in (
        "ack_timeout_count",
        "sync_timeout_count",
        "write_timeout_count",
        "train_ack_timeout_count",
        "test_ack_timeout_count",
        "train_sync_timeout_count",
        "test_sync_timeout_count",
        "train_write_timeout_count",
        "test_write_timeout_count",
        "backoff_count",
        "train_backoff_count",
        "test_backoff_count",
        "error_count",
        "queue_full_count",
        "sync_done_unmatched",
    ):
        require_zero_or_missing(key)

    require_positive("ack_count")
    require_positive("done_count")
    require_positive("firmware_rx_bytes")
    require_positive("firmware_rx_elapsed_ms")
    require_present("bytes_per_sample")
    require_present("effective_uart_bps")
    require_present("queue_high_watermark")
    require_present("queue_capacity")

    frames_received = transport.get("frames_received")
    frames_valid = transport.get("frames_valid")
    if frames_received is not None and frames_valid is not None and frames_received != frames_valid:
        blockers.append("frames_valid")

    high = transport.get("queue_high_watermark")
    capacity = transport.get("queue_capacity")
    if isinstance(high, (int, float)) and isinstance(capacity, (int, float)) and high > capacity:
        blockers.append("queue_high_watermark")

    if transport.get("sync_done_matched") in (None, 0, 0.0):
        blockers.append("sync_done_matched")
    effective_uart = stat_mean_value(transport.get("effective_uart_bps"))
    configured_uart = stat_mean_value(transport.get("configured_runner_baud"))
    if configured_uart is None:
        configured_uart = stat_mean_value(transport.get("theoretical_uart_bps"))
    if (
        transport.get("throughput_physics_status") == "invalid"
        or (
            isinstance(effective_uart, (int, float))
            and isinstance(configured_uart, (int, float))
            and configured_uart > 0
            and float(effective_uart) > float(configured_uart) * 1.001
        )
    ):
        blockers.append("effective_uart_bps_exceeds_configured_baud")
    threshold_evidence = transport_efficiency_threshold_certificate(transport)
    for reason in threshold_evidence.get("blocking_reasons", []) or []:
        blockers.append(str(reason))
    frame_accounting = transport_frame_accounting(transport)
    frame_categories = frame_accounting.get("categories") if isinstance(frame_accounting.get("categories"), dict) else {}
    for category in ("command", "data", "sync", "stats", "telemetry"):
        node = frame_categories.get(category) if isinstance(frame_categories.get(category), dict) else {}
        frames = stat_mean_value(node.get("frames"))
        if frames is None:
            blockers.append(f"frame_category_missing:{category}")
        elif category in {"command", "data", "sync"} and frames <= 0:
            blockers.append(f"frame_category_nonpositive:{category}")
    for reason in fault_counters.get("missing_counters", []) or []:
        blockers.append(f"fault_counter_missing:{reason}")
    for reason in (fault_counters.get("nonzero_counters") or {}):
        blockers.append(f"fault_counter_nonzero:{reason}")

    return {
        "status": "ok" if not blockers else "partial",
        "blocking_counters": sorted(set(blockers)),
        "source": transport.get("protocol_stats_source"),
        "source_version": stats_version,
        "source_schema": "espidf-uart-stats.v6" if isinstance(stats_version, (int, float)) and stats_version >= 6 else None,
        "uart_fault_metrics": uart_fault_metrics,
        "efficiency_thresholds": threshold_evidence,
        "fault_counters": fault_counters,
        "frame_accounting": frame_accounting,
    }

def normalize_transport_health(transport: Any) -> dict[str, Any] | Any:
    if not isinstance(transport, dict):
        return transport
    out = dict(transport)
    effective = stat_mean_value(out.get("effective_uart_bps"))
    configured = stat_mean_value(out.get("configured_runner_baud"))
    if configured is None:
        configured = stat_mean_value(out.get("theoretical_uart_bps"))
    if configured is not None and out.get("theoretical_uart_bps") is None:
        out["theoretical_uart_bps"] = configured
        out["theoretical_limit_source"] = "configured_runner_baud"
    if effective is not None and configured is not None and configured > 0:
        if float(effective) > float(configured) * 1.001:
            out["throughput_physics_status"] = "invalid"
            out["throughput_physics_blocker"] = "effective_uart_bps_exceeds_configured_baud"
        else:
            out.setdefault("throughput_physics_status", "ok")
            utilization = float(effective) / float(configured)
            out.setdefault("uart_utilization", utilization)
            out.setdefault("host_uart_utilization", utilization)
            out.setdefault("uart_gap_bps", float(configured) - float(effective))
            out.setdefault("uart_gap_ratio", max(0.0, 1.0 - utilization))
    for key, value in transport_theoretical_limit_evidence().items():
        out.setdefault(key, value)
    out.setdefault("transport_optimality", transport_optimality_certificate(out))
    for key in (
        "transport_service_frame_budget",
        "sync_silence_resend_interval_ms",
        "sync_incomplete_backoff_ms",
    ):
        out.setdefault(key, transport_runtime_bound_value(key))
    if not isinstance(out.get("uart_fault_metrics"), dict):
        out["uart_fault_metrics"] = {
            key: out.get(key)
            for key in UART_FAULT_COUNTERS
            if out.get(key) is not None
        }
    out.setdefault("fault_counters", transport_fault_counter_evidence(out))
    out.setdefault("frame_accounting", transport_frame_accounting(out))
    out.setdefault("efficiency_thresholds", transport_efficiency_threshold_certificate(out))
    return out
