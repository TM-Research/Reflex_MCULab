"""Auto-split layer 5 of project_workloads (topological)."""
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

from .layer4 import *  # noqa: F401,F403
from .layer4 import _execution_cell, _ledger_cell, _pw, _FLASH_BUDGET_CACHE, _PLATFORMIO_CAPABILITY_CACHE, _parse_platformio_integer, _present, _iso_elapsed_s, _duration_value  # noqa: F401

def build_transport_performance_evidence(rows: list[dict[str, Any]]) -> dict[str, Any]:
    if not rows:
        return {"status": "missing", "rows": 0}
    host_timing_rows = 0
    ack_done_rows = 0
    ack_expected_rows = 0
    ack_timing_rows = 0
    ack_timing_missing_rows = 0
    done_expected_rows = 0
    done_timing_rows = 0
    done_timing_missing_rows = 0
    clean_rows = 0
    contention_total = 0.0
    serial_fault_total = 0.0
    effective_bps: list[float] = []
    utilization: list[float] = []
    gap_ratio: list[float] = []
    gap_bps: list[float] = []
    payload_efficiency: list[float] = []
    effective_payload_bps: list[float] = []
    theoretical_payload_bps: list[float] = []
    payload_gap_ratio: list[float] = []
    payload_gap_bps: list[float] = []
    host_tx_bytes: list[float] = []
    bytes_per_sample: list[float] = []
    protocol_payload_bytes: list[float] = []
    protocol_overhead_bytes: list[float] = []
    protocol_overhead_bytes_per_frame: list[float] = []
    host_write_ms: list[float] = []
    host_read_ms: list[float] = []
    ack_ms: list[float] = []
    done_ms: list[float] = []
    sync_silence_retries: list[float] = []
    sync_incomplete_retries: list[float] = []
    sync_timeout_count: list[float] = []
    service_frame_budget: list[float] = []
    sync_resend_interval_ms: list[float] = []
    sync_incomplete_backoff_ms: list[float] = []
    zero_copy_hot_path_count: list[float] = []
    bounded_copy_path_count: list[float] = []
    bounded_copy_max_payload_bytes: list[float] = []
    max_tx_writes_per_frame: list[float] = []
    coalesced_payload_max_bytes: list[float] = []
    optimality_rows = 0
    near_theoretical_rows = 0
    optimality_gap_classes: dict[str, int] = {}
    optimality_limiting_factors: dict[str, int] = {}
    threshold_statuses: dict[str, int] = {}
    threshold_blockers: dict[str, int] = {}
    optimality_gap_ratio: list[float] = []
    optimality_payload_utilization: list[float] = []
    for row in rows:
        transport = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
        evidence = transport.get("transport_optimization_evidence") if isinstance(transport, dict) else {}
        if not isinstance(evidence, dict):
            evidence = {}
        optimality = transport.get("transport_optimality") if isinstance(transport.get("transport_optimality"), dict) else {}
        thresholds = transport.get("efficiency_thresholds") if isinstance(transport.get("efficiency_thresholds"), dict) else {}
        threshold_status = thresholds.get("status")
        if threshold_status:
            threshold_statuses[str(threshold_status)] = threshold_statuses.get(str(threshold_status), 0) + 1
        for reason in thresholds.get("blocking_reasons", []) if isinstance(thresholds.get("blocking_reasons"), list) else []:
            threshold_blockers[str(reason)] = threshold_blockers.get(str(reason), 0) + 1
        if optimality.get("status") == "ok":
            optimality_rows += 1
        if optimality.get("near_theoretical") is True:
            near_theoretical_rows += 1
        gap_class = optimality.get("gap_class")
        if gap_class:
            optimality_gap_classes[str(gap_class)] = optimality_gap_classes.get(str(gap_class), 0) + 1
        limiting_factor = optimality.get("limiting_factor")
        if limiting_factor:
            factor = str(limiting_factor)
            optimality_limiting_factors[factor] = optimality_limiting_factors.get(factor, 0) + 1
        for target, key in (
            (optimality_gap_ratio, "payload_bps_gap_ratio"),
            (optimality_payload_utilization, "payload_utilization"),
        ):
            value = stat_mean_value(optimality.get(key))
            if value is not None:
                target.append(value)
        if evidence.get("host_timing_present"):
            host_timing_rows += 1
        if evidence.get("ack_done_timing_present"):
            ack_done_rows += 1
        ack_count = stat_mean_value(transport.get("ack_count"))
        if ack_count is None:
            ack_count = stat_mean_value(transport.get("ack_frames"))
        done_count = stat_mean_value(transport.get("done_count"))
        if done_count is None:
            done_count = stat_mean_value(transport.get("done_frames"))
        ack_latency_present = stat_n(transport.get("ack_latency_ms")) > 0
        done_latency_present = stat_n(transport.get("done_latency_ms")) > 0
        if ack_count is not None and ack_count > 0:
            ack_expected_rows += 1
            if ack_latency_present:
                ack_timing_rows += 1
            else:
                ack_timing_missing_rows += 1
        if done_count is not None and done_count > 0:
            done_expected_rows += 1
            if done_latency_present:
                done_timing_rows += 1
            else:
                done_timing_missing_rows += 1
        if evidence.get("status") == "clean":
            clean_rows += 1
        contention_total += float(transport.get("contention_events") or evidence.get("contention_events") or 0)
        serial_fault_total += float(transport.get("serial_fault_count") or evidence.get("serial_fault_count") or 0)
        observed_wire_bytes = first_number(
            stat_mean_value(transport.get("host_tx_bytes")),
            stat_mean_value(transport.get("firmware_rx_bytes")),
            stat_mean_value(transport.get("firmware_uart_bytes_read")),
        )
        if observed_wire_bytes is not None:
            host_tx_bytes.append(observed_wire_bytes)
        for target, key in (
            (effective_bps, "effective_uart_bps"),
            (utilization, "uart_utilization"),
            (gap_ratio, "uart_gap_ratio"),
            (gap_bps, "uart_gap_bps"),
            (payload_efficiency, "protocol_payload_efficiency"),
            (effective_payload_bps, "effective_payload_bps"),
            (theoretical_payload_bps, "theoretical_payload_bps"),
            (payload_gap_ratio, "payload_bps_gap_ratio"),
            (payload_gap_bps, "payload_bps_gap"),
            (bytes_per_sample, "bytes_per_sample"),
            (protocol_payload_bytes, "protocol_payload_bytes"),
            (protocol_overhead_bytes, "protocol_overhead_bytes"),
            (protocol_overhead_bytes_per_frame, "protocol_overhead_bytes_per_frame"),
            (host_write_ms, "host_write_latency_ms"),
            (host_read_ms, "host_read_latency_ms"),
            (ack_ms, "ack_latency_ms"),
            (done_ms, "done_latency_ms"),
            (sync_silence_retries, "sync_silence_retries"),
            (sync_incomplete_retries, "sync_incomplete_retries"),
            (sync_timeout_count, "sync_timeout_count"),
            (service_frame_budget, "transport_service_frame_budget"),
            (sync_resend_interval_ms, "sync_silence_resend_interval_ms"),
            (sync_incomplete_backoff_ms, "sync_incomplete_backoff_ms"),
            (zero_copy_hot_path_count, "zero_copy_hot_path_count"),
            (bounded_copy_path_count, "bounded_copy_path_count"),
            (bounded_copy_max_payload_bytes, "bounded_copy_max_payload_bytes"),
            (max_tx_writes_per_frame, "max_tx_writes_per_frame"),
            (coalesced_payload_max_bytes, "coalesced_payload_max_bytes"),
        ):
            value = stat_mean_value(transport.get(key))
            if value is not None:
                target.append(value)
    clean = clean_rows == len(rows) and contention_total == 0 and serial_fault_total == 0
    timing_complete = (
        host_timing_rows == len(rows)
        and ack_timing_missing_rows == 0
        and done_timing_missing_rows == 0
    )
    bottleneck_reason = (
        max(
            sorted(optimality_limiting_factors),
            key=lambda item: optimality_limiting_factors[item],
        )
        if optimality_limiting_factors
        else "missing timing or payload limit evidence"
    )
    fault_counters = build_transport_fault_counter_summary(rows)
    frame_accounting = build_frame_accounting_summary(rows)
    serial_adapter_benchmark = build_serial_adapter_benchmark_summary(rows)
    efficiency_thresholds = {
        "schema": "esp32-paper-transport-efficiency-thresholds-summary.v1",
        "status": "ok" if threshold_statuses.get("ok", 0) == len(rows) else "partial",
        "rows": len(rows),
        "status_counts": threshold_statuses,
        "blocking_reasons": threshold_blockers,
        "thresholds": dict(TRANSPORT_EFFICIENCY_THRESHOLDS),
    }
    transport_complete = (
        clean
        and timing_complete
        and fault_counters.get("status") == "ok"
        and frame_accounting.get("status") == "ok"
        and efficiency_thresholds.get("status") == "ok"
    )
    return {
        "status": "ok" if transport_complete else "partial",
        "rows": len(rows),
        "clean_rows": clean_rows,
        "host_timing_rows": host_timing_rows,
        "ack_done_timing_rows": ack_done_rows,
        "ack_expected_rows": ack_expected_rows,
        "ack_timing_rows": ack_timing_rows,
        "ack_timing_missing_rows": ack_timing_missing_rows,
        "done_expected_rows": done_expected_rows,
        "done_timing_rows": done_timing_rows,
        "done_timing_missing_rows": done_timing_missing_rows,
        "contention_events": contention_total,
        "serial_fault_count": serial_fault_total,
        "effective_uart_bps": stats(effective_bps),
        "uart_utilization": stats(utilization),
        "uart_gap_ratio": stats(gap_ratio),
        "uart_gap_bps": stats(gap_bps),
        "protocol_payload_efficiency": stats(payload_efficiency),
        "effective_payload_bps": stats(effective_payload_bps),
        "theoretical_payload_bps": stats(theoretical_payload_bps),
        "payload_bps_gap_ratio": stats(payload_gap_ratio),
        "payload_bps_gap": stats(payload_gap_bps),
        "host_tx_bytes": stats(host_tx_bytes),
        "bytes_per_sample": stats(bytes_per_sample),
        "protocol_payload_bytes": stats(protocol_payload_bytes),
        "protocol_overhead_bytes": stats(protocol_overhead_bytes),
        "protocol_overhead_bytes_per_frame": stats(protocol_overhead_bytes_per_frame),
        "host_write_latency_ms": stats(host_write_ms),
        "host_read_latency_ms": stats(host_read_ms),
        "ack_latency_ms": stats(ack_ms),
        "done_latency_ms": stats(done_ms),
        "sync_silence_retries": stats(sync_silence_retries),
        "sync_incomplete_retries": stats(sync_incomplete_retries),
        "sync_timeout_count": stats(sync_timeout_count),
        "transport_service_frame_budget": stats(service_frame_budget),
        "sync_silence_resend_interval_ms": stats(sync_resend_interval_ms),
        "sync_incomplete_backoff_ms": stats(sync_incomplete_backoff_ms),
        "zero_copy_hot_path_count": stats(zero_copy_hot_path_count),
        "bounded_copy_path_count": stats(bounded_copy_path_count),
        "bounded_copy_max_payload_bytes": stats(bounded_copy_max_payload_bytes),
        "max_tx_writes_per_frame": stats(max_tx_writes_per_frame),
        "coalesced_payload_max_bytes": stats(coalesced_payload_max_bytes),
        "fault_counters": fault_counters,
        "frame_accounting": frame_accounting,
        "serial_adapter_benchmark": serial_adapter_benchmark,
        "transport_optimality": {
            "status": "ok" if optimality_rows == len(rows) else "partial" if optimality_rows else "missing",
            "schema": "esp32-paper-transport-optimality-summary.v1",
            "rows": len(rows),
            "measured_rows": optimality_rows,
            "near_theoretical_rows": near_theoretical_rows,
            "gap_classes": optimality_gap_classes,
            "limiting_factors": optimality_limiting_factors,
            "bottleneck_reason": bottleneck_reason,
            "payload_bps_gap_ratio": stats(optimality_gap_ratio),
            "payload_utilization": stats(optimality_payload_utilization),
            "limit_model": "configured_uart_8n1_payload_line_rate",
            **transport_theoretical_limit_evidence(),
        },
        "efficiency_thresholds": efficiency_thresholds,
    }

def row_energy_value(row: dict[str, Any], phase: str, fallback_key: str) -> float | None:
    bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
    phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
    phase_node = phases.get(phase) if isinstance(phases.get(phase), dict) else {}
    value = stat_mean_value(phase_node.get("energy_uj_per_sample"))
    if value is not None:
        return value
    return stat_mean_value(row.get(fallback_key))

def build_runtime_phase_evidence(rows: list[dict[str, Any]]) -> dict[str, Any]:
    if not rows:
        return {"status": "missing", "rows": 0}
    train_duration_rows = 0
    test_duration_rows = 0
    train_cycle_rows = 0
    test_cycle_rows = 0
    done_timing_rows = 0
    bench_train_phase_rows = 0
    bench_infer_phase_rows = 0
    train_duration_s: list[float] = []
    test_duration_s: list[float] = []
    train_cycles_per_sample: list[float] = []
    test_cycles_per_sample: list[float] = []
    done_latency_ms: list[float] = []
    for row in rows:
        train_duration = stat_mean_value(row.get("train_duration_s"))
        if train_duration is not None:
            train_duration_rows += 1
            train_duration_s.append(train_duration)
        test_duration = stat_mean_value(row.get("test_duration_s"))
        if test_duration is not None:
            test_duration_rows += 1
            test_duration_s.append(test_duration)
        train_cycles = stat_mean_value(row.get("train_cycles_per_sample"))
        if train_cycles is not None:
            train_cycle_rows += 1
            train_cycles_per_sample.append(train_cycles)
        test_cycles = stat_mean_value(row.get("test_cycles_per_sample"))
        if test_cycles is not None:
            test_cycle_rows += 1
            test_cycles_per_sample.append(test_cycles)
        transport = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
        done_latency = stat_mean_value(transport.get("done_latency_ms"))
        if done_latency is not None:
            done_timing_rows += 1
            done_latency_ms.append(done_latency)
        bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
        phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
        if isinstance(phases.get("train"), dict):
            bench_train_phase_rows += 1
        if isinstance(phases.get("infer"), dict):
            bench_infer_phase_rows += 1
    complete = all(
        count == len(rows)
        for count in (
            train_duration_rows,
            test_duration_rows,
            train_cycle_rows,
            test_cycle_rows,
            done_timing_rows,
            bench_train_phase_rows,
            bench_infer_phase_rows,
        )
    )
    partial = any(
        count > 0
        for count in (
            train_duration_rows,
            test_duration_rows,
            train_cycle_rows,
            test_cycle_rows,
            done_timing_rows,
            bench_train_phase_rows,
            bench_infer_phase_rows,
        )
    )
    return {
        "status": "ok" if complete else "partial" if partial else "missing",
        "rows": len(rows),
        "train_duration_rows": train_duration_rows,
        "test_duration_rows": test_duration_rows,
        "train_cycle_rows": train_cycle_rows,
        "test_cycle_rows": test_cycle_rows,
        "done_timing_rows": done_timing_rows,
        "bench_train_phase_rows": bench_train_phase_rows,
        "bench_infer_phase_rows": bench_infer_phase_rows,
        "state_machine_source": "src/core/experiment/phase_state.h+run_state.cpp+run_control.cpp+run_telemetry.h",
        "phase_contract": "READY->TRAIN->TEST->FINAL with bounded drain/defer/reject transitions",
        "train_duration_s": stats(train_duration_s),
        "test_duration_s": stats(test_duration_s),
        "train_cycles_per_sample": stats(train_cycles_per_sample),
        "test_cycles_per_sample": stats(test_cycles_per_sample),
        "done_latency_ms": stats(done_latency_ms),
    }

def build_power_evidence(rows: list[dict[str, Any]]) -> dict[str, Any]:
    if not rows:
        return {"status": "missing", "rows": 0}
    train_energy = [v for row in rows if (v := row_energy_value(row, "train", "train_energy_uj_per_sample")) is not None]
    infer_energy = [v for row in rows if (v := row_energy_value(row, "infer", "test_energy_uj_per_sample")) is not None]
    train_phase_rows = 0
    infer_phase_rows = 0
    certifying_train_phase_rows = 0
    certifying_infer_phase_rows = 0
    aggregate_fallback_rows = 0
    dispersion_rows = 0
    blocking_reasons: dict[str, int] = {}
    for row in rows:
        bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
        phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
        train = phases.get("train") if isinstance(phases.get("train"), dict) else {}
        infer = phases.get("infer") if isinstance(phases.get("infer"), dict) else {}
        if train:
            train_phase_rows += 1
        if infer:
            infer_phase_rows += 1
        if certifying_bench_power_phase(bench, "train"):
            certifying_train_phase_rows += 1
        if certifying_bench_power_phase(bench, "infer"):
            certifying_infer_phase_rows += 1
        if bench.get("certification_mode") == "aggregate_fallback":
            aggregate_fallback_rows += 1
        for reason in bench.get("blocking_reasons") or []:
            blocking_reasons[str(reason)] = blocking_reasons.get(str(reason), 0) + 1
        if any(
            phase.get(key) is not None
            for phase in (train, infer)
            for key in ("current_uA_std", "power_mW_std", "voltage_mV_std")
        ):
            dispersion_rows += 1
    complete = certifying_train_phase_rows == len(rows) and certifying_infer_phase_rows == len(rows)
    return {
        "status": "ok" if complete else "partial" if train_phase_rows or infer_phase_rows or train_energy or infer_energy else "missing",
        "rows": len(rows),
        "bench_train_phase_rows": train_phase_rows,
        "bench_infer_phase_rows": infer_phase_rows,
        "certifying_train_phase_rows": certifying_train_phase_rows,
        "certifying_infer_phase_rows": certifying_infer_phase_rows,
        "aggregate_fallback_rows": aggregate_fallback_rows,
        "blocking_reasons": blocking_reasons,
        "dispersion_rows": dispersion_rows,
        "train_energy_uj_per_sample": stats(train_energy),
        "infer_energy_uj_per_sample": stats(infer_energy),
    }

def row_power_dispersion_mw_std(row: dict[str, Any]) -> float | None:
    bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
    phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
    values = [
        stat_mean_value((phases.get("train") if isinstance(phases.get("train"), dict) else {}).get("power_mW_std")),
        stat_mean_value((phases.get("infer") if isinstance(phases.get("infer"), dict) else {}).get("power_mW_std")),
    ]
    present = [value for value in values if value is not None]
    return max(present) if present else None

def build_worst_cell_highlights(rows: list[dict[str, Any]]) -> dict[str, Any]:
    metrics = [
        {
            "key": "test_latency_ms",
            "label": "Worst inference latency",
            "unit": "ms",
            "direction": "high",
            "source": "summary.metrics[].test_latency_ms.mean",
            "value": lambda row: stat_mean_value(row.get("test_latency_ms")),
        },
        {
            "key": "train_cycles_per_sample",
            "label": "Worst train cycles",
            "unit": "cycles/sample",
            "direction": "high",
            "source": "summary.metrics[].train_cycles_per_sample.mean",
            "value": lambda row: stat_mean_value(row.get("train_cycles_per_sample")),
        },
        {
            "key": "test_cycles_per_sample",
            "label": "Worst infer cycles",
            "unit": "cycles/sample",
            "direction": "high",
            "source": "summary.metrics[].test_cycles_per_sample.mean",
            "value": lambda row: stat_mean_value(row.get("test_cycles_per_sample")),
        },
        {
            "key": "train_energy_uj_per_sample",
            "label": "Worst train energy",
            "unit": "uJ/sample",
            "direction": "high",
            "source": "summary.metrics[].bench_power.phases.train.energy_uj_per_sample or train_energy_uj_per_sample.mean",
            "value": lambda row: row_energy_value(row, "train", "train_energy_uj_per_sample"),
        },
        {
            "key": "infer_energy_uj_per_sample",
            "label": "Worst infer energy",
            "unit": "uJ/sample",
            "direction": "high",
            "source": "summary.metrics[].bench_power.phases.infer.energy_uj_per_sample or test_energy_uj_per_sample.mean",
            "value": lambda row: row_energy_value(row, "infer", "test_energy_uj_per_sample"),
        },
        {
            "key": "uart_utilization",
            "label": "Lowest UART utilization",
            "unit": "ratio",
            "direction": "low",
            "source": "summary.metrics[].transport_health.uart_utilization",
            "value": lambda row: stat_mean_value(
                (row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}).get("uart_utilization")
            ),
        },
        {
            "key": "queue_full_count",
            "label": "Worst queue full count",
            "unit": "count",
            "direction": "high",
            "source": "summary.metrics[].transport_health.queue_full_count",
            "value": lambda row: stat_mean_value(
                (row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}).get("queue_full_count")
            ),
        },
        {
            "key": "power_dispersion_mw_std",
            "label": "Worst power dispersion",
            "unit": "mW std",
            "direction": "high",
            "source": "summary.metrics[].bench_power.phases.{train,infer}.power_mW_std",
            "value": row_power_dispersion_mw_std,
        },
    ]
    by_metric: dict[str, Any] = {}
    highlights: list[dict[str, Any]] = []
    for metric in metrics:
        candidates: list[tuple[float, dict[str, Any]]] = []
        for row in rows:
            value = metric["value"](row)
            if value is not None:
                candidates.append((float(value), row))
        if not candidates:
            entry = {
                "status": "missing",
                "key": metric["key"],
                "label": metric["label"],
                "unit": metric["unit"],
                "direction": metric["direction"],
                "source": metric["source"],
                "value": None,
                "row": None,
            }
        else:
            value, row = (min if metric["direction"] == "low" else max)(candidates, key=lambda item: item[0])
            entry = {
                "status": "ok",
                "key": metric["key"],
                "label": metric["label"],
                "unit": metric["unit"],
                "direction": metric["direction"],
                "source": metric["source"],
                "value": value,
                "row": {
                    "kind": row.get("kind"),
                    "device": row.get("device"),
                    "dataset": row.get("dataset"),
                    "model": row.get("model"),
                    "transport": row.get("transport"),
                    "data_pipeline": row.get("data_pipeline"),
                    "display": row_display_id(row),
                },
            }
        by_metric[metric["key"]] = entry
        highlights.append(entry)
    present = sum(1 for item in highlights if item.get("status") == "ok")
    return {
        "schema": "esp32-paper-worst-cell-highlights.v1",
        "status": "ok" if present == len(highlights) else "partial" if present else "missing",
        "rows": len(rows),
        "present_metrics": present,
        "expected_metrics": len(highlights),
        "highlights": highlights,
        "by_metric": by_metric,
    }

def build_resource_efficiency_evidence(report: dict[str, Any], rows: list[dict[str, Any]]) -> dict[str, Any]:
    memory_required = (
        "model_memory_bytes",
        "free_heap",
        "max_alloc",
        "fragmentation",
        "peak_allocated",
        "stack_high_watermark",
        "malloc_calls_during_training",
        "malloc_calls_during_testing",
        "no_heap_after_init",
    )
    memory_rows = 0
    partial_memory_rows = 0
    heap_rows = 0
    stack_rows = 0
    model_memory: list[float] = []
    free_heap: list[float] = []
    heap_pressure: list[float] = []
    max_alloc_to_free_heap: list[float] = []
    stack_reserve: list[float] = []
    train_allocations: list[float] = []
    test_allocations: list[float] = []
    no_heap_after_init_rows = 0
    firmware_size: list[float] = []
    firmware_utilization: list[float] = []
    firmware_artifacts: list[dict[str, Any]] = []
    resource_contract_rows = 0
    resource_contract_blocking: dict[str, int] = {}
    resource_limiting_resources: dict[str, int] = {}
    artifact_devices = 0
    flash_budget_rows = 0
    flash_budgets = platformio_flash_budgets()
    contract_evidence = resource_efficiency_contract_evidence()

    for row in rows:
        memory = row.get("memory") if isinstance(row.get("memory"), dict) else {}
        if any(_present(memory.get(key)) for key in memory_required):
            partial_memory_rows += 1
        if all(_present(memory.get(key)) for key in memory_required):
            memory_rows += 1
        if _present(memory.get("free_heap")) and _present(memory.get("max_alloc")) and _present(memory.get("fragmentation")):
            heap_rows += 1
        if _present(memory.get("stack_high_watermark")):
            stack_rows += 1
        for key, target in (("model_memory_bytes", model_memory), ("free_heap", free_heap)):
            value = memory.get(key)
            if isinstance(value, (int, float)):
                target.append(float(value))
        for key, target in (
            ("malloc_calls_during_training", train_allocations),
            ("malloc_calls_during_testing", test_allocations),
        ):
            value = memory.get(key)
            if isinstance(value, (int, float)):
                target.append(float(value))
        if memory.get("no_heap_after_init") is True:
            no_heap_after_init_rows += 1
        memory_certificate = resource_contract_certificate(memory)
        for key, target in (
            ("heap_pressure_ratio", heap_pressure),
            ("max_alloc_to_free_heap_ratio", max_alloc_to_free_heap),
            ("stack_high_watermark_bytes", stack_reserve),
        ):
            value = memory_certificate.get(key)
            if isinstance(value, (int, float)):
                target.append(float(value))

    devices = report.get("devices") if isinstance(report.get("devices"), dict) else {}
    for device, item in devices.items():
        if not isinstance(item, dict):
            continue
        config = item.get("config") if isinstance(item.get("config"), dict) else {}
        pio_env = str(config.get("pio_env") or config.get("base_pio_env") or "")
        flash_budget = flash_budgets.get(pio_env)
        artifacts = item.get("artifacts") if isinstance(item.get("artifacts"), list) else []
        device_firmware = []
        for artifact in artifacts:
            if not isinstance(artifact, dict):
                continue
            staged = artifact.get("staged") if isinstance(artifact.get("staged"), dict) else {}
            source = artifact.get("source") if isinstance(artifact.get("source"), dict) else {}
            record = staged if staged.get("exists") else source
            path = str(record.get("path") or source.get("path") or staged.get("path") or "")
            if path.endswith("firmware.bin"):
                size_bytes = record.get("size_bytes")
                utilization = (
                    float(size_bytes) / float(flash_budget)
                    if isinstance(size_bytes, (int, float)) and isinstance(flash_budget, int) and flash_budget > 0
                    else None
                )
                if isinstance(size_bytes, (int, float)):
                    firmware_size.append(float(size_bytes))
                if utilization is not None:
                    firmware_utilization.append(utilization)
                entry = {
                    "device": device,
                    "pio_env": pio_env or None,
                    "path": path,
                    "size_bytes": size_bytes,
                    "sha256": record.get("sha256"),
                    "exists": record.get("exists"),
                    "flash_budget_bytes": flash_budget,
                    "flash_spare_bytes": (
                        int(flash_budget - size_bytes)
                        if isinstance(size_bytes, (int, float)) and isinstance(flash_budget, int)
                        else None
                    ),
                    "flash_utilization": utilization,
                    "flash_budget_source": contract_evidence["firmware_flash_budget_source"],
                    "flash_utilization_formula": contract_evidence["firmware_flash_utilization_formula"],
                    "flash_spare_bytes_formula": contract_evidence["firmware_flash_spare_bytes_formula"],
                }
                firmware_artifacts.append(entry)
                device_firmware.append(entry)
        if device_firmware:
            artifact_devices += 1
            if all(item.get("flash_budget_bytes") and item.get("flash_utilization") is not None for item in device_firmware):
                flash_budget_rows += 1

    phase_allocations_ok = (
        bool(rows)
        and len(train_allocations) == len(rows)
        and len(test_allocations) == len(rows)
        and no_heap_after_init_rows == len(rows)
        and all(value == 0 for value in train_allocations)
        and all(value == 0 for value in test_allocations)
    )
    runtime_ok = bool(rows) and memory_rows == len(rows) and phase_allocations_ok
    artifact_ok = bool(devices) and artifact_devices == len(devices) and all(
        item.get("size_bytes")
        and item.get("sha256")
        and item.get("flash_budget_bytes")
        and item.get("flash_utilization") is not None
        and item.get("flash_spare_bytes") is not None
        for item in firmware_artifacts
    )
    partial = bool(partial_memory_rows or memory_rows or heap_rows or stack_rows or firmware_artifacts)
    firmware_by_device = {
        item.get("device"): item
        for item in firmware_artifacts
        if isinstance(item, dict) and item.get("device")
    }
    for row in rows:
        memory = row.get("memory") if isinstance(row.get("memory"), dict) else {}
        certificate = resource_contract_certificate(memory, firmware_by_device.get(row.get("device")))
        if certificate.get("status") == "ok":
            resource_contract_rows += 1
        for field in certificate.get("blocking_fields") or []:
            resource_contract_blocking[str(field)] = resource_contract_blocking.get(str(field), 0) + 1
        limiting = certificate.get("limiting_resource")
        if limiting:
            resource_limiting_resources[str(limiting)] = resource_limiting_resources.get(str(limiting), 0) + 1
    return {
        "status": "ok" if runtime_ok and artifact_ok else "partial" if partial else "missing",
        "rows": len(rows),
        "runtime_memory_rows": memory_rows,
        "partial_memory_rows": partial_memory_rows,
        "heap_rows": heap_rows,
        "stack_rows": stack_rows,
        "no_heap_after_init_rows": no_heap_after_init_rows,
        "required_memory_fields": list(memory_required),
        **contract_evidence,
        "firmware_artifact_devices": artifact_devices,
        "firmware_artifact_count": len(firmware_artifacts),
        "firmware_flash_budget_devices": flash_budget_rows,
        "firmware_artifacts": firmware_artifacts,
        "firmware_size_bytes": stats(firmware_size),
        "firmware_flash_utilization": stats(firmware_utilization),
        "model_memory_bytes": stats(model_memory),
        "free_heap_bytes": stats(free_heap),
        "malloc_calls_during_training": stats(train_allocations),
        "malloc_calls_during_testing": stats(test_allocations),
        "resource_contract": {
            "status": "ok" if resource_contract_rows == len(rows) and rows else "partial" if partial else "missing",
            "schema": "esp32-paper-resource-contract-summary.v1",
            "rows": len(rows),
            "certified_rows": resource_contract_rows,
            "blocking_fields": resource_contract_blocking,
            "limiting_resources": resource_limiting_resources,
            "heap_pressure_ratio": stats(heap_pressure),
            "max_alloc_to_free_heap_ratio": stats(max_alloc_to_free_heap),
            "stack_high_watermark_bytes": stats(stack_reserve),
            **contract_evidence,
        },
    }

def build_evidence_matrix(rows: list[dict[str, Any]], summary_parts: dict[str, Any]) -> dict[str, Any]:
    matrix = summary_parts.get("matrix_completeness", {})
    repetition = summary_parts.get("repetition_evidence", {})
    run_lineage = summary_parts.get("run_lineage_evidence", {})
    statistical_rigor = summary_parts.get("statistical_rigor_evidence", {})
    label_contract = summary_parts.get("label_contract", {})
    serial = summary_parts.get("serial_certification", {})
    transport = summary_parts.get("transport_performance_evidence", {})
    runtime = summary_parts.get("runtime_phase_evidence", {})
    power = summary_parts.get("power_evidence", {})
    resource = summary_parts.get("resource_efficiency_evidence", {})
    schema = summary_parts.get("schema_validation", {})
    transport_abi_status = schema.get("transport_abi_status")
    device_profile_status = schema.get("device_profile_status")
    metric_catalog_status = schema.get("metric_catalog_status")
    requirement_trace_status = schema.get("requirement_trace_status")
    firmware_contract_status = schema.get("firmware_contract_status")
    model_runtime_contract_status = schema.get("model_runtime_contract_status")
    lean_sdkconfig_status = schema.get("lean_sdkconfig_status")
    firmware_by_device = {
        item.get("device"): item
        for item in resource.get("firmware_artifacts", [])
        if isinstance(item, dict) and item.get("device")
    }
    raw_rows = [
        row
        for row in rows
        if row.get("data_pipeline") == "onchip_online_preproc"
        or isinstance(row.get("onchip_attestation"), dict)
    ]
    raw_onchip_status = "missing"
    if raw_rows:
        raw_onchip_status = (
            "ok"
            if all(
                isinstance(row.get("onchip_attestation"), dict)
                and row["onchip_attestation"].get("status") == "ok"
                for row in raw_rows
            )
            else "partial"
        )
    status_inputs = [
        matrix.get("status"),
        repetition.get("status"),
        run_lineage.get("status"),
        statistical_rigor.get("status"),
        label_contract.get("status"),
        serial.get("status"),
        transport.get("status"),
        runtime.get("status"),
        power.get("status"),
        resource.get("status"),
        schema.get("status"),
        transport_abi_status,
        device_profile_status,
        metric_catalog_status,
        requirement_trace_status,
        firmware_contract_status,
        model_runtime_contract_status,
        lean_sdkconfig_status,
    ]
    if raw_onchip_status != "missing":
        status_inputs.append(raw_onchip_status)
    if not rows:
        present_statuses = [item for item in status_inputs if item not in (None, "missing")]
        return {
            "status": "partial" if present_statuses else "missing",
            "rows": 0,
            "matrix_status": matrix.get("status"),
            "repetition_status": repetition.get("status"),
            "run_lineage_status": run_lineage.get("status"),
            "statistical_rigor_status": statistical_rigor.get("status"),
            "label_contract_status": label_contract.get("status"),
            "serial_status": serial.get("status"),
            "transport_status": transport.get("status"),
            "runtime_status": runtime.get("status"),
            "power_status": power.get("status"),
            "resource_status": resource.get("status"),
            "raw_onchip_status": raw_onchip_status,
            "schema_status": schema.get("status"),
            "transport_abi_status": transport_abi_status,
            "device_profile_status": device_profile_status,
            "device_profile_error_count": schema.get("device_profile_error_count", 0),
            "device_profile_id": schema.get("device_profile_id"),
            "device_profile_manifest_sha256": schema.get("device_profile_manifest_sha256"),
            "metric_catalog_status": metric_catalog_status,
            "metric_catalog_error_count": schema.get("metric_catalog_error_count", 0),
            "metric_catalog_id": schema.get("metric_catalog_id"),
            "metric_catalog_manifest_sha256": schema.get("metric_catalog_manifest_sha256"),
            "requirement_trace_status": requirement_trace_status,
            "requirement_trace_error_count": schema.get("requirement_trace_error_count", 0),
            "requirement_trace_id": schema.get("requirement_trace_id"),
            "requirement_trace_manifest_sha256": schema.get("requirement_trace_manifest_sha256"),
            "firmware_contract_status": firmware_contract_status,
            "firmware_contract_error_count": schema.get("firmware_contract_error_count", 0),
            "firmware_contract_id": schema.get("firmware_contract_id"),
            "model_runtime_contract_status": model_runtime_contract_status,
            "model_runtime_model_count": schema.get("model_runtime_model_count", 0),
            "model_runtime_accepts_packed_bits_count": schema.get("model_runtime_accepts_packed_bits_count", 0),
            "model_runtime_c_model_abi": schema.get("model_runtime_c_model_abi"),
            "model_runtime_explicit_runtime_context": schema.get("model_runtime_explicit_runtime_context"),
            "model_runtime_static_arena_admission": schema.get("model_runtime_static_arena_admission"),
            "model_runtime_generic_model_config_extension_contract": schema.get(
                "model_runtime_generic_model_config_extension_contract"
            ),
            "model_runtime_raw_batch_zero_copy_contract": schema.get("model_runtime_raw_batch_zero_copy_contract"),
            "model_runtime_hot_path_no_heap_contract": schema.get("model_runtime_hot_path_no_heap_contract"),
            "zero_overhead_abi_status": schema.get("zero_overhead_abi_status"),
            "zero_overhead_abi_checked_file_count": schema.get("zero_overhead_abi_checked_file_count", 0),
            "zero_overhead_abi_public_abi_file_count": schema.get("zero_overhead_abi_public_abi_file_count", 0),
            "zero_overhead_abi_hot_path_file_count": schema.get("zero_overhead_abi_hot_path_file_count", 0),
            "zero_overhead_abi_forbidden_pattern_count": schema.get("zero_overhead_abi_forbidden_pattern_count", 0),
            "lean_sdkconfig_status": lean_sdkconfig_status,
            "lean_sdkconfig_file_count": schema.get("lean_sdkconfig_file_count", 0),
            "lean_sdkconfig_ok_file_count": schema.get("lean_sdkconfig_ok_file_count", 0),
            "lean_sdkconfig_error_count": schema.get("lean_sdkconfig_error_count", 0),
            "transport_abi_error_count": schema.get("transport_abi_error_count", 0),
            "transport_abi_id": schema.get("transport_abi_id"),
            "transport_abi_manifest_sha256": schema.get("transport_abi_manifest_sha256"),
            "cells": [],
        }
    status = "ok" if all(item == "ok" for item in status_inputs) else "partial"
    cells: list[dict[str, Any]] = []
    for row in rows:
        transport_health = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
        repetitions = row.get("repetitions") if isinstance(row.get("repetitions"), dict) else {}
        cell_lineage = row.get("run_lineage_evidence") if isinstance(row.get("run_lineage_evidence"), dict) else {}
        cell_stats = row_statistical_rigor_status(row)
        serial_cert = row.get("serial_certification") if isinstance(row.get("serial_certification"), dict) else {}
        firmware_artifact = firmware_by_device.get(row.get("device")) or {}
        cells.append(
            {
                "kind": row.get("kind"),
                "device": row.get("device"),
                "dataset": row.get("dataset"),
                "model": row.get("model"),
                "transport": row.get("transport"),
                "data_pipeline": row.get("data_pipeline"),
                "stream_encoding": row.get("stream_encoding"),
                "onchip_attestation": row.get("onchip_attestation"),
                "label_contract": row.get("label_contract"),
                "runs": {
                    "requested": repetitions.get("requested"),
                    "observed": repetitions.get("observed"),
                    "stddev": repetitions.get("stddev_available"),
                    "ci95": repetitions.get("ci95_available"),
                },
                "run_lineage": {
                    "status": cell_lineage.get("status"),
                    "lineage_rows": cell_lineage.get("lineage_rows"),
                    "valid_lineage_rows": cell_lineage.get("valid_lineage_rows"),
                    "unique_run_seeds": cell_lineage.get("unique_run_seeds"),
                    "blocking_reasons": cell_lineage.get("blocking_reasons"),
                },
                "statistical_rigor": {
                    "status": cell_stats.get("status"),
                    "ci95_method": cell_stats.get("ci95_method"),
                    "confidence_level": cell_stats.get("confidence_level"),
                    "degrees_of_freedom": cell_stats.get("degrees_of_freedom"),
                    "ci95": cell_stats.get("ci95"),
                    "ci95_normal_approx": cell_stats.get("ci95_normal_approx"),
                    "blocking_reasons": cell_stats.get("blocking_reasons"),
                },
                "serial": {
                    "status": serial_cert.get("status"),
                    "source": serial_cert.get("source"),
                    "stats_version": serial_cert.get("source_version"),
                    "effective_uart_bps": transport_health.get("effective_uart_bps"),
                    "theoretical_uart_bps": transport_health.get("theoretical_uart_bps"),
                    "uart_utilization": transport_health.get("uart_utilization"),
                    "uart_gap_ratio": transport_health.get("uart_gap_ratio"),
                    "uart_gap_bps": transport_health.get("uart_gap_bps"),
                    "protocol_payload_efficiency": transport_health.get("protocol_payload_efficiency"),
                    "effective_payload_bps": transport_health.get("effective_payload_bps"),
                    "theoretical_payload_bps": transport_health.get("theoretical_payload_bps"),
                    "payload_bps_gap": transport_health.get("payload_bps_gap"),
                    "payload_bps_gap_ratio": transport_health.get("payload_bps_gap_ratio"),
                    "transport_optimality": transport_health.get("transport_optimality"),
                    "theoretical_limit_assumption": transport_health.get("theoretical_limit_assumption"),
                    "theoretical_limit_source": transport_health.get("theoretical_limit_source"),
                    "theoretical_uart_bps_formula": transport_health.get("theoretical_uart_bps_formula"),
                    "uart_gap_bps_formula": transport_health.get("uart_gap_bps_formula"),
                    "uart_gap_ratio_formula": transport_health.get("uart_gap_ratio_formula"),
                    "protocol_overhead_source": transport_health.get("protocol_overhead_source"),
                    "protocol_payload_efficiency_formula": transport_health.get("protocol_payload_efficiency_formula"),
                    "protocol_payload_efficiency_source": transport_health.get("protocol_payload_efficiency_source"),
                    "frame_accounting": transport_health.get("frame_accounting"),
                    "theoretical_payload_bps_formula": transport_health.get("theoretical_payload_bps_formula"),
                    "payload_bps_gap_formula": transport_health.get("payload_bps_gap_formula"),
                    "payload_bps_gap_ratio_formula": transport_health.get("payload_bps_gap_ratio_formula"),
                    "host_tx_bytes": transport_health.get("host_tx_bytes"),
                    "host_write_elapsed_s": transport_health.get("host_write_elapsed_s"),
                    "host_write_calls": transport_health.get("host_write_calls"),
                    "host_write_latency_ms": transport_health.get("host_write_latency_ms"),
                    "host_read_latency_ms": transport_health.get("host_read_latency_ms"),
                    "ack_latency_ms": transport_health.get("ack_latency_ms"),
                    "done_latency_ms": transport_health.get("done_latency_ms"),
                    "bytes_per_sample": transport_health.get("bytes_per_sample"),
                    "sync_silence_retries": transport_health.get("sync_silence_retries"),
                    "sync_incomplete_retries": transport_health.get("sync_incomplete_retries"),
                    "sync_timeout_count": transport_health.get("sync_timeout_count"),
                    "transport_service_frame_budget": transport_health.get("transport_service_frame_budget"),
                    "sync_silence_resend_interval_ms": transport_health.get("sync_silence_resend_interval_ms"),
                    "sync_incomplete_backoff_ms": transport_health.get("sync_incomplete_backoff_ms"),
                    "copy_budget_source": transport_health.get("copy_budget_source"),
                    "zero_copy_hot_path_count": transport_health.get("zero_copy_hot_path_count"),
                    "zero_copy_hot_path": transport_health.get("zero_copy_hot_path"),
                    "bounded_copy_path_count": transport_health.get("bounded_copy_path_count"),
                    "bounded_copy_max_payload_bytes": transport_health.get("bounded_copy_max_payload_bytes"),
                    "max_tx_writes_per_frame": transport_health.get("max_tx_writes_per_frame"),
                    "coalesced_payload_max_bytes": transport_health.get("coalesced_payload_max_bytes"),
                    "coalesced_threshold_reason": transport_health.get("coalesced_threshold_reason"),
                    "fault_counters": transport_health.get("fault_counters"),
                    "uart_fault_count": transport_health.get("uart_driver_fault_count"),
                    "queue_full_count": transport_health.get("queue_full_count"),
                    "blocking_counters": serial_cert.get("blocking_counters", []),
                },
                "performance": {
                    "accuracy": row.get("accuracy_final_test"),
                    "train_throughput_samples_s": row.get("train_throughput_samples_s"),
                    "train_duration_s": row.get("train_duration_s"),
                    "test_duration_s": row.get("test_duration_s"),
                    "test_latency_ms": row.get("test_latency_ms"),
                    "latency_p95_ms": row.get("latency_p95_ms"),
                    "latency_p99_ms": row.get("latency_p99_ms"),
                    "latency_jitter_ms": row.get("latency_jitter_ms"),
                    "train_cycles_per_sample": row.get("train_cycles_per_sample"),
                    "test_cycles_per_sample": row.get("test_cycles_per_sample"),
                },
                "power": {
                    "train_energy_uj_per_sample": row_energy_value(row, "train", "train_energy_uj_per_sample"),
                    "infer_energy_uj_per_sample": row_energy_value(row, "infer", "test_energy_uj_per_sample"),
                },
                "resource": {
                    "model_memory_bytes": (row.get("memory") or {}).get("model_memory_bytes")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "free_heap_bytes": (row.get("memory") or {}).get("free_heap")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "max_alloc_bytes": (row.get("memory") or {}).get("max_alloc")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "peak_allocated_bytes": (row.get("memory") or {}).get("peak_allocated")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "fragmentation": (row.get("memory") or {}).get("fragmentation")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "stack_high_watermark_bytes": (row.get("memory") or {}).get("stack_high_watermark")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "malloc_calls_during_init": (row.get("memory") or {}).get("malloc_calls_during_init")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "malloc_calls_during_training": (row.get("memory") or {}).get("malloc_calls_during_training")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "malloc_calls_during_testing": (row.get("memory") or {}).get("malloc_calls_during_testing")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "no_heap_after_init": (row.get("memory") or {}).get("no_heap_after_init")
                    if isinstance(row.get("memory"), dict)
                    else None,
                    "firmware_size_bytes": firmware_artifact.get("size_bytes"),
                    "firmware_sha256": firmware_artifact.get("sha256"),
                    "firmware_flash_budget_bytes": firmware_artifact.get("flash_budget_bytes"),
                    "firmware_flash_spare_bytes": firmware_artifact.get("flash_spare_bytes"),
                    "firmware_flash_utilization": firmware_artifact.get("flash_utilization"),
                    "firmware_flash_budget_source": firmware_artifact.get("flash_budget_source"),
                    "firmware_flash_utilization_formula": firmware_artifact.get("flash_utilization_formula"),
                    "firmware_flash_spare_bytes_formula": firmware_artifact.get("flash_spare_bytes_formula"),
                    "firmware_path": firmware_artifact.get("path"),
                    "resource_contract": resource_contract_certificate(
                        row.get("memory") if isinstance(row.get("memory"), dict) else {},
                        firmware_artifact,
                    ),
                },
                "environment": {
                    "cpu_frequency_mhz": (row.get("environment") or {}).get("cpu_frequency_mhz")
                    if isinstance(row.get("environment"), dict)
                    else None,
                    "configured_cpu_frequency_mhz": (row.get("environment") or {}).get("configured_cpu_frequency_mhz")
                    if isinstance(row.get("environment"), dict)
                    else None,
                    "cpu_frequency_gap_mhz": (row.get("environment") or {}).get("cpu_frequency_gap_mhz")
                    if isinstance(row.get("environment"), dict)
                    else None,
                    "psram_mode": (row.get("environment") or {}).get("psram_mode")
                    if isinstance(row.get("environment"), dict)
                    else None,
                    "configured_psram_mode": (row.get("environment") or {}).get("configured_psram_mode")
                    if isinstance(row.get("environment"), dict)
                    else None,
                },
            }
        )
    return {
        "status": status,
        "rows": len(rows),
        "matrix_status": matrix.get("status"),
        "repetition_status": repetition.get("status"),
        "run_lineage_status": run_lineage.get("status"),
        "statistical_rigor_status": statistical_rigor.get("status"),
        "label_contract_status": label_contract.get("status"),
        "serial_status": serial.get("status"),
        "transport_status": transport.get("status"),
        "runtime_status": runtime.get("status"),
        "power_status": power.get("status"),
        "resource_status": resource.get("status"),
        "raw_onchip_status": raw_onchip_status,
        "schema_status": schema.get("status"),
        "transport_abi_status": transport_abi_status,
        "device_profile_status": device_profile_status,
        "device_profile_error_count": schema.get("device_profile_error_count", 0),
        "device_profile_id": schema.get("device_profile_id"),
        "device_profile_manifest_sha256": schema.get("device_profile_manifest_sha256"),
        "metric_catalog_status": metric_catalog_status,
        "metric_catalog_error_count": schema.get("metric_catalog_error_count", 0),
        "metric_catalog_id": schema.get("metric_catalog_id"),
        "metric_catalog_manifest_sha256": schema.get("metric_catalog_manifest_sha256"),
        "requirement_trace_status": requirement_trace_status,
        "requirement_trace_error_count": schema.get("requirement_trace_error_count", 0),
        "requirement_trace_id": schema.get("requirement_trace_id"),
        "requirement_trace_manifest_sha256": schema.get("requirement_trace_manifest_sha256"),
        "firmware_contract_status": firmware_contract_status,
        "firmware_contract_error_count": schema.get("firmware_contract_error_count", 0),
        "firmware_contract_id": schema.get("firmware_contract_id"),
        "model_runtime_contract_status": model_runtime_contract_status,
        "model_runtime_model_count": schema.get("model_runtime_model_count", 0),
        "model_runtime_accepts_packed_bits_count": schema.get("model_runtime_accepts_packed_bits_count", 0),
        "model_runtime_c_model_abi": schema.get("model_runtime_c_model_abi"),
        "model_runtime_explicit_runtime_context": schema.get("model_runtime_explicit_runtime_context"),
        "model_runtime_static_arena_admission": schema.get("model_runtime_static_arena_admission"),
        "model_runtime_generic_model_config_extension_contract": schema.get(
            "model_runtime_generic_model_config_extension_contract"
        ),
        "model_runtime_raw_batch_zero_copy_contract": schema.get("model_runtime_raw_batch_zero_copy_contract"),
        "model_runtime_hot_path_no_heap_contract": schema.get("model_runtime_hot_path_no_heap_contract"),
        "zero_overhead_abi_status": schema.get("zero_overhead_abi_status"),
        "zero_overhead_abi_checked_file_count": schema.get("zero_overhead_abi_checked_file_count", 0),
        "zero_overhead_abi_public_abi_file_count": schema.get("zero_overhead_abi_public_abi_file_count", 0),
        "zero_overhead_abi_hot_path_file_count": schema.get("zero_overhead_abi_hot_path_file_count", 0),
        "zero_overhead_abi_forbidden_pattern_count": schema.get("zero_overhead_abi_forbidden_pattern_count", 0),
        "lean_sdkconfig_status": lean_sdkconfig_status,
        "lean_sdkconfig_file_count": schema.get("lean_sdkconfig_file_count", 0),
        "lean_sdkconfig_ok_file_count": schema.get("lean_sdkconfig_ok_file_count", 0),
        "lean_sdkconfig_error_count": schema.get("lean_sdkconfig_error_count", 0),
        "transport_abi_error_count": schema.get("transport_abi_error_count", 0),
        "transport_abi_id": schema.get("transport_abi_id"),
        "transport_abi_manifest_sha256": schema.get("transport_abi_manifest_sha256"),
        "cells": cells,
    }

def summarize_report(report: dict[str, Any]) -> dict[str, Any]:
    hydrate_report_results(report)
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    rows: list[dict[str, Any]] = []
    successful_runs = 0
    failed_runs = 0
    result_files = 0
    for device, device_report in report.get("devices", {}).items():
        device_cfg = device_report.get("config", {}) if isinstance(device_report, dict) else {}
        records: list[tuple[str, dict[str, Any]]] = []
        if isinstance(device_report.get("smoke"), dict):
            records.append(("smoke", device_report["smoke"]))
        for rec in device_report.get("study_runs", []) or []:
            if isinstance(rec, dict):
                records.append(("study", rec))
        for kind, rec in records:
            for metric in rec.get("metrics", []) or []:
                if not isinstance(metric, dict):
                    continue
                metric = refresh_metric_from_file(metric)
                result_files += 1
                runs = metric.get("runs", {})
                metric_cfg = metric.get("configuration", {}) if isinstance(metric.get("configuration"), dict) else {}
                row_dataset = rec.get("dataset") or metric_cfg.get("dataset")
                row_transport = rec.get("transport") or metric_cfg.get("transport")
                row_model = metric_model_name(metric_cfg, rec, kind)
                pipeline = row_pipeline_context(report, metric, row_transport)
                label_contract = row_label_contract_context(pipeline, metric)
                transport_health = normalize_transport_health(metric.get("transport"))
                if isinstance(transport_health, dict):
                    transport_health = dict(transport_health)
                    adapter_benchmark = (
                        device_report.get("serial_adapter_benchmark")
                        if isinstance(device_report.get("serial_adapter_benchmark"), dict)
                        else None
                    )
                    if adapter_benchmark and not isinstance(transport_health.get("serial_adapter_benchmark"), dict):
                        transport_health["serial_adapter_benchmark"] = adapter_benchmark
                    serial_certification = transport_serial_certificate(transport_health)
                    transport_health["perfect_serial"] = serial_certification
                else:
                    serial_certification = transport_serial_certificate(transport_health)
                repetitions = row_repetition_evidence(request, metric, rec, kind)
                row_lineage = metric.get("run_lineage") if isinstance(metric.get("run_lineage"), list) else []
                successful_runs += int(runs.get("successful") or 0)
                failed_runs += int(runs.get("failed") or 0)
                row = {
                        "kind": kind,
                        "device": device,
                        "dataset": row_dataset,
                        "transport": row_transport,
                        "model": row_model,
                        **pipeline,
                        "label_contract": label_contract,
                        "file": metric.get("file"),
                        "tag_prefix": rec.get("tag_prefix"),
                        "result_discovery": rec.get("result_discovery"),
                        "result_files": rec.get("result_files"),
                        "configuration": metric_cfg,
                        "metadata": metric.get("metadata"),
                        "mcu_transport_backend": metric_cfg.get("mcu_transport") or report.get("mcu_transport", {}).get("backend") or "python",
                        "mcu_transport_binary": metric_cfg.get("mcu_transport_binary") or report.get("mcu_transport", {}).get("binary"),
                        "preprocessing_cache": metric.get("preprocessing_cache"),
                        "runs": runs,
                        "run_indices": metric.get("run_indices"),
                        "run_lineage": row_lineage,
                        "repetitions": repetitions,
                        "accuracy_best": metric.get("accuracy", {}).get("best"),
                        "accuracy_final_test": metric.get("accuracy", {}).get("final_test"),
                        "generalization_gap_mean": metric.get("accuracy", {}).get("generalization_gap_mean"),
                        "precision": metric.get("accuracy", {}).get("precision"),
                        "recall": metric.get("accuracy", {}).get("recall"),
                        "f1_score": metric.get("accuracy", {}).get("f1_score"),
                        "balanced_accuracy": metric.get("accuracy", {}).get("balanced_accuracy"),
                        "confusion_matrix": metric.get("accuracy", {}).get("confusion_matrix"),
                        "false_positive_rate": metric.get("accuracy", {}).get("false_positive_rate"),
                        "false_negative_rate": metric.get("accuracy", {}).get("false_negative_rate"),
                        "specificity": metric.get("accuracy", {}).get("specificity"),
                        "mcc": metric.get("accuracy", {}).get("mcc"),
                        "throughput_samples_s": metric.get("timing", {}).get("throughput_samples_s"),
                        "train_throughput_samples_s": metric.get("timing", {}).get("train_throughput_samples_s"),
                        "test_throughput_samples_s": metric.get("timing", {}).get("test_throughput_samples_s"),
                        "latency_ms": metric.get("timing", {}).get("latency_ms"),
                        "train_latency_ms": metric.get("timing", {}).get("train_latency_ms"),
                        "test_latency_ms": metric.get("timing", {}).get("test_latency_ms"),
                        "latency_p95_ms": metric.get("timing", {}).get("latency_p95_ms"),
                        "latency_p99_ms": metric.get("timing", {}).get("latency_p99_ms"),
                        "latency_jitter_ms": metric.get("timing", {}).get("latency_jitter_ms"),
                        "train_cycles_per_sample": metric.get("timing", {}).get("train_cycles_per_sample"),
                        "test_cycles_per_sample": metric.get("timing", {}).get("test_cycles_per_sample"),
                        "latency_tail_source": metric.get("timing", {}).get("latency_tail_source"),
                        "train_latency_p95_ms": metric.get("timing", {}).get("train_latency_p95_ms"),
                        "test_latency_p95_ms": metric.get("timing", {}).get("test_latency_p95_ms"),
                        "train_latency_p99_ms": metric.get("timing", {}).get("train_latency_p99_ms"),
                        "test_latency_p99_ms": metric.get("timing", {}).get("test_latency_p99_ms"),
                        "train_latency_jitter_ms": metric.get("timing", {}).get("train_latency_jitter_ms"),
                        "test_latency_jitter_ms": metric.get("timing", {}).get("test_latency_jitter_ms"),
                        "train_duration_s": metric.get("timing", {}).get("train_duration_s"),
                        "test_duration_s": metric.get("timing", {}).get("test_duration_s"),
                        "train_energy_uj_per_sample": metric.get("power", {}).get("train_energy_uj_per_sample"),
                        "test_energy_uj_per_sample": metric.get("power", {}).get("test_energy_uj_per_sample"),
                        "train_power_mean_w": metric.get("power", {}).get("train_power_mean_w"),
                        "test_power_mean_w": metric.get("power", {}).get("test_power_mean_w"),
                        "train_power_p95_w": metric.get("power", {}).get("train_power_p95_w"),
                        "test_power_p95_w": metric.get("power", {}).get("test_power_p95_w"),
                        "train_power_p99_w": metric.get("power", {}).get("train_power_p99_w"),
                        "test_power_p99_w": metric.get("power", {}).get("test_power_p99_w"),
                        "train_power_max_w": metric.get("power", {}).get("train_power_max_w"),
                        "test_power_max_w": metric.get("power", {}).get("test_power_max_w"),
                        "train_current_mean_a": metric.get("power", {}).get("train_current_mean_a"),
                        "test_current_mean_a": metric.get("power", {}).get("test_current_mean_a"),
                        "train_current_p95_a": metric.get("power", {}).get("train_current_p95_a"),
                        "test_current_p95_a": metric.get("power", {}).get("test_current_p95_a"),
                        "train_current_p99_a": metric.get("power", {}).get("train_current_p99_a"),
                        "test_current_p99_a": metric.get("power", {}).get("test_current_p99_a"),
                        "train_current_max_a": metric.get("power", {}).get("train_current_max_a"),
                        "test_current_max_a": metric.get("power", {}).get("test_current_max_a"),
                        "transport_health": transport_health,
                        "perfect_serial": transport_health.get("perfect_serial") if isinstance(transport_health, dict) else None,
                        "serial_certification": serial_certification,
                        "memory": metric.get("memory"),
                        "provenance": metric.get("provenance"),
                        "environment": merged_environment(metric.get("environment"), device_cfg),
                }
                row["run_lineage_evidence"] = row_run_lineage_status(row)
                rows.append(row)
    matrix_completeness = build_matrix_completeness(report, rows)
    publication_preset = publication_matrix_preset_validation(report)
    repetition_evidence = build_repetition_evidence(rows)
    run_lineage_evidence = build_run_lineage_evidence(rows)
    statistical_rigor_evidence = build_statistical_rigor_evidence(rows)
    label_contract = build_label_contract_summary(rows)
    worst_cell_highlights = build_worst_cell_highlights(rows)
    serial_certification = build_serial_certification_summary(rows)
    transport_performance_evidence = build_transport_performance_evidence(rows)
    runtime_phase_evidence = build_runtime_phase_evidence(rows)
    power_evidence = build_power_evidence(rows)
    resource_efficiency_evidence = build_resource_efficiency_evidence(report, rows)
    schema_validation = build_schema_validation_summary(report)
    wall_clock_summary = build_wall_clock_summary(report)
    summary_parts = {
        "matrix_completeness": matrix_completeness,
        "publication_preset_validation": publication_preset,
        "repetition_evidence": repetition_evidence,
        "run_lineage_evidence": run_lineage_evidence,
        "statistical_rigor_evidence": statistical_rigor_evidence,
        "label_contract": label_contract,
        "worst_cell_highlights": worst_cell_highlights,
        "serial_certification": serial_certification,
        "transport_performance_evidence": transport_performance_evidence,
        "runtime_phase_evidence": runtime_phase_evidence,
        "power_evidence": power_evidence,
        "resource_efficiency_evidence": resource_efficiency_evidence,
        "schema_validation": schema_validation,
        "wall_clock_summary": wall_clock_summary,
    }
    summary = {
        "devices": len(report.get("devices", {})),
        "result_files": result_files,
        "runs": {
            "successful": successful_runs,
            "failed": failed_runs,
            "total": successful_runs + failed_runs,
        },
        "metrics": rows,
        "matrix_completeness": matrix_completeness,
        "publication_preset_validation": publication_preset,
        "repetition_evidence": repetition_evidence,
        "run_lineage_evidence": run_lineage_evidence,
            "statistical_rigor_evidence": statistical_rigor_evidence,
            "label_contract": label_contract,
            "worst_cell_highlights": worst_cell_highlights,
            "serial_certification": serial_certification,
        "pipeline_modes": build_pipeline_mode_summary(rows),
        "transport_performance_evidence": transport_performance_evidence,
        "runtime_phase_evidence": runtime_phase_evidence,
        "power_evidence": power_evidence,
        "resource_efficiency_evidence": resource_efficiency_evidence,
        "wall_clock_summary": wall_clock_summary,
        "schema_validation": schema_validation,
        "evidence_matrix": build_evidence_matrix(rows, summary_parts),
        "pipeline_comparisons": build_pipeline_comparisons(rows),
        "pipeline_comparison_diagnostics": build_pipeline_comparison_diagnostics(rows),
        "mcu_transport_comparisons": build_mcu_transport_comparisons(rows),
        "mcu_transport_comparison_diagnostics": build_mcu_transport_comparison_diagnostics(rows),
        "evaluation_audit": {},
    }
    summary["evidence_bundle_index"] = build_evidence_bundle_index({**report, "summary": summary}, rows)
    summary["remaining_bench_proof"] = build_remaining_bench_proof_audit({**report, "summary": summary})
    publish_summary_status_aliases(summary)
    return summary

def refresh_schema_validation(report: dict[str, Any]) -> None:
    report["schema"] = workload_report_schema_record()
    report["transport_abi"] = transport_abi_schema_record()
    report["device_profiles"] = device_profiles_schema_record()
    report["metric_catalog"] = metric_catalog_schema_record()
    report["requirement_trace"] = requirement_trace_schema_record()
    validation_errors = validate_workload_report_shape(report)
    publication_candidate = {
        **report,
        "schema_validation": {
            "status": "ok" if not validation_errors else "failed",
            "errors": validation_errors,
            "publication_status": "not_requested",
            "publication_errors": [],
        },
    }
    publication_errors = validate_publication_workload_report(publication_candidate)
    publication_ready = (
        isinstance(report.get("summary"), dict)
        and report["summary"].get("publication_ready") == "ok"
        and not publication_errors
    )
    publication_status = "ok" if publication_ready else "not_ready" if publication_errors else "failed"
    report["schema_validation"] = {
        "status": "ok" if not validation_errors else "failed",
        "errors": validation_errors,
        "publication_status": publication_status,
        "publication_errors": publication_errors,
        "publication_error_count": len(publication_errors),
        "publication_dry_run": True,
    }
    summary = report.get("summary")
    if isinstance(summary, dict):
        summary["schema_validation"] = build_schema_validation_summary(report)
        rows = [row for row in summary.get("metrics", []) if isinstance(row, dict)]
        parts = {
            "matrix_completeness": summary.get("matrix_completeness", {}),
            "repetition_evidence": summary.get("repetition_evidence", {}),
            "run_lineage_evidence": summary.get("run_lineage_evidence", {}),
            "statistical_rigor_evidence": summary.get("statistical_rigor_evidence", {}),
            "label_contract": summary.get("label_contract", {}),
            "serial_certification": summary.get("serial_certification", {}),
            "transport_performance_evidence": summary.get("transport_performance_evidence", {}),
            "runtime_phase_evidence": summary.get("runtime_phase_evidence", {}),
            "power_evidence": summary.get("power_evidence", {}),
            "resource_efficiency_evidence": summary.get("resource_efficiency_evidence", {}),
            "schema_validation": summary.get("schema_validation", {}),
        }
        summary["evidence_matrix"] = build_evidence_matrix(rows, parts)
        summary["evidence_bundle_index"] = build_evidence_bundle_index(report, rows)
        summary["remaining_bench_proof"] = build_remaining_bench_proof_audit(report)
        publish_summary_status_aliases(summary)
        refresh_evaluation_audit(report)

@dataclass
class RunnerDeps:
    """Injectable dependencies for the ESP32-paper runner.

    Each default lazily resolves the current module global, so existing tests that
    monkeypatch backend.app.project_workloads.<name> keep working unchanged, while new
    code/tests can pass explicit overrides instead of patching. This decouples the runner
    from the flat-module namespace (prerequisite for splitting this module into a package).
    """

    check_device_mapping: Callable = field(default_factory=lambda: _pw.check_device_mapping)
    check_serial_preflight: Callable = field(default_factory=lambda: _pw.check_serial_preflight)
    select_devices: Callable = field(default_factory=lambda: _pw.select_devices)
    project_record: Callable = field(default_factory=lambda: _pw.project_record)
    stage_images: Callable = field(default_factory=lambda: _pw.stage_images)
    isolate_device_power: Callable = field(default_factory=lambda: _pw.isolate_device_power)
    power_down_device: Callable = field(default_factory=lambda: _pw.power_down_device)
    result_metrics_for_phase: Callable = field(default_factory=lambda: _pw.result_metrics_for_phase)
    verify_espidf_only_firmware_contract: Callable = field(
        default_factory=lambda: _pw.verify_espidf_only_firmware_contract)
    serial_availability_snapshot: Callable = field(default_factory=lambda: _pw.serial_availability_snapshot)
    run_command: Callable = field(default_factory=lambda: _pw.run_command)
    mcu_transport_record: Callable = field(default_factory=lambda: _pw.mcu_transport_record)
    PROJECT: Path = field(default_factory=lambda: _pw.PROJECT)
    FIRMWARE_DIR: Path = field(default_factory=lambda: _pw.FIRMWARE_DIR)
    RESULTS_DIR: Path = field(default_factory=lambda: _pw.RESULTS_DIR)

def execution_cell_result_evidence_valid(previous_cell: dict[str, Any], fresh_cell: dict[str, Any]) -> bool:
    phase = previous_cell.get("phase")
    if phase not in {"smoke", "study"}:
        return False
    repetition = previous_cell.get("repetition_summary")
    if not isinstance(repetition, dict) or repetition.get("retry_needed") is True:
        return False
    result_files = previous_cell.get("result_files")
    if not isinstance(result_files, list):
        return False
    if fresh_cell.get("dry_run") is True:
        return repetition.get("status") in {"ok", "dry_run"} and repetition.get("retry_needed") is False
    if repetition.get("status") == "dry_run" and not result_files:
        return False
    if not result_files:
        return False
    metrics: list[dict[str, Any]] = []
    for result_file in result_files:
        if not isinstance(result_file, str) or not result_file.strip():
            return False
        path = PROJECT_ROOT / result_file
        if not path.exists():
            return False
        try:
            metrics.append(extract_result_metrics(path))
        except Exception:
            return False
    summary = repetition_summary_for_metrics(
        metrics=metrics,
        requested=int(fresh_cell.get("runs") or 0),
        run_index_start=int(fresh_cell.get("run_index_start") or 1),
        models=list(fresh_cell.get("models") or []),
        dry_run=False,
        command_failed=False,
    )
    return summary.get("status") == "ok" and summary.get("retry_needed") is False

def load_resumable_execution_ledger(run_dir: Path, fresh: dict[str, Any]) -> dict[str, Any]:
    path = run_dir / EXECUTION_LEDGER_FILE
    resume = {
        "status": "fresh",
        "artifact": artifact_record(path),
        "reused_cells": 0,
        "reused_phases": [],
        "ignored_cells": [],
        "policy": "reuse_ok_smoke_and_study_cells_when_plan_sha256_matches",
    }
    if not path.exists():
        fresh["resume"] = resume
        return fresh
    try:
        previous = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        resume.update({"status": "ignored_corrupt", "error": str(exc)})
        fresh["resume"] = resume
        return fresh
    if not isinstance(previous, dict) or previous.get("schema_id") != EXECUTION_LEDGER_SCHEMA_ID:
        resume["status"] = "ignored_schema"
        fresh["resume"] = resume
        return fresh
    if previous.get("plan_sha256") != fresh.get("plan_sha256"):
        resume.update(
            {
                "status": "ignored_plan_mismatch",
                "previous_plan_sha256": previous.get("plan_sha256"),
                "current_plan_sha256": fresh.get("plan_sha256"),
            }
        )
        fresh["resume"] = resume
        return fresh
    previous_cells = {
        cell.get("id"): cell
        for cell in previous.get("cells", [])
        if isinstance(cell, dict) and cell.get("id")
    }
    reused = 0
    phases: set[str] = set()
    for cell in fresh.get("cells", []):
        if not isinstance(cell, dict):
            continue
        previous_cell = previous_cells.get(cell.get("id"))
        if not isinstance(previous_cell, dict):
            continue
        repetition = previous_cell.get("repetition_summary")
        retry_needed = isinstance(repetition, dict) and repetition.get("retry_needed") is True
        if (
            previous_cell.get("status") == "ok"
            and previous_cell.get("phase") in {"smoke", "study"}
            and not retry_needed
        ):
            if execution_cell_result_evidence_valid(previous_cell, cell):
                cell.update(previous_cell)
                cell["resume_reused"] = True
                reused += 1
                phases.add(str(cell.get("phase")))
            else:
                resume["ignored_cells"].append(
                    {
                        "id": previous_cell.get("id"),
                        "reason": "result_evidence_invalid_or_missing",
                    }
                )
        elif previous_cell.get("phase") in {"build", "stage", "flash"} and isinstance(
            previous_cell.get("artifact_proof"), dict
        ):
            cell["previous_artifact_proof"] = previous_cell["artifact_proof"]
            cell["previous_status"] = previous_cell.get("status")
            phases.add(str(cell.get("phase")))
    resume.update(
        {
            "status": "resumed" if reused else "matched_no_reusable_cells",
            "reused_cells": reused,
            "reused_phases": sorted(phases),
            "previous_updated_at": previous.get("updated_at"),
        }
    )
    fresh["resume"] = resume
    refresh_execution_ledger_status({"execution_ledger": fresh})
    return fresh

def mark_execution_cell(
    report: dict[str, Any],
    cell_id: str,
    status: str,
    *,
    error: str | None = None,
    tag_prefix: str | None = None,
    log_file: str | None = None,
    result_files: list[str] | None = None,
    artifact_proof: dict[str, Any] | None = None,
) -> None:
    cell = _ledger_cell(report, cell_id)
    if cell is None:
        return
    now = now_iso()
    if status == "running":
        cell["attempts"] = int(cell.get("attempts") or 0) + 1
        cell["started_at"] = now
        cell["finished_at"] = None
        cell["duration_s"] = None
        cell["error"] = None
    elif status in {"ok", "partial", "failed", "skipped", "stopped"}:
        started = cell.get("started_at")
        cell["finished_at"] = now
        if started:
            try:
                start_dt = datetime.fromisoformat(str(started))
                end_dt = datetime.fromisoformat(now)
                cell["duration_s"] = max(0.0, round((end_dt - start_dt).total_seconds(), 3))
            except ValueError:
                cell["duration_s"] = None
        if error:
            cell["error"] = error
    cell["status"] = status
    if tag_prefix is not None:
        cell["tag_prefix"] = tag_prefix
    if log_file is not None:
        cell["log_file"] = log_file
    if result_files is not None:
        cell["result_files"] = list(result_files)
    if artifact_proof is not None:
        cell["artifact_proof"] = artifact_proof
    refresh_execution_ledger_status(report)

def close_running_execution_cells(report: dict[str, Any], status: str, error: str | None = None) -> None:
    ledger = report.get("execution_ledger")
    if not isinstance(ledger, dict):
        return
    for cell in ledger.get("cells", []):
        if isinstance(cell, dict) and cell.get("status") == "running":
            mark_execution_cell(report, str(cell.get("id")), status, error=error)

def skip_pending_device_cells(report: dict[str, Any], device: str, reason: str) -> None:
    ledger = report.get("execution_ledger")
    if not isinstance(ledger, dict):
        return
    for cell in ledger.get("cells", []):
        if (
            isinstance(cell, dict)
            and cell.get("device") == device
            and cell.get("status") == "pending"
        ):
            mark_execution_cell(report, str(cell.get("id")), "skipped", error=reason)

def ingest_sidecar_phase_result(path: Path, *, output_dir: Path | None = None) -> dict[str, Any]:
    data = load_json(path)
    errors: list[str] = []
    if data.get("schema_id") != "esp32-streamer.phase-result.v1":
        errors.append("schema_id_invalid")
    if data.get("phase") not in {"train", "test"}:
        errors.append("phase_invalid")
    if data.get("status") not in {"ok", "dry_run"}:
        errors.append("status_not_certifying")
    root = output_dir or path.parent
    root.mkdir(parents=True, exist_ok=True)
    normalized = sidecar_phase_result_to_runner_result(data)
    normalized_path = root / f"{path.stem}.esp32-paper-result.json"
    normalized_path.write_text(json.dumps(normalized, indent=2, sort_keys=True), encoding="utf-8")
    metric = extract_result_metrics(normalized_path)
    evidence = {
        "schema": "esp32-paper-sidecar-phase-result-ingestion.v1",
        "status": "ok" if not errors else "failed",
        "source": artifact_record(path),
        "normalized_result": artifact_record(normalized_path),
        "source_schema": data.get("schema_id"),
        "phase": data.get("phase"),
        "sidecar_status": data.get("status"),
        "errors": errors,
        "policy": "sidecar phase results are normalized into the existing ESP32_Paper result shape before metric extraction",
    }
    metric["sidecar_phase_ingestion"] = evidence
    metric.setdefault("configuration", {})["mcu_transport"] = "rust"
    return {"schema": evidence["schema"], "status": evidence["status"], "evidence": evidence, "metric": metric}

def sidecar_payload_frame_rows(plan: dict[str, Any]) -> list[tuple[int, int, bool, bytes]]:
    """Build deterministic ABI-shaped payload frames for sidecar engine certification."""
    dataset_frames = sidecar_dataset_payload_frame_rows(plan)
    if dataset_frames is not None:
        return dataset_frames
    samples = int(plan.get("sample_count") or 0)
    if samples <= 0:
        return []
    payload_format = str(plan.get("payload_format") or "bitpack")
    nfeat = max(1, int(plan.get("nfeat") or SIDECAR_DEFAULT_NFEAT))
    batch_records = max(1, int(plan.get("batch_records") or 1))
    frames: list[tuple[int, int, bool, bytes]] = []
    remaining = samples
    sample_index = 0
    if payload_format == "raw":
        for _ in range(samples):
            label = sample_index & 1
            payload = bytearray(struct.pack("<HBB", nfeat, label, 1))
            for feature in range(nfeat):
                value = 1.0 if ((sample_index + feature) & 1) else 0.0
                payload.extend(struct.pack("<f", value))
            frames.append((SIDECAR_FRAME_TYPE_RAW_SAMPLE, 1, True, bytes(payload)))
            sample_index += 1
        return frames

    packed_bytes = (nfeat + 7) // 8
    while remaining > 0:
        count = min(batch_records, remaining)
        payload = bytearray(struct.pack("<HH", count, nfeat))
        for _ in range(count):
            payload.append(sample_index & 1)
            for byte_index in range(packed_bytes):
                payload.append((sample_index * 31 + byte_index * 17) & 0xFF)
            sample_index += 1
        frames.append((SIDECAR_FRAME_TYPE_BATCH_BITPACK, count, True, bytes(payload)))
        remaining -= count
    return frames

def write_sidecar_payload_frames(path: Path, plan: dict[str, Any]) -> dict[str, Any]:
    frames = sidecar_payload_frame_rows(plan)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as fh:
        fh.write(SIDECAR_PAYLOAD_FRAMES_MAGIC)
        for frame_type, samples, checksummed, payload in frames:
            fh.write(struct.pack("<IBBHI", samples, frame_type, int(checksummed), 0, len(payload)))
            fh.write(payload)
    artifact = artifact_record(path)
    return {
        "schema_id": SIDECAR_PAYLOAD_FRAMES_SCHEMA,
        "path": str(path),
        "rel_path": artifact["path"],
        "sha256": artifact["sha256"],
        "frame_count": len(frames),
        "sample_count": sum(samples for _, samples, _, _ in frames),
        "payload_bytes": sum(len(payload) for _, _, _, payload in frames),
        "source": (
            "dataset_csv_split_rows"
            if isinstance(plan.get("dataset_split_index"), dict)
            and plan["dataset_split_index"].get("status") == "ok"
            else "abi_shaped_certification_payloads"
        ),
        "format": "PRMPAY1 little-endian records: samples:u32 frame_type:u8 checksummed:u8 reserved:u16 len:u32 payload",
    }

def run_sidecar_delegated_phase(
    mcu_transport: dict[str, Any],
    device_manager,
    cfg: dict[str, Any],
    *,
    device: str,
    phase_name: str,
    dataset: str | None,
    transport: str | None,
    model: str,
    run_index: int,
    tag_prefix: str,
    run_dir: Path,
    sample_count: int | None = None,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    binary = mcu_transport.get("binary")
    result: dict[str, Any] = {
        "schema": "esp32-paper-sidecar-delegated-phase-run.v1",
        "status": "pending",
        "device": device,
        "phase": phase_name,
        "dataset": dataset,
        "transport": transport,
        "model": model,
        "run_index": run_index,
        "tag_prefix": tag_prefix,
        "binary": binary,
        "phase_check": None,
        "serial_lease": None,
        "payload_plan": None,
        "payload_frames": None,
        "payload_manifest": None,
        "sidecar_result": None,
        "ingestion": None,
        "errors": [],
    }
    if not binary:
        result.update({"status": "failed", "errors": ["sidecar_binary_missing"]})
        return result
    output_dir = run_dir / "sidecar_results"
    output_dir.mkdir(parents=True, exist_ok=True)
    safe_model = re.sub(r"[^A-Za-z0-9_.-]+", "_", model).strip("_") or "model"
    result_path = output_dir / f"{tag_prefix}{safe_model}_{phase_name}_{run_index}.phase-result.json"
    payload_manifest_path = output_dir / f"{tag_prefix}{safe_model}_{phase_name}_{run_index}.payload-manifest.json"
    payload_frames_path = output_dir / f"{tag_prefix}{safe_model}_{phase_name}_{run_index}.payload-frames.bin"
    port = str(cfg.get("serial_port") or "")
    baud = int(cfg.get("runner_baud") or cfg.get("baud") or 0)
    lease_evidence = sidecar_delegation_serial_lease_probe(
        device_manager,
        cfg,
        device=device,
        phase_name=phase_name,
        dry_run=False,
    )
    result["serial_lease"] = lease_evidence
    try:
        if lease_evidence.get("status") == "failed":
            result["errors"].extend(lease_evidence.get("errors") or ["serial_lease_acquire_failed"])
            result["status"] = "failed"
            return result
        payload_plan = sidecar_phase_payload_plan(
            cfg,
            phase_name=phase_name,
            dataset=dataset,
            transport=transport,
            sample_count=sample_count,
        )
        result["payload_plan"] = payload_plan
        payload_frames = write_sidecar_payload_frames(payload_frames_path, payload_plan)
        result["payload_frames"] = {**artifact_record(payload_frames_path), "content": payload_frames}
        payload_manifest = write_sidecar_payload_manifest(
            payload_manifest_path,
            device=device,
            phase_name=phase_name,
            dataset=dataset,
            transport=transport,
            model=model,
            run_index=run_index,
            sample_count=int(payload_plan["sample_count"]),
            frame_count=int(payload_plan["frame_count"]),
            payload_bytes=int(payload_plan["payload_bytes"]),
            payload_frames=payload_frames,
        )
        result["payload_manifest"] = {**artifact_record(payload_manifest_path), "content": payload_manifest}
        request = {
            "schema_id": "esp32-streamer.phase-request.v1",
            "device": device,
            "phase": phase_name,
            "dataset": dataset,
            "transport": transport,
            "model": model,
            "run_index": run_index,
            "tag_prefix": tag_prefix,
            "port": port,
            "baud": baud,
            "window": int(cfg.get("runner_window") or 64),
            "queue_capacity": firmware_queue_capacity_for_drill(cfg),
            "samples": int(payload_plan["sample_count"]),
            "dry_run": False,
            "result_path": str(result_path),
            "payload_manifest": str(payload_manifest_path),
            "serial_lease": lease_evidence.get("request_fields"),
        }
        phase_check = run_mcu_transport_phase_check(
            binary,
            request,
            timeout_s=timeout_s,
            request_dir=run_dir / "sidecar_requests",
        )
        result["phase_check"] = phase_check
        if phase_check.get("status") == "failed":
            result["errors"].extend(phase_check.get("errors") or ["sidecar_phase_failed"])
        if not result_path.exists():
            result["errors"].append("sidecar_result_missing")
        else:
            result["sidecar_result"] = artifact_record(result_path)
            ingestion = ingest_sidecar_phase_result(result_path, output_dir=output_dir / "normalized")
            result["ingestion"] = ingestion
            if ingestion.get("status") != "ok":
                result["errors"].extend(ingestion.get("evidence", {}).get("errors") or ["sidecar_ingestion_failed"])
        result["status"] = "ok" if not result["errors"] else "failed"
        return result
    finally:
        result["serial_lease"] = release_sidecar_delegation_serial_lease(device_manager, cfg, lease_evidence)
        if result["serial_lease"].get("released") is False:
            result["errors"].extend(result["serial_lease"].get("errors") or ["serial_lease_release_failed"])
            result["status"] = "failed"

def run_sidecar_delegated_cell(
    mcu_transport: dict[str, Any],
    device_manager,
    cfg: dict[str, Any],
    *,
    device: str,
    kind: str,
    dataset: str | None,
    transport: str | None,
    models: list[str],
    runs: int,
    seed: int,
    tag_prefix: str,
    run_dir: Path,
    run_index_start: int = 1,
    train_samples: int | None = None,
    test_samples: int | None = None,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    phase_runs: list[dict[str, Any]] = []
    certifying_ingestions: list[dict[str, Any]] = []
    errors: list[str] = []
    phase_sequence = ("train", "test")

    for model in models:
        for repetition in range(max(0, runs)):
            run_index = run_index_start + repetition
            for phase_name in phase_sequence:
                phase_sample_count = train_samples if phase_name == "train" else test_samples
                phase_run = run_sidecar_delegated_phase(
                    mcu_transport,
                    device_manager,
                    cfg,
                    device=device,
                    phase_name=phase_name,
                    dataset=dataset,
                    transport=transport,
                    model=model,
                    run_index=run_index,
                    tag_prefix=tag_prefix,
                    run_dir=run_dir,
                    sample_count=phase_sample_count,
                    timeout_s=timeout_s,
                )
                phase_runs.append(phase_run)
                if phase_run.get("status") != "ok":
                    errors.extend(str(error) for error in (phase_run.get("errors") or ["sidecar_phase_failed"]))
                if phase_name == "test" and isinstance(phase_run.get("ingestion"), dict):
                    certifying_ingestions.append(phase_run["ingestion"])

    if runs <= 0:
        errors.append("runs_must_be_positive")
    if not models:
        errors.append("models_missing")
    if not certifying_ingestions:
        errors.append("test_phase_ingestion_missing")

    record = sidecar_ingested_record(
        device=device,
        kind=kind,
        dataset=dataset,
        transport=transport,
        models=models,
        runs=runs,
        seed=seed,
        tag_prefix=tag_prefix,
        ingestions=certifying_ingestions,
    )
    evidence = {
        "schema": "esp32-paper-sidecar-delegated-cell.v1",
        "status": "ok" if record["status"] == "ok" and not errors else "failed",
        "kind": kind,
        "device": device,
        "dataset": dataset,
        "transport": transport,
        "models": list(models),
        "runs": runs,
        "seed": seed,
        "tag_prefix": tag_prefix,
        "train_samples": train_samples,
        "test_samples": test_samples,
        "phase_sequence": list(phase_sequence),
        "phase_run_count": len(phase_runs),
        "certifying_phase": "test",
        "certifying_ingestion_count": len(certifying_ingestions),
        "errors": sorted(set(errors)),
        "policy": "execute train and test sidecar phases per model/run; expose test-phase metrics to the existing matrix while retaining all phase evidence",
    }
    record["status"] = evidence["status"]
    record["certifying_result_attribution"] = evidence["status"] == "ok"
    record["sidecar_delegated_cell"] = evidence
    record["sidecar_phase_runs"] = phase_runs
    return record

def run_serial_adapter_benchmark_cell(
    report: dict[str, Any],
    workload: ESP32PaperWorkload,
    cfg: dict[str, Any],
    *,
    device: str,
    run_dir: Path,
    stop_event: threading.Event,
    on_phase: Optional[PhaseCallback] = None,
    on_output: Optional[OutputCallback] = None,
) -> dict[str, Any]:
    cell_id = f"{device}:serial_adapter_benchmark"
    if execution_cell_completed(report, cell_id):
        return report.get("devices", {}).get(device, {}).get("serial_adapter_benchmark", {})
    mark_execution_cell(report, cell_id, "running")
    point_records: list[dict[str, Any]] = []
    for index, point in enumerate(SERIAL_ADAPTER_BENCHMARK_SWEEP, start=1):
        tag_prefix = f"{phase_tag_prefix(run_dir, cfg, None, None, smoke=True)}adapterbench_p{index}_"
        before = {p.name for p in _pw.RESULTS_DIR.glob("experiment_*.json")} if _pw.RESULTS_DIR.exists() else set()
        log_path = run_dir / "logs" / f"serial-adapter-benchmark-{device}-p{index}.log"
        cmd = build_serial_adapter_benchmark_command(
            workload,
            cfg,
            tag_prefix,
            dict(point),
            mcu_transport=report.get("mcu_transport"),
        )
        command_failed = False
        command_error = None
        try:
            run_rec = _pw.run_command(
                cmd,
                cwd=_pw.PROJECT,
                dry_run=workload.dry_run,
                log_path=log_path,
                stop_event=stop_event,
                on_phase=on_phase,
                on_output=on_output,
                base_phase=f"{device}:serial_adapter_benchmark:p{index}",
            )
        except WorkloadError as exc:
            run_rec = exc.record
            command_failed = True
            command_error = str(exc)
        result_bundle = _pw.result_metrics_for_phase(
            before,
            workload.dry_run,
            tag_prefix,
            allow_delta_fallback=False,
        )
        transport = {}
        if result_bundle["metrics"]:
            first_metric = result_bundle["metrics"][0]
            transport = first_metric.get("transport", {}) if isinstance(first_metric, dict) else {}
        point_record = {
            "index": index,
            "config": dict(point),
            "command": cmd,
            "status": "failed" if command_failed else run_rec.get("status") or "ok",
            "returncode": run_rec.get("returncode"),
            "error": command_error,
            "tag_prefix": tag_prefix,
            "log_file": rel(log_path),
            "result_discovery": result_bundle.get("discovery"),
            "result_files": result_bundle.get("result_files", []),
            "metrics_count": len(result_bundle.get("metrics", [])),
            "transport": transport,
        }
        point_records.append(point_record)
    result_path = run_dir / "serial_adapter_benchmarks" / f"{safe_tag_part(device)}.serial-adapter-benchmark.json"
    artifact = serial_adapter_benchmark_from_points(
        device=device,
        cfg=cfg,
        points=point_records,
        result_path=result_path,
    )
    device_report = report.get("devices", {}).get(device)
    if isinstance(device_report, dict):
        device_report["serial_adapter_benchmark_points"] = point_records
        device_report["serial_adapter_benchmark"] = artifact
    final_status = "ok" if artifact.get("status") == "ok" else "partial"
    mark_execution_cell(
        report,
        cell_id,
        final_status,
        error=None if final_status == "ok" else "serial_adapter_benchmark_not_certified",
        tag_prefix=point_records[0].get("tag_prefix") if point_records else None,
        log_file=rel(run_dir / "logs" / f"serial-adapter-benchmark-{device}-p1.log"),
        result_files=[path for point in point_records for path in point.get("result_files", [])],
    )
    if final_status != "ok":
        set_execution_cell_exhaustion_blockers(
            report,
            cell_id,
            [
                {
                    "reason": "serial_adapter_benchmark_not_certified",
                    "artifact_status": artifact.get("status"),
                    "point_count": len(point_records),
                }
            ],
        )
    else:
        set_execution_cell_exhaustion_blockers(report, cell_id, [])
    return artifact

def refresh_evidence_summaries(report: dict[str, Any]) -> None:
    summary = report.get("summary")
    if not isinstance(summary, dict):
        return
    rows = [row for row in summary.get("metrics", []) if isinstance(row, dict)]
    summary["runtime_phase_evidence"] = build_runtime_phase_evidence(rows)
    summary["power_evidence"] = build_power_evidence(rows)
    summary["transport_performance_evidence"] = build_transport_performance_evidence(rows)
    summary["run_lineage_evidence"] = build_run_lineage_evidence(rows)
    summary["statistical_rigor_evidence"] = build_statistical_rigor_evidence(rows)
    summary["label_contract"] = build_label_contract_summary(rows)
    summary["worst_cell_highlights"] = build_worst_cell_highlights(rows)
    summary["resource_efficiency_evidence"] = build_resource_efficiency_evidence(report, rows)
    summary["evidence_bundle_index"] = build_evidence_bundle_index(report, rows)
    parts = {
        "matrix_completeness": summary.get("matrix_completeness", {}),
        "repetition_evidence": summary.get("repetition_evidence", {}),
        "run_lineage_evidence": summary.get("run_lineage_evidence", {}),
        "statistical_rigor_evidence": summary.get("statistical_rigor_evidence", {}),
        "label_contract": summary.get("label_contract", {}),
        "serial_certification": summary.get("serial_certification", {}),
        "transport_performance_evidence": summary.get("transport_performance_evidence", {}),
        "runtime_phase_evidence": summary.get("runtime_phase_evidence", {}),
        "power_evidence": summary.get("power_evidence", {}),
        "resource_efficiency_evidence": summary.get("resource_efficiency_evidence", {}),
        "schema_validation": summary.get("schema_validation", {}),
    }
    summary["evidence_matrix"] = build_evidence_matrix(rows, parts)
    summary["evidence_bundle_index"] = build_evidence_bundle_index(report, rows)
    summary["remaining_bench_proof"] = build_remaining_bench_proof_audit(report)
    publish_summary_status_aliases(summary)

def fail_requested_fault_drill_cells(report: dict[str, Any], workload: ESP32PaperWorkload, devices: dict[str, dict[str, Any]], error: str) -> None:
    for device in devices:
        for drill in workload.fault_drills:
            mark_execution_cell(report, f"{device}:fault_drill:{drill}", "failed", error=error)
