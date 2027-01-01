"""Auto-split layer 2 of project_workloads (topological)."""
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

from .layer1 import *  # noqa: F401,F403
from .layer1 import _execution_cell, _ledger_cell, _pw, _FLASH_BUDGET_CACHE, _PLATFORMIO_CAPABILITY_CACHE, _parse_platformio_integer  # noqa: F401

def build_evaluation_audit(report: dict[str, Any]) -> dict[str, Any]:
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    summary = report.get("summary", {}) if isinstance(report.get("summary"), dict) else {}
    rows = [r for r in report.get("summary", {}).get("metrics", []) if isinstance(r, dict)]
    study_rows = [r for r in rows if r.get("kind") == "study"]
    repeated_rows = study_rows or rows
    requested_runs = int(request.get("runs") or 1)
    matrix = summary.get("matrix_completeness", {}) if isinstance(summary.get("matrix_completeness"), dict) else {}
    serial_availability = report.get("serial_availability", {}) if isinstance(report.get("serial_availability"), dict) else {}
    summary_schema = summary.get("schema_validation") if isinstance(summary.get("schema_validation"), dict) else {}
    report_schema = report.get("schema_validation") if isinstance(report.get("schema_validation"), dict) else {}
    schema_status_value = summary_schema.get("status") or report_schema.get("status")

    def all_success() -> bool:
        return bool(rows) and all(
            isinstance(row.get("runs"), dict)
            and int(row["runs"].get("failed") or 0) == 0
            and int(row["runs"].get("successful") or 0) > 0
            for row in rows
        )

    def repeated_ok() -> bool:
        if requested_runs <= 1 or not repeated_rows:
            return False
        return all(stat_n(row.get("accuracy_final_test")) >= requested_runs for row in repeated_rows)

    def transport_ok() -> bool:
        return bool(rows) and all(
            isinstance(row.get("transport_health"), dict)
            and row["transport_health"].get("rejection_rate") in (0, 0.0)
            for row in rows
        )

    def serial_certification_status() -> str:
        if not rows:
            return "missing"
        base_ok = all(
            isinstance(row.get("transport_health"), dict)
            and row["transport_health"].get("rejection_rate") in (0, 0.0)
            and row["transport_health"].get("bytes_per_sample") is not None
            and row["transport_health"].get("effective_uart_bps") is not None
            and row["transport_health"].get("ack_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("sync_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("write_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("train_ack_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("test_ack_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("train_sync_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("test_sync_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("train_write_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("test_write_timeout_count") in (None, 0, 0.0)
            and row["transport_health"].get("error_count") in (None, 0, 0.0)
            and row["transport_health"].get("backoff_count") in (None, 0, 0.0)
            and row["transport_health"].get("train_backoff_count") in (None, 0, 0.0)
            and row["transport_health"].get("test_backoff_count") in (None, 0, 0.0)
            for row in rows
        )
        strict_ok = base_ok and all(
            isinstance(row.get("transport_health"), dict)
            and row["transport_health"].get("perfect_serial", {}).get("status") == "ok"
            and str(row["transport_health"].get("protocol_stats_source", "")).startswith("firmware_")
            and isinstance(row["transport_health"].get("stats_version"), (int, float))
            and row["transport_health"].get("stats_version") >= 6
            and row["transport_health"].get("sequence_gaps") in (0, 0.0)
            and row["transport_health"].get("duplicate_sequences") in (0, 0.0)
            and row["transport_health"].get("out_of_order_sequences") in (0, 0.0)
            and row["transport_health"].get("ack_count") is not None
            and row["transport_health"].get("done_count") not in (None, 0, 0.0)
            and row["transport_health"].get("firmware_rx_bytes") not in (None, 0, 0.0)
            and row["transport_health"].get("firmware_rx_elapsed_ms") not in (None, 0, 0.0)
            and row["transport_health"].get("queue_high_watermark") is not None
            and row["transport_health"].get("queue_capacity") is not None
            and row["transport_health"].get("queue_high_watermark") <= row["transport_health"].get("queue_capacity")
            and row["transport_health"].get("bad_type_count") in (0, 0.0)
            and row["transport_health"].get("incomplete_count") in (0, 0.0)
            and row["transport_health"].get("overflow_count") in (0, 0.0)
            and row["transport_health"].get("queue_full_count") in (None, 0, 0.0)
            and row["transport_health"].get("uart_driver_fault_count") in (0, 0.0)
            and row["transport_health"].get("uart_rx_fifo_overflow_count") in (0, 0.0)
            and row["transport_health"].get("uart_rx_buffer_full_count") in (0, 0.0)
            and row["transport_health"].get("uart_rx_break_count") in (0, 0.0)
            and row["transport_health"].get("uart_parity_error_count") in (0, 0.0)
            and row["transport_health"].get("uart_frame_error_count") in (0, 0.0)
            and row["transport_health"].get("sync_done_matched") not in (None, 0, 0.0)
            and row["transport_health"].get("sync_done_unmatched") in (0, 0.0)
            for row in rows
        )
        if strict_ok:
            return "ok"
        return "partial" if base_ok or transport_ok() else "missing"

    def serial_availability_status() -> str:
        if not serial_availability:
            return "missing"
        missing = serial_availability.get("missing_expected_ports")
        if isinstance(missing, list):
            return "ok" if not missing else "missing"
        return "ok" if serial_availability.get("status") == "ok" else "missing"

    def raw_onchip_status() -> str:
        requested = request.get("data_pipeline") == "onchip_online_preproc"
        if not requested:
            return "missing"
        expected_devices = set(
            report.get("experiment_design", {})
            .get("factors", {})
            .get("devices", [])
        )
        if not expected_devices:
            expected_devices = set(report.get("devices", {}).keys())
        raw_rows = [
            row
            for row in rows
            if row.get("data_pipeline") == "onchip_online_preproc"
            and row.get("stream_encoding") == "raw_float"
        ]
        raw_devices = {row.get("device") for row in raw_rows if row.get("device")}
        devices_ok = not expected_devices or expected_devices.issubset(raw_devices)
        ok = bool(rows) and devices_ok and all(
            isinstance(row.get("onchip_attestation"), dict)
            and row["onchip_attestation"].get("status") == "ok"
            for row in rows
        )
        return "ok" if ok else "partial" if rows else "missing"

    def bench_power_ok() -> bool:
        return bool(rows) and all(
            isinstance(row.get("bench_power"), dict)
            and row["bench_power"].get("certifying") is True
            and row["bench_power"].get("certification_mode") == "model_phase_label"
            and isinstance(row["bench_power"].get("phases"), dict)
            and {"train", "infer"}.issubset(set(row["bench_power"]["phases"]))
            for row in rows
        )

    def precision_recall_ok() -> bool:
        return bool(rows) and all(
            row.get("precision") is not None and row.get("recall") is not None and row.get("f1_score") is not None for row in rows
        )

    def train_test_timing_ok() -> bool:
        return bool(rows) and all(
            stats_populated(row.get("train_throughput_samples_s"))
            and stats_populated(row.get("test_throughput_samples_s"))
            and stats_populated(row.get("train_latency_ms"))
            and stats_populated(row.get("test_latency_ms"))
            for row in rows
        )

    def field_present(value: Any) -> bool:
        if isinstance(value, dict) and "n" in value and "mean" in value:
            return stats_populated(value)
        return value is not None

    def any_row_fields(*keys: str) -> bool:
        return any(any(field_present(row.get(key)) for key in keys) for row in rows)

    def all_row_fields(*keys: str) -> bool:
        return bool(rows) and all(all(field_present(row.get(key)) for key in keys) for row in rows)

    def confusion_status() -> str:
        keys = ("confusion_matrix", "false_positive_rate", "false_negative_rate", "specificity", "mcc")
        if all_row_fields(*keys):
            return "ok"
        return "partial" if any_row_fields(*keys) else "missing"

    def latency_tail_status() -> str:
        keys = ("latency_p95_ms", "latency_p99_ms", "latency_jitter_ms")
        measured_sources = {"firmware", "per_sample", "firmware_per_sample", "host_per_sample"}
        if bool(rows) and all(
            stats_populated(row.get(key))
            for row in rows
            for key in keys
        ) and all(row.get("latency_tail_source") in measured_sources for row in rows):
            return "ok"
        return "partial" if any_row_fields(*keys) else "missing"

    def transport_performance_status() -> str:
        evidence = summary.get("transport_performance_evidence")
        if not isinstance(evidence, dict):
            return "missing"
        if evidence.get("status") == "ok" and evidence.get("ack_done_timing_rows") == evidence.get("rows"):
            return "ok"
        if evidence.get("rows") or evidence.get("host_timing_rows") or evidence.get("ack_done_timing_rows"):
            return "partial"
        return "missing"

    def serial_adapter_benchmark_status() -> str:
        evidence = summary.get("transport_performance_evidence")
        if isinstance(evidence, dict) and isinstance(evidence.get("serial_adapter_benchmark"), dict):
            return evidence["serial_adapter_benchmark"].get("status") or "missing"
        return "missing"

    def dataset_hash_status() -> str:
        ok = bool(rows) and all(
            isinstance(row.get("provenance"), dict)
            and row["provenance"].get("dataset_sha256")
            and row["provenance"].get("split_sha256")
            and row["provenance"].get("class_distribution") is not None
            for row in rows
        )
        if ok:
            return "ok"
        return "partial" if request.get("safe_checksum", True) else "missing"

    def run_lineage_status() -> str:
        evidence = summary.get("run_lineage_evidence") if isinstance(summary.get("run_lineage_evidence"), dict) else {}
        return evidence.get("status") or "missing"

    def statistical_rigor_status() -> str:
        evidence = summary.get("statistical_rigor_evidence") if isinstance(summary.get("statistical_rigor_evidence"), dict) else {}
        return evidence.get("status") or "missing"

    def environment_status() -> str:
        ok = bool(rows) and all(
            isinstance(row.get("environment"), dict)
            and row["environment"].get("rail_voltage_mV") is not None
            and row["environment"].get("cpu_frequency_mhz") is not None
            and row["environment"].get("psram_mode") is not None
            for row in rows
        )
        if ok:
            return "ok"
        partial = any(
            isinstance(row.get("environment"), dict)
            and any(
                row["environment"].get(key) is not None
                for key in ("rail_voltage_mV", "cpu_frequency_mhz", "temperature_c", "psram_mode")
            )
            for row in rows
        )
        return "partial" if partial else "missing"

    checks = [
        {
            "name": "schema_validation",
            "status": schema_status_value or "missing",
            "why": "Publication-ready evidence must validate against the persisted workload, ABI, manifest, requirement, firmware, and ledger schemas.",
        },
        {
            "name": "expected_matrix_complete",
            "status": matrix.get("status") or "missing",
            "why": "Every requested device/smoke and device/dataset/transport study cell must produce result files with the requested run count.",
        },
        {
            "name": "all_runs_successful",
            "status": "ok" if all_success() else "missing",
            "why": "Required before comparing model quality, throughput, or energy.",
        },
        {
            "name": "repeated_run_stddev_ci95",
            "status": "ok" if repeated_ok() else "partial" if rows else "missing",
            "why": "The paper claims statistical robustness over independent runs.",
        },
        {
            "name": "per_run_seed_split_lineage",
            "status": run_lineage_status(),
            "why": "Repeated-run evidence must prove each run's index, seed, dataset hash, and split hash so statistical independence is auditable.",
        },
        {
            "name": "statistical_rigor_methods",
            "status": statistical_rigor_status(),
            "why": "Repeated-run confidence intervals must state confidence level, degrees of freedom, and Student-t method metadata instead of an undocumented normal approximation.",
        },
        {
            "name": "train_test_throughput_latency",
            "status": "ok" if train_test_timing_ok() else "partial" if rows else "missing",
            "why": "The paper compares training throughput, inference/testing throughput, and latency.",
        },
        {
            "name": "bench_energy_per_train_infer_sample",
            "status": "ok" if bench_power_ok() else "partial" if report.get("bench_power_summary") else "missing",
            "why": "Bench-side PPK2 power validates or replaces Joulescope-derived energy per sample.",
        },
        {
            "name": "serial_port_availability",
            "status": serial_availability_status(),
            "why": "All manifest/dashboard serial ports must be visible before a five-board bench matrix can be trusted.",
        },
        {
            "name": "transport_integrity",
            "status": "ok" if transport_ok() else "missing",
            "why": "Frame checksum/format/size rejection rates guard against serial-link artifacts.",
        },
        {
            "name": "serial_link_certification",
            "status": serial_certification_status(),
            "why": "Perfect serial needs firmware V2 stats: zero rejections, gaps, duplicates, out-of-order frames, queue overflow signals, and matched SYNC/ACK evidence.",
        },
        {
            "name": "transport_performance_evidence",
            "status": transport_performance_status(),
            "why": "Transport optimization claims need host write/read latency, ACK/DONE timing, throughput, and contention/fault counters captured per run.",
        },
        {
            "name": "serial_adapter_benchmark",
            "status": serial_adapter_benchmark_status(),
            "why": "The selected USB-UART buffer sizes, timeout settings, and drain behavior must be benchmarked on the actual adapters before claiming near-optimal serial performance.",
        },
        {
            "name": "raw_onchip_preproc_certification",
            "status": raw_onchip_status(),
            "why": "A full raw/on-chip bench claim requires raw float rows, host preprocessing disabled, and firmware-attested device preprocessing.",
        },
        {
            "name": "memory_footprint_heap_fragmentation",
            "status": (
                summary.get("resource_efficiency_evidence", {}).get("status")
                if isinstance(summary.get("resource_efficiency_evidence"), dict)
                else "missing"
            ),
            "why": "Resource-efficiency claims require per-row model memory, heap, fragmentation, stack, and firmware binary size/hash evidence.",
        },
        {
            "name": "precision_recall_f1",
            "status": "ok" if precision_recall_ok() else "partial" if rows else "missing",
            "why": "Accuracy alone can hide class imbalance and false-negative behavior in IDS.",
        },
        {
            "name": "confusion_matrix_fpr_fnr",
            "status": confusion_status(),
            "why": "ESP32_Paper result JSON does not yet export TP/TN/FP/FN, FPR, FNR, specificity, or MCC.",
        },
        {
            "name": "latency_tail_jitter",
            "status": latency_tail_status(),
            "why": "Current result JSON exports average latency; p95/p99 and jitter are needed for real-time gateway claims.",
        },
        {
            "name": "dataset_split_hashes",
            "status": dataset_hash_status(),
            "why": "Safe checksums protect transport payloads, but full split hashes should be archived for paper reproduction.",
        },
        {
            "name": "thermal_voltage_clock_context",
            "status": environment_status(),
            "why": "Rail voltage, CPU frequency, PSRAM mode, and any real temperature source explain cross-board energy/latency differences.",
        },
    ]
    gaps = [item for item in checks if item["status"] != "ok"]
    by_name = {item["name"]: item["status"] for item in checks}
    raw_requested = request.get("data_pipeline") == "onchip_online_preproc"
    publication_gates = [
        "schema_validation",
        "expected_matrix_complete",
        "all_runs_successful",
        "repeated_run_stddev_ci95",
        "per_run_seed_split_lineage",
        "statistical_rigor_methods",
        "train_test_throughput_latency",
        "bench_energy_per_train_infer_sample",
        "serial_port_availability",
        "serial_link_certification",
        "transport_performance_evidence",
        "serial_adapter_benchmark",
        "memory_footprint_heap_fragmentation",
        "precision_recall_f1",
        "confusion_matrix_fpr_fnr",
        "latency_tail_jitter",
        "dataset_split_hashes",
        "thermal_voltage_clock_context",
    ]
    if raw_requested:
        publication_gates.append("raw_onchip_preproc_certification")
    ready = bool(rows) and all(by_name.get(name) == "ok" for name in publication_gates)
    return {
        "paper_metrics_checked": checks,
        "remaining_gaps": gaps,
        "verdict": {
            "publication_ready": "ok" if ready else "missing" if not rows else "partial",
            "serial_transport": by_name.get("serial_link_certification", "missing"),
            "raw_onchip": by_name.get("raw_onchip_preproc_certification", "missing") if raw_requested else "not_requested",
            "matrix": by_name.get("expected_matrix_complete", "missing"),
            "blocking_gaps": len(gaps),
            "required_gates": publication_gates,
        },
        "recommended_next_bench_steps": [
            "Rebuild/flash the current ESP32_Paper firmware and verify firmware_v6 protocol stats with zero UART driver faults on every board.",
            "Run and archive the firmware-attested raw on-chip preprocessing matrix across all five boards.",
            "Run enough repeats for stddev and CI95 on every requested study cell.",
            "Verify p95/p99 latency, jitter, confusion matrix, IDS rates, dataset hashes, rail voltage, CPU clock, and PSRAM context are present in the final report.",
            "Attach a real temperature sensor/source if temperature-normalized comparisons are required.",
            "Run the full 10-run BO-TM/VTM/BNN matrix on both datasets across all five boards.",
        ],
    }

def publication_gate_verification_hints() -> dict[str, dict[str, Any]]:
    try:
        manifest = requirement_trace_manifest()
    except Exception:
        return {}
    requirements = {
        str(item.get("id")): item
        for item in manifest.get("requirements", [])
        if isinstance(item, dict) and item.get("id")
    }
    hints: dict[str, dict[str, Any]] = {}
    for gate, req_id in PUBLICATION_GATE_REQUIREMENTS.items():
        requirement = requirements.get(req_id)
        if not isinstance(requirement, dict):
            continue
        steps = requirement.get("verification_steps") if isinstance(requirement.get("verification_steps"), list) else []
        step = next((item for item in steps if isinstance(item, dict)), {})
        policy_text = str(step.get("wall_clock_policy") or "").lower()
        command_text = str(step.get("command") or "").lower()
        hardware_required = any(
            token in policy_text or token in command_text
            for token in ("hardware", "bench", "flash", "serial", "power capture", "ppk", "matrix run")
        )
        host_only = any(
            token in policy_text
            for token in ("host-only", "fast schema", "source-only", "before flash", "no flash", "no rebuild")
        ) and not hardware_required
        cost_class = "host_only_fast" if host_only else "hardware_required" if hardware_required else "cached_or_replayable"
        verification_input = {
            "schema": "esp32-paper-publication-verification-input.v1",
            "gate": gate,
            "requirement_id": req_id,
            "requirement_trace_manifest_sha256": requirement_trace_manifest_sha256(),
            "requirement_trace_schema_sha256": requirement_trace_schema_sha256(),
            "requirement_title": requirement.get("title"),
            "requirement_scope": requirement.get("scope"),
            "verification_name": step.get("name"),
            "verification_command": step.get("command"),
            "verification_cache_key": step.get("cache_key"),
            "verification_wall_clock_policy": step.get("wall_clock_policy"),
            "verification_proves": step.get("proves") if isinstance(step.get("proves"), list) else [],
        }
        verification_input_sha256 = stable_json_sha256(verification_input)
        hints[gate] = {
            "requirement_id": req_id,
            "requirement_title": requirement.get("title"),
            "requirement_scope": requirement.get("scope"),
            "verification_name": step.get("name"),
            "verification_command": step.get("command"),
            "verification_cache_key": step.get("cache_key"),
            "verification_wall_clock_policy": step.get("wall_clock_policy"),
            "verification_cost_class": cost_class,
            "verification_hardware_required": hardware_required,
            "verification_proves": step.get("proves") if isinstance(step.get("proves"), list) else [],
            "verification_input": verification_input,
            "verification_input_sha256": verification_input_sha256,
            "verification_input_content_address": f"sha256:{verification_input_sha256}",
        }
    return hints

def build_publication_readiness_profile(report: dict[str, Any], profile: str = "gold") -> dict[str, Any]:
    """Canonical certifying gate for publication-grade ESP32_Paper reports."""
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    summary = report.get("summary", {}) if isinstance(report.get("summary"), dict) else {}
    audit = summary.get("evaluation_audit") if isinstance(summary.get("evaluation_audit"), dict) else build_evaluation_audit(report)
    checks = {
        item.get("name"): item
        for item in audit.get("paper_metrics_checked", [])
        if isinstance(item, dict) and item.get("name")
    }
    verdict = audit.get("verdict") if isinstance(audit.get("verdict"), dict) else {}
    rows = [r for r in summary.get("metrics", []) if isinstance(r, dict)]
    matrix = summary.get("matrix_completeness") if isinstance(summary.get("matrix_completeness"), dict) else {}
    repetition = summary.get("repetition_evidence") if isinstance(summary.get("repetition_evidence"), dict) else {}
    run_lineage = summary.get("run_lineage_evidence") if isinstance(summary.get("run_lineage_evidence"), dict) else {}
    statistical_rigor = summary.get("statistical_rigor_evidence") if isinstance(summary.get("statistical_rigor_evidence"), dict) else {}
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    preset = summary.get("publication_preset_validation") if isinstance(summary.get("publication_preset_validation"), dict) else {}
    remaining_proof = (
        summary.get("remaining_bench_proof")
        if isinstance(summary.get("remaining_bench_proof"), dict)
        else {}
    )
    execution_ledger = report.get("execution_ledger") if isinstance(report.get("execution_ledger"), dict) else {}
    fault_drills = report.get("fault_drills") if isinstance(report.get("fault_drills"), dict) else {}
    devices = report.get("devices") if isinstance(report.get("devices"), dict) else {}
    expected_devices = (
        report.get("experiment_design", {})
        if isinstance(report.get("experiment_design"), dict)
        else {}
    ).get("factors", {})
    expected_device_ids = []
    if isinstance(expected_devices, dict) and isinstance(expected_devices.get("devices"), list):
        expected_device_ids = [str(item) for item in expected_devices["devices"] if item]
    elif devices:
        expected_device_ids = [str(item) for item in devices.keys()]
    observed_devices = sorted({str(row.get("device")) for row in rows if row.get("device")})
    five_device_status = "ok" if len(set(observed_devices)) >= 5 else "partial" if observed_devices else "missing"
    if expected_device_ids and set(expected_device_ids).issubset(set(observed_devices)) and len(set(expected_device_ids)) >= 5:
        five_device_status = "ok"
    ledger_status = execution_ledger.get("status") or ("ok" if execution_ledger.get("cells") else "missing")
    remaining_blockers = (
        remaining_proof.get("blocking_components")
        if isinstance(remaining_proof.get("blocking_components"), list)
        else []
    )
    remaining_cells = sum(
        int(item.get("remaining_cells") or 0)
        for item in remaining_blockers
        if isinstance(item, dict)
    )
    remaining_examples = [
        example
        for item in remaining_blockers
        if isinstance(item, dict)
        for example in (item.get("remaining_examples") if isinstance(item.get("remaining_examples"), list) else [])
        if isinstance(example, dict)
    ][:8]
    next_remaining = (
        remaining_proof.get("next_hardware_group")
        if isinstance(remaining_proof.get("next_hardware_group"), dict)
        else {}
    )
    remaining_batch_summary = (
        next_remaining.get("remaining_batch_summary")
        if isinstance(next_remaining.get("remaining_batch_summary"), dict)
        else {}
    )

    gate_names = list(verdict.get("required_gates") or [])
    extra_gates = {
        "five_device_matrix": {
            "status": five_device_status,
            "why": "Gold publication requires every supported board profile to be represented in the comparison matrix.",
            "source": "summary.metrics.device",
        },
        "execution_ledger": {
            "status": ledger_status,
            "why": "Gold publication requires a resumable, hashable execution ledger for build/flash/smoke/study evidence.",
            "source": "execution_ledger",
        },
        "evidence_matrix": {
            "status": evidence.get("status") or "missing",
            "why": "Gold publication requires the standardized evidence matrix to reconcile matrix, serial, transport, runtime, power, resource, schema, and raw evidence.",
            "source": "summary.evidence_matrix.status",
        },
        "repetition_policy": {
            "status": repetition.get("status") or checks.get("repeated_run_stddev_ci95", {}).get("status") or "missing",
            "why": "Gold publication requires repeated-run statistical evidence with stddev/CI95 per study cell.",
            "source": "summary.repetition_evidence.status",
        },
        "run_lineage_policy": {
            "status": run_lineage.get("status") or checks.get("per_run_seed_split_lineage", {}).get("status") or "missing",
            "why": "Gold publication requires each repeated run to carry seed, run-index, dataset hash, and split hash lineage.",
            "source": "summary.run_lineage_evidence.status",
        },
        "statistical_rigor_policy": {
            "status": statistical_rigor.get("status") or checks.get("statistical_rigor_methods", {}).get("status") or "missing",
            "why": "Gold publication requires confidence intervals to be method-labeled and Student-t based for repeated-run samples.",
            "source": "summary.statistical_rigor_evidence.status",
        },
        "publication_matrix_preset": {
            "status": preset.get("status") or "missing",
            "why": "Gold publication requires the exact named matrix preset: five devices, both datasets, current runtime models, paired host/raw pipelines, certifying repeats, checksums, flash/smoke/study, and PPK2 power policy.",
            "source": "summary.publication_preset_validation.status",
        },
        "remaining_bench_proof": {
            "status": remaining_proof.get("status") or "missing",
            "why": (
                "Gold publication requires the remaining bench-proof audit to report zero missing matrix, power, serial-adapter, and fault-drill cells."
            ),
            "detail": (
                f"{int(remaining_proof.get('blocking_component_count') or 0)} blocking group(s), "
                f"{remaining_cells} remaining cell(s)"
            ),
            "source": "summary.remaining_bench_proof.status",
            "remaining_cells": remaining_cells,
            "blocking_component_count": int(remaining_proof.get("blocking_component_count") or 0),
            "next_hardware_group": next_remaining.get("name"),
            "next_command": next_remaining.get("next_command"),
            "next_actuator_command": next_remaining.get("next_actuator_command"),
            "remaining_examples": remaining_examples,
            "remaining_batch_summary": remaining_batch_summary,
        },
        "hardware_fault_drill_evidence": {
            "status": "ok" if fault_drills.get("status") == "ok" else "missing" if not fault_drills or fault_drills.get("status") == "not_requested" else "partial",
            "why": fault_drills.get("blocking_reason") or "Gold publication requires schema-backed serial-busy, bad-baud, and queue-overflow fault-drill evidence (physical USB-disconnect/power-cycle drills are descoped).",
            "source": "fault_drills.status",
        },
    }
    for name in extra_gates:
        if name not in gate_names:
            gate_names.append(name)

    verification_hints = publication_gate_verification_hints()
    gate_items = []
    for name in gate_names:
        if name in extra_gates:
            item = {"name": name, **extra_gates[name]}
        else:
            base = checks.get(name, {})
            item = {
                "name": name,
                "status": base.get("status") or "missing",
                "why": base.get("why") or "Required by the publication audit.",
                "source": f"summary.evaluation_audit.paper_metrics_checked.{name}",
            }
        hint = verification_hints.get(name)
        if hint:
            item = {**item, "verification_hint": hint}
        gate_items.append(item)

    blockers = [
        {
            "name": item["name"],
            "gate": item["name"],
            "status": item.get("status") or "missing",
            "reason": item.get("why") or "Gate did not pass.",
            "detail": item.get("detail"),
            "source": item.get("source"),
            "verification_hint": item.get("verification_hint"),
            **(
                {
                    key: item[key]
                    for key in (
                        "remaining_cells",
                        "blocking_component_count",
                        "next_hardware_group",
                        "next_command",
                        "next_actuator_command",
                        "remaining_examples",
                        "remaining_batch_summary",
                    )
                    if key in item
                }
            ),
        }
        for item in gate_items
        if item.get("status") != "ok"
    ]
    blockers_by_status: dict[str, int] = {}
    blockers_by_source: dict[str, int] = {}
    blockers_by_cost: dict[str, int] = {}
    for blocker in blockers:
        blocker_status = str(blocker.get("status") or "missing")
        blockers_by_status[blocker_status] = blockers_by_status.get(blocker_status, 0) + 1
        blocker_source = str(blocker.get("source") or "unspecified")
        blockers_by_source[blocker_source] = blockers_by_source.get(blocker_source, 0) + 1
        hint = blocker.get("verification_hint") if isinstance(blocker.get("verification_hint"), dict) else {}
        cost_class = str(hint.get("verification_cost_class") or "uncategorized")
        blockers_by_cost[cost_class] = blockers_by_cost.get(cost_class, 0) + 1
    top_blockers = sorted(
        blockers,
        key=lambda item: (
            {"failed": 0, "partial": 1, "missing": 2}.get(str(item.get("status") or ""), 3),
            str(item.get("gate") or item.get("name") or ""),
        ),
    )[:8]
    verification_queue = sorted(
        blockers,
        key=lambda item: (
            {
                "host_only_fast": 0,
                "cached_or_replayable": 1,
                "hardware_required": 2,
            }.get(str((item.get("verification_hint") or {}).get("verification_cost_class") or ""), 3),
            {"failed": 0, "partial": 1, "missing": 2}.get(str(item.get("status") or ""), 3),
            str(item.get("gate") or item.get("name") or ""),
        ),
    )[:8]
    raw_requested = request.get("data_pipeline") == "onchip_online_preproc"
    status = "ok" if rows and not blockers else "missing" if not rows else "partial"
    return {
        "schema": "esp32-paper-publication-readiness-profile.v1",
        "profile": profile,
        "status": status,
        "publication_ready": status,
        "rows": len(rows),
        "observed_devices": observed_devices,
        "expected_devices": expected_device_ids,
        "requires_raw_onchip": raw_requested,
        "required_gates": gate_items,
        "blocking_gates": blockers,
        "blocking_gate_count": len(blockers),
        "blocking_summary": {
            "schema": "esp32-paper-publication-blocking-summary.v1",
            "total": len(blockers),
            "by_status": dict(sorted(blockers_by_status.items())),
            "by_source": dict(sorted(blockers_by_source.items())),
            "by_cost_class": dict(sorted(blockers_by_cost.items())),
            "hardware_required_count": blockers_by_cost.get("hardware_required", 0),
            "top": top_blockers,
            "verification_queue": verification_queue,
            "next_verification": verification_queue[0] if verification_queue else None,
        },
        "matrix_status": matrix.get("status"),
        "execution_ledger_status": ledger_status,
        "evidence_matrix_status": evidence.get("status"),
        "repetition_status": repetition.get("status"),
        "run_lineage_status": run_lineage.get("status"),
        "statistical_rigor_status": statistical_rigor.get("status"),
        "audit_publication_ready": verdict.get("publication_ready"),
        "artifact_sources": {
            "workload_report_schema": "schema",
            "execution_ledger": "execution_ledger",
            "metrics": "summary.metrics",
            "evidence_matrix": "summary.evidence_matrix",
            "evaluation_audit": "summary.evaluation_audit",
        },
    }

def build_publication_evidence_partition(profile: dict[str, Any]) -> dict[str, Any]:
    gates = profile.get("required_gates") if isinstance(profile.get("required_gates"), list) else []
    certifying = []
    partial = []
    for gate in gates:
        if not isinstance(gate, dict):
            continue
        status = gate.get("status") or "missing"
        item = {
            "name": gate.get("name"),
            "status": status,
            "source": gate.get("source"),
            "reason": gate.get("why") or gate.get("reason"),
        }
        hint = gate.get("verification_hint") if isinstance(gate.get("verification_hint"), dict) else {}
        if hint:
            item["verification_cost_class"] = hint.get("verification_cost_class")
            item["verification_hardware_required"] = hint.get("verification_hardware_required")
            item["verification_command"] = hint.get("verification_command")
            item["verification_input_sha256"] = hint.get("verification_input_sha256")
        if status == "ok":
            certifying.append(item)
        else:
            partial.append(item)
    next_partial = None
    blocking_summary = profile.get("blocking_summary") if isinstance(profile.get("blocking_summary"), dict) else {}
    next_verification = blocking_summary.get("next_verification")
    if isinstance(next_verification, dict):
        next_partial = next_verification.get("name") or next_verification.get("gate")
    elif partial:
        next_partial = partial[0].get("name")
    return {
        "schema": "esp32-paper-publication-evidence-partition.v1",
        "status": "ok" if not partial and bool(certifying) else "partial" if certifying or partial else "missing",
        "publication_ready": profile.get("publication_ready") or profile.get("status"),
        "certifying_count": len(certifying),
        "partial_count": len(partial),
        "total_gates": len(certifying) + len(partial),
        "certifying_evidence": certifying,
        "partial_evidence": partial,
        "blockers": partial,
        "next_partial_gate": next_partial,
        "policy": "Only gates with status ok are publication-ready; all other evidence is retained as partial/non-certifying with explicit blockers.",
    }

def refresh_evaluation_audit(report: dict[str, Any]) -> None:
    summary = report.get("summary")
    if isinstance(summary, dict):
        summary["evaluation_audit"] = build_evaluation_audit(report)
        summary["publication_readiness_profile"] = build_publication_readiness_profile(report)
        summary["publication_evidence_partition"] = build_publication_evidence_partition(
            summary["publication_readiness_profile"]
        )
        verdict = summary["evaluation_audit"].get("verdict")
        if isinstance(verdict, dict):
            profile = summary.get("publication_readiness_profile")
            if isinstance(profile, dict):
                summary["publication_ready"] = profile.get("publication_ready")
            else:
                summary["publication_ready"] = verdict.get("publication_ready")

def publish_summary_status_aliases(summary: dict[str, Any]) -> None:
    matrix = summary["evidence_matrix"] if isinstance(summary.get("evidence_matrix"), dict) else {}
    summary["status"] = matrix.get("status")
    summary["evidence_matrix_status"] = matrix.get("status")
    summary["evidence_matrix_rows"] = matrix.get("rows")
    summary["matrix_status"] = matrix.get("matrix_status")
    summary["repetition_status"] = matrix.get("repetition_status")
    summary["statistical_rigor_status"] = matrix.get("statistical_rigor_status")
    summary["label_contract_status"] = matrix.get("label_contract_status")
    summary["serial_certification_status"] = matrix.get("serial_status")
    summary["transport_performance_status"] = matrix.get("transport_status")
    summary["power_evidence_status"] = matrix.get("power_status")
    summary["resource_efficiency_status"] = matrix.get("resource_status")
    runtime_phase = summary.get("runtime_phase_evidence")
    if isinstance(runtime_phase, dict):
        summary["runtime_phase_status"] = runtime_phase.get("status")
    summary["raw_onchip_status"] = matrix.get("raw_onchip_status")
    summary["schema_validation_status"] = matrix.get("schema_status")
    bundle = summary.get("evidence_bundle_index") if isinstance(summary.get("evidence_bundle_index"), dict) else {}
    summary["evidence_bundle_status"] = bundle.get("status")
    summary["evidence_bundle_sha256"] = bundle.get("sha256")

def expected_matrix_cells(report: dict[str, Any]) -> list[dict[str, Any]]:
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    design = report.get("experiment_design", {}) if isinstance(report.get("experiment_design"), dict) else {}
    factors = design.get("factors", {}) if isinstance(design.get("factors"), dict) else {}
    devices = factors.get("devices") if isinstance(factors.get("devices"), list) else list(report.get("devices", {}).keys())
    datasets = factors.get("datasets") if isinstance(factors.get("datasets"), list) else request.get("datasets", [])
    transports = factors.get("transports") if isinstance(factors.get("transports"), list) else (
        ["raw"] if request.get("data_pipeline") == "onchip_online_preproc" else request.get("transports", [])
    )
    requested_models = factors.get("models") if isinstance(factors.get("models"), list) else request.get("models", [])
    study_models = requested_models or ["TM_BO"]

    cells: list[dict[str, Any]] = []
    if request.get("smoke"):
        for device in devices:
            cells.append(
                {
                    "kind": "smoke",
                    "device": device,
                    "dataset": None,
                    "transport": None,
                    "model": "TM_BO",
                    "requested_runs": 1,
                }
            )
    if request.get("study"):
        requested_runs = int(request.get("runs") or 1)
        for device in devices:
            for dataset in datasets:
                for transport in transports:
                    for model in study_models:
                        cells.append(
                            {
                                "kind": "study",
                                "device": device,
                                "dataset": dataset,
                                "transport": transport,
                                "model": model,
                                "requested_runs": requested_runs,
                            }
                        )
    return cells

def publication_mcu_transport_certification(report: dict[str, Any]) -> dict[str, Any]:
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    backend = str(request.get("mcu_transport") or "python")
    blockers: list[str] = []
    evidence: dict[str, Any] = {}
    if backend == "python":
        status = "ok"
        mode = "python_runner_certified"
    elif backend == "rust":
        mcu = report.get("mcu_transport") if isinstance(report.get("mcu_transport"), dict) else {}
        preflight = mcu.get("preflight") if isinstance(mcu.get("preflight"), dict) else {}
        serial_open = mcu.get("serial_open_checks") if isinstance(mcu.get("serial_open_checks"), dict) else {}
        ready_checks = mcu.get("ready_checks") if isinstance(mcu.get("ready_checks"), dict) else {}
        phase_contract = mcu.get("phase_contract_checks") if isinstance(mcu.get("phase_contract_checks"), dict) else {}
        evidence = {
            "sidecar_status": mcu.get("status"),
            "preflight_status": preflight.get("status"),
            "phase_delegation_enabled": preflight.get("phase_delegation_enabled"),
            "dashboard_phase_delegation": mcu.get("dashboard_phase_delegation"),
            "serial_open_status": serial_open.get("status"),
            "ready_check_status": ready_checks.get("status"),
            "phase_contract_status": phase_contract.get("status"),
            "binary": mcu.get("binary"),
            "sha256": mcu.get("sha256"),
        }
        if mcu.get("status") != "ready-for-delegation":
            blockers.append("rust_sidecar_not_ready_for_delegation")
        if preflight.get("phase_delegation_enabled") is not True:
            blockers.append("rust_phase_delegation_not_enabled_by_sidecar")
        if mcu.get("dashboard_phase_delegation") != "enabled":
            blockers.append("rust_dashboard_phase_delegation_not_enabled")
        if serial_open.get("status") != "ok":
            blockers.append("rust_serial_open_checks_not_ok")
        if ready_checks.get("status") != "ok":
            blockers.append("rust_ready_checks_not_ok")
        if phase_contract.get("status") != "ok":
            blockers.append("rust_phase_contract_checks_not_ok")
        status = "ok" if not blockers else "partial"
        mode = "rust_sidecar_delegation_certified" if status == "ok" else "rust_sidecar_delegation_blocked"
    else:
        status = "partial"
        mode = "unsupported_mcu_transport"
        blockers.append("unsupported_mcu_transport")
    return {
        "schema": "esp32-paper-publication-mcu-transport-certification.v1",
        "status": status,
        "backend": backend,
        "mode": mode,
        "blockers": blockers,
        "evidence": evidence,
        "policy": "Python runner is accepted directly; Rust is publication-eligible only when sidecar readiness, dashboard delegation, serial-open checks, and phase-contract checks are all certifying.",
    }

def publication_matrix_preset_validation(report: dict[str, Any]) -> dict[str, Any]:
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    design = report.get("experiment_design", {}) if isinstance(report.get("experiment_design"), dict) else {}
    factors = design.get("factors", {}) if isinstance(design.get("factors"), dict) else {}
    canonical_devices = canonical_esp32_device_ids()
    requested_devices = [str(item) for item in factors.get("devices", []) if item] if isinstance(factors.get("devices"), list) else []
    requested_models = [str(item) for item in factors.get("models", []) if item] if isinstance(factors.get("models"), list) else list(request.get("models") or [])
    requested_datasets = [str(item) for item in factors.get("datasets", []) if item] if isinstance(factors.get("datasets"), list) else list(request.get("datasets") or [])
    requested_transports = [str(item) for item in factors.get("transports", []) if item] if isinstance(factors.get("transports"), list) else (
        ["raw"] if request.get("data_pipeline") == "onchip_online_preproc" else list(request.get("transports") or [])
    )
    required_models = list(SUPPORTED_ESP32_PAPER_MODELS)
    required_datasets = ["UKMNCT_IIoT_FDIA", "IoT_clean"]
    blockers: list[dict[str, Any]] = []

    def require(name: str, ok: bool, expected: Any, actual: Any, why: str) -> None:
        if not ok:
            blockers.append(
                {
                    "name": name,
                    "expected": expected,
                    "actual": actual,
                    "why": why,
                }
            )

    suite = request.get("suite") or "single"
    suite_role = request.get("suite_role")
    data_pipeline = request.get("data_pipeline")
    transport_cert = publication_mcu_transport_certification(report)
    allowed_pipelines = {"host_preprocessed", "onchip_online_preproc"}
    require(
        "suite",
        suite in {"publication_matrix", "paired_host_raw"} or suite_role in {"host_preprocessed", "raw_onchip"},
        "publication_matrix or paired_host_raw child",
        suite if suite_role is None else f"{suite}:{suite_role}",
        "The publication preset must be an explicit gold matrix or a paired host/raw child with shared suite lineage.",
    )
    require(
        "data_pipeline",
        data_pipeline in allowed_pipelines,
        sorted(allowed_pipelines),
        data_pipeline,
        "The publication preset must certify one explicit execution pipeline per child report.",
    )
    require(
        "devices",
        sorted(set(requested_devices)) == canonical_devices,
        canonical_devices,
        sorted(set(requested_devices)),
        "The publication preset must target exactly the canonical five manifest devices.",
    )
    require(
        "models",
        sorted(set(requested_models)) == sorted(required_models),
        required_models,
        sorted(set(requested_models)),
        "The publication preset must include every current certifying TM model.",
    )
    require(
        "datasets",
        sorted(set(requested_datasets)) == sorted(required_datasets),
        required_datasets,
        sorted(set(requested_datasets)),
        "The publication preset must include both certifying datasets.",
    )
    expected_transport = ["raw"] if data_pipeline == "onchip_online_preproc" else ["bitpack"]
    require(
        "transports",
        sorted(set(requested_transports)) == expected_transport,
        expected_transport,
        sorted(set(requested_transports)),
        "Host-preprocessed runs certify bitpack transport; raw/on-chip runs certify raw transport.",
    )
    require(
        "runs",
        int(request.get("runs") or 0) >= 10,
        ">=10",
        request.get("runs"),
        "Gold publication requires at least ten repeated runs per study cell.",
    )
    require(
        "run_index_start",
        int(request.get("run_index_start") or 0) == 1,
        1,
        request.get("run_index_start"),
        "Publication repetition lineage must start at run index 1.",
    )
    require("build", request.get("build") is True, True, request.get("build"), "Firmware must be built from the current source.")
    require("flash", request.get("flash") is True, True, request.get("flash"), "Firmware must be freshly flashed or attested.")
    require("smoke", request.get("smoke") is True, True, request.get("smoke"), "Smoke/protocol proof must precede study cells.")
    require("study", request.get("study") is True, True, request.get("study"), "Study cells must be executed.")
    require(
        "safe_checksum",
        request.get("safe_checksum") is True,
        True,
        request.get("safe_checksum"),
        "Publication transport must use checked sample payloads.",
    )
    require(
        "mcu_transport",
        transport_cert["status"] == "ok",
        "python or rust with certified sidecar delegation evidence",
        {
            "backend": transport_cert["backend"],
            "status": transport_cert["status"],
            "blockers": transport_cert["blockers"],
        },
        "Publication MCU transport must be the Python runner or a Rust sidecar with ready preflight, dashboard delegation, serial-open checks, and phase-contract checks.",
    )
    require(
        "dry_run",
        request.get("dry_run") is False,
        False,
        request.get("dry_run"),
        "Synthetic dry-runs cannot produce publication evidence.",
    )
    require(
        "power_policy",
        request.get("js_power") is False,
        "PPK2 phase recorder / js_power false",
        request.get("js_power"),
        "Publication energy claims must come from dashboard PPK2 phase evidence unless explicitly scoped otherwise.",
    )
    expected_study_cells = len(canonical_devices) * len(required_datasets) * len(required_models)
    if data_pipeline == "host_preprocessed":
        expected_study_cells *= 1
    elif data_pipeline == "onchip_online_preproc":
        expected_study_cells *= 1
    else:
        expected_study_cells = 0
    status = "ok" if not blockers else "partial"
    return {
        "schema": "esp32-paper-publication-matrix-preset.v1",
        "status": status,
        "suite": suite,
        "suite_role": suite_role,
        "data_pipeline": data_pipeline,
        "expected_devices": canonical_devices,
        "expected_models": required_models,
        "expected_datasets": required_datasets,
        "expected_transports": expected_transport,
        "expected_runs_per_cell_min": 10,
        "expected_study_cells_per_pipeline": expected_study_cells,
        "mcu_transport_certification": transport_cert,
        "blocking_count": len(blockers),
        "blocking_reasons": blockers,
    }

def matrix_model_key(model: Any) -> Any:
    return str(model).strip().lower() if model is not None else None

def matrix_cell_key(cell: dict[str, Any]) -> tuple[Any, Any, Any, Any, Any]:
    return (
        cell.get("kind"),
        cell.get("device"),
        cell.get("dataset"),
        cell.get("transport"),
        matrix_model_key(cell.get("model")),
    )

def metric_model_name(metric_cfg: dict[str, Any], rec: dict[str, Any], kind: str) -> Any:
    model = metric_cfg.get("model") or metric_cfg.get("model_tag") or metric_cfg.get("model_name")
    if model:
        return model
    models = rec.get("models")
    if isinstance(models, list) and len(models) == 1:
        return models[0]
    return "TM_BO"

def row_repetition_evidence(
    request: dict[str, Any],
    metric: dict[str, Any],
    rec: dict[str, Any],
    kind: str,
) -> dict[str, Any]:
    runs = metric.get("runs", {}) if isinstance(metric.get("runs"), dict) else {}
    accuracy = metric.get("accuracy", {}) if isinstance(metric.get("accuracy"), dict) else {}
    final_test = accuracy.get("final_test") if isinstance(accuracy.get("final_test"), dict) else {}
    requested = 1 if kind == "smoke" else int(rec.get("runs") or request.get("runs") or 1)
    observed = int(runs.get("successful") or stat_n(final_test) or 0)
    return {
        "requested": requested,
        "observed": observed,
        "failed": int(runs.get("failed") or 0),
        "stddev_available": final_test.get("std") is not None and observed > 1,
        "ci95_available": final_test.get("ci95") is not None and observed > 1,
    }

def row_run_lineage_status(row: dict[str, Any]) -> dict[str, Any]:
    runs = row.get("runs", {}) if isinstance(row.get("runs"), dict) else {}
    requested = int(row.get("repetitions", {}).get("requested") or runs.get("successful") or 0) if isinstance(row.get("repetitions"), dict) else int(runs.get("successful") or 0)
    observed = int(runs.get("successful") or 0)
    lineage = row.get("run_lineage") if isinstance(row.get("run_lineage"), list) else []
    valid = [
        item
        for item in lineage
        if isinstance(item, dict)
        and isinstance(item.get("run_index"), int)
        and item.get("run_seed") is not None
        and item.get("dataset_sha256")
        and item.get("split_sha256")
    ]
    unique_seeds = {item.get("run_seed") for item in valid}
    complete = observed > 0 and len(valid) >= observed and (requested <= 1 or len(unique_seeds) >= observed)
    blockers: list[str] = []
    if observed <= 0:
        blockers.append("no_successful_runs")
    if len(valid) < observed:
        blockers.append("missing_per_run_seed_or_split_hash")
    if requested > 1 and len(unique_seeds) < observed:
        blockers.append("non_unique_run_seeds")
    return {
        "status": "ok" if complete else "partial" if lineage or observed else "missing",
        "observed_runs": observed,
        "lineage_rows": len(lineage),
        "valid_lineage_rows": len(valid),
        "unique_run_seeds": len(unique_seeds),
        "blocking_reasons": sorted(set(blockers)),
    }

def build_repetition_evidence(rows: list[dict[str, Any]]) -> dict[str, Any]:
    items = [row.get("repetitions") for row in rows if isinstance(row.get("repetitions"), dict)]
    study_items = [
        row.get("repetitions")
        for row in rows
        if row.get("kind") == "study" and isinstance(row.get("repetitions"), dict)
    ]
    repeated = study_items or items
    if not repeated:
        return {"status": "missing", "rows": 0, "requested": None, "observed_min": 0}
    requested = max(int(item.get("requested") or 1) for item in repeated)
    observed_min = min(int(item.get("observed") or 0) for item in repeated)
    ok = requested > 1 and all(
        int(item.get("observed") or 0) >= int(item.get("requested") or requested)
        and item.get("stddev_available") is True
        and item.get("ci95_available") is True
        for item in repeated
    )
    return {
        "status": "ok" if ok else "partial",
        "rows": len(repeated),
        "requested": requested,
        "observed_min": observed_min,
        "stddev_rows": sum(1 for item in repeated if item.get("stddev_available") is True),
        "ci95_rows": sum(1 for item in repeated if item.get("ci95_available") is True),
    }

def build_run_lineage_evidence(rows: list[dict[str, Any]]) -> dict[str, Any]:
    study_rows = [row for row in rows if row.get("kind") == "study"]
    lineage_rows = study_rows or [row for row in rows if isinstance(row.get("run_lineage"), list)]
    if not lineage_rows:
        return {"status": "missing", "rows": 0, "valid_rows": 0, "blocking_reasons": {}}
    statuses = [row_run_lineage_status(row) for row in lineage_rows]
    blockers: dict[str, int] = {}
    for status in statuses:
        for reason in status.get("blocking_reasons") or []:
            blockers[str(reason)] = blockers.get(str(reason), 0) + 1
    ok = all(status.get("status") == "ok" for status in statuses)
    return {
        "status": "ok" if ok else "partial",
        "rows": len(lineage_rows),
        "valid_rows": sum(1 for status in statuses if status.get("status") == "ok"),
        "lineage_rows": sum(int(status.get("lineage_rows") or 0) for status in statuses),
        "valid_lineage_rows": sum(int(status.get("valid_lineage_rows") or 0) for status in statuses),
        "unique_run_seeds_min": min(int(status.get("unique_run_seeds") or 0) for status in statuses),
        "blocking_reasons": blockers,
    }

def row_statistical_rigor_status(row: dict[str, Any]) -> dict[str, Any]:
    stats_node = row.get("accuracy_final_test") if isinstance(row.get("accuracy_final_test"), dict) else {}
    n = int(stats_node.get("n") or 0)
    blockers: list[str] = []
    if n <= 1:
        blockers.append("insufficient_repeated_observations")
    if stats_node.get("std") is None:
        blockers.append("stddev_missing")
    if stats_node.get("ci95") is None:
        blockers.append("ci95_missing")
    if stats_node.get("ci95_method") != "student_t":
        blockers.append("ci95_method_not_student_t")
    if stats_node.get("confidence_level") != 0.95:
        blockers.append("confidence_level_missing_or_not_95")
    if stats_node.get("degrees_of_freedom") != n - 1 and n > 1:
        blockers.append("degrees_of_freedom_mismatch")
    return {
        "status": "ok" if not blockers else "partial" if n else "missing",
        "n": n,
        "ci95_method": stats_node.get("ci95_method"),
        "confidence_level": stats_node.get("confidence_level"),
        "degrees_of_freedom": stats_node.get("degrees_of_freedom"),
        "ci95": stats_node.get("ci95"),
        "ci95_normal_approx": stats_node.get("ci95_normal_approx"),
        "paired_ci_ready": bool(stats_node.get("paired_ci_ready")),
        "bootstrap_ci_ready": bool(stats_node.get("bootstrap_ci_ready")),
        "effect_size_ready": bool(stats_node.get("effect_size_ready")),
        "blocking_reasons": sorted(set(blockers)),
    }

def build_statistical_rigor_evidence(rows: list[dict[str, Any]]) -> dict[str, Any]:
    study_rows = [row for row in rows if row.get("kind") == "study"]
    statistical_rows = study_rows or [row for row in rows if isinstance(row.get("accuracy_final_test"), dict)]
    if not statistical_rows:
        return {"status": "missing", "rows": 0, "valid_rows": 0, "blocking_reasons": {}}
    statuses = [row_statistical_rigor_status(row) for row in statistical_rows]
    blockers: dict[str, int] = {}
    methods: dict[str, int] = {}
    for status in statuses:
        method = status.get("ci95_method")
        if method:
            methods[str(method)] = methods.get(str(method), 0) + 1
        for reason in status.get("blocking_reasons") or []:
            blockers[str(reason)] = blockers.get(str(reason), 0) + 1
    ok = all(status.get("status") == "ok" for status in statuses)
    return {
        "status": "ok" if ok else "partial",
        "rows": len(statistical_rows),
        "valid_rows": sum(1 for status in statuses if status.get("status") == "ok"),
        "confidence_level": 0.95,
        "ci95_methods": methods,
        "student_t_rows": methods.get("student_t", 0),
        "paired_ci_ready_rows": sum(1 for status in statuses if status.get("paired_ci_ready") is True),
        "bootstrap_ci_ready_rows": sum(1 for status in statuses if status.get("bootstrap_ci_ready") is True),
        "effect_size_ready_rows": sum(1 for status in statuses if status.get("effect_size_ready") is True),
        "paired_ci_scope": "cross-row comparisons",
        "bootstrap_ci_scope": "optional resampling extension",
        "effect_size_scope": "cross-row comparisons",
        "blocking_reasons": blockers,
    }

def row_ledger_cell_id(row: dict[str, Any]) -> str | None:
    device = row.get("device")
    kind = row.get("kind")
    if not device or kind not in {"smoke", "study"}:
        return None
    if kind == "smoke":
        return f"{device}:smoke"
    dataset = row.get("dataset")
    transport = row.get("transport")
    if dataset and transport:
        return f"{device}:study:{dataset}:{transport}"
    return None

def build_evidence_bundle_index(report: dict[str, Any], rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Content-addressed evidence pointers for publication/recovery audit."""
    summary = report.get("summary", {}) if isinstance(report.get("summary"), dict) else {}
    resource = summary.get("resource_efficiency_evidence") if isinstance(summary.get("resource_efficiency_evidence"), dict) else {}
    firmware_artifacts = {
        item.get("device"): item
        for item in resource.get("firmware_artifacts", [])
        if isinstance(item, dict) and item.get("device")
    }
    ledger = report.get("execution_ledger") if isinstance(report.get("execution_ledger"), dict) else {}
    ledger_cells = {
        cell.get("id"): cell
        for cell in ledger.get("cells", [])
        if isinstance(cell, dict) and cell.get("id")
    }
    schema_refs = {
        "workload_report_schema_sha256": (report.get("schema") or {}).get("sha256") if isinstance(report.get("schema"), dict) else None,
        "transport_abi_manifest_sha256": (report.get("transport_abi") or {}).get("manifest_sha256") if isinstance(report.get("transport_abi"), dict) else None,
        "transport_abi_schema_sha256": (report.get("transport_abi") or {}).get("schema_sha256") if isinstance(report.get("transport_abi"), dict) else None,
        "device_profiles_manifest_sha256": (report.get("device_profiles") or {}).get("manifest_sha256") if isinstance(report.get("device_profiles"), dict) else None,
        "metric_catalog_manifest_sha256": (report.get("metric_catalog") or {}).get("manifest_sha256") if isinstance(report.get("metric_catalog"), dict) else None,
        "requirement_trace_manifest_sha256": (report.get("requirement_trace") or {}).get("manifest_sha256") if isinstance(report.get("requirement_trace"), dict) else None,
        "verification_cache_schema_sha256": (
            (report.get("verification_cache") or {}).get("schema_record") or {}
        ).get("sha256") if isinstance(report.get("verification_cache"), dict) else None,
    }
    bench_summary = report.get("bench_power_summary") if isinstance(report.get("bench_power_summary"), list) else []
    bench_power_summary_ref = {
        "present": bool(bench_summary),
        "sha256": stable_json_sha256(bench_summary) if bench_summary else None,
        "rows": len(bench_summary),
        "source": "bench_power_summary",
    }
    recording = report.get("recording") if isinstance(report.get("recording"), dict) else {}
    ppk_csv_ref = (
        report.get("ppk_csv_file")
        or report.get("power_csv_file")
        or report.get("csv_file")
        or recording.get("ppk_csv_file")
        or recording.get("power_csv_file")
        or recording.get("csv_file")
    )
    ppk_csv_artifact = artifact_record_for_reference(ppk_csv_ref)
    device_ppk_csv_files = report.get("device_ppk_csv_files") if isinstance(report.get("device_ppk_csv_files"), dict) else {}
    execution_ledger_artifact = (
        report.get("execution_ledger_artifact")
        if isinstance(report.get("execution_ledger_artifact"), dict)
        else {}
    )
    entries: list[dict[str, Any]] = []
    blocker_counts: dict[str, int] = {}
    artifact_cache: dict[str, dict[str, Any]] = {}

    def cached_artifact_record(reference: Any) -> dict[str, Any]:
        key = str(reference) if reference is not None else ""
        if key not in artifact_cache:
            artifact_cache[key] = artifact_record_for_reference(reference)
        return dict(artifact_cache[key])

    def add_blocker(blockers: list[str], reason: str) -> None:
        blockers.append(reason)
        blocker_counts[reason] = blocker_counts.get(reason, 0) + 1

    for row in rows:
        if not isinstance(row, dict):
            continue
        result_json = cached_artifact_record(row.get("file"))
        ledger_cell_id = row_ledger_cell_id(row)
        ledger_cell = ledger_cells.get(ledger_cell_id) if ledger_cell_id else None
        firmware = firmware_artifacts.get(row.get("device")) or {}
        provenance = row.get("provenance") if isinstance(row.get("provenance"), dict) else {}
        row_key = {
            "kind": row.get("kind"),
            "device": row.get("device"),
            "dataset": row.get("dataset"),
            "transport": row.get("transport"),
            "model": row.get("model"),
            "data_pipeline": row.get("data_pipeline"),
            "file": row.get("file"),
        }
        blockers: list[str] = []
        if not result_json.get("sha256"):
            add_blocker(blockers, "result_json_missing_or_unhashed")
        if not ledger_cell_id or not ledger_cell:
            add_blocker(blockers, "execution_ledger_cell_missing")
        if row.get("kind") == "study":
            if not provenance.get("dataset_sha256"):
                add_blocker(blockers, "dataset_hash_missing")
            if not provenance.get("split_sha256"):
                add_blocker(blockers, "split_hash_missing")
        if not firmware.get("sha256"):
            add_blocker(blockers, "firmware_artifact_missing_or_unhashed")
        if not schema_refs.get("workload_report_schema_sha256"):
            add_blocker(blockers, "workload_schema_hash_missing")
        if not schema_refs.get("metric_catalog_manifest_sha256"):
            add_blocker(blockers, "metric_catalog_hash_missing")
        if not schema_refs.get("requirement_trace_manifest_sha256"):
            add_blocker(blockers, "requirement_trace_hash_missing")
        workload_log_ref = ledger_cell.get("log_file") if isinstance(ledger_cell, dict) else None
        stdout_ref = (
            row.get("stdout_file")
            or (ledger_cell.get("stdout_file") if isinstance(ledger_cell, dict) else None)
            or workload_log_ref
        )
        stderr_ref = row.get("stderr_file") or (ledger_cell.get("stderr_file") if isinstance(ledger_cell, dict) else None)
        row_ppk_csv_ref = (
            row.get("ppk_csv_file")
            or row.get("power_csv_file")
            or row.get("csv_file")
            or device_ppk_csv_files.get(str(row.get("device")))
            or ppk_csv_ref
        )
        row_ppk_csv_artifact = cached_artifact_record(row_ppk_csv_ref)
        if row.get("bench_power") and not (bench_power_summary_ref.get("sha256") or row_ppk_csv_artifact.get("sha256")):
            add_blocker(blockers, "ppk_power_evidence_missing_or_unhashed")
        entry_base = {
            "row_key": row_key,
            "ledger_cell_id": ledger_cell_id,
            "result_json": result_json,
            "stdout_log": cached_artifact_record(stdout_ref),
            "stderr_log": cached_artifact_record(stderr_ref),
            "workload_log": cached_artifact_record(workload_log_ref),
            "sidecar_serial_log": cached_artifact_record(row.get("sidecar_serial_log")),
            "firmware_artifact": firmware,
            "ppk_csv": row_ppk_csv_artifact,
            "ppk_power_summary": bench_power_summary_ref,
            "dataset_sha256": provenance.get("dataset_sha256"),
            "split_sha256": provenance.get("split_sha256"),
            "schema_hashes": schema_refs,
            "execution_ledger_artifact_sha256": execution_ledger_artifact.get("sha256"),
            "blocking_reasons": sorted(set(blockers)),
        }
        entries.append(
            {
                "entry_id": stable_json_sha256(entry_base),
                "status": "ok" if not blockers else "partial",
                **entry_base,
            }
        )

    index_base = {
        "schema": "esp32-paper-evidence-bundle-index.v1",
        "schema_version": 1,
        "row_count": len(rows),
        "entry_count": len(entries),
        "global_sources": {
            "schema_hashes": schema_refs,
            "execution_ledger": execution_ledger_artifact,
            "ppk_csv": ppk_csv_artifact,
            "ppk_power_summary": bench_power_summary_ref,
        },
        "entries": entries,
        "blocking_reasons": blocker_counts,
    }
    index_sha256 = stable_json_sha256(index_base)
    return {
        **index_base,
        "status": "ok" if entries and not blocker_counts else "partial" if entries else "missing",
        "sha256": index_sha256,
        "content_address": f"sha256:{index_sha256}",
    }

def build_serial_certification_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    certs = [row.get("serial_certification") for row in rows if isinstance(row.get("serial_certification"), dict)]
    if not certs:
        return {"status": "missing", "rows": 0, "blocking_counters": [], "uart_fault_metrics": {}}
    blockers = sorted({counter for cert in certs for counter in cert.get("blocking_counters", []) or []})
    fault_totals: dict[str, float] = {}
    for cert in certs:
        faults = cert.get("uart_fault_metrics", {})
        if not isinstance(faults, dict):
            continue
        for key, value in faults.items():
            if isinstance(value, (int, float)):
                fault_totals[key] = fault_totals.get(key, 0.0) + float(value)
    return {
        "status": "ok" if certs and all(cert.get("status") == "ok" for cert in certs) else "partial",
        "rows": len(certs),
        "firmware_sourced_rows": sum(1 for cert in certs if str(cert.get("source") or "").startswith("firmware_")),
        "source_versions": sorted({cert.get("source_version") for cert in certs if cert.get("source_version") is not None}),
        "blocking_counters": blockers,
        "uart_fault_metrics": fault_totals,
    }

def build_pipeline_mode_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    modes: dict[str, int] = {}
    encodings: dict[str, int] = {}
    cert_modes: dict[str, int] = {}
    for row in rows:
        for target, key in (
            (modes, "data_pipeline"),
            (encodings, "stream_encoding"),
            (cert_modes, "certification_mode"),
        ):
            value = row.get(key)
            if value is not None:
                target[str(value)] = target.get(str(value), 0) + 1
    return {
        "data_pipeline": modes,
        "stream_encoding": encodings,
        "certification_mode": cert_modes,
    }

def build_label_contract_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    contracts = [row.get("label_contract") for row in rows if isinstance(row.get("label_contract"), dict)]
    if not contracts:
        return {
            "schema": "esp32-paper-label-contract-summary.v1",
            "status": "missing",
            "rows": 0,
            "mode": "binary",
            "allowed_labels": [0, 1],
        }
    blockers: dict[str, int] = {}
    observed: set[str] = set()
    for contract in contracts:
        for label in contract.get("observed_labels", []) if isinstance(contract.get("observed_labels"), list) else []:
            observed.add(str(label))
        for reason in contract.get("blocking_reasons", []) if isinstance(contract.get("blocking_reasons"), list) else []:
            blockers[str(reason)] = blockers.get(str(reason), 0) + 1
    return {
        "schema": "esp32-paper-label-contract-summary.v1",
        "status": "ok" if all(contract.get("status") == "ok" for contract in contracts) else "partial",
        "rows": len(contracts),
        "mode": "binary",
        "allowed_labels": [0, 1],
        "observed_labels": sorted(observed),
        "binary_only_rows": sum(1 for contract in contracts if contract.get("mode") == "binary"),
        "multiclass_certifying": False,
        "multiclass_rows": sum(1 for contract in contracts if "multiclass_requested" in (contract.get("blocking_reasons") or [])),
        "blocking_reasons": blockers,
        "runtime_policy": "reject_non_binary_labels_without_masking",
    }

def build_frame_accounting_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    status_counts: dict[str, int] = {}
    category_totals: dict[str, dict[str, Any]] = {
        name: {
            "frames": 0.0,
            "checked_frames": 0.0,
            "unchecked_frames": 0.0,
            "overhead_bytes": 0.0,
            "payload_bytes": 0.0,
            "wire_bytes": 0.0,
            "explicit_rows": 0,
            "derived_rows": 0,
            "missing_rows": 0,
        }
        for name in FRAME_ACCOUNTING_CATEGORIES
    }
    total_frames = 0.0
    checked_frames = 0.0
    unchecked_frames = 0.0
    overhead_bytes = 0.0
    payload_bytes = 0.0
    wire_bytes = 0.0
    observed_wire_bytes = 0.0
    missing_categories: dict[str, int] = {}
    derived_categories: dict[str, int] = {}
    for row in rows:
        transport = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
        accounting = transport.get("frame_accounting") if isinstance(transport.get("frame_accounting"), dict) else {}
        status = str(accounting.get("status") or "missing")
        status_counts[status] = status_counts.get(status, 0) + 1
        total_frames += float(accounting.get("total_frames") or 0)
        checked_frames += float(accounting.get("checked_frames") or 0)
        unchecked_frames += float(accounting.get("unchecked_frames") or 0)
        overhead_bytes += float(accounting.get("overhead_bytes") or 0)
        payload_bytes += float(accounting.get("payload_bytes") or 0)
        wire_bytes += float(accounting.get("wire_bytes") or 0)
        observed_wire_bytes += float(accounting.get("observed_wire_bytes") or 0)
        for name in accounting.get("missing_categories") or []:
            missing_categories[str(name)] = missing_categories.get(str(name), 0) + 1
        for name in accounting.get("derived_categories") or []:
            derived_categories[str(name)] = derived_categories.get(str(name), 0) + 1
        categories = accounting.get("categories") if isinstance(accounting.get("categories"), dict) else {}
        for name, category in categories.items():
            if name not in category_totals or not isinstance(category, dict):
                continue
            target = category_totals[name]
            frames = float(category.get("frames") or 0)
            target["frames"] += frames
            if category.get("checked") is True:
                target["checked_frames"] += frames
            else:
                target["unchecked_frames"] += frames
            target["overhead_bytes"] += float(category.get("overhead_bytes") or 0)
            target["payload_bytes"] += float(category.get("payload_bytes") or 0)
            target["wire_bytes"] += float(category.get("wire_bytes") or 0)
            source_kind = category.get("source_kind")
            if source_kind == "explicit":
                target["explicit_rows"] += 1
            elif source_kind == "derived":
                target["derived_rows"] += 1
            else:
                target["missing_rows"] += 1
    present = status_counts.get("ok", 0) + status_counts.get("partial", 0)
    return {
        "schema": "esp32-paper-frame-accounting-summary.v1",
        "status": "ok" if status_counts.get("ok", 0) == len(rows) else "partial" if present else "missing",
        "rows": len(rows),
        "status_counts": status_counts,
        "categories": category_totals,
        "missing_categories": missing_categories,
        "derived_categories": derived_categories,
        "total_frames": total_frames,
        "checked_frames": checked_frames,
        "unchecked_frames": unchecked_frames,
        "overhead_bytes": overhead_bytes,
        "payload_bytes": payload_bytes,
        "wire_bytes": wire_bytes if wire_bytes else None,
        "observed_wire_bytes": observed_wire_bytes if observed_wire_bytes else None,
        "payload_efficiency": payload_bytes / wire_bytes if wire_bytes else None,
        "observed_payload_efficiency": payload_bytes / observed_wire_bytes if observed_wire_bytes else None,
        "checked_overhead_bytes_per_frame": transport_frame_overhead_bytes(checked=True),
        "unchecked_overhead_bytes_per_frame": transport_frame_overhead_bytes(checked=False),
        "efficiency_formula": "payload_bytes / wire_bytes",
        "observed_efficiency_formula": "payload_bytes / observed_wire_bytes",
    }

def build_transport_fault_counter_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    status_counts: dict[str, int] = {}
    missing_counters: dict[str, int] = {}
    nonzero_counters: dict[str, float] = {}
    counter_totals: dict[str, float] = {name: 0.0 for name in TRANSPORT_FAULT_COUNTERS}
    present_rows = 0
    for row in rows:
        transport = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
        evidence = transport.get("fault_counters") if isinstance(transport.get("fault_counters"), dict) else {}
        status = str(evidence.get("status") or "missing")
        status_counts[status] = status_counts.get(status, 0) + 1
        if status != "missing":
            present_rows += 1
        for name in evidence.get("missing_counters", []) if isinstance(evidence.get("missing_counters"), list) else []:
            missing_counters[str(name)] = missing_counters.get(str(name), 0) + 1
        nonzero = evidence.get("nonzero_counters") if isinstance(evidence.get("nonzero_counters"), dict) else {}
        for name, value in nonzero.items():
            if isinstance(value, (int, float)):
                nonzero_counters[str(name)] = nonzero_counters.get(str(name), 0.0) + float(value)
        counters = evidence.get("counters") if isinstance(evidence.get("counters"), dict) else {}
        for name, counter in counters.items():
            if name in counter_totals and isinstance(counter, dict) and isinstance(counter.get("value"), (int, float)):
                counter_totals[name] += float(counter["value"])
    return {
        "schema": "esp32-paper-transport-fault-counters-summary.v1",
        "status": "ok" if status_counts.get("ok", 0) == len(rows) else "partial" if present_rows else "missing",
        "rows": len(rows),
        "present_rows": present_rows,
        "status_counts": status_counts,
        "required_counters": sorted(TRANSPORT_FAULT_COUNTERS),
        "missing_counters": missing_counters,
        "nonzero_counters": nonzero_counters,
        "counter_totals": counter_totals,
        "total_fault_count": sum(counter_totals.values()) if present_rows else None,
        "policy": "all_required_fault_counters_present_and_zero",
    }

def certifying_bench_power_phase(bench: dict[str, Any], phase: str) -> bool:
    if bench.get("certifying") is not True or bench.get("certification_mode") != "model_phase_label":
        return False
    phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
    node = phases.get(phase) if isinstance(phases.get(phase), dict) else {}
    if node.get("power_quality_status") == "invalid":
        return False
    rows = node.get("rows")
    duration = node.get("duration_s")
    energy = node.get("energy_uj_per_sample")
    return (
        isinstance(rows, (int, float))
        and rows > 0
        and isinstance(duration, (int, float))
        and duration > 0
        and isinstance(energy, (int, float))
        and energy >= 0
    )

def row_display_id(row: dict[str, Any]) -> str:
    parts = [
        row.get("device"),
        row.get("dataset"),
        row.get("model"),
        row.get("transport"),
        row.get("data_pipeline"),
    ]
    return " / ".join(str(part) for part in parts if part not in (None, ""))

def _present(value: Any) -> bool:
    if isinstance(value, dict) and "n" in value and "mean" in value:
        return stats_populated(value)
    return value is not None

def build_schema_validation_summary(report: dict[str, Any]) -> dict[str, Any]:
    schema = report.get("schema") if isinstance(report.get("schema"), dict) else {}
    transport_abi = report.get("transport_abi") if isinstance(report.get("transport_abi"), dict) else {}
    device_profiles = report.get("device_profiles") if isinstance(report.get("device_profiles"), dict) else {}
    metric_catalog = report.get("metric_catalog") if isinstance(report.get("metric_catalog"), dict) else {}
    requirement_trace = report.get("requirement_trace") if isinstance(report.get("requirement_trace"), dict) else {}
    firmware_contract = report.get("firmware_contract") if isinstance(report.get("firmware_contract"), dict) else {}
    bench_plan = report.get("bench_execution_plan") if isinstance(report.get("bench_execution_plan"), dict) else {}
    bench_plan_sha256 = bench_execution_plan_sha256(bench_plan) if bench_plan else None
    validation = report.get("schema_validation") if isinstance(report.get("schema_validation"), dict) else {}
    errors = validation.get("errors") if isinstance(validation.get("errors"), list) else []
    publication_errors = (
        validation.get("publication_errors")
        if isinstance(validation.get("publication_errors"), list)
        else []
    )
    publication_record = publication_workload_report_schema_record()
    transport_errors = [
        error
        for error in errors
        if str(error).startswith("transport_abi_manifest.") or str(error).startswith("transport_abi.")
    ]
    device_profile_errors = [
        error
        for error in errors
        if str(error).startswith("device_profiles_manifest.") or str(error).startswith("device_profiles.")
    ]
    metric_catalog_errors = [
        error
        for error in errors
        if str(error).startswith("metric_catalog_manifest.") or str(error).startswith("metric_catalog.")
    ]
    requirement_trace_errors = [
        error
        for error in errors
        if str(error).startswith("requirement_trace_manifest.") or str(error).startswith("requirement_trace.")
    ]
    firmware_contract_errors = [
        error
        for error in errors
        if str(error).startswith("firmware_contract.")
    ]
    transport_abi_status = (
        "failed"
        if transport_errors
        else "ok"
        if transport_abi and validation.get("status") in {"ok", "failed"}
        else "missing"
    )
    device_profile_status = (
        "failed"
        if device_profile_errors
        else "ok"
        if device_profiles and validation.get("status") in {"ok", "failed"}
        else "missing"
    )
    metric_catalog_status = (
        "failed"
        if metric_catalog_errors
        else "ok"
        if metric_catalog and validation.get("status") in {"ok", "failed"}
        else "missing"
    )
    requirement_trace_status = (
        "failed"
        if requirement_trace_errors
        else "ok"
        if requirement_trace and validation.get("status") in {"ok", "failed"}
        else "missing"
    )
    firmware_contract_status = (
        "failed"
        if firmware_contract_errors or firmware_contract.get("status") == "failed"
        else "ok"
        if firmware_contract.get("status") == "ok" and validation.get("status") in {"ok", "failed"}
        else "missing"
    )
    zero_overhead = (
        firmware_contract.get("zero_overhead_abi")
        if isinstance(firmware_contract.get("zero_overhead_abi"), dict)
        else {}
    )
    checked_files = (
        zero_overhead.get("checked_files")
        if isinstance(zero_overhead.get("checked_files"), list)
        else []
    )
    zero_forbidden_pattern_count = sum(
        len(item.get("forbidden_patterns") or [])
        for item in checked_files
        if isinstance(item, dict) and isinstance(item.get("forbidden_patterns"), list)
    )
    zero_public_abi_file_count = sum(
        1
        for item in checked_files
        if isinstance(item, dict) and item.get("category") == "public_abi"
    )
    zero_hot_path_file_count = sum(
        1
        for item in checked_files
        if isinstance(item, dict) and item.get("category") == "hot_path"
    )
    model_runtime = (
        firmware_contract.get("model_runtime_contract")
        if isinstance(firmware_contract.get("model_runtime_contract"), dict)
        else {}
    )
    lean_sdkconfig = (
        firmware_contract.get("lean_sdkconfig")
        if isinstance(firmware_contract.get("lean_sdkconfig"), dict)
        else {}
    )
    lean_sdkconfig_files = (
        lean_sdkconfig.get("files")
        if isinstance(lean_sdkconfig.get("files"), list)
        else []
    )
    workload_schema_errors = [
        error for error in errors
        if str(error).startswith("workload_json_schema.")
        or str(error).startswith("schema.")
        or str(error).startswith("schema_")
        or str(error) in {"schema record is required", "schema.id mismatch", "schema.version mismatch", "schema.sha256 mismatch"}
    ]
    transport_manifest_errors = validate_transport_abi_manifest()
    device_profile_manifest_errors = validate_device_profiles()
    metric_catalog_manifest_errors = validate_metric_catalog()
    requirement_trace_manifest_errors = validate_requirement_trace()
    contract_validations = {
        "workload_report": {
            "id": schema.get("id") or WORKLOAD_REPORT_SCHEMA_ID,
            "status": "failed" if workload_schema_errors else ("ok" if schema else "missing"),
            "schema_sha256": schema.get("sha256"),
            "errors": workload_schema_errors,
            "error_count": len(workload_schema_errors),
            "source": "validate_workload_report_shape",
        },
        "publication_workload_report": {
            "id": publication_record.get("id"),
            "status": validation.get("publication_status") or "not_requested",
            "schema_sha256": publication_record.get("sha256"),
            "errors": publication_errors,
            "error_count": len(publication_errors),
            "source": "validate_publication_workload_report",
        },
        "transport_abi": {
            "id": transport_abi.get("id"),
            "status": "failed" if transport_manifest_errors else ("ok" if transport_abi else "missing"),
            "manifest_sha256": transport_abi.get("manifest_sha256"),
            "schema_sha256": transport_abi.get("schema_sha256"),
            "errors": transport_manifest_errors,
            "error_count": len(transport_manifest_errors),
            "source": "validate_transport_abi_manifest",
        },
        "device_profiles": {
            "id": device_profiles.get("id"),
            "status": "failed" if device_profile_manifest_errors else ("ok" if device_profiles else "missing"),
            "manifest_sha256": device_profiles.get("manifest_sha256"),
            "schema_sha256": device_profiles.get("schema_sha256"),
            "errors": device_profile_manifest_errors,
            "error_count": len(device_profile_manifest_errors),
            "source": "validate_device_profiles",
        },
        "metric_catalog": {
            "id": metric_catalog.get("id"),
            "status": "failed" if metric_catalog_manifest_errors else ("ok" if metric_catalog else "missing"),
            "manifest_sha256": metric_catalog.get("manifest_sha256"),
            "schema_sha256": metric_catalog.get("schema_sha256"),
            "errors": metric_catalog_manifest_errors,
            "error_count": len(metric_catalog_manifest_errors),
            "source": "validate_metric_catalog",
        },
        "requirement_trace": {
            "id": requirement_trace.get("id"),
            "status": "failed" if requirement_trace_manifest_errors else ("ok" if requirement_trace else "missing"),
            "manifest_sha256": requirement_trace.get("manifest_sha256"),
            "schema_sha256": requirement_trace.get("schema_sha256"),
            "errors": requirement_trace_manifest_errors,
            "error_count": len(requirement_trace_manifest_errors),
            "source": "validate_requirement_trace",
        },
    }
    return {
        "status": validation.get("status") or "missing",
        "schema_id": schema.get("id") or report.get("schema_id"),
        "schema_version": schema.get("version") or report.get("schema_version"),
        "schema_sha256": schema.get("sha256"),
        "publication_schema_status": validation.get("publication_status") or "not_requested",
        "publication_schema_id": publication_record.get("id"),
        "publication_schema_sha256": publication_record.get("sha256"),
        "publication_schema_errors": publication_errors,
        "publication_schema_error_count": len(publication_errors),
        "transport_abi_status": transport_abi_status,
        "transport_abi_id": transport_abi.get("id"),
        "transport_abi_manifest_sha256": transport_abi.get("manifest_sha256"),
        "transport_abi_schema_sha256": transport_abi.get("schema_sha256"),
        "transport_abi_errors": transport_errors,
        "transport_abi_error_count": len(transport_errors),
        "device_profile_status": device_profile_status,
        "device_profile_id": device_profiles.get("id"),
        "device_profile_manifest_sha256": device_profiles.get("manifest_sha256"),
        "device_profile_schema_sha256": device_profiles.get("schema_sha256"),
        "device_profile_errors": device_profile_errors,
        "device_profile_error_count": len(device_profile_errors),
        "metric_catalog_status": metric_catalog_status,
        "metric_catalog_id": metric_catalog.get("id"),
        "metric_catalog_manifest_sha256": metric_catalog.get("manifest_sha256"),
        "metric_catalog_schema_sha256": metric_catalog.get("schema_sha256"),
        "metric_catalog_errors": metric_catalog_errors,
        "metric_catalog_error_count": len(metric_catalog_errors),
        "requirement_trace_status": requirement_trace_status,
        "requirement_trace_id": requirement_trace.get("id"),
        "requirement_trace_manifest_sha256": requirement_trace.get("manifest_sha256"),
        "requirement_trace_schema_sha256": requirement_trace.get("schema_sha256"),
        "requirement_trace_errors": requirement_trace_errors,
        "requirement_trace_error_count": len(requirement_trace_errors),
        "firmware_contract_status": firmware_contract_status,
        "firmware_contract_id": firmware_contract.get("schema"),
        "firmware_contract_errors": firmware_contract_errors,
        "firmware_contract_error_count": len(firmware_contract_errors),
        "bench_execution_plan_status": bench_plan.get("status") or "missing",
        "bench_execution_plan_sha256": bench_plan_sha256,
        "zero_overhead_abi_status": zero_overhead.get("status") or "missing",
        "zero_overhead_abi_checked_file_count": len(checked_files),
        "zero_overhead_abi_public_abi_file_count": zero_public_abi_file_count,
        "zero_overhead_abi_hot_path_file_count": zero_hot_path_file_count,
        "zero_overhead_abi_forbidden_pattern_count": zero_forbidden_pattern_count,
        "lean_sdkconfig_status": lean_sdkconfig.get("status") or "missing",
        "lean_sdkconfig_file_count": lean_sdkconfig.get("file_count", len(lean_sdkconfig_files)),
        "lean_sdkconfig_ok_file_count": lean_sdkconfig.get("ok_file_count", 0),
        "lean_sdkconfig_error_count": len(lean_sdkconfig.get("errors") or []),
        "model_runtime_contract_status": model_runtime.get("status") or "missing",
        "model_runtime_model_count": model_runtime.get("model_count", 0),
        "model_runtime_accepts_packed_bits_count": model_runtime.get("accepts_packed_bits_count", 0),
        "model_runtime_pointer_length_input_view": model_runtime.get("pointer_length_input_view"),
        "model_runtime_function_pointer_ops_table": model_runtime.get("function_pointer_ops_table"),
        "model_runtime_packed_and_feature_paths": model_runtime.get("packed_and_feature_paths"),
        "model_runtime_c_model_abi": model_runtime.get("c_model_abi"),
        "model_runtime_explicit_runtime_context": model_runtime.get("explicit_runtime_context"),
        "model_runtime_static_arena_admission": model_runtime.get("static_arena_admission"),
        "model_runtime_generic_model_config_extension_contract": model_runtime.get(
            "generic_model_config_extension_contract"
        ),
        "model_runtime_raw_batch_zero_copy_contract": model_runtime.get("raw_batch_zero_copy_contract"),
        "model_runtime_hot_path_no_heap_contract": model_runtime.get("hot_path_no_heap_contract"),
        "contracts": contract_validations,
        "errors": errors,
        "error_count": len(errors),
    }

def build_matrix_completeness(report: dict[str, Any], rows: list[dict[str, Any]]) -> dict[str, Any]:
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    expected = expected_matrix_cells(report)
    expected_keys = {matrix_cell_key(cell) for cell in expected}
    actual_by_key: dict[tuple[Any, Any, Any, Any], list[dict[str, Any]]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        key = matrix_cell_key(
            {
                "kind": row.get("kind"),
                "device": row.get("device"),
                "dataset": row.get("dataset") if row.get("kind") == "study" else None,
                "transport": row.get("transport") if row.get("kind") == "study" else None,
                "model": row.get("model"),
            }
        )
        actual_by_key.setdefault(key, []).append(row)

    missing = [cell for cell in expected if matrix_cell_key(cell) not in actual_by_key]
    incomplete_runs: list[dict[str, Any]] = []
    for cell in expected:
        key = matrix_cell_key(cell)
        requested_runs = int(cell.get("requested_runs") or 1)
        for row in actual_by_key.get(key, []):
            runs = row.get("runs", {}) if isinstance(row.get("runs"), dict) else {}
            successful = int(runs.get("successful") or 0)
            failed = int(runs.get("failed") or 0)
            if successful < requested_runs or failed:
                incomplete_runs.append(
                    {
                        **cell,
                        "successful": successful,
                        "failed": failed,
                        "requested": requested_runs,
                        "file": row.get("file"),
                    }
                )

    unexpected = [
        {"kind": key[0], "device": key[1], "dataset": key[2], "transport": key[3], "model": key[4]}
        for key in sorted(actual_by_key, key=lambda item: tuple(str(x) for x in item))
        if key not in expected_keys
    ]
    actual_expected_cells = len([key for key in actual_by_key if key in expected_keys])
    complete = not missing and not incomplete_runs
    status = "ok" if expected and complete else "partial" if rows else "missing"
    return {
        "status": status,
        "expected_cells": len(expected),
        "actual_expected_cells": actual_expected_cells,
        "actual_rows": len(rows),
        "requested_runs_per_study_cell": int(request.get("runs") or 1),
        "missing": missing,
        "incomplete_runs": incomplete_runs,
        "unexpected": unexpected,
    }

def _iso_elapsed_s(started_at: Any, finished_at: Any) -> float | None:
    if not started_at or not finished_at:
        return None
    try:
        start = datetime.fromisoformat(str(started_at))
        finish = datetime.fromisoformat(str(finished_at))
    except ValueError:
        return None
    return max(0.0, round((finish - start).total_seconds(), 3))

def _duration_value(value: Any) -> float | None:
    if isinstance(value, (int, float)) and value >= 0:
        return float(value)
    return None

def build_wall_clock_summary(report: dict[str, Any]) -> dict[str, Any]:
    """Derived wall-clock accounting from report timestamps and execution ledger."""
    ledger = report.get("execution_ledger") if isinstance(report.get("execution_ledger"), dict) else {}
    cells = [cell for cell in ledger.get("cells", []) if isinstance(cell, dict)]
    by_phase: dict[str, dict[str, Any]] = {}
    status_counts: dict[str, int] = {}
    observed_total = 0.0
    completed_durations: list[float] = []
    remaining_cells = 0
    retry_attempts = 0
    retry_cells = 0
    for cell in cells:
        phase = str(cell.get("phase") or "unknown")
        status = str(cell.get("status") or "unknown")
        status_counts[status] = status_counts.get(status, 0) + 1
        entry = by_phase.setdefault(
            phase,
            {
                "cells": 0,
                "completed_cells": 0,
                "remaining_cells": 0,
                "failed_cells": 0,
                "skipped_cells": 0,
                "duration_s": 0.0,
                "attempts": 0,
                "retry_attempts": 0,
            },
        )
        entry["cells"] += 1
        entry["attempts"] += int(cell.get("attempts") or 0)
        retries = cell.get("retry_attempts") if isinstance(cell.get("retry_attempts"), list) else []
        if retries:
            retry_cells += 1
            retry_attempts += len(retries)
            entry["retry_attempts"] += len(retries)
        if status in {"ok", "skipped"}:
            entry["completed_cells"] += 1
        elif status in {"failed", "partial", "running", "pending", "stopped"}:
            entry["remaining_cells"] += 1
            remaining_cells += 1
        if status == "failed":
            entry["failed_cells"] += 1
        if status == "skipped":
            entry["skipped_cells"] += 1
        duration = _duration_value(cell.get("duration_s"))
        if duration is not None:
            entry["duration_s"] = round(float(entry["duration_s"]) + duration, 3)
            observed_total += duration
            if status in {"ok", "skipped"}:
                completed_durations.append(duration)

    phase_rows = [
        {"phase": phase, **values}
        for phase, values in sorted(by_phase.items(), key=lambda item: item[0])
    ]
    phase_durations = {row["phase"]: row["duration_s"] for row in phase_rows}
    cache_skipped_cells = sum(int(row.get("skipped_cells") or 0) for row in phase_rows)
    avg_completed = sum(completed_durations) / len(completed_durations) if completed_durations else None
    projected_remaining = round(avg_completed * remaining_cells, 3) if avg_completed is not None else None
    total_elapsed = _iso_elapsed_s(report.get("started_at"), report.get("finished_at"))
    critical_path = total_elapsed if total_elapsed is not None else round(observed_total, 3)
    return {
        "schema": "esp32-paper-wall-clock-summary.v1",
        "status": "ok" if cells and remaining_cells == 0 else "partial" if cells else "missing",
        "source": "execution_ledger_cell_durations_and_report_timestamps",
        "started_at": report.get("started_at"),
        "finished_at": report.get("finished_at"),
        "total_elapsed_s": total_elapsed,
        "observed_cell_duration_s": round(observed_total, 3),
        "critical_path_elapsed_s": critical_path,
        "phase_durations_s": phase_durations,
        "phases": phase_rows,
        "cell_count": len(cells),
        "completed_cell_count": sum(1 for cell in cells if cell.get("status") in {"ok", "skipped"}),
        "remaining_cell_count": remaining_cells,
        "status_counts": status_counts,
        "cache": {
            "skipped_cell_count": cache_skipped_cells,
            "cache_hit_phases": [
                row["phase"]
                for row in phase_rows
                if int(row.get("skipped_cells") or 0) > 0
            ],
        },
        "retry": {
            "retry_cell_count": retry_cells,
            "retry_attempt_count": retry_attempts,
            "retry_duration_s": None,
            "retry_duration_source": "not_available_in_execution_ledger",
        },
        "serial_wait_s": None,
        "build_lock_wait_s": None,
        "projected_remaining_s": projected_remaining,
        "projection_method": (
            "mean_completed_cell_duration_times_remaining_cells"
            if projected_remaining is not None
            else "unavailable_until_completed_cell_durations_exist"
        ),
    }
