"""Auto-split layer 3 of project_workloads (topological)."""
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

from .layer2 import *  # noqa: F401,F403
from .layer2 import _execution_cell, _ledger_cell, _pw, _FLASH_BUDGET_CACHE, _PLATFORMIO_CAPABILITY_CACHE, _parse_platformio_integer, _present, _iso_elapsed_s, _duration_value  # noqa: F401

def build_remaining_bench_proof_audit(report: dict[str, Any]) -> dict[str, Any]:
    """Machine-readable inventory of remaining hardware proof for gold runs."""
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    plan = report.get("bench_execution_plan") if isinstance(report.get("bench_execution_plan"), dict) else {}
    groups = {
        item.get("name"): item
        for item in plan.get("execution_groups", [])
        if isinstance(item, dict) and item.get("name")
    }
    matrix = summary.get("matrix_completeness") if isinstance(summary.get("matrix_completeness"), dict) else {}
    power = summary.get("power_evidence") if isinstance(summary.get("power_evidence"), dict) else {}
    transport = summary.get("transport_performance_evidence") if isinstance(summary.get("transport_performance_evidence"), dict) else {}
    adapter = transport.get("serial_adapter_benchmark") if isinstance(transport.get("serial_adapter_benchmark"), dict) else {}
    fault_plan = report.get("fault_drills") if isinstance(report.get("fault_drills"), dict) else {}
    ledger = report.get("execution_ledger") if isinstance(report.get("execution_ledger"), dict) else {}
    ledger_cells = [cell for cell in ledger.get("cells", []) if isinstance(cell, dict)]
    devices = report.get("devices") if isinstance(report.get("devices"), dict) else {}
    rows = [row for row in summary.get("metrics", []) if isinstance(row, dict)]
    request = report.get("request") if isinstance(report.get("request"), dict) else {}

    def study_cell_command(cell: dict[str, Any], *, js_power: bool = False) -> str | None:
        if cell.get("kind") != "study":
            return None
        bits = [
            "dashboard_submit",
            "project=esp32_paper",
            f"device={cell.get('device')}",
            "smoke=true",
            "serial_adapter_benchmark=true",
            "study=true",
            f"pipeline={request.get('data_pipeline') or report.get('experiment_design', {}).get('data_pipeline') or 'host_preprocessed'}",
            f"preproc={request.get('online_preproc') or 'none'}",
            f"models={cell.get('model')}",
            f"datasets={cell.get('dataset')}",
            f"transports={cell.get('transport')}",
            f"runs={int(cell.get('requested_runs') or request.get('runs') or 1)}",
            f"mcu_transport={request.get('mcu_transport') or 'python'}",
        ]
        if js_power or request.get("js_power"):
            bits.append("js_power=true")
        if request.get("js_serial"):
            bits.append(f"js_serial={request.get('js_serial')}")
        return " ".join(str(bit) for bit in bits if bit and "None" not in str(bit))

    def fault_drill_command(cell: dict[str, Any]) -> str | None:
        drill = str(cell.get("drill") or "")
        device = str(cell.get("device") or "")
        if not drill or not device:
            return None
        if isinstance(cell.get("operator_evidence_command"), str) and cell["operator_evidence_command"]:
            return cell["operator_evidence_command"]
        bits = [
            "dashboard_submit",
            "project=esp32_paper",
            f"device={device}",
            f"fault_drills={drill}",
            "dry_run=false",
        ]
        return " ".join(bits)

    def fault_drill_actuator_command(cell: dict[str, Any]) -> str | None:
        if isinstance(cell.get("actuator_evidence_command"), str) and cell["actuator_evidence_command"]:
            return cell["actuator_evidence_command"]
        drill = str(cell.get("drill") or "")
        device = str(cell.get("device") or "")
        if not drill or not device or drill not in PHYSICAL_FAULT_DRILLS:
            return None
        return physical_fault_drill_actuator_record_command("<run-dir>", device, drill)

    def compact_cell(
        cell: dict[str, Any],
        *,
        reason: str | None = None,
        suggested_command: str | None = None,
        suggested_actuator_command: str | None = None,
    ) -> dict[str, Any]:
        out = {
            "kind": cell.get("kind"),
            "device": cell.get("device"),
            "dataset": cell.get("dataset"),
            "transport": cell.get("transport"),
            "model": cell.get("model"),
            "drill": cell.get("drill"),
            "requested_runs": cell.get("requested_runs"),
            "suggested_command": suggested_command,
            "suggested_actuator_command": suggested_actuator_command,
        }
        if reason:
            out["reason"] = reason
        return {key: value for key, value in out.items() if value is not None}

    def count_by(cells: list[dict[str, Any]], key: str) -> dict[str, int]:
        counts: dict[str, int] = {}
        for cell in cells:
            value = cell.get(key)
            if value in (None, ""):
                continue
            text = str(value)
            counts[text] = counts.get(text, 0) + 1
        return dict(sorted(counts.items()))

    def remaining_batch_summary(cells: list[dict[str, Any]]) -> dict[str, Any]:
        device_batches: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}
        command_counts: dict[str, int] = {}
        for cell in cells:
            command = cell.get("suggested_command")
            if isinstance(command, str) and command:
                command_counts[command] = command_counts.get(command, 0) + 1
            key = (
                str(cell.get("device") or "unknown"),
                str(cell.get("dataset") or "none"),
                str(cell.get("transport") or "none"),
                str(cell.get("drill") or "none"),
                str(cell.get("reason") or "unspecified"),
            )
            batch = device_batches.setdefault(
                key,
                {
                    "device": key[0],
                    "dataset": None if key[1] == "none" else key[1],
                    "transport": None if key[2] == "none" else key[2],
                    "drill": None if key[3] == "none" else key[3],
                    "reason": key[4],
                    "count": 0,
                    "models": set(),
                    "suggested_commands": [],
                    "suggested_actuator_commands": [],
                },
            )
            batch["count"] += 1
            if cell.get("model"):
                batch["models"].add(str(cell["model"]))
            if isinstance(cell.get("suggested_command"), str) and cell["suggested_command"] not in batch["suggested_commands"]:
                batch["suggested_commands"].append(cell["suggested_command"])
            actuator = cell.get("suggested_actuator_command")
            if isinstance(actuator, str) and actuator not in batch["suggested_actuator_commands"]:
                batch["suggested_actuator_commands"].append(actuator)
        batches: list[dict[str, Any]] = []
        for batch in device_batches.values():
            models = sorted(batch.pop("models"))
            if models:
                batch["models"] = models
            batch["suggested_commands"] = batch["suggested_commands"][:8]
            batch["suggested_actuator_commands"] = batch["suggested_actuator_commands"][:4]
            batches.append({key: value for key, value in batch.items() if value not in (None, [], {})})
        batches.sort(
            key=lambda item: (
                str(item.get("device")),
                str(item.get("dataset")),
                str(item.get("transport")),
                str(item.get("reason")),
            )
        )
        suggested_commands = [
            {"command": command, "count": count}
            for command, count in sorted(command_counts.items(), key=lambda item: (-item[1], item[0]))[:12]
        ]
        return {
            "schema": "esp32-paper-remaining-bench-batch-summary.v1",
            "total_cells": len(cells),
            "by_device": count_by(cells, "device"),
            "by_dataset": count_by(cells, "dataset"),
            "by_transport": count_by(cells, "transport"),
            "by_model": count_by(cells, "model"),
            "by_drill": count_by(cells, "drill"),
            "by_reason": count_by(cells, "reason"),
            "device_batches": batches,
            "suggested_commands": suggested_commands,
            "policy": "Batch by device first to avoid serial/PPK2 rewiring; reuse execution-ledger cells and run only missing dimensions.",
        }

    def bounded_examples(cells: list[dict[str, Any]], *, limit: int = 8) -> list[dict[str, Any]]:
        return cells[:limit]

    def group(name: str) -> dict[str, Any]:
        return groups.get(name) if isinstance(groups.get(name), dict) else {}

    def count_group(name: str) -> int:
        value = group(name).get("cell_count")
        return int(value) if isinstance(value, int) and value >= 0 else 0

    def status(required: int, certifying: int) -> str:
        if required <= 0:
            return "not_requested"
        if certifying >= required:
            return "ok"
        return "partial" if certifying else "missing"

    def command_for(item: dict[str, Any]) -> str | None:
        if isinstance(item.get("command"), str):
            return item["command"]
        commands = item.get("commands")
        if isinstance(commands, list) and commands and isinstance(commands[0], str):
            return commands[0]
        return None

    def actuator_command_for(item: dict[str, Any]) -> str | None:
        commands = item.get("actuator_commands")
        if isinstance(commands, list) and commands and isinstance(commands[0], str):
            return commands[0]
        return None

    def component(
        name: str,
        label: str,
        required: int,
        certifying: int,
        source: str,
        *,
        remaining_examples: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        group_item = group(name)
        remaining = max(0, required - certifying)
        return {
            "name": name,
            "label": label,
            "status": status(required, certifying),
            "required_cells": required,
            "certifying_cells": min(certifying, required) if required > 0 else certifying,
            "remaining_cells": remaining,
            "source": source,
            "execution_group_order": group_item.get("order"),
            "hardware_required": bool(group_item.get("hardware_required")),
            "power_required": bool(group_item.get("power_required")),
            "serial_required": bool(group_item.get("serial_required")),
            "parallelism": group_item.get("parallelism"),
            "next_command": command_for(group_item) if remaining else None,
            "next_actuator_command": actuator_command_for(group_item) if remaining else None,
            "wall_clock_rationale": group_item.get("saves_wall_clock_by"),
            "remaining_examples": bounded_examples(remaining_examples or []) if remaining else [],
            "remaining_example_count": len(remaining_examples or []) if remaining else 0,
            "remaining_batch_summary": remaining_batch_summary(remaining_examples or []) if remaining else None,
        }

    expected_matrix = int(plan.get("expected_matrix_cells") or matrix.get("expected_cells") or 0)
    actual_matrix = int(matrix.get("actual_expected_cells") or 0)
    incomplete_matrix = len(matrix.get("incomplete_runs") if isinstance(matrix.get("incomplete_runs"), list) else [])
    matrix_expected_rows = int(matrix.get("expected_cells") or 0)
    expected_study_keys = {
        matrix_cell_key(cell)
        for cell in expected_matrix_cells(report)
        if isinstance(cell, dict) and cell.get("kind") == "study"
    }
    study_repetition_count = 0
    for row in rows:
        if row.get("kind") != "study":
            continue
        row_key = matrix_cell_key(
            {
                "kind": row.get("kind"),
                "device": row.get("device"),
                "dataset": row.get("dataset"),
                "transport": row.get("transport"),
                "model": row.get("model"),
            }
        )
        if expected_study_keys and row_key not in expected_study_keys:
            continue
        row_runs = row.get("runs") if isinstance(row.get("runs"), dict) else {}
        study_repetition_count += max(0, int(row_runs.get("successful") or 0))
    matrix_certifying = max(
        0,
        min(
            expected_matrix,
            study_repetition_count if expected_matrix > matrix_expected_rows else actual_matrix - incomplete_matrix,
        ),
    )
    matrix_missing_examples = [
        compact_cell(
            cell,
            reason="missing_result_row",
            suggested_command=study_cell_command(cell),
        )
        for cell in (matrix.get("missing") if isinstance(matrix.get("missing"), list) else [])
        if isinstance(cell, dict)
        if cell.get("kind") == "study"
    ]
    matrix_missing_examples.extend(
        compact_cell(
            cell,
            reason="incomplete_or_failed_repetitions",
            suggested_command=study_cell_command(cell),
        )
        for cell in (matrix.get("incomplete_runs") if isinstance(matrix.get("incomplete_runs"), list) else [])
        if isinstance(cell, dict)
        if cell.get("kind") == "study"
    )
    if not matrix_missing_examples and matrix_certifying < expected_matrix:
        matrix_missing_examples = [
            compact_cell(
                cell,
                reason="missing_or_incomplete_repetition_evidence",
                suggested_command=study_cell_command(cell),
            )
            for cell in expected_matrix_cells(report)
            if cell.get("kind") == "study"
        ]
    matrix_component = component(
        "all_device_repeated_statistics_matrix",
        "All-device repeated statistics matrix",
        expected_matrix,
        matrix_certifying,
        "summary.matrix_completeness",
        remaining_examples=matrix_missing_examples,
    )

    power_required = count_group("ppk2_phase_power_matrix") or expected_matrix
    certifying_power_keys = set()
    certifying_power_repetition_count = 0
    for row in rows:
        bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
        if certifying_bench_power_phase(bench, "train") and certifying_bench_power_phase(bench, "infer"):
            certifying_power_keys.add(matrix_cell_key(row))
            if row.get("kind") == "study":
                row_runs = row.get("runs") if isinstance(row.get("runs"), dict) else {}
                certifying_power_repetition_count += max(0, int(row_runs.get("successful") or 0))
    power_missing_examples = [
        compact_cell(
            cell,
            reason="missing_certifying_train_or_infer_phase_power",
            suggested_command=study_cell_command(cell, js_power=True),
        )
        for cell in expected_matrix_cells(report)
        if cell.get("kind") == "study"
        if matrix_cell_key(cell) not in certifying_power_keys
    ]
    power_certifying_rows = min(
        int(power.get("certifying_train_phase_rows") or 0),
        int(power.get("certifying_infer_phase_rows") or 0),
    )
    power_certifying = (
        min(power_required, certifying_power_repetition_count)
        if power_required > matrix_expected_rows
        else power_certifying_rows
    )
    power_component = component(
        "ppk2_phase_power_matrix",
        "PPK2 model-phase power matrix",
        power_required,
        power_certifying,
        "summary.power_evidence",
        remaining_examples=power_missing_examples,
    )

    adapter_required = count_group("per_device_serial_adapter_sweeps")
    adapter_ok_devices = {
        device
        for device, device_report in devices.items()
        if isinstance(device_report, dict)
        and isinstance(device_report.get("serial_adapter_benchmark"), dict)
        and device_report["serial_adapter_benchmark"].get("status") == "ok"
    }
    adapter_certifying = len(adapter_ok_devices)
    if adapter_certifying == 0 and adapter.get("status") == "ok" and adapter_required:
        adapter_certifying = min(adapter_required, int(adapter.get("measured_rows") or 0))
    adapter_component = component(
        "per_device_serial_adapter_sweeps",
        "Per-device serial adapter sweeps",
        adapter_required,
        adapter_certifying,
        "devices.*.serial_adapter_benchmark",
    )

    fault_required = int(fault_plan.get("drill_count") or count_group("software_fault_drills") + count_group("physical_fault_drills"))
    fault_plan_drills = [
        drill
        for drill in (fault_plan.get("drills") if isinstance(fault_plan.get("drills"), list) else [])
        if isinstance(drill, dict)
    ]
    if not fault_plan_drills and fault_required:
        for group_name in ("software_fault_drills", "physical_fault_drills"):
            group_item = group(group_name)
            for device in group_item.get("devices") if isinstance(group_item.get("devices"), list) else []:
                for drill in group_item.get("drills") if isinstance(group_item.get("drills"), list) else []:
                    fault_plan_drills.append(
                        {
                            "id": f"{device}:fault_drill:{drill}",
                            "device": device,
                            "drill": drill,
                            "operator_evidence_command": (
                                physical_fault_drill_record_command("<run-dir>", str(device), str(drill))
                                if str(drill) in PHYSICAL_FAULT_DRILLS
                                else None
                            ),
                            "actuator_evidence_command": (
                                physical_fault_drill_actuator_record_command("<run-dir>", str(device), str(drill))
                                if str(drill) in PHYSICAL_FAULT_DRILLS
                                else None
                            ),
                        }
                    )
    requested_fault_cell_ids = {
        str(cell.get("id") or f"{cell.get('device')}:fault_drill:{cell.get('drill')}")
        for cell in fault_plan_drills
        if cell.get("id") or (cell.get("device") and cell.get("drill"))
    }
    ok_fault_cell_ids = {
        str(cell.get("id"))
        for cell in ledger_cells
        if cell.get("phase") == "fault_drill"
        and cell.get("status") == "ok"
        and cell.get("id")
        and (not requested_fault_cell_ids or str(cell.get("id")) in requested_fault_cell_ids)
    }
    fault_ok = len(ok_fault_cell_ids)
    fault_missing_examples = [
        compact_cell(
            {**cell, "kind": "fault_drill"},
            reason=(
                "physical_fault_drill_operator_evidence_missing"
                if str(cell.get("drill")) in PHYSICAL_FAULT_DRILLS
                else "software_fault_drill_result_missing"
            ),
            suggested_command=fault_drill_command(cell),
            suggested_actuator_command=fault_drill_actuator_command(cell),
        )
        for cell in fault_plan_drills
        if str(cell.get("id") or f"{cell.get('device')}:fault_drill:{cell.get('drill')}") not in ok_fault_cell_ids
    ]
    fault_component = component(
        "fault_drill_certification",
        "Hardware/software fault-drill certification",
        fault_required,
        fault_ok,
        "execution_ledger.cells[phase=fault_drill]",
        remaining_examples=fault_missing_examples,
    )
    if fault_required > 0:
        physical_group = group("physical_fault_drills")
        software_group = group("software_fault_drills")
        fault_component["hardware_required"] = bool(
            physical_group.get("hardware_required") or software_group.get("hardware_required")
        )
        fault_component["power_required"] = bool(physical_group.get("power_required"))
        fault_component["serial_required"] = bool(
            physical_group.get("serial_required") or software_group.get("serial_required")
        )
        fault_component["execution_group_order"] = (
            software_group.get("order")
            if isinstance(software_group.get("order"), int)
            else physical_group.get("order")
        )
        fault_component["next_command"] = command_for(software_group) or command_for(physical_group)
        fault_component["next_actuator_command"] = actuator_command_for(physical_group)
        fault_component["wall_clock_rationale"] = (
            software_group.get("saves_wall_clock_by") or physical_group.get("saves_wall_clock_by")
        )

    components = [adapter_component, matrix_component, power_component, fault_component]
    blockers = [
        {
            "name": item["name"],
            "label": item["label"],
            "status": item["status"],
            "required_cells": item["required_cells"],
            "certifying_cells": item["certifying_cells"],
            "remaining_cells": item["remaining_cells"],
            "hardware_required": item["hardware_required"],
            "power_required": item["power_required"],
            "serial_required": item["serial_required"],
            "next_command": item.get("next_command"),
            "next_actuator_command": item.get("next_actuator_command"),
            "source": item["source"],
            "wall_clock_rationale": item.get("wall_clock_rationale"),
            "remaining_examples": item.get("remaining_examples", []),
            "remaining_example_count": item.get("remaining_example_count", 0),
            "remaining_batch_summary": item.get("remaining_batch_summary"),
        }
        for item in components
        if item["required_cells"] > 0 and item["remaining_cells"] > 0
    ]
    blockers.sort(
        key=lambda item: (
            group(str(item["name"])).get("order")
            if isinstance(group(str(item["name"])).get("order"), int)
            else 999,
            str(item["name"]),
        )
    )
    required_components = [item for item in components if item["required_cells"] > 0]
    status_value = (
        "missing"
        if not plan
        else "ok"
        if required_components and not blockers
        else "partial"
        if required_components
        else "not_requested"
    )
    return {
        "schema": "esp32-paper-remaining-bench-proof-audit.v1",
        "status": status_value,
        "plan_sha256": plan.get("plan_sha256"),
        "expected_matrix_cells": expected_matrix,
        "components": components,
        "blocking_components": blockers,
        "blocking_component_count": len(blockers),
        "next_hardware_group": blockers[0] if blockers else None,
        "hardware_required_remaining_count": sum(1 for item in blockers if item.get("hardware_required")),
        "power_required_remaining_count": sum(1 for item in blockers if item.get("power_required")),
        "serial_required_remaining_count": sum(1 for item in blockers if item.get("serial_required")),
        "policy": "Gold completion requires zero remaining cells for all requested bench proof groups; non-requested groups are explicit and do not certify publication scope.",
    }

def stat_mean_value(value: Any) -> float | None:
    if isinstance(value, dict):
        value = value.get("mean")
    if isinstance(value, (int, float)):
        return float(value)
    return None

def stat_values(value: Any) -> list[float]:
    if isinstance(value, dict) and isinstance(value.get("values"), list):
        return numbers(value["values"])
    return []

def ratio(numerator: float | None, denominator: float | None) -> float | None:
    if numerator is None or denominator in (None, 0):
        return None
    return numerator / denominator

def diff(a: float | None, b: float | None) -> float | None:
    if a is None or b is None:
        return None
    return a - b

def paired_delta_stats(raw_values: list[float], host_values: list[float]) -> dict[str, Any]:
    if len(raw_values) != len(host_values) or len(raw_values) <= 1:
        return {
            "status": "unavailable",
            "n": min(len(raw_values), len(host_values)),
            "paired_ci_ready": False,
            "bootstrap_ci_ready": False,
            "effect_size_ready": False,
            "blocking_reasons": ["paired_values_missing_or_unaligned"],
        }
    deltas = [raw - host for raw, host in zip(raw_values, host_values)]
    node = stats(deltas)
    mean = node.get("mean")
    std = node.get("std")
    effect_size = (
        float(mean) / float(std)
        if isinstance(mean, (int, float)) and isinstance(std, (int, float)) and std > 0
        else None
    )
    return {
        "status": "ok",
        "n": len(deltas),
        "mean_delta": mean,
        "std_delta": std,
        "ci95": node.get("ci95"),
        "confidence_level": node.get("confidence_level"),
        "ci95_method": "paired_student_t",
        "degrees_of_freedom": node.get("degrees_of_freedom"),
        "bootstrap_ci95": node.get("bootstrap_ci95"),
        "bootstrap_ci95_method": node.get("bootstrap_ci95_method"),
        "bootstrap_iterations": node.get("bootstrap_iterations"),
        "effect_size": effect_size,
        "effect_size_method": "cohen_dz" if effect_size is not None else "zero_variance_unavailable",
        "paired_ci_ready": True,
        "bootstrap_ci_ready": bool(node.get("bootstrap_ci_ready")),
        "effect_size_ready": effect_size is not None,
        "blocking_reasons": [] if effect_size is not None else ["effect_size_zero_variance"],
    }

def row_run_indices(row: dict[str, Any]) -> tuple[int, ...] | None:
    indices = row.get("run_indices") if isinstance(row.get("run_indices"), dict) else {}
    observed = indices.get("observed") if isinstance(indices.get("observed"), list) else []
    cleaned = sorted({int(index) for index in observed if isinstance(index, int)})
    return tuple(cleaned) if cleaned else None

def row_pairing_lineage(row: dict[str, Any]) -> dict[str, Any]:
    cfg = row.get("configuration", {}) if isinstance(row.get("configuration"), dict) else {}
    transport = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
    run_indices = row_run_indices(row)
    return {
        "run_indices": list(run_indices) if run_indices else None,
        "run_index_start": row.get("run_index_start") or cfg.get("run_index_start"),
        "dataset_hash": row.get("dataset_sha256") or cfg.get("dataset_sha256") or cfg.get("dataset_hash"),
        "split_hash": (
            row.get("dataset_split_sha256")
            or row.get("split_sha256")
            or cfg.get("dataset_split_sha256")
            or cfg.get("split_sha256")
            or cfg.get("split_hash")
        ),
        "firmware_hash": (
            row.get("firmware_sha256")
            or row.get("firmware_source_sha256")
            or cfg.get("firmware_sha256")
            or cfg.get("firmware_source_sha256")
        ),
        "transport_abi_hash": (
            row.get("transport_abi_sha256")
            or cfg.get("transport_abi_sha256")
            or transport.get("transport_abi_sha256")
        ),
        "schema_hash": row.get("schema_sha256") or cfg.get("schema_sha256"),
        "rail_voltage_mv": row.get("rail_voltage_mv") or cfg.get("rail_voltage_mv") or transport.get("rail_voltage_mv"),
        "clock_hz": row.get("clock_hz") or cfg.get("clock_hz") or transport.get("clock_hz"),
        "psram_mode": row.get("psram_mode") or cfg.get("psram_mode") or transport.get("psram_mode"),
        "runner_version": row.get("runner_version") or cfg.get("runner_version"),
    }

def pairing_lineage_key(row: dict[str, Any]) -> tuple[Any, ...]:
    lineage = row_pairing_lineage(row)
    return (
        tuple(lineage["run_indices"]) if isinstance(lineage["run_indices"], list) else None,
        lineage["run_index_start"],
        lineage["dataset_hash"],
        lineage["split_hash"],
        lineage["firmware_hash"],
        lineage["transport_abi_hash"],
        lineage["schema_hash"],
        lineage["rail_voltage_mv"],
        lineage["clock_hz"],
        lineage["psram_mode"],
        lineage["runner_version"],
    )

def pipeline_compare_key(row: dict[str, Any]) -> tuple[Any, ...]:
    cfg = row.get("configuration", {}) if isinstance(row.get("configuration"), dict) else {}
    runs = row.get("runs", {}) if isinstance(row.get("runs"), dict) else {}
    return (
        row.get("device"),
        row.get("dataset"),
        cfg.get("model") or cfg.get("model_tag"),
        cfg.get("shuffle_seed"),
        cfg.get("train_samples"),
        cfg.get("test_samples"),
        runs.get("successful"),
        *pairing_lineage_key(row),
    )

def build_pipeline_comparisons(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        mode = row.get("certification_mode")
        if mode not in {"host_preprocessed_stream", "raw_onchip_preproc"}:
            continue
        groups.setdefault(pipeline_compare_key(row), {}).setdefault(str(mode), []).append(row)

    comparisons = []
    for key, pair in sorted(groups.items(), key=lambda item: tuple(str(x) for x in item[0])):
        hosts = pair.get("host_preprocessed_stream") or []
        raws = pair.get("raw_onchip_preproc") or []
        if not hosts or not raws:
            continue
        for host in hosts:
            for raw in raws:
                host_train_power = (host.get("bench_power") or {}).get("phases", {}).get("train", {})
                raw_train_power = (raw.get("bench_power") or {}).get("phases", {}).get("train", {})
                host_infer_power = (host.get("bench_power") or {}).get("phases", {}).get("infer", {})
                raw_infer_power = (raw.get("bench_power") or {}).get("phases", {}).get("infer", {})
                host_transport = host.get("transport_health") or {}
                raw_transport = raw.get("transport_health") or {}
                host_acc = stat_mean_value(host.get("accuracy_final_test"))
                raw_acc = stat_mean_value(raw.get("accuracy_final_test"))
                host_train_sps = stat_mean_value(host.get("train_throughput_samples_s"))
                raw_train_sps = stat_mean_value(raw.get("train_throughput_samples_s"))
                host_latency = stat_mean_value(host.get("test_latency_ms"))
                raw_latency = stat_mean_value(raw.get("test_latency_ms"))
                host_train_energy = stat_mean_value(host_train_power.get("energy_uj_per_sample"))
                raw_train_energy = stat_mean_value(raw_train_power.get("energy_uj_per_sample"))
                host_infer_energy = stat_mean_value(host_infer_power.get("energy_uj_per_sample"))
                raw_infer_energy = stat_mean_value(raw_infer_power.get("energy_uj_per_sample"))
                host_bytes = stat_mean_value(host_transport.get("bytes_per_sample"))
                raw_bytes = stat_mean_value(raw_transport.get("bytes_per_sample"))
                paired_statistics = {
                    "accuracy": paired_delta_stats(
                        stat_values(raw.get("accuracy_final_test")),
                        stat_values(host.get("accuracy_final_test")),
                    ),
                    "train_throughput_samples_s": paired_delta_stats(
                        stat_values(raw.get("train_throughput_samples_s")),
                        stat_values(host.get("train_throughput_samples_s")),
                    ),
                    "test_latency_ms": paired_delta_stats(
                        stat_values(raw.get("test_latency_ms")),
                        stat_values(host.get("test_latency_ms")),
                    ),
                    "train_energy_uj_per_sample": paired_delta_stats(
                        stat_values(raw_train_power.get("energy_uj_per_sample")),
                        stat_values(host_train_power.get("energy_uj_per_sample")),
                    ),
                    "infer_energy_uj_per_sample": paired_delta_stats(
                        stat_values(raw_infer_power.get("energy_uj_per_sample")),
                        stat_values(host_infer_power.get("energy_uj_per_sample")),
                    ),
                    "bytes_per_sample": paired_delta_stats(
                        stat_values(raw_transport.get("bytes_per_sample")),
                        stat_values(host_transport.get("bytes_per_sample")),
                    ),
                }
                comparisons.append(
                    {
                        "device": key[0],
                        "dataset": key[1],
                        "model": key[2],
                        "runs": key[6],
                        "host_file": host.get("file"),
                        "raw_file": raw.get("file"),
                        "host_encoding": host.get("stream_encoding"),
                        "raw_encoding": raw.get("stream_encoding"),
                        "host_transport": host.get("transport"),
                        "raw_transport": raw.get("transport"),
                        "pairing_key": {
                            "shuffle_seed": key[3],
                            "train_samples": key[4],
                            "test_samples": key[5],
                            "runs": key[6],
                            **row_pairing_lineage(host),
                        },
                        "host_pairing_lineage": row_pairing_lineage(host),
                        "raw_pairing_lineage": row_pairing_lineage(raw),
                        "deltas": {
                            "accuracy": diff(raw_acc, host_acc),
                            "train_sps_ratio": ratio(raw_train_sps, host_train_sps),
                            "test_latency_ratio": ratio(raw_latency, host_latency),
                            "train_energy_uj_per_sample": diff(raw_train_energy, host_train_energy),
                            "infer_energy_uj_per_sample": diff(raw_infer_energy, host_infer_energy),
                            "bytes_per_sample_ratio": ratio(raw_bytes, host_bytes),
                            "uart_utilization_ratio": ratio(
                                stat_mean_value(raw_transport.get("host_uart_utilization")),
                                stat_mean_value(host_transport.get("host_uart_utilization")),
                            ),
                        },
                        "paired_statistics": paired_statistics,
                        "statistical_rigor": {
                            "schema": "esp32-paper-paired-comparison-statistics.v1",
                            "status": (
                                "ok"
                                if any(item.get("status") == "ok" for item in paired_statistics.values())
                                else "partial"
                            ),
                            "paired_ci_metrics": sorted(
                                key for key, item in paired_statistics.items() if item.get("paired_ci_ready") is True
                            ),
                            "bootstrap_ci_metrics": sorted(
                                key for key, item in paired_statistics.items() if item.get("bootstrap_ci_ready") is True
                            ),
                            "effect_size_metrics": sorted(
                                key for key, item in paired_statistics.items() if item.get("effect_size_ready") is True
                            ),
                            "policy": "paired Student-t delta CI and deterministic bootstrap CI require aligned per-run values",
                        },
                        "verdict": "paired",
                    }
                )
    return comparisons

def pipeline_pairing_key_record(key: tuple[Any, ...]) -> dict[str, Any]:
    return {
        "device": key[0],
        "dataset": key[1],
        "model": key[2],
        "shuffle_seed": key[3],
        "train_samples": key[4],
        "test_samples": key[5],
        "runs": key[6],
        "run_indices": list(key[7]) if isinstance(key[7], tuple) else key[7],
        "run_index_start": key[8],
        "dataset_hash": key[9],
        "split_hash": key[10],
        "firmware_hash": key[11],
        "transport_abi_hash": key[12],
        "schema_hash": key[13],
        "rail_voltage_mv": key[14],
        "clock_hz": key[15],
        "psram_mode": key[16],
        "runner_version": key[17],
    }

def pipeline_near_miss_base_key(row: dict[str, Any]) -> tuple[Any, ...]:
    cfg = row.get("configuration", {}) if isinstance(row.get("configuration"), dict) else {}
    runs = row.get("runs", {}) if isinstance(row.get("runs"), dict) else {}
    return (
        row.get("device"),
        row.get("dataset"),
        cfg.get("model") or cfg.get("model_tag"),
        cfg.get("shuffle_seed"),
        cfg.get("train_samples"),
        cfg.get("test_samples"),
        runs.get("successful"),
    )

def mcu_transport_near_miss_base_key(row: dict[str, Any]) -> tuple[Any, ...]:
    cfg = row.get("configuration", {}) if isinstance(row.get("configuration"), dict) else {}
    runs = row.get("runs", {}) if isinstance(row.get("runs"), dict) else {}
    return (
        row.get("device"),
        row.get("dataset"),
        cfg.get("model") or cfg.get("model_tag"),
        row.get("data_pipeline"),
        row.get("transport"),
        row.get("stream_encoding"),
        cfg.get("shuffle_seed"),
        cfg.get("train_samples"),
        cfg.get("test_samples"),
        runs.get("successful"),
    )

def row_publication_blockers(row: dict[str, Any]) -> list[str]:
    blockers: list[str] = []
    serial = row.get("serial_certification") if isinstance(row.get("serial_certification"), dict) else {}
    if serial.get("status") not in (None, "ok"):
        blockers.append("serial_certification_not_ok")
    bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
    if bench.get("certifying") is False or bench.get("certification_mode") in {"aggregate_fallback", "invalid_power_trace"}:
        blockers.append("power_not_certifying")
    repetitions = row.get("repetitions") if isinstance(row.get("repetitions"), dict) else {}
    if repetitions.get("status") not in (None, "ok"):
        blockers.append("repetition_evidence_not_ok")
    lineage = row.get("run_lineage_evidence") if isinstance(row.get("run_lineage_evidence"), dict) else {}
    if lineage.get("status") not in (None, "ok"):
        blockers.append("run_lineage_not_ok")
    return sorted(set(blockers))

def row_ref_for_pairing_diagnostic(row: dict[str, Any], role: str) -> dict[str, Any]:
    cfg = row.get("configuration", {}) if isinstance(row.get("configuration"), dict) else {}
    return {
        "role": role,
        "file": row.get("file"),
        "device": row.get("device"),
        "dataset": row.get("dataset"),
        "model": cfg.get("model") or cfg.get("model_tag") or row.get("model"),
        "lineage": row_pairing_lineage(row),
        "publication_blockers": row_publication_blockers(row),
    }

def pairing_identity_differences(left: dict[str, Any], right: dict[str, Any]) -> list[dict[str, Any]]:
    left_lineage = row_pairing_lineage(left)
    right_lineage = row_pairing_lineage(right)
    differences: list[dict[str, Any]] = []
    for field in PAIRING_IDENTITY_FIELDS:
        left_value = left_lineage.get(field)
        right_value = right_lineage.get(field)
        if left_value != right_value:
            differences.append(
                {
                    "field": field,
                    "left": left_value,
                    "right": right_value,
                    "reason": "missing_identity_field" if left_value is None or right_value is None else "identity_mismatch",
                }
            )
    return differences

def near_miss_reasons(differences: list[dict[str, Any]], left: dict[str, Any], right: dict[str, Any]) -> list[str]:
    reasons = {"near_miss_identity_mismatch"}
    if any(diff.get("reason") == "missing_identity_field" for diff in differences):
        reasons.add("missing_identity_field")
    if any(diff.get("field") == "schema_hash" for diff in differences):
        reasons.add("stale_schema_or_schema_mismatch")
    if any(diff.get("field") == "firmware_hash" for diff in differences):
        reasons.add("firmware_mismatch")
    if any(diff.get("field") == "transport_abi_hash" for diff in differences):
        reasons.add("transport_abi_mismatch")
    if any(diff.get("field") in {"run_indices", "run_index_start"} for diff in differences):
        reasons.add("run_lineage_mismatch")
    if any(diff.get("field") in {"dataset_hash", "split_hash"} for diff in differences):
        reasons.add("dataset_lineage_mismatch")
    if row_publication_blockers(left) or row_publication_blockers(right):
        reasons.add("blocked_device_or_noncertifying_row")
    return sorted(reasons)

def build_pairing_near_misses(
    rows: list[dict[str, Any]],
    *,
    base_key_fn: Callable[[dict[str, Any]], tuple[Any, ...]],
    role_fn: Callable[[dict[str, Any]], str | None],
    wanted_left: str,
    wanted_right: str,
    limit: int = 3,
) -> dict[tuple[Any, ...], list[dict[str, Any]]]:
    by_base: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        role = role_fn(row)
        if role not in {wanted_left, wanted_right}:
            continue
        by_base.setdefault(base_key_fn(row), {}).setdefault(role, []).append(row)

    near_misses: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for base_key, roles in by_base.items():
        left_rows = roles.get(wanted_left) or []
        right_rows = roles.get(wanted_right) or []
        if not left_rows or not right_rows:
            continue
        candidates: list[dict[str, Any]] = []
        for left in left_rows:
            for right in right_rows:
                differences = pairing_identity_differences(left, right)
                if not differences:
                    continue
                candidates.append(
                    {
                        "status": "near_miss",
                        "incompatible_identity_fields": differences,
                        "blocking_reasons": near_miss_reasons(differences, left, right),
                        "left": row_ref_for_pairing_diagnostic(left, wanted_left),
                        "right": row_ref_for_pairing_diagnostic(right, wanted_right),
                    }
                )
        if candidates:
            candidates.sort(key=lambda item: (len(item["incompatible_identity_fields"]), str(item.get("blocking_reasons"))))
            near_misses[base_key] = candidates[:limit]
    return near_misses

def build_pipeline_comparison_diagnostics(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        mode = row.get("certification_mode")
        if mode not in {"host_preprocessed_stream", "raw_onchip_preproc"}:
            continue
        groups.setdefault(pipeline_compare_key(row), {}).setdefault(str(mode), []).append(row)

    near_misses = build_pairing_near_misses(
        rows,
        base_key_fn=pipeline_near_miss_base_key,
        role_fn=lambda row: (
            str(row.get("certification_mode"))
            if row.get("certification_mode") in {"host_preprocessed_stream", "raw_onchip_preproc"}
            else None
        ),
        wanted_left="host_preprocessed_stream",
        wanted_right="raw_onchip_preproc",
    )
    diagnostics: list[dict[str, Any]] = []
    for key, pair in sorted(groups.items(), key=lambda item: tuple(str(x) for x in item[0])):
        hosts = pair.get("host_preprocessed_stream") or []
        raws = pair.get("raw_onchip_preproc") or []
        if hosts and raws:
            continue
        diagnostics.append(
            {
                "kind": "host_raw_pairing",
                "status": "blocked",
                "pairing_key": pipeline_pairing_key_record(key),
                "host_rows": len(hosts),
                "raw_rows": len(raws),
                "blocking_reasons": [
                    *([] if hosts else ["missing_host_preprocessed_row"]),
                    *([] if raws else ["missing_raw_onchip_row"]),
                ],
                "near_misses": near_misses.get(tuple(key[:7]), []),
                "files": [
                    row.get("file")
                    for row in [*hosts, *raws]
                    if isinstance(row, dict) and row.get("file")
                ],
            }
        )
    return diagnostics

def mcu_transport_compare_key(row: dict[str, Any]) -> tuple[Any, ...]:
    cfg = row.get("configuration", {}) if isinstance(row.get("configuration"), dict) else {}
    runs = row.get("runs", {}) if isinstance(row.get("runs"), dict) else {}
    return (
        row.get("device"),
        row.get("dataset"),
        cfg.get("model") or cfg.get("model_tag"),
        row.get("data_pipeline"),
        row.get("transport"),
        row.get("stream_encoding"),
        cfg.get("shuffle_seed"),
        cfg.get("train_samples"),
        cfg.get("test_samples"),
        runs.get("successful"),
        *pairing_lineage_key(row),
    )

def build_mcu_transport_comparisons(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        backend = str(row.get("mcu_transport_backend") or "python")
        groups.setdefault(mcu_transport_compare_key(row), {}).setdefault(backend, []).append(row)

    comparisons: list[dict[str, Any]] = []
    for key, pair in sorted(groups.items(), key=lambda item: tuple(str(x) for x in item[0])):
        py_rows = pair.get("python") or []
        rust_rows = pair.get("rust") or []
        if not py_rows or not rust_rows:
            continue
        for py_row in py_rows:
            for rust_row in rust_rows:
                py_transport = py_row.get("transport_health") or {}
                rust_transport = rust_row.get("transport_health") or {}
                py_power = (py_row.get("bench_power") or {}).get("phases", {}).get("train", {})
                rust_power = (rust_row.get("bench_power") or {}).get("phases", {}).get("train", {})
                py_acc = stat_mean_value(py_row.get("accuracy_final_test"))
                rust_acc = stat_mean_value(rust_row.get("accuracy_final_test"))
                comparisons.append(
                    {
                        "device": key[0],
                        "dataset": key[1],
                        "model": key[2],
                        "data_pipeline": key[3],
                        "transport": key[4],
                        "encoding": key[5],
                        "runs": key[9],
                        "python_file": py_row.get("file"),
                        "rust_file": rust_row.get("file"),
                        "python_binary": py_row.get("mcu_transport_binary"),
                        "rust_binary": rust_row.get("mcu_transport_binary"),
                        "pairing_key": {
                            "shuffle_seed": key[6],
                            "train_samples": key[7],
                            "test_samples": key[8],
                            "runs": key[9],
                            **row_pairing_lineage(py_row),
                        },
                        "python_pairing_lineage": row_pairing_lineage(py_row),
                        "rust_pairing_lineage": row_pairing_lineage(rust_row),
                        "deltas": {
                            "accuracy": diff(rust_acc, py_acc),
                            "train_sps_ratio": ratio(
                                stat_mean_value(rust_row.get("train_throughput_samples_s")),
                                stat_mean_value(py_row.get("train_throughput_samples_s")),
                            ),
                            "test_latency_ratio": ratio(
                                stat_mean_value(rust_row.get("test_latency_ms")),
                                stat_mean_value(py_row.get("test_latency_ms")),
                            ),
                            "effective_uart_bps_ratio": ratio(
                                stat_mean_value(rust_transport.get("effective_uart_bps")),
                                stat_mean_value(py_transport.get("effective_uart_bps")),
                            ),
                            "host_uart_utilization_ratio": ratio(
                                stat_mean_value(rust_transport.get("host_uart_utilization")),
                                stat_mean_value(py_transport.get("host_uart_utilization")),
                            ),
                            "host_write_latency_ratio": ratio(
                                stat_mean_value(rust_transport.get("host_write_latency_ms")),
                                stat_mean_value(py_transport.get("host_write_latency_ms")),
                            ),
                            "host_read_latency_ratio": ratio(
                                stat_mean_value(rust_transport.get("host_read_latency_ms")),
                                stat_mean_value(py_transport.get("host_read_latency_ms")),
                            ),
                            "ack_latency_delta_ms": diff(
                                stat_mean_value(rust_transport.get("ack_latency_ms")),
                                stat_mean_value(py_transport.get("ack_latency_ms")),
                            ),
                            "done_latency_delta_ms": diff(
                                stat_mean_value(rust_transport.get("done_latency_ms")),
                                stat_mean_value(py_transport.get("done_latency_ms")),
                            ),
                            "contention_events_delta": diff(
                                stat_mean_value(rust_transport.get("contention_events")),
                                stat_mean_value(py_transport.get("contention_events")),
                            ),
                            "serial_fault_count_delta": diff(
                                stat_mean_value(rust_transport.get("serial_fault_count")),
                                stat_mean_value(py_transport.get("serial_fault_count")),
                            ),
                            "ack_timeout_delta": diff(
                                stat_mean_value(rust_transport.get("ack_timeout_count")),
                                stat_mean_value(py_transport.get("ack_timeout_count")),
                            ),
                            "sync_timeout_delta": diff(
                                stat_mean_value(rust_transport.get("sync_timeout_count")),
                                stat_mean_value(py_transport.get("sync_timeout_count")),
                            ),
                            "write_timeout_delta": diff(
                                stat_mean_value(rust_transport.get("write_timeout_count")),
                                stat_mean_value(py_transport.get("write_timeout_count")),
                            ),
                            "backoff_delta": diff(
                                stat_mean_value(rust_transport.get("backoff_count")),
                                stat_mean_value(py_transport.get("backoff_count")),
                            ),
                            "train_energy_uj_per_sample": diff(
                                stat_mean_value(rust_power.get("energy_uj_per_sample")),
                                stat_mean_value(py_power.get("energy_uj_per_sample")),
                            ),
                        },
                        "verdict": "paired",
                    }
                )
    return comparisons

def mcu_transport_pairing_key_record(key: tuple[Any, ...]) -> dict[str, Any]:
    return {
        "device": key[0],
        "dataset": key[1],
        "model": key[2],
        "data_pipeline": key[3],
        "transport": key[4],
        "encoding": key[5],
        "shuffle_seed": key[6],
        "train_samples": key[7],
        "test_samples": key[8],
        "runs": key[9],
        "run_indices": list(key[10]) if isinstance(key[10], tuple) else key[10],
        "run_index_start": key[11],
        "dataset_hash": key[12],
        "split_hash": key[13],
        "firmware_hash": key[14],
        "transport_abi_hash": key[15],
        "schema_hash": key[16],
        "rail_voltage_mv": key[17],
        "clock_hz": key[18],
        "psram_mode": key[19],
        "runner_version": key[20],
    }

def build_mcu_transport_comparison_diagnostics(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        backend = str(row.get("mcu_transport_backend") or "python")
        groups.setdefault(mcu_transport_compare_key(row), {}).setdefault(backend, []).append(row)

    near_misses = build_pairing_near_misses(
        rows,
        base_key_fn=mcu_transport_near_miss_base_key,
        role_fn=lambda row: str(row.get("mcu_transport_backend") or "python"),
        wanted_left="python",
        wanted_right="rust",
    )
    diagnostics: list[dict[str, Any]] = []
    for key, pair in sorted(groups.items(), key=lambda item: tuple(str(x) for x in item[0])):
        py_rows = pair.get("python") or []
        rust_rows = pair.get("rust") or []
        if py_rows and rust_rows:
            continue
        diagnostics.append(
            {
                "kind": "python_rust_pairing",
                "status": "blocked",
                "pairing_key": mcu_transport_pairing_key_record(key),
                "python_rows": len(py_rows),
                "rust_rows": len(rust_rows),
                "blocking_reasons": [
                    *([] if py_rows else ["missing_python_transport_row"]),
                    *([] if rust_rows else ["missing_rust_transport_row"]),
                ],
                "near_misses": near_misses.get(tuple(key[:10]), []),
                "files": [
                    row.get("file")
                    for row in [*py_rows, *rust_rows]
                    if isinstance(row, dict) and row.get("file")
                ],
            }
        )
    return diagnostics

def build_execution_ledger(workload: ESP32PaperWorkload, devices: dict[str, dict[str, Any]]) -> dict[str, Any]:
    cells: list[dict[str, Any]] = []
    transports = effective_transports(workload)
    for device in devices:
        if workload.build:
            cells.append(_execution_cell(device=device, phase="build", dry_run=workload.dry_run))
        cells.append(_execution_cell(device=device, phase="stage", dry_run=workload.dry_run))
        if workload.flash:
            cells.append(_execution_cell(device=device, phase="flash", dry_run=workload.dry_run))
        if workload.smoke or workload.study or workload.serial_adapter_benchmark:
            cells.append(_execution_cell(device=device, phase="prepare", dry_run=workload.dry_run))
        if workload.serial_adapter_benchmark:
            cells.append(
                _execution_cell(
                    device=device,
                    phase="serial_adapter_benchmark",
                    models=["TM_BO"],
                    runs=1,
                    run_index_start=1,
                    dry_run=workload.dry_run,
                )
            )
        if workload.smoke:
            cells.append(
                _execution_cell(
                    device=device,
                    phase="smoke",
                    models=["TM_BO"],
                    runs=1,
                    run_index_start=1,
                    dry_run=workload.dry_run,
                )
            )
        if workload.study:
            for dataset in workload.datasets:
                for transport in transports:
                    cells.append(
                        _execution_cell(
                            device=device,
                            phase="study",
                            dataset=dataset,
                            transport=transport,
                            models=workload.models,
                            runs=workload.runs,
                            run_index_start=workload.run_index_start,
                            dry_run=workload.dry_run,
                        )
                    )
        for drill in workload.fault_drills:
            cells.append(
                _execution_cell(
                    device=device,
                    phase="fault_drill",
                    dataset=drill,
                    dry_run=workload.dry_run,
                )
            )
    now = now_iso()
    plan = [
        {
            "id": cell["id"],
            "device": cell["device"],
            "phase": cell["phase"],
            "dataset": cell["dataset"],
            "transport": cell["transport"],
            "models": cell["models"],
            "runs": cell["runs"],
            "run_index_start": cell["run_index_start"],
            "dry_run": cell["dry_run"],
        }
        for cell in cells
    ]
    return {
        "schema_id": EXECUTION_LEDGER_SCHEMA_ID,
        "schema_version": 1,
        "schema": {
            "id": EXECUTION_LEDGER_SCHEMA_ID,
            "version": 1,
            "path": rel(EXECUTION_LEDGER_SCHEMA_PATH),
            "sha256": sha256_file(EXECUTION_LEDGER_SCHEMA_PATH),
        },
        "status": "pending",
        "plan_sha256": stable_json_sha256(plan),
        "created_at": now,
        "updated_at": now,
        "cell_count": len(cells),
        "completed_count": 0,
        "failed_count": 0,
        "cells": cells,
    }

def build_bench_execution_plan_for_workload(
    workload: ESP32PaperWorkload,
    devices: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    device_names = list(devices.keys())
    canary = device_names[0] if device_names else "<one-device>"
    transports = effective_transports(workload)
    runs = int(workload.runs or 1)
    smoke_only = bool(workload.smoke and not workload.study)
    plan_models = ["TM_BO"] if smoke_only else list(workload.models)
    plan_datasets = list(workload.datasets[:1]) if smoke_only else list(workload.datasets)
    plan_transports = list(transports[:1]) if smoke_only else list(transports)
    plan_runs = 1 if smoke_only else runs
    expected_matrix_cells = (
        len(device_names)
        * len(plan_models)
        * len(plan_datasets)
        * max(1, len(plan_transports))
        * max(1, plan_runs)
        if workload.study or smoke_only
        else 0
    )
    host_blockers: list[str] = []
    hardware_requested = any(
        [
            workload.build,
            workload.flash,
            workload.smoke,
            workload.serial_adapter_benchmark,
            workload.study,
            bool(workload.fault_drills),
        ]
    )
    hardware_blockers = [] if device_names else ["no_selected_devices"]

    def dashboard_hint(device: str | None = None, *, js_power: bool | None = None, actions: list[str] | None = None) -> str:
        bits = ["dashboard_submit", "project=esp32_paper"]
        if device:
            bits.append(f"device={device}")
        bits.extend(f"{action}=true" for action in (actions or []))
        bits.extend(
            [
                f"pipeline={workload.data_pipeline}",
                f"preproc={effective_online_preproc(workload)}",
                f"models={','.join(plan_models)}",
                f"datasets={','.join(plan_datasets)}",
                f"transports={','.join(plan_transports)}",
                f"runs={plan_runs}",
                f"mcu_transport={workload.mcu_transport}",
            ]
        )
        if js_power if js_power is not None else workload.js_power:
            bits.append("js_power=true")
        if workload.js_serial:
            bits.append(f"js_serial={workload.js_serial}")
        return " ".join(bits)

    canary_cell_count = (
        len(plan_models)
        * len(plan_datasets)
        * max(1, len(plan_transports))
        * min(3, plan_runs)
        if workload.study or smoke_only
        else 1
    )
    per_device_matrix_cells = (
        len(plan_models)
        * len(plan_datasets)
        * max(1, len(plan_transports))
        * max(1, plan_runs)
        if workload.study or smoke_only
        else 0
    )
    stage_blockers = host_blockers + hardware_blockers
    stages = [
        {
            "order": 0,
            "name": "host_contracts",
            "status": "ready",
            "hardware_required": False,
            "cost_class": "host_only",
            "parallelism": "local_cpu",
            "command": "./venv/bin/python -m unittest tests.test_jobs_schema tests.test_project_workload_matrix tests.test_verify_esp32_paper",
            "blocked_by": host_blockers,
            "evidence": ["schema validation", "requirement trace", "execution ledger contract"],
        },
        {
            "order": 1,
            "name": "readiness_snapshot",
            "status": "ready",
            "hardware_required": False,
            "cost_class": "host_only",
            "parallelism": "single",
            "command": dashboard_hint(actions=[]),
            "evidence": ["esp32-paper-readiness.v1", "esp32-paper-bench-execution-plan.v1"],
        },
        {
            "order": 2,
            "name": "one_board_flash_smoke_canary",
            "status": "blocked" if stage_blockers else "ready",
            "hardware_required": True,
            "cost_class": "one_board",
            "parallelism": "single_serial_port",
            "device": canary,
            "command": dashboard_hint(canary, actions=["flash", "smoke"]),
            "blocked_by": stage_blockers,
            "evidence": ["firmware flash/readback attestation", "smoke protocol certification"],
        },
        {
            "order": 3,
            "name": "one_board_adapter_sweep",
            "status": "blocked" if stage_blockers or not workload.serial_adapter_benchmark else "ready",
            "hardware_required": True,
            "cost_class": "one_board_fast_sweep",
            "parallelism": "single_serial_port",
            "device": canary,
            "command": dashboard_hint(canary, actions=["smoke", "serial_adapter_benchmark"]),
            "blocked_by": stage_blockers + ([] if workload.serial_adapter_benchmark else ["serial_adapter_benchmark_not_requested"]),
            "evidence": ["esp32-paper-serial-adapter-benchmark.v1"],
        },
        {
            "order": 4,
            "name": "one_board_study_canary",
            "status": "blocked" if stage_blockers or not workload.study else "ready",
            "hardware_required": True,
            "cost_class": "one_board_matrix_slice",
            "parallelism": "single_serial_port",
            "device": canary,
            "command": dashboard_hint(canary, actions=["flash", "smoke", "serial_adapter_benchmark", "study"]),
            "blocked_by": stage_blockers + ([] if workload.study else ["study_not_requested"]),
            "evidence": ["host-preprocessed metrics", "raw/on-chip metrics when requested", "PPK2 phase labels if enabled"],
        },
        {
            "order": 5,
            "name": "all_device_publication_matrix",
            "status": "blocked" if stage_blockers or not workload.study else "ready",
            "hardware_required": True,
            "cost_class": "all_board_resumable",
            "parallelism": "bounded_by_serial_and_power_mux",
            "command": dashboard_hint(actions=["flash" if workload.flash else "smoke", "serial_adapter_benchmark", "study"]),
            "blocked_by": stage_blockers + ([] if workload.study else ["study_not_requested"]),
            "expected_cells": expected_matrix_cells,
            "evidence": ["execution ledger", "strict workload report", "serial adapter benchmark", "power summary", "comparison matrix"],
        },
        {
            "order": 6,
            "name": "fault_drill_certification",
            "status": "blocked" if stage_blockers or not workload.fault_drills else "ready",
            "hardware_required": True,
            "cost_class": "all_board_fault_drills",
            "parallelism": "single_operator_or_actuator_per_device",
            "blocked_by": stage_blockers + ([] if workload.fault_drills else ["fault_drills_not_requested"]),
            "drills": list(workload.fault_drills),
            "evidence": [
                "esp32-paper-physical-fault-drill-operator-evidence.v1",
                "esp32-paper-queue-saturation-evidence.v1",
                "esp32-paper-hardware-fault-drill-result.v1",
            ],
        },
    ]
    execution_groups = [
        {
            "order": 0,
            "name": "host_cacheable_contracts",
            "stage": "host_contracts",
            "status": "ready",
            "hardware_required": False,
            "power_required": False,
            "serial_required": False,
            "parallelism": "local_cpu",
            "command": stages[0]["command"],
            "blocked_by": host_blockers,
            "non_certifying_gaps": frontend_runtime_tooling_gap(),
            "saves_wall_clock_by": "fails schema, contract, and cache drift before any bench device is powered",
        },
        {
            "order": 1,
            "name": "one_board_certification_canary",
            "stage": "one_board_study_canary",
            "status": stages[4]["status"],
            "hardware_required": True,
            "power_required": bool(workload.js_power),
            "serial_required": True,
            "parallelism": "single_serial_port",
            "devices": [canary] if device_names else [],
            "command": stages[4]["command"],
            "blocked_by": stages[4]["blocked_by"],
            "cell_count": canary_cell_count,
            "saves_wall_clock_by": "proves firmware, adapter, raw/on-chip attestation, and report contracts on one board before all-board repetitions",
        },
        {
            "order": 2,
            "name": "per_device_serial_adapter_sweeps",
            "stage": "one_board_adapter_sweep",
            "status": "blocked" if stage_blockers or not workload.serial_adapter_benchmark else "ready",
            "hardware_required": True,
            "power_required": False,
            "serial_required": True,
            "parallelism": "parallel_if_ports_and_relays_are_independent",
            "devices": device_names,
            "cell_count": len(device_names) if workload.serial_adapter_benchmark else 0,
            "commands": [
                dashboard_hint(device, actions=["smoke", "serial_adapter_benchmark"])
                for device in device_names
            ],
            "blocked_by": stage_blockers + ([] if workload.serial_adapter_benchmark else ["serial_adapter_benchmark_not_requested"]),
            "saves_wall_clock_by": "locks adapter tuning once per device before expensive repeated model cells reuse the selected zero-fault policy",
        },
        {
            "order": 3,
            "name": "all_device_repeated_statistics_matrix",
            "stage": "all_device_publication_matrix",
            "status": stages[5]["status"],
            "hardware_required": True,
            "power_required": False,
            "serial_required": True,
            "parallelism": "resumable_per_device_dataset_transport_cell",
            "devices": device_names,
            "cell_count": expected_matrix_cells,
            "command": stages[5]["command"],
            "blocked_by": stages[5]["blocked_by"],
            "saves_wall_clock_by": "uses execution-ledger reuse and bounded retry ranges instead of restarting completed repetitions",
        },
        {
            "order": 4,
            "name": "ppk2_phase_power_matrix",
            "stage": "all_device_publication_matrix",
            "status": "blocked" if stage_blockers or not workload.study else "ready",
            "hardware_required": True,
            "power_required": True,
            "serial_required": True,
            "parallelism": "ppk2_exclusive_one_power_path_at_a_time",
            "devices": device_names,
            "cell_count": expected_matrix_cells,
            "per_device_cell_count": per_device_matrix_cells,
            "commands": [
                dashboard_hint(device, js_power=True, actions=["smoke", "serial_adapter_benchmark", "study"])
                for device in device_names
            ],
            "artifact_kind": "ppk2_phase_power",
            "blocked_by": stage_blockers + ([] if workload.study else ["study_not_requested"]),
            "saves_wall_clock_by": "batches certifying train/infer power by device so the PPK2 wiring changes only once per board",
        },
        {
            "order": 5,
            "name": "software_fault_drills",
            "stage": "fault_drill_certification",
            "status": stages[6]["status"],
            "hardware_required": True,
            "power_required": False,
            "serial_required": True,
            "parallelism": "resumable_per_device_drill",
            "devices": device_names,
            "drills": [drill for drill in workload.fault_drills if drill in SOFTWARE_FAULT_DRILLS],
            "cell_count": len(device_names) * len([drill for drill in workload.fault_drills if drill in SOFTWARE_FAULT_DRILLS]),
            "blocked_by": stages[6]["blocked_by"],
            "saves_wall_clock_by": "runs actuator-free failure modes before operator-assisted USB and power-cut drills",
        },
        {
            "order": 6,
            "name": "physical_fault_drills",
            "stage": "fault_drill_certification",
            "status": stages[6]["status"],
            "hardware_required": True,
            "power_required": True,
            "serial_required": True,
            "parallelism": "single_operator_or_actuator_per_device",
            "devices": device_names,
            "drills": [drill for drill in workload.fault_drills if drill in PHYSICAL_FAULT_DRILLS],
            "cell_count": len(device_names) * len([drill for drill in workload.fault_drills if drill in PHYSICAL_FAULT_DRILLS]),
            "operator_evidence_schema": "esp32-paper-physical-fault-drill-operator-evidence.v1",
            "commands": [
                physical_fault_drill_record_command("<run-dir>", device, drill)
                for device in device_names
                for drill in workload.fault_drills
                if drill in PHYSICAL_FAULT_DRILLS
            ],
            "actuator_commands": [
                physical_fault_drill_actuator_record_command("<run-dir>", device, drill)
                for device in device_names
                for drill in workload.fault_drills
                if drill in PHYSICAL_FAULT_DRILLS
            ],
            "blocked_by": stages[6]["blocked_by"],
            "saves_wall_clock_by": "groups manual evidence capture by board so each wiring setup covers both physical drills",
        },
    ]
    artifact_slots: list[dict[str, Any]] = []
    for device in device_names:
        artifact_slots.extend(
            [
                {"device": device, "kind": "firmware_attestation", "required": bool(workload.flash or workload.smoke or workload.study)},
                {"device": device, "kind": "serial_adapter_benchmark", "required": bool(workload.serial_adapter_benchmark)},
                {"device": device, "kind": "ppk2_phase_power", "required": bool(workload.study)},
                {"device": device, "kind": "fault_drill_operator_evidence", "required": bool(set(workload.fault_drills) & PHYSICAL_FAULT_DRILLS), "drills": sorted(PHYSICAL_FAULT_DRILLS)},
                {"device": device, "kind": "queue_saturation_evidence", "required": "queue_overflow" in workload.fault_drills, "drills": ["queue_overflow"]},
            ]
        )
    ready_stages = [stage for stage in stages if stage.get("status") == "ready"]
    plan_body = {
        "schema": "esp32-paper-bench-execution-plan.v1",
        "status": "ready" if not host_blockers and not hardware_blockers else "blocked",
        "next_stage": ready_stages[0]["name"] if ready_stages else None,
        "host_blockers": host_blockers,
        "hardware_blockers": hardware_blockers,
        "devices": device_names,
        "models": plan_models,
        "datasets": plan_datasets,
        "transports": plan_transports,
        "runs": plan_runs,
        "expected_matrix_cells": expected_matrix_cells,
        "stages": stages,
        "execution_groups": execution_groups,
        "artifact_slots": artifact_slots,
        "wall_clock_policy": "run host-only/cacheable checks first; prove one board before all-board sweeps; run adapter sweeps before expensive matrix cells; persist every hardware proof as a resumable artifact",
    }
    return {**plan_body, "plan_sha256": bench_execution_plan_sha256(plan_body)}

def build_fault_drill_plan(workload: ESP32PaperWorkload, devices: dict[str, dict[str, Any]]) -> dict[str, Any]:
    requested = list(workload.fault_drills)
    drills = []
    for device in devices:
        for drill in requested:
            catalog = FAULT_DRILL_CATALOG.get(drill, {})
            drills.append(
                {
                    "id": f"{device}:fault_drill:{drill}",
                    "device": device,
                    "drill": drill,
                    "status": "planned" if workload.dry_run else "ready" if drill in SOFTWARE_FAULT_DRILLS else "requires_hardware_runner",
                    "hardware_required": drill not in SOFTWARE_FAULT_DRILLS,
                    "software_controlled": drill in SOFTWARE_FAULT_DRILLS,
                    "trigger": catalog.get("trigger"),
                    "expected_evidence": list(catalog.get("expected_evidence") or []),
                    "recovery": catalog.get("recovery"),
                    "operator_evidence_schema": (
                        "esp32-paper-physical-fault-drill-operator-evidence.v1"
                        if drill in PHYSICAL_FAULT_DRILLS
                        else None
                    ),
                    "operator_evidence_command": (
                        physical_fault_drill_record_command("<run-dir>", device, drill)
                        if drill in PHYSICAL_FAULT_DRILLS
                        else None
                    ),
                    "actuator_evidence_command": (
                        physical_fault_drill_actuator_record_command("<run-dir>", device, drill)
                        if drill in PHYSICAL_FAULT_DRILLS
                        else None
                    ),
                    "ledger_cell_id": f"{device}:fault_drill:{drill}",
                    "serial_lock_required": drill in {"usb_disconnect", "power_cycle_ack_wait", "serial_busy_console", "bad_baud"},
                    "power_control_required": drill == "power_cycle_ack_wait",
                    "queue_stress_required": drill == "queue_overflow",
                }
            )
    missing_catalog = [drill for drill in requested if drill not in FAULT_DRILL_CATALOG]
    status = "not_requested"
    if requested:
        status = "planned" if workload.dry_run else "blocked"
    return {
        "schema": "esp32-paper-hardware-fault-drill-plan.v1",
        "status": status,
        "requested": requested,
        "supported": list(ESP32_PAPER_FAULT_DRILLS),
        "device_count": len(devices),
        "drill_count": len(drills),
        "drills": drills,
        "missing_catalog": missing_catalog,
        "policy": "fault drills are explicit ledger cells; physical drills require matching operator or actuator evidence before certification",
        "blocking_reason": (
            None
            if not requested or workload.dry_run
            else "physical_fault_drill_operator_evidence_required"
            if any(drill in PHYSICAL_FAULT_DRILLS for drill in requested)
            else None
        ),
    }

def load_queue_saturation_evidence(run_dir: Path | None, *, device: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]:
    path = queue_saturation_evidence_path(run_dir, device)
    if path is None:
        return None, None, "queue_saturation_evidence_path_missing"
    if not path.exists():
        return None, artifact_record(path), "queue_saturation_evidence_missing"
    try:
        evidence = load_json(path)
    except Exception as exc:
        return None, artifact_record(path), f"queue_saturation_evidence_unparseable:{exc}"
    if not isinstance(evidence, dict):
        return None, artifact_record(path), "queue_saturation_evidence_not_object"
    return evidence, artifact_record(path), None

def load_queue_saturation_attempt(run_dir: Path | None, *, device: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]:
    path = queue_saturation_attempt_path(run_dir, device)
    if path is None:
        return None, None, "queue_saturation_attempt_path_missing"
    if not path.exists():
        return None, artifact_record(path), "queue_saturation_attempt_missing"
    try:
        attempt = load_json(path)
    except Exception as exc:
        return None, artifact_record(path), f"queue_saturation_attempt_unparseable:{exc}"
    if not isinstance(attempt, dict):
        return None, artifact_record(path), "queue_saturation_attempt_not_object"
    return attempt, artifact_record(path), None

def physical_fault_drill_procedure(
    *,
    device: str,
    drill: str,
    cfg: dict[str, Any],
    run_dir: Path | None = None,
) -> dict[str, Any]:
    catalog = FAULT_DRILL_CATALOG.get(drill, {})
    paths = physical_fault_drill_paths(run_dir, device, drill)
    common = {
        "schema": "esp32-paper-physical-fault-drill-procedure.v1",
        "device": device,
        "drill": drill,
        "serial_port": cfg.get("serial_port"),
        "runner_baud": cfg.get("runner_baud"),
        "trigger": catalog.get("trigger"),
        "expected_evidence": list(catalog.get("expected_evidence") or []),
        "recovery": catalog.get("recovery"),
        "operator_evidence_schema": "esp32-paper-physical-fault-drill-operator-evidence.v1",
        "operator_evidence_path": rel(paths["operator_evidence"]) if paths["operator_evidence"] else None,
        "acceptance": {
            "performed": True,
            "device_matches": device,
            "drill_matches": drill,
            "observed_events_include_all_expected": list(catalog.get("expected_evidence") or []),
            "recovery_complete": True,
        },
        "policy": "physical fault drills certify only from explicit operator or actuator evidence; planned procedure alone is non-certifying",
    }
    if drill == "usb_disconnect":
        common["steps"] = [
            "Start the active serial workload or READY wait for this device.",
            f"Disconnect the USB-UART path for {cfg.get('serial_port')} during the active wait window.",
            "Reconnect the same adapter and confirm the runner reports disconnect, releases the lease, and can reacquire READY.",
            "Write the operator evidence JSON at the requested path with performed=true, recovery_complete=true, and all expected observed_events.",
        ]
    elif drill == "power_cycle_ack_wait":
        common["steps"] = [
            "Start a command phase that is waiting for ACK on the runner serial port.",
            "Cut DUT power through the bench relay before ACK completes.",
            "Restore DUT power, confirm ACK timeout/recovery evidence, and reacquire firmware READY.",
            "Write the operator evidence JSON at the requested path with performed=true, recovery_complete=true, and all expected observed_events.",
        ]
        common["power_control_required"] = True
    return common

def write_physical_fault_drill_procedure(
    run_dir: Path | None,
    *,
    device: str,
    drill: str,
    cfg: dict[str, Any],
) -> dict[str, Any]:
    procedure = physical_fault_drill_procedure(device=device, drill=drill, cfg=cfg, run_dir=run_dir)
    paths = physical_fault_drill_paths(run_dir, device, drill)
    procedure_path = paths["procedure"]
    if procedure_path is not None:
        procedure_path.parent.mkdir(parents=True, exist_ok=True)
        procedure_path.write_text(json.dumps(procedure, indent=2, sort_keys=True), encoding="utf-8")
        procedure["artifact"] = artifact_record(procedure_path)
    return procedure

def load_physical_fault_drill_operator_evidence(
    run_dir: Path | None,
    *,
    device: str,
    drill: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]:
    path = physical_fault_drill_paths(run_dir, device, drill)["operator_evidence"]
    if path is None:
        return None, None, "physical_fault_drill_operator_evidence_path_missing"
    if not path.exists():
        return None, artifact_record(path), "physical_fault_drill_operator_evidence_missing"
    try:
        evidence = load_json(path)
    except Exception as exc:
        return None, artifact_record(path), f"physical_fault_drill_operator_evidence_unparseable:{exc}"
    if not isinstance(evidence, dict):
        return None, artifact_record(path), "physical_fault_drill_operator_evidence_not_object"
    return evidence, artifact_record(path), None

def execution_ledger_recovery_projection(report: dict[str, Any]) -> dict[str, Any]:
    ledger = report.get("execution_ledger") if isinstance(report.get("execution_ledger"), dict) else {}
    resume = ledger.get("resume") if isinstance(ledger.get("resume"), dict) else {}
    cells = [cell for cell in ledger.get("cells", []) if isinstance(cell, dict)]
    projection = {
        "schema": "esp32-paper-ledger-recovery-projection.v1",
        "status": "missing" if not cells else "ok",
        "ledger_status": ledger.get("status") or "missing",
        "plan_sha256": ledger.get("plan_sha256"),
        "resume_status": resume.get("status"),
        "resume_policy": resume.get("policy"),
        "cell_count": len(cells),
        "reusable_count": 0,
        "remaining_count": 0,
        "failed_count": 0,
        "blocked_count": 0,
        "ignored_count": 0,
        "reusable_cells": [],
        "remaining_cells": [],
        "failed_cells": [],
        "blocked_cells": [],
        "ignored_cells": resume.get("ignored_cells") if isinstance(resume.get("ignored_cells"), list) else [],
        "next_run_plan": {
            "schema": "esp32-paper-recovery-next-run-plan.v1",
            "status": "missing" if not cells else "pending",
            "recommended_action": "inspect_partial_artifact",
            "reuse_cell_ids": [],
            "retry_cell_ids": [],
            "remaining_cell_ids": [],
            "blocked_cell_ids": [],
            "failed_cell_ids": [],
            "resume_api": None,
            "wall_clock_policy": "reuse completed cells first; rerun only missing or retry-needed cells",
        },
        "resume_supported": False,
        "resume_command": None,
        "resume_api": None,
    }
    projection["ignored_count"] = len(projection["ignored_cells"])
    if not cells:
        return projection

    def cell_ref(cell: dict[str, Any], reason: str | None = None) -> dict[str, Any]:
        repetition = cell.get("repetition_summary") if isinstance(cell.get("repetition_summary"), dict) else {}
        item = {
            "id": cell.get("id"),
            "device": cell.get("device"),
            "phase": cell.get("phase"),
            "dataset": cell.get("dataset"),
            "transport": cell.get("transport"),
            "status": cell.get("status"),
            "reason": reason or cell.get("error"),
            "resume_reused": bool(cell.get("resume_reused")),
            "retry_needed": (
                repetition.get("retry_needed")
                if isinstance(repetition, dict)
                else None
            ),
            "missing_ranges": cell_retry_ranges(cell),
        }
        confidence = repetition.get("statistical_confidence") if isinstance(repetition, dict) else None
        if isinstance(confidence, dict):
            item["statistical_confidence"] = confidence
        if cell.get("exhaustion_blockers"):
            item["exhaustion_blockers"] = cell.get("exhaustion_blockers")
        if cell.get("result_files"):
            item["result_files"] = cell.get("result_files")
        return item

    for cell in cells:
        status = cell.get("status")
        repetition = cell.get("repetition_summary") if isinstance(cell.get("repetition_summary"), dict) else {}
        retry_needed = repetition.get("retry_needed") is True
        if status == "ok" and not retry_needed:
            projection["reusable_cells"].append(cell_ref(cell, "cell_complete"))
            continue
        if status in {"failed", "partial"}:
            target = "blocked_cells" if cell.get("exhaustion_blockers") else "failed_cells"
            projection[target].append(cell_ref(cell, cell.get("error") or status))
            continue
        if status == "skipped" and cell.get("error"):
            projection["blocked_cells"].append(cell_ref(cell, cell.get("error")))
            continue
        projection["remaining_cells"].append(cell_ref(cell, cell.get("error") or "not_complete"))

    for key in ("reusable", "remaining", "failed", "blocked"):
        projection[f"{key}_count"] = len(projection[f"{key}_cells"])
    next_plan = projection["next_run_plan"]
    next_plan["reuse_cell_ids"] = [cell.get("id") for cell in projection["reusable_cells"] if cell.get("id")]
    retry_cells = [
        cell
        for cell in [*projection["remaining_cells"], *projection["failed_cells"]]
        if cell.get("retry_needed") is True or cell.get("missing_ranges")
    ]
    next_plan["retry_cell_ids"] = [cell.get("id") for cell in retry_cells if cell.get("id")]
    next_plan["remaining_cell_ids"] = [cell.get("id") for cell in projection["remaining_cells"] if cell.get("id")]
    next_plan["failed_cell_ids"] = [cell.get("id") for cell in projection["failed_cells"] if cell.get("id")]
    next_plan["blocked_cell_ids"] = [cell.get("id") for cell in projection["blocked_cells"] if cell.get("id")]
    if projection["blocked_count"]:
        next_plan["status"] = "blocked"
        next_plan["recommended_action"] = "resolve_blocked_cells_before_resume"
    elif next_plan["retry_cell_ids"]:
        next_plan["status"] = "retry"
        next_plan["recommended_action"] = "resume_retry_missing_repetitions"
    elif projection["remaining_count"] or projection["failed_count"]:
        next_plan["status"] = "resume"
        next_plan["recommended_action"] = "resume_remaining_cells"
    elif projection["reusable_count"] == projection["cell_count"]:
        next_plan["status"] = "complete"
        next_plan["recommended_action"] = "no_resume_needed"
    else:
        next_plan["status"] = "inspect"
        next_plan["recommended_action"] = "inspect_recovery_projection"
    if projection["blocked_count"] or projection["failed_count"]:
        projection["status"] = "partial"
    if projection["reusable_count"] and projection["remaining_count"]:
        projection["resume_supported"] = True
        projection["resume_command"] = "rerun same workload definition with same run directory to reuse completed cells"
        projection["resume_api"] = "/api/experiments/jobs/{job_id}/resume"
        next_plan["resume_api"] = projection["resume_api"]
    return projection

def ledger_metric_model_name(metric: dict[str, Any]) -> str | None:
    cfg = metric.get("configuration") if isinstance(metric.get("configuration"), dict) else {}
    for key in ("model", "runtime_model", "model_id"):
        value = cfg.get(key) or metric.get(key)
        if value:
            return normalized_model_name(str(value))
    return None

def repetition_summary_for_metrics(
    *,
    metrics: list[dict[str, Any]],
    requested: int,
    run_index_start: int,
    models: list[str],
    dry_run: bool,
    command_failed: bool,
) -> dict[str, Any]:
    requested = max(0, int(requested or 0))
    run_index_start = max(1, int(run_index_start or 1))
    expected_indices = list(range(run_index_start, run_index_start + requested))
    requested_models = [normalized_model_name(model) for model in models if str(model).strip()]
    by_model: dict[str, dict[str, int]] = {
        model: {"successful": 0, "failed": 0, "count_only_successful": 0, "duplicate_evidence": 0}
        for model in requested_models
    }
    for metric in metrics:
        if not isinstance(metric, dict):
            continue
        model = ledger_metric_model_name(metric)
        if not model:
            continue
        runs = metric.get("runs") if isinstance(metric.get("runs"), dict) else {}
        target = by_model.setdefault(
            model,
            {"successful": 0, "failed": 0, "count_only_successful": 0, "duplicate_evidence": 0},
        )
        target["successful"] += int(runs.get("successful") or 0)
        target["failed"] += int(runs.get("failed") or 0)
        indices = metric.get("run_indices") if isinstance(metric.get("run_indices"), dict) else {}
        observed_indices = indices.get("observed") if isinstance(indices.get("observed"), list) else []
        cleaned_indices = [int(index) for index in observed_indices if isinstance(index, int)]
        if cleaned_indices:
            observed = target.setdefault("observed_indices", set())
            before_count = len(observed)
            observed.update(cleaned_indices)
            target["duplicate_evidence"] += max(0, len(cleaned_indices) - (len(observed) - before_count))
        else:
            target["count_only_successful"] += int(runs.get("successful") or 0)
    per_model = []
    if dry_run and not metrics and not command_failed:
        for model in requested_models:
            per_model.append(
                {
                    "model": model,
                    "requested": requested,
                    "successful": requested,
                    "failed": 0,
                    "missing": 0,
                    "observed_run_indices": expected_indices,
                    "missing_run_indices": [],
                }
            )
        return {
            "status": "dry_run",
            "statistical_confidence": {
                "schema": "esp32-paper-repetition-confidence-policy.v1",
                "confidence_level": 0.95,
                "required_successful_runs_per_model": requested,
                "completion_basis": "dry_run_synthetic_complete",
                "max_retry_attempts": 0,
                "retry_attempts_used": 0,
                "confidence_met": True,
                "bounded": True,
            },
            "requested": requested,
            "successful_min": requested if requested_models else 0,
            "failed_total": 0,
            "missing_total": 0,
            "missing_run_indices": [],
            "retry_needed": False,
            "retry_policy": "dry_run_no_hardware_repetition_retry",
            "per_model": per_model,
        }
    for model in requested_models:
        counts = by_model.get(model, {"successful": 0, "failed": 0})
        successful = int(counts.get("successful") or 0)
        failed = int(counts.get("failed") or 0)
        observed_indices = sorted(counts.get("observed_indices") or [])
        duplicate_evidence = int(counts.get("duplicate_evidence") or 0)
        count_only_successful = int(counts.get("count_only_successful") or 0)
        evidence_source = "run_indices" if observed_indices else "count_only_fallback" if successful else "missing"
        if observed_indices:
            successful = min(requested, len(set(observed_indices)))
        elif successful > 0:
            successful = min(requested, successful)
            observed_indices = expected_indices[:successful]
        missing_indices = [index for index in expected_indices if index not in set(observed_indices)]
        per_model.append(
            {
                "model": model,
                "requested": requested,
                "successful": successful,
                "failed": failed,
                "missing": max(0, requested - successful),
                "observed_run_indices": observed_indices,
                "missing_run_indices": missing_indices,
                "evidence_source": evidence_source,
                "count_only_successful": count_only_successful,
                "duplicate_evidence": duplicate_evidence,
            }
        )
    if not per_model:
        status = "missing"
    elif command_failed:
        status = "failed"
    elif all(item["successful"] >= requested and item["failed"] == 0 for item in per_model):
        status = "ok"
    else:
        status = "partial"
    missing_total = sum(item["missing"] for item in per_model)
    failed_total = sum(item["failed"] for item in per_model)
    duplicate_evidence_total = sum(item["duplicate_evidence"] for item in per_model)
    count_only_successful_total = sum(item["count_only_successful"] for item in per_model)
    missing_run_indices = sorted({index for item in per_model for index in item["missing_run_indices"]})
    return {
        "status": status,
        "statistical_confidence": {
            "schema": "esp32-paper-repetition-confidence-policy.v1",
            "confidence_level": 0.95,
            "required_successful_runs_per_model": requested,
            "completion_basis": "per_model_run_index_coverage",
            "max_retry_attempts": MAX_REPETITION_RETRY_ATTEMPTS,
            "retry_attempts_used": 0,
            "confidence_met": status == "ok",
            "bounded": True,
        },
        "requested": requested,
        "run_index_start": run_index_start,
        "run_index_end": run_index_start + requested - 1 if requested else None,
        "successful_min": min((item["successful"] for item in per_model), default=0),
        "failed_total": failed_total,
        "duplicate_evidence_total": duplicate_evidence_total,
        "count_only_successful_total": count_only_successful_total,
        "missing_total": missing_total,
        "missing_run_indices": missing_run_indices,
        "retry_needed": status not in {"ok", "dry_run"},
        "retry_policy": (
            "retry_contiguous_missing_run_index_ranges"
            if status not in {"ok", "dry_run"}
            else "none"
        ),
        "per_model": per_model,
    }

def update_cell_repetition_summary(
    report: dict[str, Any],
    cell_id: str,
    *,
    metrics: list[dict[str, Any]],
    requested: int,
    run_index_start: int,
    models: list[str],
    dry_run: bool,
    command_failed: bool,
) -> None:
    cell = _ledger_cell(report, cell_id)
    if cell is None:
        return
    cell["repetition_summary"] = repetition_summary_for_metrics(
        metrics=metrics,
        requested=requested,
        run_index_start=run_index_start,
        models=models,
        dry_run=dry_run,
        command_failed=command_failed,
    )
    sync_repetition_confidence_attempts(report, cell_id)

def flash_board_attestation_record(
    *,
    status: str,
    method: str,
    reason: str,
    decision: dict[str, Any],
    images: list[dict[str, Any]] | None = None,
    readback: dict[str, Any] | None = None,
) -> dict[str, Any]:
    firmware_source = decision.get("firmware_source") if isinstance(decision.get("firmware_source"), dict) else {}
    record = {
        "schema_id": "esp32-paper-board-flash-attestation.v1",
        "schema_version": 1,
        "status": status,
        "method": method,
        "reason": reason,
        "input_sha256": decision.get("input_sha256"),
        "firmware_source_sha256": firmware_source.get("sha256"),
        "artifact_freshness_status": decision.get("artifact_freshness_status"),
        "flash_ready": bool(decision.get("flash_ready")),
        "images": list(images or []),
        "created_at": now_iso(),
    }
    if isinstance(readback, dict):
        record["readback"] = readback
        if isinstance(readback.get("regions"), list):
            record["regions"] = readback["regions"]
    return record

def device_has_pending_workload_cells(report: dict[str, Any], device: str, workload: ESP32PaperWorkload) -> bool:
    if workload.serial_adapter_benchmark and not execution_cell_completed(report, f"{device}:serial_adapter_benchmark"):
        return True
    if workload.smoke and not execution_cell_completed(report, f"{device}:smoke"):
        return True
    if workload.study:
        for dataset in workload.datasets:
            for transport in effective_transports(workload):
                if not execution_cell_completed(report, f"{device}:study:{dataset}:{transport}"):
                    return True
    return False

def append_resumed_device_workload_records(
    report: dict[str, Any],
    device_report: dict[str, Any],
    device: str,
    workload: ESP32PaperWorkload,
) -> None:
    if workload.smoke and execution_cell_completed(report, f"{device}:smoke"):
        device_report["smoke"] = resumed_cell_record(
            report,
            f"{device}:smoke",
            device=device,
            dataset=None,
            transport=None,
            models=["TM_BO"],
            runs=1,
            seed=workload.seed,
            dry_run=workload.dry_run,
        )
    if workload.study:
        existing = {
            (run.get("dataset"), run.get("transport"))
            for run in device_report.get("study_runs", [])
            if isinstance(run, dict)
        }
        for dataset in workload.datasets:
            for transport in effective_transports(workload):
                cell_id = f"{device}:study:{dataset}:{transport}"
                if (dataset, transport) not in existing and execution_cell_completed(report, cell_id):
                    device_report.setdefault("study_runs", []).append(
                        resumed_cell_record(
                            report,
                            cell_id,
                            device=device,
                            dataset=dataset,
                            transport=transport,
                            models=workload.models,
                            runs=workload.runs,
                            seed=workload.seed,
                            dry_run=workload.dry_run,
                        )
                    )

def refresh_execution_ledger_status(report: dict[str, Any]) -> None:
    ledger = report.get("execution_ledger")
    if not isinstance(ledger, dict):
        return
    cells = [cell for cell in ledger.get("cells", []) if isinstance(cell, dict)]
    completed = sum(1 for cell in cells if cell.get("status") in {"ok", "skipped"})
    failed = sum(1 for cell in cells if cell.get("status") == "failed")
    partial = sum(1 for cell in cells if cell.get("status") == "partial")
    running = any(cell.get("status") == "running" for cell in cells)
    stopped = any(cell.get("status") == "stopped" for cell in cells)
    if stopped:
        status = "stopped"
    elif running:
        status = "running"
    elif failed:
        status = "failed" if completed == 0 else "partial"
    elif partial:
        status = "partial"
    elif completed == len(cells):
        status = "ok"
    elif completed:
        status = "partial"
    else:
        status = "pending"
    ledger.update(
        {
            "status": status,
            "updated_at": now_iso(),
            "cell_count": len(cells),
            "completed_count": completed,
            "failed_count": failed,
            "partial_count": partial,
        }
    )

def persist_execution_ledger(report: dict[str, Any], run_dir: Path) -> None:
    ledger = report.get("execution_ledger")
    if not isinstance(ledger, dict):
        return
    refresh_execution_ledger_status(report)
    path = run_dir / EXECUTION_LEDGER_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(ledger, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)
    report["execution_ledger_artifact"] = artifact_record(path)
