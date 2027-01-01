"""Auto-split layer 6 of project_workloads (topological)."""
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
from ..certification import run_certification  # noqa: E402 (cert post-pass entry point)
import sys as _sys  # noqa: E402

from .layer5 import *  # noqa: F401,F403
from .layer5 import _execution_cell, _ledger_cell, _pw, _FLASH_BUDGET_CACHE, _PLATFORMIO_CAPABILITY_CACHE, _parse_platformio_integer, _present, _iso_elapsed_s, _duration_value  # noqa: F401

def run_fault_drill_cell(
    report: dict[str, Any],
    device_manager,
    cfg: dict[str, Any],
    *,
    device: str,
    drill: str,
    mcu_transport: dict[str, Any] | None = None,
    run_dir: Path | None = None,
    on_output: Optional[OutputCallback] = None,
) -> dict[str, Any]:
    cell_id = f"{device}:fault_drill:{drill}"
    catalog = FAULT_DRILL_CATALOG.get(drill, {})
    result: dict[str, Any] = {
        "schema": "esp32-paper-hardware-fault-drill-result.v1",
        "status": "pending",
        "device": device,
        "drill": drill,
        "cell_id": cell_id,
        "trigger": catalog.get("trigger"),
        "expected_evidence": list(catalog.get("expected_evidence") or []),
        "recovery": catalog.get("recovery"),
        "software_controlled": drill in SOFTWARE_FAULT_DRILLS,
        "hardware_required": drill not in SOFTWARE_FAULT_DRILLS,
        "errors": [],
        "evidence": {},
    }
    mark_execution_cell(report, cell_id, "running")
    if drill in PHYSICAL_FAULT_DRILLS:
        procedure = write_physical_fault_drill_procedure(run_dir, device=device, drill=drill, cfg=cfg)
        operator_evidence, operator_artifact, load_error = load_physical_fault_drill_operator_evidence(
            run_dir,
            device=device,
            drill=drill,
        )
        validation_errors = validate_physical_fault_drill_operator_evidence(
            operator_evidence,
            device=device,
            drill=drill,
            procedure_artifact=procedure.get("artifact") if isinstance(procedure.get("artifact"), dict) else None,
        )
        if load_error and load_error != "physical_fault_drill_operator_evidence_missing":
            validation_errors.insert(0, load_error)
        result["evidence"] = {
            "schema": "esp32-paper-physical-fault-drill-evidence.v1",
            "procedure": procedure,
            "operator_evidence": operator_evidence,
            "operator_evidence_artifact": operator_artifact,
            "operator_evidence_required": True,
            "record_operator_evidence_command": (
                physical_fault_drill_record_command(run_dir, device, drill)
                if run_dir is not None
                else physical_fault_drill_record_command("<run-dir>", device, drill)
            ),
            "record_actuator_evidence_command": (
                physical_fault_drill_actuator_record_command(run_dir, device, drill)
                if run_dir is not None
                else physical_fault_drill_actuator_record_command("<run-dir>", device, drill)
            ),
            "validation_errors": validation_errors,
        }
        result["status"] = "ok" if not validation_errors else "blocked"
        if validation_errors:
            result["errors"].extend(validation_errors)
        if on_output is not None:
            on_output(cell_id, f"[fault drill {drill}: {result['status']}]\n")
        mark_execution_cell(
            report,
            cell_id,
            "ok" if result["status"] == "ok" else "failed",
            error="; ".join(result["errors"]) if result["errors"] else None,
            result_files=[
                item["path"]
                for item in (
                    procedure.get("artifact") if isinstance(procedure.get("artifact"), dict) else None,
                    operator_artifact if isinstance(operator_artifact, dict) else None,
                )
                if isinstance(item, dict) and item.get("path")
            ],
            artifact_proof={
                "schema": "esp32-paper-physical-fault-drill-proof.v1",
                "procedure_artifact": procedure.get("artifact"),
                "operator_evidence_artifact": operator_artifact,
                "validation_errors": validation_errors,
            },
        )
        return result

    if drill == "bad_baud":
        binary = mcu_transport.get("binary") if isinstance(mcu_transport, dict) else None
        if not binary:
            result["status"] = "blocked"
            result["errors"].append("bad_baud_sidecar_missing")
            mark_execution_cell(report, cell_id, "failed", error="bad_baud_sidecar_missing")
            return result
        expected_baud = int(cfg.get("runner_baud") or cfg.get("baud") or 115200)
        wrong_baud = intentionally_wrong_baud(expected_baud)
        port = str(cfg.get("serial_port") or "")
        lock_root = DATA_DIR / "serial_locks"
        timeout_ms = int(cfg.get("bad_baud_timeout_ms") or 500)
        cmd = [
            str(binary),
            "--ready-check",
            "--port",
            port,
            "--baud",
            str(wrong_baud),
            "--timeout-ms",
            str(timeout_ms),
            "--lock-root",
            str(lock_root),
        ]
        command = command_result(cmd, timeout_s=max(2.0, (timeout_ms / 1000.0) + 2.0))
        summary = mcu_transport_ready_check_summary(
            command_combined_output(command),
            returncode=command.get("returncode"),
        )
        ready_check = summary.get("ready_check") if isinstance(summary.get("ready_check"), dict) else None
        ready_status = ready_check.get("status") if isinstance(ready_check, dict) else None
        false_ready = summary.get("status") == "ok" or ready_status == "ok"
        event_missing = summary.get("ready_check_event_count") != 1
        unsupported = "unsupported command --ready-check" in str(command_combined_output(command) or "")
        if unsupported:
            result["status"] = "blocked"
            result["errors"].append("bad_baud_ready_check_not_supported")
        elif event_missing:
            result["status"] = "failed"
            result["errors"].append("bad_baud_ready_check_event_missing")
        elif false_ready:
            result["status"] = "failed"
            result["errors"].append("bad_baud_false_ready")
        else:
            result["status"] = "ok"
        result["evidence"] = {
            "schema": "esp32-paper-bad-baud-fault-drill-evidence.v1",
            "expected_baud": expected_baud,
            "wrong_baud": wrong_baud,
            "serial_port": port,
            "timeout_ms": timeout_ms,
            "false_ready": false_ready,
            "ready_status": ready_status,
            "sidecar_ready_check": summary,
            "command": cmd,
            "raw": command_combined_output(command),
            "policy": "bad-baud drill passes only when wrong baud fails to produce a READY frame with structured sidecar evidence",
        }
        if on_output is not None:
            on_output(cell_id, f"[fault drill {drill}: {result['status']}]\n")
        mark_execution_cell(
            report,
            cell_id,
            "ok" if result["status"] == "ok" else "failed",
            error="; ".join(result["errors"]) if result["errors"] else None,
        )
        return result

    if drill == "queue_overflow":
        binary = mcu_transport.get("binary") if isinstance(mcu_transport, dict) else None
        if not binary:
            result["status"] = "blocked"
            result["errors"].append("queue_overflow_sidecar_missing")
            mark_execution_cell(report, cell_id, "failed", error="queue_overflow_sidecar_missing")
            return result
        capacity = firmware_queue_capacity_for_drill(cfg)
        overflow_window = capacity + 1
        port = str(cfg.get("serial_port") or "")
        baud = int(cfg.get("runner_baud") or cfg.get("baud") or 115200)
        request = {
            "schema_id": "esp32-streamer.phase-request.v1",
            "device": device,
            "phase": "train",
            "port": port,
            "baud": baud,
            "window": overflow_window,
            "queue_capacity": capacity,
            "samples": 0,
            "dry_run": True,
            "fault_drill": "queue_overflow",
        }
        phase_check = run_mcu_transport_phase_check(binary, request, timeout_s=5.0)
        phase_error = phase_check.get("phase_error") if isinstance(phase_check.get("phase_error"), dict) else None
        error_code = phase_error.get("code") if isinstance(phase_error, dict) else None
        bounded_rejection = error_code == "window_exceeds_queue_capacity"
        saturation_required = run_dir is not None
        saturation_evidence = None
        saturation_artifact = None
        saturation_attempt = None
        saturation_attempt_artifact = None
        saturation_attempt_load_error = None
        saturation_errors: list[str] = []
        saturation_load_error = None
        if saturation_required:
            saturation_evidence, saturation_artifact, saturation_load_error = load_queue_saturation_evidence(
                run_dir,
                device=device,
            )
            saturation_attempt, saturation_attempt_artifact, saturation_attempt_load_error = load_queue_saturation_attempt(
                run_dir,
                device=device,
            )
            saturation_errors = validate_queue_saturation_evidence(saturation_evidence, device=device)
            if saturation_load_error and saturation_load_error != "queue_saturation_evidence_missing":
                saturation_errors.insert(0, saturation_load_error)
        if bounded_rejection and not saturation_errors:
            result["status"] = "ok"
        elif "unsupported command" in str(phase_check.get("raw") or ""):
            result["status"] = "blocked"
            result["errors"].append("queue_overflow_phase_check_not_supported")
        elif bounded_rejection and saturation_errors:
            result["status"] = "blocked"
            result["errors"].extend(saturation_errors)
        else:
            result["status"] = "failed"
            result["errors"].append("queue_overflow_bounded_rejection_missing")
        result["evidence"] = {
            "schema": "esp32-paper-queue-overflow-fault-drill-evidence.v1",
            "queue_capacity": capacity,
            "overflow_window": overflow_window,
            "serial_port": port,
            "runner_baud": baud,
            "bounded_rejection": bounded_rejection,
            "phase_error_code": error_code,
            "phase_check": phase_check,
            "saturation_required": saturation_required,
            "saturation_evidence": saturation_evidence,
            "saturation_evidence_artifact": saturation_artifact,
            "saturation_attempt": saturation_attempt,
            "saturation_attempt_artifact": saturation_attempt_artifact,
            "saturation_attempt_load_error": saturation_attempt_load_error,
            "saturation_validation_errors": saturation_errors,
            "policy": "queue-overflow drill passes only when an above-capacity transport window is rejected before unbounded buffering and, for bench workload runs, a high-rate saturation artifact proves queue_full_count increments plus bounded recovery",
        }
        if on_output is not None:
            on_output(cell_id, f"[fault drill {drill}: {result['status']}]\n")
        mark_execution_cell(
            report,
            cell_id,
            "ok" if result["status"] == "ok" else "failed",
            error="; ".join(result["errors"]) if result["errors"] else None,
            result_files=[
                item["path"]
                for item in (saturation_artifact, saturation_attempt_artifact)
                if isinstance(item, dict) and item.get("path")
            ],
            artifact_proof={
                "schema": "esp32-paper-queue-overflow-fault-drill-proof.v1",
                "bounded_rejection": bounded_rejection,
                "phase_error_code": error_code,
                "saturation_required": saturation_required,
                "saturation_evidence_artifact": saturation_artifact,
                "saturation_attempt_artifact": saturation_attempt_artifact,
                "saturation_attempt_load_error": saturation_attempt_load_error,
                "saturation_validation_errors": saturation_errors,
            },
        )
        return result

    if drill != "serial_busy_console":
        result["status"] = "blocked"
        result["errors"].append("physical_fault_drill_runner_not_implemented")
        mark_execution_cell(report, cell_id, "failed", error="physical_fault_drill_runner_not_implemented")
        return result

    device_id = cfg["dashboard_device_id"]
    detail = f"{device}:fault_drill:{drill}:held_console_lock"
    held_lease: str | None = None
    try:
        before = device_manager.status(device_id) if hasattr(device_manager, "status") else {}
        held_lease = device_manager.acquire_serial_owner(
            device_id,
            "console",
            detail,
            preempt_console=False,
        )
        try:
            device_manager.acquire_serial_owner(
                device_id,
                "workload",
                f"{device}:fault_drill:{drill}:contention_probe",
                preempt_console=False,
            )
        except Exception as exc:
            contention_error = str(exc)
            contention_reported = True
        else:
            contention_error = None
            contention_reported = False
            result["errors"].append("serial_lock_contention_not_reported")
        result["evidence"] = {
            "before": before.get("serial_owner") if isinstance(before, dict) else None,
            "held_owner": "console",
            "held_lease_id": held_lease,
            "contention_reported": contention_reported,
            "contention_error": contention_error,
            "no_unlocked_serial_open": contention_reported,
            "clear_user_message": "serial lock contention reported before workload serial open",
        }
        result["status"] = "ok" if not result["errors"] else "failed"
        if on_output is not None:
            on_output(cell_id, f"[fault drill {drill}: {result['status']}]\n")
        mark_execution_cell(
            report,
            cell_id,
            "ok" if result["status"] == "ok" else "failed",
            error="; ".join(result["errors"]) if result["errors"] else None,
        )
        return result
    except Exception as exc:
        result["status"] = "failed"
        result["errors"].append(str(exc))
        mark_execution_cell(report, cell_id, "failed", error=str(exc))
        return result
    finally:
        if held_lease:
            try:
                device_manager.release_serial_owner(device_id, "console", held_lease)
                result["evidence"]["released"] = True
            except Exception as exc:
                result["status"] = "failed"
                result["errors"].append(f"release_failed:{exc}")
                result.setdefault("evidence", {})["released"] = False

def run_requested_fault_drills(
    report: dict[str, Any],
    workload: ESP32PaperWorkload,
    devices: dict[str, dict[str, Any]],
    *,
    device_manager,
    run_dir: Path | None = None,
    on_output: Optional[OutputCallback] = None,
) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    blocked: list[dict[str, Any]] = []
    for device, cfg in devices.items():
        for drill in workload.fault_drills:
            result = run_fault_drill_cell(
                report,
                device_manager,
                cfg,
                device=device,
                drill=drill,
                mcu_transport=report.get("mcu_transport") if isinstance(report.get("mcu_transport"), dict) else None,
                run_dir=run_dir,
                on_output=on_output,
            )
            results.append(result)
            if result.get("status") != "ok":
                blocked.append(result)
    report["fault_drills"]["results"] = results
    report["fault_drills"]["ok_count"] = sum(1 for item in results if item.get("status") == "ok")
    report["fault_drills"]["blocked_count"] = len(blocked)
    report["fault_drills"]["status"] = "ok" if results and not blocked else "blocked" if blocked else "not_requested"
    first_blocker = next(
        (
            str(item.get("errors", [None])[0])
            for item in blocked
            if isinstance(item.get("errors"), list) and item.get("errors")
        ),
        None,
    )
    report["fault_drills"]["blocking_reason"] = (
        first_blocker
        if any(item.get("hardware_required") for item in blocked) and first_blocker
        else "physical_fault_drill_operator_evidence_missing"
        if any(item.get("hardware_required") for item in blocked)
        else first_blocker
        if first_blocker
        else "fault_drill_failed"
        if blocked
        else None
    )
    return report["fault_drills"]

def attach_bench_power_summary(report: dict[str, Any], power_summary: list[dict[str, Any]]) -> None:
    """Attach PPK2 phase power to ESP32_Paper metric rows.

    ESP32_Paper knows model quality/timing, while the outer experiment recorder
    knows bench-side power. The labels emitted during workload phases let us
    join the two without changing the upstream result JSON schema.
    """
    if not power_summary:
        refresh_evaluation_audit(report)
        return

    sanitized_power_summary = [sanitize_power_phase(item) for item in power_summary if isinstance(item, dict)]
    by_key: dict[tuple[str | None, str | None, str | None, str | None, str | None, str], dict[str, dict[str, Any]]] = {}
    for item in sanitized_power_summary:
        phase = item.get("phase")
        if phase not in BENCH_POWER_PHASES:
            continue
        device = item.get("device")
        if not isinstance(device, str):
            continue
        stage = item.get("stage")
        data_pipeline = item.get("data_pipeline")
        dataset = item.get("dataset")
        transport = item.get("transport")
        model = item.get("model")
        kind = "smoke" if stage == "smoke" else "study" if dataset and transport else ""
        if not kind:
            continue
        key = power_label_key(
            item,
            kind,
            data_pipeline,
            dataset if kind == "study" else None,
            transport if kind == "study" else None,
            model,
        )
        by_key.setdefault(key, {})[str(phase)] = item

    rows = report.get("summary", {}).get("metrics", [])
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, dict):
                continue
            kind = str(row.get("kind") or "")
            cfg = row.get("configuration", {}) if isinstance(row.get("configuration"), dict) else {}
            model = cfg.get("model") or cfg.get("model_tag") or row.get("model")
            key = (
                row.get("device"),
                row.get("data_pipeline"),
                row.get("dataset") if kind == "study" else None,
                row.get("transport") if kind == "study" else None,
                str(model).lower() if model else None,
                kind,
            )
            aggregate_key = (
                row.get("device"),
                row.get("data_pipeline"),
                row.get("dataset") if kind == "study" else None,
                row.get("transport") if kind == "study" else None,
                None,
                kind,
            )
            legacy_key = (
                row.get("device"),
                None,
                row.get("dataset") if kind == "study" else None,
                row.get("transport") if kind == "study" else None,
                str(model).lower() if model else None,
                kind,
            )
            legacy_aggregate_key = (
                row.get("device"),
                None,
                row.get("dataset") if kind == "study" else None,
                row.get("transport") if kind == "study" else None,
                None,
                kind,
            )
            phases = by_key.get(key, {})
            power_scope = "model" if phases else "device_dataset_transport"
            if not phases:
                phases = by_key.get(aggregate_key, {})
            if not phases:
                phases = by_key.get(legacy_key, {})
                power_scope = "model" if phases else power_scope
            if not phases:
                phases = by_key.get(legacy_aggregate_key, {})
            if not phases:
                continue
            certifying = power_scope == "model"
            bench = {
                "source": "ppk2",
                "scope": "model_phase" if certifying else "device_dataset_transport",
                "certification_mode": "model_phase_label" if certifying else "aggregate_fallback",
                "certifying": certifying,
                "blocking_reasons": [] if certifying else ["missing_model_scoped_power_labels"],
                "phases": {},
            }
            for phase, item in sorted(phases.items()):
                metric_proxy = {
                    "configuration": row.get("configuration", {}),
                    "runs": row.get("runs", {}),
                }
                # Summary rows omit the full config, so fall back to the report request.
                request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
                cfg_proxy = dict(metric_proxy["configuration"]) if isinstance(metric_proxy["configuration"], dict) else {}
                if cfg_proxy.get("runs") is None:
                    cfg_proxy["runs"] = row.get("runs", {}).get("successful") if isinstance(row.get("runs"), dict) else request.get("runs")
                for sample_key in ("train_samples", "test_samples"):
                    if cfg_proxy.get(sample_key) is None:
                        cfg_proxy[sample_key] = request.get(sample_key)
                metric_proxy["configuration"] = cfg_proxy
                samples = phase_samples(metric_proxy, phase) if phase in {"train", "infer"} else None
                bench["phases"][phase] = compact_power_phase(item, samples)
            invalid_power = any(
                isinstance(phase, dict) and phase.get("power_quality_status") == "invalid"
                for phase in bench["phases"].values()
            )
            if invalid_power:
                bench["certifying"] = False
                bench["certification_mode"] = "invalid_power_trace"
                reasons = list(bench.get("blocking_reasons") or [])
                reasons.append("invalid_negative_power_trace")
                bench["blocking_reasons"] = sorted(set(reasons))
            row["bench_power"] = bench
            add_bench_environment(row, bench)

    report["bench_power_summary"] = sanitized_power_summary
    refresh_evidence_summaries(report)
    refresh_evaluation_audit(report)

def normalize_workload_report(report: dict[str, Any], power_summary: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Rebuild derived workload fields from raw per-device result records.

    Older recordings may have been produced before the dashboard summarized all
    timing, memory, transport, and audit fields. The raw result metrics remain
    in the workload report, so this function gives both old and new recordings
    the same frontend-visible shape.
    """
    if not isinstance(report, dict):
        return report
    report.setdefault("schema_id", WORKLOAD_REPORT_SCHEMA_ID)
    report.setdefault("schema_version", 1)
    request = report.get("request") if isinstance(report.get("request"), dict) else {}
    design = report.get("experiment_design") if isinstance(report.get("experiment_design"), dict) else {}
    factors = design.get("factors") if isinstance(design.get("factors"), dict) else {}
    if bool(request.get("smoke")) and not bool(request.get("study")):
        if not isinstance(report.get("experiment_design"), dict):
            report["experiment_design"] = {}
        report["experiment_design"].setdefault("data_pipeline", request.get("data_pipeline") or "host_preprocessed")
        report["experiment_design"].setdefault("mcu_transport", request.get("mcu_transport") or "python")
        report["experiment_design"].setdefault("online_preproc", request.get("online_preproc") or "none")
        factors = dict(factors)
        request_datasets = request.get("datasets") if isinstance(request.get("datasets"), list) else []
        request_transports = request.get("transports") if isinstance(request.get("transports"), list) else []
        factors["models"] = ["TM_BO"]
        factors["datasets"] = [str(request_datasets[0])] if request_datasets else ["UKMNCT_IIoT_FDIA"]
        factors["transports"] = [str(request_transports[0])] if request_transports else ["bitpack"]
        factors["runs"] = 1
        report["experiment_design"]["factors"] = factors
        design = report["experiment_design"]
    device_names = (
        factors.get("devices")
        if isinstance(factors.get("devices"), list)
        else list((report.get("devices") or {}).keys())
    )

    def bench_plan_matches_factors(plan: dict[str, Any]) -> bool:
        if not isinstance(plan, dict):
            return False
        factor_models = [str(item) for item in factors.get("models", [])] if isinstance(factors.get("models"), list) else []
        factor_datasets = [str(item) for item in factors.get("datasets", [])] if isinstance(factors.get("datasets"), list) else []
        factor_transports = [str(item) for item in factors.get("transports", [])] if isinstance(factors.get("transports"), list) else []
        factor_devices = [str(item) for item in device_names]
        try:
            factor_runs = int(factors.get("runs"))
        except (TypeError, ValueError):
            factor_runs = None
        if factor_runs is None:
            return True
        expected_cells = (
            len(factor_devices)
            * len(factor_models)
            * len(factor_datasets)
            * len(factor_transports)
            * max(1, factor_runs)
        )
        if plan.get("devices") != factor_devices:
            return False
        if factor_models and plan.get("models") != factor_models:
            return False
        if factor_datasets and plan.get("datasets") != factor_datasets:
            return False
        if factor_transports and plan.get("transports") != factor_transports:
            return False
        if plan.get("runs") != factor_runs:
            return False
        if plan.get("expected_matrix_cells") != expected_cells:
            return False
        groups = plan.get("execution_groups") if isinstance(plan.get("execution_groups"), list) else []
        by_name = {item.get("name"): item for item in groups if isinstance(item, dict)}
        for group_name in ("all_device_repeated_statistics_matrix", "ppk2_phase_power_matrix"):
            group = by_name.get(group_name)
            if isinstance(group, dict) and group.get("cell_count") != expected_cells:
                return False
        per_device_cells = len(factor_models) * len(factor_datasets) * len(factor_transports) * max(1, factor_runs)
        power_group = by_name.get("ppk2_phase_power_matrix")
        if isinstance(power_group, dict) and power_group.get("per_device_cell_count") != per_device_cells:
            return False
        return True

    if not bench_plan_matches_factors(report.get("bench_execution_plan")):
        try:
            workload = ESP32PaperWorkload(**request)
            devices = {str(device): {} for device in device_names}
            report["bench_execution_plan"] = build_bench_execution_plan_for_workload(workload, devices)
        except Exception:
            pass
    serial_availability = report.get("serial_availability")
    if not isinstance(serial_availability, dict) or "available_ports" not in serial_availability:
        legacy_devices = report.get("devices", {}) if isinstance(report.get("devices"), dict) else {}
        expected_ports: list[str] = []
        missing_ports: list[str] = []
        for device_report in legacy_devices.values():
            if not isinstance(device_report, dict):
                continue
            cfg = device_report.get("config", {}) if isinstance(device_report.get("config"), dict) else {}
            port = cfg.get("serial_port")
            if not port:
                continue
            expected_ports.append(str(port))
            if device_report.get("serial_port_present") is False:
                missing_ports.append(str(port))
        if not expected_ports and isinstance(serial_availability, dict):
            expected_ports = [str(port) for port in serial_availability.get("expected_ports", []) if port]
            missing_ports = [str(port) for port in serial_availability.get("missing_expected_ports", []) if port]
        if expected_ports:
            available_ports = sorted(set(expected_ports) - set(missing_ports))
            report["serial_availability"] = {
                **(serial_availability if isinstance(serial_availability, dict) else {}),
                "status": "ok" if not missing_ports else "missing",
                "source": (
                    serial_availability.get("source")
                    if isinstance(serial_availability, dict) and serial_availability.get("source")
                    else "legacy_device_serial_port_present"
                ),
                "expected_ports": expected_ports,
                "available_ports": available_ports,
                "missing_expected_ports": sorted(missing_ports),
                "ch9344_expected_ports": sorted(port for port in expected_ports if "ttyCH9344USB" in port),
                "ch9344_available_ports": sorted(port for port in available_ports if "ttyCH9344USB" in port),
                "ch9344_extra_ports": [],
                "port_details": [
                    {"device": port, "source": "legacy_device_serial_port_present"}
                    for port in available_ports
                ],
            }
    hydrate_report_results(report)
    existing_power_summary = (
        report.get("bench_power_summary") if isinstance(report.get("bench_power_summary"), list) else None
    )
    report["summary"] = summarize_report(report)
    if power_summary:
        attach_bench_power_summary(report, power_summary)
    elif existing_power_summary:
        attach_bench_power_summary(report, existing_power_summary)
    else:
        refresh_evaluation_audit(report)
    refresh_schema_validation(report)
    return report

def run_esp32_paper(
    workload: ESP32PaperWorkload,
    *,
    device_manager,
    stop_event: threading.Event,
    run_dir: Path,
    on_phase: PhaseCallback,
    on_output: Optional[OutputCallback] = None,
    on_snapshot: Optional[SnapshotCallback] = None,
    on_terminal: Optional[TerminalCallback] = None,
    deps: Optional["RunnerDeps"] = None,
) -> dict[str, Any]:
    # Injected dependencies rebound to locals so the (large) body below is unchanged: bare
    # names now resolve to deps fields. Defaults lazily read module globals (patch-compatible).
    deps = deps or RunnerDeps()
    check_device_mapping = deps.check_device_mapping
    check_serial_preflight = deps.check_serial_preflight
    select_devices = deps.select_devices
    project_record = deps.project_record
    stage_images = deps.stage_images
    isolate_device_power = deps.isolate_device_power
    power_down_device = deps.power_down_device
    result_metrics_for_phase = deps.result_metrics_for_phase
    verify_espidf_only_firmware_contract = deps.verify_espidf_only_firmware_contract
    serial_availability_snapshot = deps.serial_availability_snapshot
    run_command = deps.run_command
    mcu_transport_record = deps.mcu_transport_record
    PROJECT = deps.PROJECT
    FIRMWARE_DIR = deps.FIRMWARE_DIR
    RESULTS_DIR = deps.RESULTS_DIR
    project = project_record()
    devices = apply_firmware_profile(select_devices(project, workload.device), workload)
    online_preproc = effective_online_preproc(workload)
    firmware_profile = firmware_profile_for_workload(workload)
    source_fingerprint = firmware_source_fingerprint(PROJECT)
    report: dict[str, Any] = {
        "schema_id": WORKLOAD_REPORT_SCHEMA_ID,
        "schema_version": 1,
        "project": "esp32_paper",
        "schema": workload_report_schema_record(),
        "bench_execution_plan": build_bench_execution_plan_for_workload(workload, devices),
        "transport_abi": transport_abi_schema_record(),
        "verification_cache": {
            "schema": VERIFICATION_CACHE_SCHEMA_ID,
            "schema_record": verification_cache_schema_record(),
            "status": "missing",
            "devices": {},
        },
        "firmware_source": source_fingerprint,
        "started_at": now_iso(),
        "request": workload.model_dump(),
        "experiment_design": {
            "data_pipeline": workload.data_pipeline,
            "firmware_profile": firmware_profile,
            "mcu_transport": workload.mcu_transport,
            "online_preproc": online_preproc,
            "twine_bits": workload.twine_bits if online_preproc == "twine" else None,
            "factors": {
                "devices": list(devices.keys()),
                "models": workload.models,
                "firmware_models": sorted(requested_firmware_models(workload)),
                "datasets": workload.datasets,
                "transports": ["raw"] if workload.data_pipeline == "onchip_online_preproc" else workload.transports,
                "runs": workload.runs,
                "run_index_start": workload.run_index_start,
                "seed": workload.seed,
                "fault_drills": workload.fault_drills,
            },
            "notes": [
                "host_preprocessed uses the existing CSV/text host preprocessing and bit-packed transport path.",
                "onchip_online_preproc streams raw float32 rows and enables firmware online preprocessing through test_serial.py passthrough flags.",
                "firmware_profile selects tm_lean automatically for runtime-selectable smoke/study model requests.",
                "firmware_framework_abi records espidf_minimal for pure ESP-IDF benchmark firmware and arduino_legacy for the legacy Arduino ABI.",
                "mcu_transport selects the host-side MCU protocol engine; python is the default, rust requires an esp32-streamer sidecar.",
            ],
        },
        "host": {
            "platform": platform.platform(),
            "python": sys.version.split()[0],
            "executable": sys.executable,
            "platformio": str(PIO),
        },
        "git": {
            "repo_sha": git_read(PROJECT_ROOT, ["rev-parse", "HEAD"]),
            "repo_branch": git_read(PROJECT_ROOT, ["branch", "--show-current"]),
            "repo_dirty": bool(git_read(PROJECT_ROOT, ["status", "--porcelain"], fallback="")),
            "project_sha": git_read(PROJECT, ["rev-parse", "HEAD"]),
            "project_base_revision": project["revision"],
        },
        "mcu_transport": {"backend": workload.mcu_transport, "status": "pending"},
        "fault_drills": build_fault_drill_plan(workload, devices),
        "execution_ledger": load_resumable_execution_ledger(
            run_dir,
            build_execution_ledger(workload, devices),
        ),
        "execution_ledger_artifact": None,
        "firmware_contract": {},
        "mapping": {},
        "serial_availability": {},
        "serial_preflight": {},
        "devices": {},
        "errors": [],
    }
    total = estimate_units(workload, len(devices))
    unit = 0

    def phase(label: str) -> None:
        nonlocal unit
        unit += 1
        on_phase(label, f"{unit}/{total}")

    def snapshot(status: str | None = None) -> None:
        if on_snapshot is None:
            return
        if status is not None:
            report["status"] = status
        report["updated_at"] = now_iso()
        persist_execution_ledger(report, run_dir)
        run_certification(report)
        on_snapshot(report)

    def terminal(status: str) -> None:
        if on_terminal is None:
            return
        on_terminal(
            {
                "schema_id": "esp32-paper-workload-terminal.v1",
                "status": status,
                "finished_at": report.get("finished_at"),
                "errors": list(report.get("errors") or []),
            }
        )

    try:
        report["firmware_contract"] = verify_espidf_only_firmware_contract(PROJECT)
        if report["firmware_contract"].get("status") != "ok":
            raise RuntimeError(
                "ESP32_Paper firmware contract failed: "
                + "; ".join(report["firmware_contract"].get("errors", []))
            )
        report["mcu_transport"] = mcu_transport_record(workload)
        snapshot("running")
        report["serial_availability"] = serial_availability_snapshot(devices)
        snapshot("running")
        report["mapping"] = check_device_mapping(project, devices)
        report["serial_preflight"] = check_serial_preflight(device_manager, devices)
        if workload.mcu_transport == "rust":
            report["mcu_transport"]["serial_open_checks"] = _pw.run_mcu_transport_serial_open_checks(
                report["mcu_transport"],
                devices,
                report["serial_preflight"],
            )
            report["mcu_transport"]["ready_checks"] = _pw.run_mcu_transport_ready_checks(
                report["mcu_transport"],
                devices,
                report["serial_preflight"],
            )
            report["mcu_transport"]["phase_contract_checks"] = _pw.run_mcu_transport_phase_contract_checks(
                report["mcu_transport"],
                devices,
                device_manager=device_manager,
                dry_run=workload.dry_run,
            )
        snapshot("running")
        if workload.mcu_transport == "rust" and not workload.dry_run:
            if report["mcu_transport"].get("status") == "missing":
                raise RuntimeError(
                    "Rust MCU transport requested, but no executable esp32-streamer was found. "
                    f"Set {MCU_TRANSPORT_ENV}, install esp32-streamer on PATH, or keep mcu_transport='python'."
                )
            preflight = report["mcu_transport"].get("preflight")
            if not isinstance(preflight, dict) or preflight.get("status") == "unparseable":
                raise RuntimeError(
                    "Rust MCU transport requested, but esp32-streamer --preflight did not emit "
                    "parseable esp32-streamer.event.v1 JSON events. Keep mcu_transport='python' "
                    "for certified hardware runs until the sidecar contract is valid."
                )
            serial_checks = report["mcu_transport"].get("serial_open_checks")
            if isinstance(serial_checks, dict) and serial_checks.get("status") == "failed":
                raise RuntimeError(
                    "Rust MCU transport sidecar failed serial-open readiness on the runner ports: "
                    + "; ".join(serial_checks.get("errors", []))
                )
            ready_checks = report["mcu_transport"].get("ready_checks")
            if not isinstance(ready_checks, dict) or ready_checks.get("status") != "ok":
                raise RuntimeError(
                    "Rust MCU transport sidecar failed firmware READY synchronization on the runner ports: "
                    + "; ".join(ready_checks.get("errors", []) if isinstance(ready_checks, dict) else ["ready_checks_missing"])
                )
            phase_checks = report["mcu_transport"].get("phase_contract_checks")
            if isinstance(phase_checks, dict) and phase_checks.get("status") == "failed":
                raise RuntimeError(
                    "Rust MCU transport sidecar failed dry-run phase contract readiness: "
                    + "; ".join(phase_checks.get("errors", []))
                )
            if preflight.get("phase_delegation_enabled") is not True:
                raise RuntimeError(
                    "Rust MCU transport sidecar is preflighted, but ESP32_Paper phase delegation is disabled "
                    f"by the sidecar ({preflight.get('status')}). Use mcu_transport='python' for certified "
                    "hardware runs until esp32-streamer enables the documented phase contract."
                )
            report["mcu_transport"]["dashboard_phase_delegation"] = "enabled"
        if workload.fault_drills and not workload.dry_run:
            phase("fault-drills")
            drills = run_requested_fault_drills(
                report,
                workload,
                devices,
                device_manager=device_manager,
                run_dir=run_dir,
                on_output=on_output,
            )
            snapshot("running" if drills.get("status") == "ok" else "partial")
            if drills.get("blocked_count"):
                error = (
                    "One or more requested hardware fault drills could not be certified: "
                    + "; ".join(
                        f"{item.get('device')}:{item.get('drill')}:{','.join(item.get('errors') or [])}"
                        for item in drills.get("results", [])
                        if item.get("status") != "ok"
                    )
                )
                report["errors"].append(error)
        if workload.fault_drills and workload.dry_run:
            for device in devices:
                for drill in workload.fault_drills:
                    mark_execution_cell(
                        report,
                        f"{device}:fault_drill:{drill}",
                        "skipped",
                        error="dry_run_fault_drill_plan_only",
                    )
            snapshot("running")
        for device, cfg in devices.items():
            if stop_event.is_set():
                break
            isolate_device_power(device_manager, devices, device, dry_run=workload.dry_run, on_output=on_output)
            device_report: dict[str, Any] = {
                "config": cfg,
                "build": None,
                "artifacts": [],
                "flash": None,
                "smoke": None,
                "study_runs": [],
            }
            report["devices"][device] = device_report
            build_decision = update_build_cache_report(
                report,
                project,
                device,
                cfg,
                no_build=not workload.build,
                source_fingerprint=source_fingerprint,
            )
            snapshot("running")

            if workload.build:
                phase(f"{device}:build")
                mark_execution_cell(report, f"{device}:build", "running")
                log_path = run_dir / "logs" / f"build-{device}.log"
                if previous_artifact_proof_matches(report, f"{device}:build", build_decision):
                    proof = artifact_proof_from_build_decision(
                        build_decision,
                        source="execution_ledger_build_resume",
                        reason="previous_build_artifact_proof_matches_current_source",
                    )
                    device_report["build"] = {
                        "status": "skipped",
                        "reason": "previous_build_artifact_proof_matches_current_source",
                        "artifact_proof": proof,
                    }
                    set_cell_artifact_proof(report, f"{device}:build", proof)
                    mark_execution_cell(report, f"{device}:build", "ok", log_file=rel(log_path))
                    snapshot("running")
                elif build_decision.get("build_skipped") and build_decision.get("flash_ready"):
                    proof = artifact_proof_from_build_decision(
                        build_decision,
                        source="firmware_build_cache",
                        reason=build_decision.get("build_skip_reason") or "source_matched_build_cache_hit",
                    )
                    device_report["build"] = {
                        "status": "skipped",
                        "reason": build_decision.get("build_skip_reason") or "source_matched_build_cache_hit",
                        "artifact_proof": proof,
                    }
                    set_cell_artifact_proof(report, f"{device}:build", proof)
                    mark_execution_cell(report, f"{device}:build", "ok", log_file=rel(log_path))
                    snapshot("running")
                else:
                    try:
                        device_report["build"] = run_command(
                            [str(PIO), "run", "-d", str(PROJECT), "-e", cfg["pio_env"]],
                            cwd=PROJECT_ROOT,
                            dry_run=workload.dry_run,
                            log_path=log_path,
                            stop_event=stop_event,
                            on_output=on_output,
                            base_phase=f"{device}:build",
                        )
                    except WorkloadError as exc:
                        device_report["build"] = exc.record
                        mark_execution_cell(
                            report,
                            f"{device}:build",
                            "failed",
                            error=str(exc),
                            log_file=rel(log_path),
                        )
                        device_report["skipped_reason"] = "build_failed"
                        report["errors"].append(f"{device}: build failed")
                        skip_pending_device_cells(report, device, "build_failed")
                        snapshot("partial")
                        continue
                    else:
                        mark_execution_cell(
                            report,
                            f"{device}:build",
                            "ok",
                            log_file=rel(log_path),
                        )
                        device_report["build_evidence"] = write_build_evidence(
                            project,
                            device,
                            cfg,
                            source_fingerprint,
                            device_report["build"],
                        )
                        build_decision = update_build_cache_report(
                            report,
                            project,
                            device,
                            cfg,
                            no_build=True,
                            source_fingerprint=source_fingerprint,
                        )
                        proof = artifact_proof_from_build_decision(
                            build_decision,
                            source="platformio_build",
                            reason="build_completed_and_artifacts_hashed",
                        )
                        set_cell_artifact_proof(report, f"{device}:build", proof)
                        snapshot("running")

            phase(f"{device}:stage")
            mark_execution_cell(report, f"{device}:stage", "running")
            if staged_cache_ready(project, device, cfg, build_decision) and (
                not workload.build or build_decision.get("build_skipped")
            ):
                staged = staged_images_from_cache(project, device, cfg)
                device_report["stage"] = {
                    "status": "skipped",
                    "reason": "source_matched_staged_artifacts_reused",
                    "artifact_proof": artifact_proof_from_build_decision(
                        build_decision,
                        source="build_cache",
                        reason="source_matched_staged_artifacts_reused",
                    ),
                }
                set_cell_artifact_proof(report, f"{device}:stage", device_report["stage"]["artifact_proof"])
            else:
                try:
                    staged = stage_images(project, device, cfg, workload.dry_run)
                except Exception as exc:
                    mark_execution_cell(report, f"{device}:stage", "failed", error=str(exc))
                    device_report["stage"] = {"status": "failed", "error": str(exc)}
                    device_report["skipped_reason"] = "stage_failed"
                    report["errors"].append(f"{device}: stage failed: {exc}")
                    skip_pending_device_cells(report, device, "stage_failed")
                    snapshot("partial")
                    continue
                device_report["stage"] = {
                    "status": "ok",
                    "reason": "staged_from_build_artifacts",
                    "artifact_proof": artifact_proof_from_build_decision(
                        build_decision,
                        source="stage_images",
                        reason="staged_from_build_artifacts",
                    ),
                }
                set_cell_artifact_proof(report, f"{device}:stage", device_report["stage"]["artifact_proof"])
            device_report["artifacts"] = staged["artifacts"]
            mark_execution_cell(report, f"{device}:stage", "ok")
            snapshot("running")

            if workload.flash:
                phase(f"{device}:flash")
                mark_execution_cell(report, f"{device}:flash", "running")
                images = [(img["address"], str(FIRMWARE_DIR / img["file"])) for img in staged["images"]]
                started = time.monotonic()
                flash_log = run_dir / "logs" / f"flash-{device}.log"
                flash_log.parent.mkdir(parents=True, exist_ok=True)
                flash_reused = previous_artifact_proof_matches(
                    report,
                    f"{device}:flash",
                    build_decision,
                    require_flash_attestation=True,
                ) and staged_cache_ready(project, device, cfg, build_decision)
                if flash_reused:
                    previous_cell = _ledger_cell(report, f"{device}:flash") or {}
                    previous_proof = previous_cell.get("previous_artifact_proof")
                    previous_attestation = (
                        previous_proof.get("board_attestation")
                        if isinstance(previous_proof, dict) and isinstance(previous_proof.get("board_attestation"), dict)
                        else None
                    )
                    proof = attach_flash_attestation(
                        artifact_proof_from_build_decision(
                            build_decision,
                            source="execution_ledger_flash_resume",
                            reason="previous_flash_artifact_and_board_attestation_match_current_source",
                        ),
                        previous_attestation
                        or flash_board_attestation_record(
                            status="missing",
                            method="none",
                            reason="previous_flash_attestation_missing",
                            decision=build_decision,
                            images=staged["images"],
                        ),
                    )
                    flash_rec = {
                        "status": "skipped",
                        "reason": "previous_flash_artifact_and_board_attestation_match_current_source",
                        "images": staged["images"],
                        "log_file": rel(flash_log),
                        "artifact_proof": proof,
                        "board_attestation": proof.get("board_attestation"),
                    }
                    set_cell_artifact_proof(report, f"{device}:flash", proof)
                else:
                    with flash_log.open("w", encoding="utf-8") as fh:
                        def out(text: str) -> None:
                            fh.write(text)
                            if on_output is not None:
                                on_output(f"{device}:flash", text)

                        if workload.dry_run:
                            flash_rec = {
                                "status": "dry_run",
                                "images": staged["images"],
                                "log_file": rel(flash_log),
                                "board_attestation": flash_board_attestation_record(
                                    status="dry_run",
                                    method="none",
                                    reason="dry_run_no_board_readback",
                                    decision=build_decision,
                                    images=staged["images"],
                                ),
                            }
                        else:
                            flash_rec = device_manager.flash_sync(
                                cfg["dashboard_device_id"],
                                images,
                                baud=cfg.get("flash_baud"),
                                stop_event=stop_event,
                                on_output=out,
                            )
                            flash_rec["images"] = staged["images"]
                            flash_rec["log_file"] = rel(flash_log)
                            if hasattr(device_manager, "flash_attestation_sync"):
                                try:
                                    readback = device_manager.flash_attestation_sync(
                                        cfg["dashboard_device_id"],
                                        images,
                                        baud=cfg.get("flash_baud"),
                                        stop_event=stop_event,
                                        on_output=out,
                                    )
                                except Exception as exc:
                                    flash_rec["board_attestation"] = flash_board_attestation_record(
                                        status="failed",
                                        method="esptool_readback_sha256",
                                        reason=f"board_readback_digest_failed: {exc}",
                                        decision=build_decision,
                                        images=staged["images"],
                                    )
                                else:
                                    attestation_status = "ok" if readback.get("status") == "ok" else "failed"
                                    flash_rec["board_attestation"] = flash_board_attestation_record(
                                        status=attestation_status,
                                        method=readback.get("method") or "esptool_readback_sha256",
                                        reason=readback.get("reason") or "board_readback_digest_result",
                                        decision=build_decision,
                                        images=staged["images"],
                                        readback=readback,
                                    )
                            else:
                                flash_rec["board_attestation"] = flash_board_attestation_record(
                                    status="missing",
                                    method="esptool_readback_sha256",
                                    reason="device_manager_flash_attestation_unavailable",
                                    decision=build_decision,
                                    images=staged["images"],
                                )
                flash_rec["duration_s"] = round(time.monotonic() - started, 3)
                device_report["flash"] = flash_rec
                flash_status = "ok" if str(flash_rec.get("status", "ok")).lower() not in {"failed", "error"} else "failed"
                if flash_status == "ok" and not isinstance(flash_rec.get("artifact_proof"), dict):
                    attestation = (
                        flash_rec.get("board_attestation")
                        if isinstance(flash_rec.get("board_attestation"), dict)
                        else flash_board_attestation_record(
                            status="missing",
                            method="esptool_readback_sha256",
                            reason="board_readback_digest_not_yet_collected",
                            decision=build_decision,
                            images=staged["images"],
                        )
                    )
                    proof = attach_flash_attestation(
                        artifact_proof_from_build_decision(
                            build_decision,
                            source="flash_sync" if not workload.dry_run else "dry_run_flash",
                            reason="flash_completed_with_source_matched_artifacts_board_attestation_required",
                        ),
                        attestation,
                    )
                    proof = attach_flash_execution_metadata(proof, flash_rec)
                    flash_rec["artifact_proof"] = proof
                    set_cell_artifact_proof(report, f"{device}:flash", proof)
                mark_execution_cell(
                    report,
                    f"{device}:flash",
                    flash_status,
                    error=flash_rec.get("error") if flash_status == "failed" else None,
                    log_file=rel(flash_log),
                )
                if flash_status == "failed":
                    device_report["skipped_reason"] = "flash_failed"
                    report["errors"].append(f"{device}: flash failed")
                    skip_pending_device_cells(report, device, "flash_failed")
                    snapshot("partial")
                    continue
                snapshot("running")

            workload_lease: Optional[str] = None
            if (
                (workload.smoke or workload.study)
                and not stop_event.is_set()
                and not device_has_pending_workload_cells(report, device, workload)
            ):
                append_resumed_device_workload_records(report, device_report, device, workload)
                if workload.smoke or workload.study:
                    mark_execution_cell(report, f"{device}:prepare", "skipped", error="workload_cells_resumed")
                snapshot("running")
            if (
                (workload.smoke or workload.study)
                and not stop_event.is_set()
                and device_has_pending_workload_cells(report, device, workload)
                and workload.mcu_transport == "rust"
                and not workload.dry_run
            ):
                smoke_failed = False
                phase(f"{device}:prepare")
                mark_execution_cell(report, f"{device}:prepare", "running")
                mark_execution_cell(report, f"{device}:prepare", "ok")
                snapshot("running")

                if workload.smoke and not stop_event.is_set():
                    phase(f"{device}:smoke")
                    if execution_cell_completed(report, f"{device}:smoke"):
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
                        snapshot("running")
                    else:
                        mark_execution_cell(report, f"{device}:smoke", "running")
                        tag_prefix = phase_tag_prefix(run_dir, cfg, None, None, smoke=True)
                        rec = _pw.run_sidecar_delegated_cell(
                            report["mcu_transport"],
                            device_manager,
                            cfg,
                            device=device,
                            kind="smoke",
                            dataset="UKMNCT_IIoT_FDIA",
                            transport="bitpack",
                            models=["TM_BO"],
                            runs=1,
                            seed=workload.seed,
                            tag_prefix=tag_prefix,
                            run_dir=run_dir,
                            run_index_start=1,
                            train_samples=32,
                            test_samples=16,
                        )
                        device_report["smoke"] = rec
                        update_cell_repetition_summary(
                            report,
                            f"{device}:smoke",
                            metrics=rec.get("metrics", []),
                            requested=1,
                            run_index_start=1,
                            models=["TM_BO"],
                            dry_run=False,
                            command_failed=rec.get("status") != "ok",
                        )
                        smoke_status = "ok" if rec.get("status") == "ok" and not cell_retry_ranges(_ledger_cell(report, f"{device}:smoke")) else "failed"
                        mark_execution_cell(
                            report,
                            f"{device}:smoke",
                            smoke_status,
                            error="sidecar_smoke_failed" if smoke_status != "ok" else None,
                            tag_prefix=tag_prefix,
                            result_files=rec.get("result_files", []),
                        )
                        if smoke_status != "ok":
                            report["errors"].append(f"{device}: smoke failed")
                            skip_pending_device_cells(report, device, "smoke_failed")
                            smoke_failed = True
                        snapshot("partial" if smoke_failed else "running")

                if workload.study and not smoke_failed and not stop_event.is_set():
                    for dataset in workload.datasets:
                        for transport in effective_transports(workload):
                            phase(f"{device}:{dataset}:{transport}")
                            cell_id = f"{device}:study:{dataset}:{transport}"
                            if execution_cell_completed(report, cell_id):
                                device_report["study_runs"].append(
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
                                snapshot("running")
                                continue
                            mark_execution_cell(report, cell_id, "running")
                            tag_prefix = phase_tag_prefix(run_dir, cfg, dataset, transport, smoke=False)
                            rec = _pw.run_sidecar_delegated_cell(
                                report["mcu_transport"],
                                device_manager,
                                cfg,
                                device=device,
                                kind="study",
                                dataset=dataset,
                                transport=transport,
                                models=workload.models,
                                runs=workload.runs,
                                seed=workload.seed,
                                tag_prefix=tag_prefix,
                                run_dir=run_dir,
                                run_index_start=workload.run_index_start,
                                train_samples=workload.train_samples,
                                test_samples=workload.test_samples,
                            )
                            device_report["study_runs"].append(rec)
                            update_cell_repetition_summary(
                                report,
                                cell_id,
                                metrics=rec.get("metrics", []),
                                requested=workload.runs,
                                run_index_start=workload.run_index_start,
                                models=workload.models,
                                dry_run=False,
                                command_failed=rec.get("status") != "ok",
                            )
                            retry_ranges = cell_retry_ranges(_ledger_cell(report, cell_id))
                            final_status = "ok" if rec.get("status") == "ok" and not retry_ranges else "failed"
                            if final_status != "ok":
                                set_execution_cell_exhaustion_blockers(
                                    report,
                                    cell_id,
                                    [
                                        {
                                            "reason": "sidecar_study_failed",
                                            "missing_ranges": retry_ranges,
                                            "metrics_count": len(rec.get("metrics", [])),
                                            "phase_errors": rec.get("sidecar_delegated_cell", {}).get("errors", []),
                                        }
                                    ],
                                )
                                report["errors"].append(f"{device}: {dataset}/{transport} study failed")
                            else:
                                set_execution_cell_exhaustion_blockers(report, cell_id, [])
                            mark_execution_cell(
                                report,
                                cell_id,
                                final_status,
                                error="sidecar_study_failed" if final_status != "ok" else None,
                                tag_prefix=tag_prefix,
                                result_files=rec.get("result_files", []),
                            )
                            snapshot("partial" if final_status != "ok" else "running")
            if (
                (workload.smoke or workload.study or workload.serial_adapter_benchmark)
                and not stop_event.is_set()
                and device_has_pending_workload_cells(report, device, workload)
                and (workload.mcu_transport != "rust" or workload.dry_run)
            ):
                workload_owner_detail = f"{device}:{workload.data_pipeline}:workload"
                device_report["serial_ownership"] = {
                    "before": None if workload.dry_run else device_manager.status(cfg["dashboard_device_id"]).get("serial_owner"),
                    "lease_id": None,
                    "after": None,
                }
                workload_lease = acquire_workload_serial(
                    device_manager,
                    cfg,
                    workload_owner_detail,
                    dry_run=workload.dry_run,
                    on_output=on_output,
                )
                device_report["serial_ownership"]["lease_id"] = workload_lease
                try:
                    smoke_failed = False
                    phase(f"{device}:prepare")
                    mark_execution_cell(report, f"{device}:prepare", "running")
                    if not workload.dry_run:
                        device_manager.reset(
                            cfg["dashboard_device_id"],
                            bootloader=False,
                            allowed_serial_owner="workload",
                        )
                        time.sleep(1.0)
                    mark_execution_cell(report, f"{device}:prepare", "ok")
                    snapshot("running")

                    if workload.serial_adapter_benchmark and not stop_event.is_set():
                        phase(f"{device}:serial_adapter_benchmark")
                        artifact = run_serial_adapter_benchmark_cell(
                            report,
                            workload,
                            cfg,
                            device=device,
                            run_dir=run_dir,
                            stop_event=stop_event,
                            on_phase=on_phase,
                            on_output=on_output,
                        )
                        snapshot("running" if artifact.get("status") == "ok" else "partial")

                    if workload.smoke and not stop_event.is_set():
                        phase(f"{device}:smoke")
                        if execution_cell_completed(report, f"{device}:smoke"):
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
                            snapshot("running")
                        else:
                            mark_execution_cell(report, f"{device}:smoke", "running")
                            before = {p.name for p in RESULTS_DIR.glob("experiment_*.json")} if RESULTS_DIR.exists() else set()
                            base_phase = f"{device}:{workload.data_pipeline}:smoke"
                            tag_prefix = phase_tag_prefix(run_dir, cfg, None, None, smoke=True)
                            smoke_transport = "raw" if workload.data_pipeline == "onchip_online_preproc" else "bitpack"
                            smoke_io_limits = certified_workload_io_limits(cfg, smoke_transport)
                            attempts: list[dict[str, Any]] = []
                            final_rec: dict[str, Any] | None = None
                            last_error: str | None = None
                            for attempt in range(1, 3):
                                if stop_event.is_set():
                                    break
                                attempt_tag_prefix = tag_prefix if attempt == 1 else f"{tag_prefix}retry_{attempt}_"
                                log_path = run_dir / "logs" / (
                                    f"smoke-{device}.log" if attempt == 1 else f"smoke-{device}-attempt{attempt}.log"
                                )
                                if attempt > 1 and not workload.dry_run:
                                    reset_record = device_manager.reset(
                                        cfg["dashboard_device_id"],
                                        bootloader=False,
                                        allowed_serial_owner="workload",
                                    )
                                    if on_output is not None:
                                        on_output(base_phase, f"[smoke retry {attempt}: device reset]\n")
                                    time.sleep(0.5)
                                else:
                                    reset_record = None
                                cmd = build_command(
                                    workload,
                                    cfg,
                                    "UKMNCT_IIoT_FDIA",
                                    "bitpack",
                                    smoke=True,
                                    tag_prefix=attempt_tag_prefix,
                                    mcu_transport=report.get("mcu_transport"),
                                    serial_tuning=selected_serial_adapter_tuning(device_report),
                                )
                                try:
                                    rec = run_command(
                                        cmd,
                                        cwd=PROJECT,
                                        dry_run=workload.dry_run,
                                        log_path=log_path,
                                        stop_event=stop_event,
                                        on_phase=on_phase,
                                        on_output=on_output,
                                        base_phase=base_phase if attempt == 1 else f"{base_phase}:retry:{attempt}",
                                    )
                                    command_failed = False
                                except WorkloadError as exc:
                                    rec = exc.record
                                    command_failed = True
                                    last_error = str(exc)
                                result_bundle = result_metrics_for_phase(
                                    before,
                                    workload.dry_run,
                                    attempt_tag_prefix,
                                    allow_delta_fallback=False,
                                )
                                rec["attempt"] = attempt
                                rec["tag_prefix"] = attempt_tag_prefix
                                rec["serial_adapter_selected_config"] = selected_serial_adapter_tuning(device_report)
                                rec["certified_workload_io_limits"] = smoke_io_limits
                                rec["reset_before_attempt"] = reset_record
                                rec.update(result_bundle_record_fields(result_bundle))
                                attempts.append(rec)
                                if attempt > 1:
                                    append_execution_cell_retry_attempt(report, f"{device}:smoke", rec)
                                update_cell_repetition_summary(
                                    report,
                                    f"{device}:smoke",
                                    metrics=result_bundle["metrics"],
                                    requested=1,
                                    run_index_start=1,
                                    models=["TM_BO"],
                                    dry_run=workload.dry_run,
                                    command_failed=command_failed,
                                )
                                cell = _ledger_cell(report, f"{device}:smoke")
                                smoke_retry_needed = bool(cell_retry_ranges(cell))
                                if not command_failed and not smoke_retry_needed:
                                    final_rec = rec
                                    if attempt > 1:
                                        final_rec["recovered_after_attempt"] = attempt - 1
                                    break
                                if not command_failed:
                                    last_error = "smoke_result_evidence_incomplete"
                                snapshot("partial")
                            device_report["smoke_attempts"] = attempts
                            if final_rec is None:
                                device_report["smoke"] = attempts[-1] if attempts else {"status": "failed"}
                                smoke_cell = _ledger_cell(report, f"{device}:smoke")
                                set_execution_cell_exhaustion_blockers(
                                    report,
                                    f"{device}:smoke",
                                    [
                                        {
                                            "reason": "smoke_failed",
                                            "error": last_error,
                                            "missing_ranges": cell_retry_ranges(smoke_cell),
                                            "attempts": len(attempts),
                                        }
                                    ],
                                )
                                mark_execution_cell(
                                    report,
                                    f"{device}:smoke",
                                    "failed",
                                    error=last_error or "smoke_failed",
                                    tag_prefix=tag_prefix,
                                    log_file=rel(run_dir / "logs" / f"smoke-{device}.log"),
                                    result_files=device_report["smoke"].get("result_files", []),
                                )
                                report["errors"].append(f"{device}: smoke failed")
                                skip_pending_device_cells(report, device, "smoke_failed")
                                snapshot("partial")
                                smoke_failed = True
                            else:
                                device_report["smoke"] = final_rec
                                set_execution_cell_exhaustion_blockers(report, f"{device}:smoke", [])
                                mark_execution_cell(
                                    report,
                                    f"{device}:smoke",
                                    "ok",
                                    tag_prefix=final_rec["tag_prefix"],
                                    log_file=rel(run_dir / "logs" / (
                                        f"smoke-{device}.log"
                                        if final_rec["attempt"] == 1
                                        else f"smoke-{device}-attempt{final_rec['attempt']}.log"
                                    )),
                                    result_files=final_rec["result_files"],
                                )
                                snapshot("running")

                    if workload.study and not smoke_failed and not stop_event.is_set():
                        for dataset in workload.datasets:
                            for transport in effective_transports(workload):
                                phase(f"{device}:{dataset}:{transport}")
                                cell_id = f"{device}:study:{dataset}:{transport}"
                                if execution_cell_completed(report, cell_id):
                                    device_report["study_runs"].append(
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
                                    snapshot("running")
                                    continue
                                mark_execution_cell(report, cell_id, "running")
                                before = {p.name for p in RESULTS_DIR.glob("experiment_*.json")} if RESULTS_DIR.exists() else set()
                                base_phase = f"{device}:{workload.data_pipeline}:{dataset}:{transport}"
                                tag_prefix = phase_tag_prefix(run_dir, cfg, dataset, transport, smoke=False)
                                log_path = run_dir / "logs" / f"study-{device}-{dataset}-{transport}.log"
                                serial_tuning = selected_serial_adapter_tuning(device_report)
                                io_limits = certified_workload_io_limits(cfg, transport)
                                cmd = build_command(
                                    workload,
                                    cfg,
                                    dataset,
                                    transport,
                                    smoke=False,
                                    tag_prefix=tag_prefix,
                                    mcu_transport=report.get("mcu_transport"),
                                    serial_tuning=serial_tuning,
                                )
                                command_failed = False
                                command_error: str | None = None
                                try:
                                    rec = run_command(
                                        cmd,
                                        cwd=PROJECT,
                                        dry_run=workload.dry_run,
                                        log_path=log_path,
                                        stop_event=stop_event,
                                        on_phase=on_phase,
                                        on_output=on_output,
                                        base_phase=base_phase,
                                    )
                                except WorkloadError as exc:
                                    rec = exc.record
                                    command_failed = True
                                    command_error = str(exc)
                                result_bundle = result_metrics_for_phase(
                                    before,
                                    workload.dry_run,
                                    tag_prefix,
                                    allow_delta_fallback=False,
                                )
                                rec.update(
                                    {
                                        "device": device,
                                        "dataset": dataset,
                                        "transport": transport,
                                        "models": workload.models,
                                        "runs": workload.runs,
                                        "seed": workload.seed,
                                        "tag_prefix": tag_prefix,
                                        "serial_adapter_selected_config": serial_tuning,
                                        "certified_workload_io_limits": io_limits,
                                        **result_bundle_record_fields(result_bundle),
                                    }
                                )
                                device_report["study_runs"].append(rec)
                                update_cell_repetition_summary(
                                    report,
                                    cell_id,
                                    metrics=result_bundle["metrics"],
                                    requested=workload.runs,
                                    run_index_start=workload.run_index_start,
                                    models=workload.models,
                                    dry_run=workload.dry_run,
                                    command_failed=command_failed,
                                )
                                retry_ranges = cell_retry_ranges(_ledger_cell(report, cell_id))
                                mark_execution_cell(
                                    report,
                                    cell_id,
                                    "partial" if retry_ranges else "ok",
                                    error=command_error if command_failed and retry_ranges else None,
                                    tag_prefix=tag_prefix,
                                    log_file=rel(log_path),
                                    result_files=rec["result_files"],
                                )
                                retry_attempt_rounds = 0
                                while retry_ranges and retry_attempt_rounds < MAX_REPETITION_RETRY_ATTEMPTS:
                                    retry_attempt_rounds += 1
                                    current_retry_ranges = list(retry_ranges)
                                    retry_ranges = []
                                    for retry_range in current_retry_ranges:
                                        retry_start = retry_range["run_index_start"]
                                        retry_runs = retry_range["runs"]
                                        retry_tag_prefix = f"{tag_prefix}retry_{retry_start}_{retry_runs}_"
                                        retry_log_path = (
                                            run_dir
                                            / "logs"
                                            / f"study-{device}-{dataset}-{transport}-retry-{retry_start}-{retry_runs}.log"
                                        )
                                        retry_cmd = build_command(
                                            workload,
                                            cfg,
                                            dataset,
                                            transport,
                                            smoke=False,
                                            tag_prefix=retry_tag_prefix,
                                            mcu_transport=report.get("mcu_transport"),
                                            runs_override=retry_runs,
                                            run_index_start_override=retry_start,
                                            serial_tuning=serial_tuning,
                                        )
                                        retry_rec: dict[str, Any] = {
                                            "device": device,
                                            "dataset": dataset,
                                            "transport": transport,
                                            "models": workload.models,
                                            "runs": retry_runs,
                                            "run_index_start": retry_start,
                                            "seed": workload.seed,
                                            "tag_prefix": retry_tag_prefix,
                                            "retry_for_cell": cell_id,
                                            "certified_workload_io_limits": io_limits,
                                        }
                                        retry_failed = False
                                        try:
                                            retry_command_rec = run_command(
                                                retry_cmd,
                                                cwd=PROJECT,
                                                dry_run=workload.dry_run,
                                                log_path=retry_log_path,
                                                stop_event=stop_event,
                                                on_phase=on_phase,
                                                on_output=on_output,
                                                base_phase=f"{base_phase}:retry:{retry_start}-{retry_runs}",
                                            )
                                            retry_rec.update(retry_command_rec)
                                            retry_rec.update(
                                                {
                                                    "device": device,
                                                    "dataset": dataset,
                                                    "transport": transport,
                                                    "models": workload.models,
                                                    "runs": retry_runs,
                                                    "run_index_start": retry_start,
                                                    "seed": workload.seed,
                                                    "tag_prefix": retry_tag_prefix,
                                                    "retry_for_cell": cell_id,
                                                    "certified_workload_io_limits": io_limits,
                                                }
                                            )
                                        except WorkloadError as exc:
                                            retry_failed = True
                                            retry_rec.update(exc.record)
                                            retry_rec["error"] = str(exc)
                                        retry_bundle = result_metrics_for_phase(
                                            set(),
                                            workload.dry_run,
                                            retry_tag_prefix,
                                            allow_delta_fallback=False,
                                        )
                                        retry_rec.update(
                                            {
                                                **result_bundle_record_fields(retry_bundle),
                                            }
                                        )
                                        rec.setdefault("retries", []).append(retry_rec)
                                        append_execution_cell_retry_attempt(report, cell_id, retry_rec)
                                        rec["result_files"] = list(
                                            dict.fromkeys(rec["result_files"] + retry_bundle["result_files"])
                                        )
                                        rec["metrics"] = rec["metrics"] + retry_bundle["metrics"]
                                        update_cell_repetition_summary(
                                            report,
                                            cell_id,
                                            metrics=rec["metrics"],
                                            requested=workload.runs,
                                            run_index_start=workload.run_index_start,
                                            models=workload.models,
                                            dry_run=workload.dry_run,
                                            command_failed=retry_failed,
                                        )
                                        cell = _ledger_cell(report, cell_id)
                                        final_status = "partial" if cell_retry_ranges(cell) else "ok"
                                        mark_execution_cell(
                                            report,
                                            cell_id,
                                            final_status,
                                            error=retry_rec.get("error") if retry_failed and final_status != "ok" else None,
                                            tag_prefix=tag_prefix,
                                            log_file=rel(log_path),
                                            result_files=rec["result_files"],
                                        )
                                        if retry_failed:
                                            report["errors"].append(
                                                f"{device}: {dataset}/{transport} retry {retry_start}+{retry_runs} failed"
                                            )
                                        snapshot("partial" if final_status != "ok" else "running")
                                    retry_ranges = cell_retry_ranges(_ledger_cell(report, cell_id))
                                    if (
                                        retry_rec.get("result_discovery") == "tag_prefix_missing"
                                        and not retry_rec.get("result_files")
                                    ):
                                        retry_ranges = []
                                    if retry_failed and not retry_bundle["metrics"]:
                                        retry_ranges = []
                                cell = _ledger_cell(report, cell_id)
                                repetition_summary = (
                                    cell.get("repetition_summary")
                                    if isinstance(cell, dict) and isinstance(cell.get("repetition_summary"), dict)
                                    else None
                                )
                                adapter_study_certification = serial_adapter_certification_from_study(
                                    selected_tuning=serial_tuning,
                                    device=device,
                                    dataset=dataset,
                                    transport=transport,
                                    models=workload.models,
                                    requested_runs=workload.runs,
                                    io_limits=io_limits,
                                    run_record=rec,
                                    result_bundle={
                                        "discovery": rec.get("result_discovery"),
                                        "result_files": rec.get("result_files", []),
                                        "metrics": rec.get("metrics", []),
                                    },
                                    repetition_summary=repetition_summary,
                                )
                                if adapter_study_certification:
                                    rec["serial_adapter_study_certification"] = adapter_study_certification
                                    benchmark = device_report.get("serial_adapter_benchmark")
                                    if isinstance(benchmark, dict):
                                        benchmark.setdefault("study_certifications", []).append(adapter_study_certification)
                                        certifications = [
                                            item
                                            for item in benchmark.get("study_certifications", [])
                                            if isinstance(item, dict)
                                        ]
                                        benchmark["study_certification_status"] = (
                                            "ok"
                                            if certifications
                                            and all(item.get("status") == "ok" for item in certifications)
                                            else "partial"
                                        )
                                remaining_retry_ranges = cell_retry_ranges(cell)
                                if remaining_retry_ranges:
                                    final_status = "failed" if command_failed and not rec["metrics"] else "partial"
                                    set_execution_cell_exhaustion_blockers(
                                        report,
                                        cell_id,
                                        [
                                            {
                                                "reason": command_error or "study_result_evidence_incomplete",
                                                "missing_ranges": remaining_retry_ranges,
                                                "metrics_count": len(rec["metrics"]),
                                                "retry_attempts": len(rec.get("retries", [])),
                                                "max_retry_attempts": MAX_REPETITION_RETRY_ATTEMPTS,
                                                "retry_policy": "retry_missing_ranges_until_confidence_or_budget_exhausted",
                                                "confidence_level": 0.95,
                                            }
                                        ],
                                    )
                                    mark_execution_cell(
                                        report,
                                        cell_id,
                                        final_status,
                                        error=command_error or "study_result_evidence_incomplete",
                                        tag_prefix=tag_prefix,
                                        log_file=rel(log_path),
                                        result_files=rec["result_files"],
                                    )
                                    if not any(err == f"{device}: {dataset}/{transport} study failed" for err in report["errors"]):
                                        report["errors"].append(f"{device}: {dataset}/{transport} study failed")
                                    snapshot("partial")
                                else:
                                    if command_failed:
                                        rec["recovered_after_command_failure"] = True
                                    set_execution_cell_exhaustion_blockers(report, cell_id, [])
                                    mark_execution_cell(
                                        report,
                                        cell_id,
                                        "ok",
                                        tag_prefix=tag_prefix,
                                        log_file=rel(log_path),
                                        result_files=rec["result_files"],
                                    )
                                    snapshot("running")
                finally:
                    release_workload_serial(
                        device_manager,
                        cfg,
                        workload_owner_detail,
                        acquired=workload_lease,
                        on_output=on_output,
                    )
                    if not workload.dry_run:
                        device_report["serial_ownership"]["after"] = device_manager.status(
                            cfg["dashboard_device_id"]
                        ).get("serial_owner")
                    snapshot("running")
            power_down_device(device_manager, cfg, dry_run=workload.dry_run)
            snapshot("running")
    except Exception as exc:
        close_running_execution_cells(report, "failed", error=str(exc))
        persist_execution_ledger(report, run_dir)
        report["finished_at"] = now_iso()
        report["status"] = "failed"
        report["errors"].append(str(exc))
        terminal("failed")
        run_certification(report)
        if on_snapshot is not None:
            on_snapshot(report)
        raise WorkloadRunError(report) from exc

    report["finished_at"] = now_iso()
    report["status"] = "stopped" if stop_event.is_set() else ("partial" if report.get("errors") else "ok")
    if stop_event.is_set():
        close_running_execution_cells(report, "stopped")
    persist_execution_ledger(report, run_dir)
    terminal(report["status"])
    run_certification(report)
    if on_snapshot is not None:
        on_snapshot(report)
    return report
