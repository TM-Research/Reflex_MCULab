"""Persistent job submissions for recoverable experiment runs."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import DATA_DIR, PROJECT_ROOT
from .models import ExperimentDefinition
from .report_schemas import (
    device_profiles_schema_record,
    experiment_job_schema_record,
    metric_catalog_schema_record,
    recovery_contract_schema_record,
    requirement_trace_schema_record,
    transport_abi_schema_record,
    validate_experiment_job_record,
    validate_publication_workload_report,
    validate_recovery_contract,
    validate_workload_report_shape,
    workload_report_schema_record,
)

JOBS_DIR = DATA_DIR / "jobs"
ACTIVE_STATUSES = {"submitted", "starting", "running", "stopping"}
JOB_RECORD_SCHEMA_ID = "experiment-job.v1"
DEFINITION_SCHEMA_ID = "experiment.v1"


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def job_id_for(definition: ExperimentDefinition) -> str:
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    payload = definition.model_dump_json()
    digest = hashlib.sha256(f"{stamp}:{payload}".encode("utf-8")).hexdigest()[:8]
    return f"job_{stamp}_{digest}"


def definition_sha256(definition: ExperimentDefinition) -> str:
    return hashlib.sha256(definition.model_dump_json().encode("utf-8")).hexdigest()


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _project_relative(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(PROJECT_ROOT.resolve()))
    except (OSError, ValueError):
        return path.name


def _file_artifact_ref(path: Path | None, *, root: Path | None = None) -> dict[str, Any] | None:
    if path is None:
        return None
    try:
        resolved = path.resolve()
        if root is not None and not resolved.is_relative_to(root.resolve()):
            return None
    except OSError:
        return None
    ref: dict[str, Any] = {
        "file": resolved.name,
        "path": _project_relative(resolved),
        "exists": resolved.exists(),
    }
    if resolved.exists() and resolved.is_file():
        ref["size_bytes"] = resolved.stat().st_size
        ref["sha256"] = _file_sha256(resolved)
    return ref


def _dir_artifact_ref(path: Path | None, *, root: Path | None = None) -> dict[str, Any] | None:
    if path is None:
        return None
    try:
        resolved = path.resolve()
        if root is not None and not resolved.is_relative_to(root.resolve()):
            return None
    except OSError:
        return None
    return {
        "dir": resolved.name,
        "path": _project_relative(resolved),
        "exists": resolved.exists() and resolved.is_dir(),
    }


def _cell_ids(cells: Any) -> list[str]:
    if not isinstance(cells, list):
        return []
    return [str(cell["id"]) for cell in cells if isinstance(cell, dict) and cell.get("id")]


def _resume_payload(
    *,
    artifact_path: Path | None,
    artifact_sha256: str | None,
    ledger_artifact: dict[str, Any],
    recovery_projection: dict[str, Any],
) -> dict[str, Any] | None:
    if not recovery_projection.get("resume_supported"):
        return None
    source_job_id = None
    if artifact_path is not None:
        suffix = ".workload_report.json"
        name = artifact_path.name
        source_job_id = name[: -len(suffix)] if name.endswith(suffix) else None
    return {
        "schema_id": "experiment-resume-request.v1",
        "schema_version": 1,
        "method": "POST",
        "api": f"/api/experiments/jobs/{source_job_id}/resume" if source_job_id else "/api/experiments/jobs/{job_id}/resume",
        "source_job_id": source_job_id,
        "reuse_policy": "reuse_execution_ledger_cells_from_same_workload_directory_when_plan_sha256_matches",
        "workload_report_sha256": artifact_sha256,
        "execution_ledger_plan_sha256": recovery_projection.get("plan_sha256"),
        "execution_ledger_artifact_sha256": ledger_artifact.get("sha256"),
        "reusable_cell_ids": _cell_ids(recovery_projection.get("reusable_cells")),
        "remaining_cell_ids": _cell_ids(recovery_projection.get("remaining_cells")),
        "failed_cell_ids": _cell_ids(recovery_projection.get("failed_cells")),
        "blocked_cell_ids": _cell_ids(recovery_projection.get("blocked_cells")),
        "ignored_cell_ids": _cell_ids(recovery_projection.get("ignored_cells")),
        "next_run_plan": recovery_projection.get("next_run_plan"),
    }


def _recovery_contract(
    *,
    root: Path,
    artifact_path: Path | None,
    report: dict[str, Any] | None,
    schema_validation: dict[str, Any] | None,
    resume_supported: bool,
) -> dict[str, Any]:
    """Crash-recovery evidence for persisted partial workload artifacts."""
    report = report if isinstance(report, dict) else {}
    schema_validation = schema_validation if isinstance(schema_validation, dict) else {}
    verification_cache = report.get("verification_cache") if isinstance(report.get("verification_cache"), dict) else {}
    verification_cache_schema = (
        verification_cache.get("schema_record")
        if isinstance(verification_cache.get("schema_record"), dict)
        else {}
    )
    ledger_artifact = (
        report.get("execution_ledger_artifact")
        if isinstance(report.get("execution_ledger_artifact"), dict)
        else {}
    )
    root_resolved = root.resolve()
    file_exists = bool(artifact_path and artifact_path.exists())
    root_confined = False
    file_sha256 = None
    file_size = None
    file_name = None
    if artifact_path is not None:
        try:
            resolved = artifact_path.resolve()
            root_confined = resolved.is_relative_to(root_resolved)
            file_name = resolved.name
            if file_exists and root_confined:
                file_sha256 = _file_sha256(resolved)
                file_size = resolved.stat().st_size
        except OSError:
            root_confined = False
    blocking = []
    if not file_exists:
        blocking.append("artifact_file")
    if not root_confined:
        blocking.append("root_confined_artifact")
    if not file_sha256:
        blocking.append("artifact_sha256")
    if not verification_cache_schema.get("sha256"):
        blocking.append("verification_cache_schema_sha256")
    try:
        from .project_workloads import execution_ledger_recovery_projection

        recovery_projection = execution_ledger_recovery_projection(report)
    except Exception:
        recovery_projection = {
            "schema": "esp32-paper-ledger-recovery-projection.v1",
            "status": "missing",
            "cell_count": 0,
            "reusable_count": 0,
            "remaining_count": 0,
            "failed_count": 0,
            "blocked_count": 0,
            "reusable_cells": [],
            "remaining_cells": [],
            "failed_cells": [],
            "blocked_cells": [],
            "resume_supported": False,
        }
    resume_payload = _resume_payload(
        artifact_path=artifact_path,
        artifact_sha256=file_sha256,
        ledger_artifact=ledger_artifact,
        recovery_projection=recovery_projection,
    )
    return {
        "status": "ok" if not blocking else "partial",
        "schema": recovery_contract_schema_record()["id"],
        "schema_record": recovery_contract_schema_record(),
        "resume_supported": bool(resume_supported or recovery_projection.get("resume_supported")),
        "resume_policy": (
            "resume_from_execution_ledger"
            if recovery_projection.get("resume_supported")
            else "manual_rerun_from_partial_evidence"
            if not resume_supported
            else "resume_from_checkpoint"
        ),
        "atomic_artifact_write": True,
        "artifact_root_confined": root_confined,
        "artifact_file": file_name,
        "artifact_size_bytes": file_size,
        "artifact_sha256": file_sha256,
        "schema_validation_status": schema_validation.get("status"),
        "verification_cache_status": verification_cache.get("status"),
        "verification_cache_schema_id": verification_cache_schema.get("id") or verification_cache.get("schema"),
        "verification_cache_schema_sha256": verification_cache_schema.get("sha256"),
        "execution_ledger_status": recovery_projection.get("ledger_status"),
        "execution_ledger_plan_sha256": recovery_projection.get("plan_sha256"),
        "execution_ledger_artifact_path": ledger_artifact.get("path"),
        "execution_ledger_artifact_exists": ledger_artifact.get("exists"),
        "execution_ledger_artifact_size_bytes": ledger_artifact.get("size_bytes"),
        "execution_ledger_artifact_sha256": ledger_artifact.get("sha256"),
        "recovery_projection": recovery_projection,
        "resume_payload": resume_payload,
        "blocking_fields": blocking,
    }


def _workload_summary(definition: ExperimentDefinition) -> dict[str, Any] | None:
    workload = definition.workload
    if workload is None:
        return None
    transports = ["raw"] if workload.data_pipeline == "onchip_online_preproc" else list(workload.transports)
    study_cells = len(workload.datasets) * len(transports) * len(workload.models)
    suite_multiplier = 2 if workload.suite in {"paired_host_raw", "publication_matrix"} and workload.suite_role is None else 1
    return {
        "project": workload.project,
        "schema_version": workload.schema_version,
        "suite": workload.suite,
        "suite_id": workload.suite_id,
        "suite_role": workload.suite_role,
        "device": workload.device,
        "data_pipeline": workload.data_pipeline,
        "online_preproc": workload.online_preproc if workload.data_pipeline == "onchip_online_preproc" else None,
        "stream_transports": transports,
        "smoke": workload.smoke,
        "serial_adapter_benchmark": workload.serial_adapter_benchmark,
        "study": workload.study,
        "models": list(workload.models),
        "datasets": list(workload.datasets),
        "requested_repetitions": workload.runs,
        "run_index_start": workload.run_index_start,
        "expected_study_cells": study_cells if workload.study else 0,
        "expected_suite_jobs": suite_multiplier,
        "expected_suite_study_cells": study_cells * suite_multiplier if workload.study else 0,
        "mcu_transport": workload.mcu_transport,
        "dry_run": workload.dry_run,
    }


def _publication_verification_projection(summary: dict[str, Any]) -> dict[str, Any]:
    profile = (
        summary.get("publication_readiness_profile")
        if isinstance(summary.get("publication_readiness_profile"), dict)
        else {}
    )
    blocking = profile.get("blocking_summary") if isinstance(profile.get("blocking_summary"), dict) else {}
    queue = blocking.get("verification_queue") if isinstance(blocking.get("verification_queue"), list) else []
    next_verification = (
        blocking.get("next_verification")
        if isinstance(blocking.get("next_verification"), dict)
        else (queue[0] if queue and isinstance(queue[0], dict) else None)
    )
    next_hint = (
        next_verification.get("verification_hint")
        if isinstance(next_verification, dict) and isinstance(next_verification.get("verification_hint"), dict)
        else {}
    )
    return {
        "schema": "esp32-paper-publication-verification-projection.v1",
        "publication_ready": profile.get("publication_ready"),
        "blocking_gate_count": profile.get("blocking_gate_count"),
        "queue_count": len(queue),
        "by_status": blocking.get("by_status") if isinstance(blocking.get("by_status"), dict) else {},
        "by_cost_class": blocking.get("by_cost_class") if isinstance(blocking.get("by_cost_class"), dict) else {},
        "hardware_required_count": blocking.get("hardware_required_count"),
        "next_gate": next_verification.get("name") if isinstance(next_verification, dict) else None,
        "next_status": next_verification.get("status") if isinstance(next_verification, dict) else None,
        "next_requirement_id": next_hint.get("requirement_id"),
        "next_command": next_hint.get("verification_command"),
        "next_cache_key": next_hint.get("verification_cache_key"),
        "next_cost_class": next_hint.get("verification_cost_class"),
        "next_hardware_required": next_hint.get("verification_hardware_required"),
        "next_input_sha256": next_hint.get("verification_input_sha256"),
        "next_input_content_address": next_hint.get("verification_input_content_address"),
        "queue": [
            {
                "gate": item.get("name"),
                "status": item.get("status"),
                "requirement_id": (
                    item.get("verification_hint", {}).get("requirement_id")
                    if isinstance(item.get("verification_hint"), dict)
                    else None
                ),
                "cost_class": (
                    item.get("verification_hint", {}).get("verification_cost_class")
                    if isinstance(item.get("verification_hint"), dict)
                    else None
                ),
                "hardware_required": (
                    item.get("verification_hint", {}).get("verification_hardware_required")
                    if isinstance(item.get("verification_hint"), dict)
                    else None
                ),
                "input_sha256": (
                    item.get("verification_hint", {}).get("verification_input_sha256")
                    if isinstance(item.get("verification_hint"), dict)
                    else None
                ),
            }
            for item in queue[:8]
            if isinstance(item, dict)
        ],
    }


def _workload_report_summary(report: dict[str, Any]) -> dict[str, Any]:
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    summary = report.get("summary", {}) if isinstance(report.get("summary"), dict) else {}
    audit = summary.get("evaluation_audit", {}) if isinstance(summary.get("evaluation_audit"), dict) else {}
    verdict = audit.get("verdict", {}) if isinstance(audit.get("verdict"), dict) else {}
    matrix = summary.get("matrix_completeness", {}) if isinstance(summary.get("matrix_completeness"), dict) else {}
    repetition = summary.get("repetition_evidence", {}) if isinstance(summary.get("repetition_evidence"), dict) else {}
    serial = summary.get("serial_certification", {}) if isinstance(summary.get("serial_certification"), dict) else {}
    pipeline_modes = summary.get("pipeline_modes", {}) if isinstance(summary.get("pipeline_modes"), dict) else {}
    transport_evidence = summary.get("transport_performance_evidence", {}) if isinstance(summary.get("transport_performance_evidence"), dict) else {}
    runtime_evidence = summary.get("runtime_phase_evidence", {}) if isinstance(summary.get("runtime_phase_evidence"), dict) else {}
    power_evidence = summary.get("power_evidence", {}) if isinstance(summary.get("power_evidence"), dict) else {}
    resource_evidence = summary.get("resource_efficiency_evidence", {}) if isinstance(summary.get("resource_efficiency_evidence"), dict) else {}
    evidence_matrix = summary.get("evidence_matrix", {}) if isinstance(summary.get("evidence_matrix"), dict) else {}
    recovery_projection = None
    bench_execution_plan_sha256 = None
    try:
        from .project_workloads import bench_execution_plan_sha256 as hash_bench_execution_plan

        bench_plan = report.get("bench_execution_plan") if isinstance(report.get("bench_execution_plan"), dict) else {}
        bench_execution_plan_sha256 = hash_bench_execution_plan(bench_plan) if bench_plan else None
    except Exception:
        bench_execution_plan_sha256 = None
    try:
        from .project_workloads import execution_ledger_recovery_projection

        recovery_projection = execution_ledger_recovery_projection(report)
    except Exception:
        recovery_projection = None
    verification_cache = report.get("verification_cache") if isinstance(report.get("verification_cache"), dict) else {}
    verification_cache_schema = (
        verification_cache.get("schema_record")
        if isinstance(verification_cache.get("schema_record"), dict)
        else {}
    )
    verification_cache_devices = [
        item
        for item in (verification_cache.get("devices") or {}).values()
        if isinstance(item, dict)
    ] if isinstance(verification_cache.get("devices"), dict) else []
    firmware_contract = report.get("firmware_contract") if isinstance(report.get("firmware_contract"), dict) else {}
    zero_overhead = (
        firmware_contract.get("zero_overhead_abi")
        if isinstance(firmware_contract.get("zero_overhead_abi"), dict)
        else {}
    )
    zero_checked_files = (
        zero_overhead.get("checked_files")
        if isinstance(zero_overhead.get("checked_files"), list)
        else []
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
    zero_forbidden_pattern_count = sum(
        len(item.get("forbidden_patterns") or [])
        for item in zero_checked_files
        if isinstance(item, dict) and isinstance(item.get("forbidden_patterns"), list)
    )
    transport_abi = report.get("transport_abi") if isinstance(report.get("transport_abi"), dict) else {}
    runtime_bounds = transport_abi.get("runtime_bounds") if isinstance(transport_abi.get("runtime_bounds"), dict) else {}
    recovery_contract = report.get("recovery_contract") if isinstance(report.get("recovery_contract"), dict) else {}
    raw_schema_validation = report.get("schema_validation") if isinstance(report.get("schema_validation"), dict) else {}
    summary_schema_validation = (
        summary.get("schema_validation", {}) if isinstance(summary.get("schema_validation"), dict) else {}
    )
    schema_validation = raw_schema_validation or summary_schema_validation
    schema_errors = schema_validation.get("errors") if isinstance(schema_validation.get("errors"), list) else []
    evidence_bundle = (
        summary.get("evidence_bundle_index")
        if isinstance(summary.get("evidence_bundle_index"), dict)
        else {}
    )
    execution_ledger_artifact = (
        report.get("execution_ledger_artifact")
        if isinstance(report.get("execution_ledger_artifact"), dict)
        else {}
    )
    schema_hashes = {
        "workload_report_schema": (report.get("schema") or {}).get("sha256")
        if isinstance(report.get("schema"), dict)
        else None,
        "publication_workload_report_schema": summary_schema_validation.get("publication_schema_sha256"),
        "transport_abi_schema": transport_abi.get("schema_sha256"),
        "transport_abi_manifest": transport_abi.get("manifest_sha256"),
        "device_profiles_schema": (report.get("device_profiles") or {}).get("schema_sha256")
        if isinstance(report.get("device_profiles"), dict)
        else None,
        "device_profiles_manifest": (report.get("device_profiles") or {}).get("manifest_sha256")
        if isinstance(report.get("device_profiles"), dict)
        else None,
        "metric_catalog_schema": (report.get("metric_catalog") or {}).get("schema_sha256")
        if isinstance(report.get("metric_catalog"), dict)
        else None,
        "metric_catalog_manifest": (report.get("metric_catalog") or {}).get("manifest_sha256")
        if isinstance(report.get("metric_catalog"), dict)
        else None,
        "requirement_trace_schema": (report.get("requirement_trace") or {}).get("schema_sha256")
        if isinstance(report.get("requirement_trace"), dict)
        else None,
        "requirement_trace_manifest": (report.get("requirement_trace") or {}).get("manifest_sha256")
        if isinstance(report.get("requirement_trace"), dict)
        else None,
        "verification_cache_schema": verification_cache_schema.get("sha256"),
    }
    evidence_hashes = {
        "evidence_bundle": evidence_bundle.get("sha256"),
        "bench_execution_plan": bench_execution_plan_sha256,
        "execution_ledger_artifact": execution_ledger_artifact.get("sha256"),
        "verification_cache_schema": verification_cache_schema.get("sha256"),
        "workload_report_schema": schema_hashes["workload_report_schema"],
        "transport_abi_manifest": schema_hashes["transport_abi_manifest"],
        "device_profiles_manifest": schema_hashes["device_profiles_manifest"],
        "metric_catalog_manifest": schema_hashes["metric_catalog_manifest"],
        "requirement_trace_manifest": schema_hashes["requirement_trace_manifest"],
    }
    transport_abi_validation_status = (
        "failed"
        if any(str(error).startswith("transport_abi_manifest.") for error in schema_errors)
        else schema_validation.get("status")
    )
    device_profile_validation_status = (
        "failed"
        if any(str(error).startswith("device_profiles_manifest.") for error in schema_errors)
        else schema_validation.get("status")
    )
    metric_catalog_validation_status = (
        "failed"
        if any(str(error).startswith("metric_catalog_manifest.") or str(error).startswith("metric_catalog.") for error in schema_errors)
        else schema_validation.get("status")
    )
    requirement_trace_validation_status = (
        "failed"
        if any(str(error).startswith("requirement_trace_manifest.") or str(error).startswith("requirement_trace.") for error in schema_errors)
        else schema_validation.get("status")
    )
    firmware_contract_validation_status = (
        "failed"
        if any(str(error).startswith("firmware_contract.") for error in schema_errors) or firmware_contract.get("status") == "failed"
        else firmware_contract.get("status") or "missing"
    )
    return {
        "schema_id": report.get("schema_id"),
        "schema_version": report.get("schema_version"),
        "workload_schema_id": (report.get("schema") or {}).get("id") if isinstance(report.get("schema"), dict) else None,
        "transport_abi_id": transport_abi.get("id"),
        "transport_abi_manifest_sha256": transport_abi.get("manifest_sha256"),
        "transport_runtime_bounds": {
            "tx_lock_timeout_ms": (runtime_bounds.get("tx_lock_timeout_ms") or {}).get("value")
            if isinstance(runtime_bounds.get("tx_lock_timeout_ms"), dict)
            else None,
            "decoder_max_payload_len": (runtime_bounds.get("decoder_max_payload_len") or {}).get("value")
            if isinstance(runtime_bounds.get("decoder_max_payload_len"), dict)
            else None,
            "decoder_default_capacity_bytes": (runtime_bounds.get("decoder_default_capacity_bytes") or {}).get("value")
            if isinstance(runtime_bounds.get("decoder_default_capacity_bytes"), dict)
            else None,
            "decoder_initial_capacity_cap_bytes": (runtime_bounds.get("decoder_initial_capacity_cap_bytes") or {}).get("value")
            if isinstance(runtime_bounds.get("decoder_initial_capacity_cap_bytes"), dict)
            else None,
        },
        "device_profile_id": (report.get("device_profiles") or {}).get("id")
        if isinstance(report.get("device_profiles"), dict)
        else None,
        "device_profile_manifest_sha256": (report.get("device_profiles") or {}).get("manifest_sha256")
        if isinstance(report.get("device_profiles"), dict)
        else None,
        "metric_catalog_id": (report.get("metric_catalog") or {}).get("id")
        if isinstance(report.get("metric_catalog"), dict)
        else None,
        "metric_catalog_manifest_sha256": (report.get("metric_catalog") or {}).get("manifest_sha256")
        if isinstance(report.get("metric_catalog"), dict)
        else None,
        "requirement_trace_id": (report.get("requirement_trace") or {}).get("id")
        if isinstance(report.get("requirement_trace"), dict)
        else None,
        "requirement_trace_manifest_sha256": (report.get("requirement_trace") or {}).get("manifest_sha256")
        if isinstance(report.get("requirement_trace"), dict)
        else None,
        "firmware_contract_id": firmware_contract.get("schema"),
        "firmware_contract_validation_status": firmware_contract_validation_status,
        "zero_overhead_abi_status": zero_overhead.get("status") or "missing",
        "zero_overhead_abi_checked_file_count": len(zero_checked_files),
        "zero_overhead_abi_public_abi_file_count": sum(
            1
            for item in zero_checked_files
            if isinstance(item, dict) and item.get("category") == "public_abi"
        ),
        "zero_overhead_abi_hot_path_file_count": sum(
            1
            for item in zero_checked_files
            if isinstance(item, dict) and item.get("category") == "hot_path"
        ),
        "zero_overhead_abi_forbidden_pattern_count": zero_forbidden_pattern_count,
        "lean_sdkconfig_status": lean_sdkconfig.get("status") or "missing",
        "lean_sdkconfig_file_count": lean_sdkconfig.get("file_count", len(lean_sdkconfig_files)),
        "lean_sdkconfig_ok_file_count": lean_sdkconfig.get("ok_file_count", 0),
        "lean_sdkconfig_error_count": len(lean_sdkconfig.get("errors") or []),
        "model_runtime_contract_status": model_runtime.get("status") or "missing",
        "model_runtime_model_count": model_runtime.get("model_count", 0),
        "model_runtime_accepts_packed_bits_count": model_runtime.get("accepts_packed_bits_count", 0),
        "model_runtime_c_model_abi": model_runtime.get("c_model_abi"),
        "model_runtime_explicit_runtime_context": model_runtime.get("explicit_runtime_context"),
        "model_runtime_static_arena_admission": model_runtime.get("static_arena_admission"),
        "model_runtime_generic_model_config_extension_contract": model_runtime.get(
            "generic_model_config_extension_contract"
        ),
        "model_runtime_raw_batch_zero_copy_contract": model_runtime.get("raw_batch_zero_copy_contract"),
        "model_runtime_hot_path_no_heap_contract": model_runtime.get("hot_path_no_heap_contract"),
        "schema_validation_status": schema_validation.get("status"),
        "schema_contracts": (
            summary_schema_validation.get("contracts")
            if isinstance(summary_schema_validation.get("contracts"), dict)
            else {}
        ),
        "schema_hashes": schema_hashes,
        "evidence_hashes": evidence_hashes,
        "bench_execution_plan_sha256": bench_execution_plan_sha256,
        "transport_abi_validation_status": transport_abi_validation_status,
        "device_profile_validation_status": device_profile_validation_status,
        "metric_catalog_validation_status": metric_catalog_validation_status,
        "requirement_trace_validation_status": requirement_trace_validation_status,
        "status": report.get("status"),
        "data_pipeline": request.get("data_pipeline"),
        "requested_repetitions": request.get("runs"),
        "result_files": summary.get("result_files"),
        "runs": summary.get("runs"),
        "matrix_status": matrix.get("status"),
        "repetition_status": repetition.get("status"),
        "serial_certification_status": serial.get("status") or verdict.get("serial_transport"),
        "transport_performance_status": transport_evidence.get("status"),
        "runtime_phase_status": runtime_evidence.get("status"),
        "power_evidence_status": power_evidence.get("status"),
        "resource_efficiency_status": resource_evidence.get("status"),
        "verification_cache_status": verification_cache.get("status"),
        "verification_cache_schema_id": verification_cache_schema.get("id") or verification_cache.get("schema"),
        "verification_cache_schema_sha256": verification_cache_schema.get("sha256"),
        "verification_cache_device_count": len(verification_cache_devices),
        "verification_cache_reused_device_count": sum(
            1 for item in verification_cache_devices if item.get("status") == "reused"
        ),
        "verification_cache_build_required_device_count": sum(
            1 for item in verification_cache_devices if item.get("status") == "build_required"
        ),
        "verification_cache_flash_ready_device_count": sum(
            1 for item in verification_cache_devices if item.get("flash_ready") is True
        ),
        "verification_cache_build_skipped_device_count": sum(
            1 for item in verification_cache_devices if item.get("build_skipped") is True
        ),
        "evidence_matrix_status": evidence_matrix.get("status"),
        "evidence_matrix_rows": evidence_matrix.get("rows"),
        "evidence_bundle_status": (
            summary.get("evidence_bundle_status")
            or (
                evidence_bundle.get("status")
                if evidence_bundle
                else None
            )
        ),
        "evidence_bundle_sha256": (
            summary.get("evidence_bundle_sha256")
            or (
                evidence_bundle.get("sha256")
                if evidence_bundle
                else None
            )
        ),
        "recovery_projection": recovery_projection,
        "resume_payload": recovery_contract.get("resume_payload") if isinstance(recovery_contract.get("resume_payload"), dict) else None,
        "recovery_reusable_cells": recovery_projection.get("reusable_count") if isinstance(recovery_projection, dict) else None,
        "recovery_remaining_cells": recovery_projection.get("remaining_count") if isinstance(recovery_projection, dict) else None,
        "recovery_failed_cells": recovery_projection.get("failed_count") if isinstance(recovery_projection, dict) else None,
        "recovery_blocked_cells": recovery_projection.get("blocked_count") if isinstance(recovery_projection, dict) else None,
        "execution_ledger_artifact": execution_ledger_artifact or None,
        "evidence_statuses": {
            "matrix": matrix.get("status"),
            "repetition": repetition.get("status"),
            "serial": serial.get("status") or verdict.get("serial_transport"),
            "transport": transport_evidence.get("status"),
            "runtime": runtime_evidence.get("status"),
            "power": power_evidence.get("status"),
            "resource": resource_evidence.get("status"),
            "raw_onchip": evidence_matrix.get("raw_onchip_status") or verdict.get("raw_onchip"),
            "verification_cache": verification_cache.get("status"),
            "schema": schema_validation.get("status"),
            "transport_abi": transport_abi_validation_status,
            "device_profiles": device_profile_validation_status,
            "metric_catalog": metric_catalog_validation_status,
            "requirement_trace": requirement_trace_validation_status,
            "firmware_contract": firmware_contract_validation_status,
            "model_runtime": model_runtime.get("status") or "missing",
            "zero_overhead_abi": zero_overhead.get("status") or "missing",
            "lean_sdkconfig": lean_sdkconfig.get("status") or "missing",
            "remaining_bench_proof": (
                summary.get("remaining_bench_proof", {}).get("status")
                if isinstance(summary.get("remaining_bench_proof"), dict)
                else None
            ),
            "publication": verdict.get("publication_ready"),
        },
        "raw_onchip_status": evidence_matrix.get("raw_onchip_status") or verdict.get("raw_onchip"),
        "publication_ready": verdict.get("publication_ready"),
        "publication_verification": _publication_verification_projection(summary),
        "pipeline_modes": pipeline_modes,
    }


class JobStore:
    """Small JSON-backed job registry.

    The runner is intentionally still single-flight. This store gives every
    submission a durable schema-versioned envelope, so a crash leaves a clear
    interrupted job instead of only a half-written recording sidecar.
    """

    def __init__(self, root: Path = JOBS_DIR) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, job_id: str) -> Path:
        safe = "".join(c for c in job_id if c.isalnum() or c in "-_")
        return self.root / f"{safe}.json"

    def _log_path(self, job_id: str, stream: str) -> Path:
        safe_job = "".join(c for c in job_id if c.isalnum() or c in "-_")
        safe_stream = "".join(c for c in stream if c.isalnum() or c in "-_") or "workload"
        return self.root / f"{safe_job}.{safe_stream}.log"

    def log_path(self, job_id: str, stream: str) -> Path:
        return self._log_path(job_id, stream)

    def _artifact_path(self, job_id: str, suffix: str) -> Path:
        safe_job = "".join(c for c in job_id if c.isalnum() or c in "-_")
        safe_suffix = "".join(c for c in suffix if c.isalnum() or c in "-_.") or "artifact.json"
        return self.root / f"{safe_job}.{safe_suffix}"

    def _client_request_index_path(self) -> Path:
        return self.root / "client_request_index.json"

    def _safe_client_request_id(self, client_request_id: str) -> str:
        return "".join(c for c in client_request_id.strip() if c.isalnum() or c in "-_:.@")[:180]

    def _read_client_request_index(self) -> dict[str, Any]:
        path = self._client_request_index_path()
        if not path.exists():
            return {}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return {}
        return data if isinstance(data, dict) else {}

    def _write_client_request_index(self, index: dict[str, Any]) -> None:
        path = self._client_request_index_path()
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(index, indent=2, sort_keys=True), encoding="utf-8")
        tmp.replace(path)

    def find_by_client_request_id(self, client_request_id: str | None) -> dict[str, Any] | None:
        if not client_request_id:
            return None
        key = self._safe_client_request_id(client_request_id)
        if not key:
            return None
        entry = self._read_client_request_index().get(key)
        if not isinstance(entry, dict):
            return None
        job_id = entry.get("job_id")
        if not isinstance(job_id, str) or not job_id:
            return None
        try:
            record = self.get(job_id)
        except KeyError:
            return None
        record.setdefault("client_request_id", key)
        record.setdefault("definition_sha256", entry.get("definition_sha256"))
        return record

    def _write(self, record: dict[str, Any]) -> None:
        path = self._path(str(record["job_id"]))
        record.setdefault("schema_id", experiment_job_schema_record()["id"])
        record.setdefault("schema_version", 1)
        record.setdefault("schema", experiment_job_schema_record())
        record.setdefault("kind", "experiment")
        record.setdefault("definition_schema", "ExperimentDefinition")
        record.setdefault("definition_schema_id", DEFINITION_SCHEMA_ID)
        record.setdefault("logs", {})
        record.setdefault("result", {})
        record.setdefault("events", [])
        record.setdefault("recovery", {"resume_supported": False, "recovered": False})
        validation_errors = validate_experiment_job_record(record)
        if validation_errors:
            raise ValueError("invalid experiment job record: " + "; ".join(validation_errors))
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(record, indent=2), encoding="utf-8")
        tmp.replace(path)

    def create_experiment(
        self,
        definition: ExperimentDefinition,
        *,
        source: str = "api",
        client_request_id: str | None = None,
    ) -> dict[str, Any]:
        definition_hash = definition_sha256(definition)
        client_key = self._safe_client_request_id(client_request_id) if client_request_id else None
        if client_key:
            existing = self.find_by_client_request_id(client_key)
            if existing:
                existing_hash = existing.get("definition_sha256")
                if existing_hash != definition_hash:
                    raise ValueError("client_request_id already belongs to a different experiment definition")
                return {**existing, "idempotent_replay": True}
        job_id = job_id_for(definition)
        record = {
            "schema_id": experiment_job_schema_record()["id"],
            "schema_version": 1,
            "schema": experiment_job_schema_record(),
            "job_id": job_id,
            "kind": "experiment",
            "definition_schema": "ExperimentDefinition",
            "definition_schema_id": DEFINITION_SCHEMA_ID,
            "source": source,
            "status": "submitted",
            "created_at": now_iso(),
            "updated_at": now_iso(),
            "definition_sha256": definition_hash,
            "client_request_id": client_key,
            "recovery": {
                "resume_supported": False,
                "recovered": False,
            },
            "workload": _workload_summary(definition),
            "definition": definition.model_dump(mode="json"),
            "logs": {},
            "result": {},
            "events": [
                {"at": now_iso(), "status": "submitted", "message": "Job submitted"},
            ],
        }
        self._write(record)
        if client_key:
            index = self._read_client_request_index()
            index[client_key] = {
                "job_id": job_id,
                "definition_sha256": definition_hash,
                "created_at": record["created_at"],
                "source": source,
            }
            self._write_client_request_index(index)
        return record

    def append_log(self, job_id: str | None, stream: str, text: str) -> dict[str, Any] | None:
        if not job_id or not text:
            return None
        try:
            record = self.get(job_id)
        except KeyError:
            return None
        path = self._log_path(job_id, stream)
        offset = path.stat().st_size if path.exists() else 0
        with path.open("a", encoding="utf-8") as fh:
            fh.write(text)
        size = path.stat().st_size
        logs = record.setdefault("logs", {})
        logs[stream] = {"file": path.name, "size_bytes": size, "updated_at": now_iso()}
        record["updated_at"] = now_iso()
        self._write(record)
        return {"job_id": job_id, "stream": stream, "offset": offset, "next_offset": size, "text": text, "eof": False}

    def record_workload_artifacts(
        self,
        job_id: str | None,
        *,
        run_id: str | None = None,
        run_base: str | None = None,
        csv_file: str | None = None,
        meta_file: str | None = None,
        uart_log_file: str | None = None,
        workload_run_dir: str | None = None,
        workload_report_file: str | None = None,
        execution_ledger_artifact: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        if not job_id:
            return None
        try:
            record = self.get(job_id)
        except KeyError:
            return None
        artifacts = record.setdefault("workload_artifacts", {})
        artifacts.setdefault("schema_id", "experiment-workload-artifacts.v1")
        artifacts.setdefault("schema_version", 1)
        artifacts["updated_at"] = now_iso()
        if run_id:
            record["run_id"] = run_id
            artifacts["run_id"] = run_id
        if run_base:
            record["run_base"] = run_base
            artifacts["run_base"] = run_base

        data_file_fields = {
            "csv": csv_file,
            "meta": meta_file,
            "uart_log": uart_log_file,
        }
        for key, name in data_file_fields.items():
            if not name:
                continue
            path = DATA_DIR / Path(str(name)).name
            ref = _file_artifact_ref(path, root=DATA_DIR)
            if ref:
                artifacts[key] = ref
                record[f"{key}_file" if key != "uart_log" else "uart_log_file"] = ref["file"]

        if workload_run_dir:
            path = DATA_DIR / Path(str(workload_run_dir)).name
            ref = _dir_artifact_ref(path, root=DATA_DIR)
            if ref:
                artifacts["workload_run_dir"] = ref
                record["workload_run_dir"] = ref["dir"]

        log_meta = record.get("logs", {}).get("workload") if isinstance(record.get("logs"), dict) else None
        if isinstance(log_meta, dict) and log_meta.get("file"):
            ref = _file_artifact_ref(self.root / str(log_meta["file"]), root=self.root)
            if ref:
                artifacts["workload_log"] = ref

        if workload_report_file:
            ref = _file_artifact_ref(self.root / Path(str(workload_report_file)).name, root=self.root)
            if ref:
                artifacts["workload_report"] = ref

        if isinstance(execution_ledger_artifact, dict):
            ledger = {
                "path": execution_ledger_artifact.get("path"),
                "exists": execution_ledger_artifact.get("exists"),
                "size_bytes": execution_ledger_artifact.get("size_bytes"),
                "sha256": execution_ledger_artifact.get("sha256"),
            }
            artifacts["execution_ledger"] = {
                key: value for key, value in ledger.items() if value is not None
            }

        record["workload_artifacts"] = artifacts
        record["updated_at"] = now_iso()
        self._write(record)
        return artifacts

    def _reconcile_log_metadata(self, record: dict[str, Any]) -> dict[str, Any]:
        job_id = record.get("job_id")
        if not isinstance(job_id, str) or not job_id:
            return record
        logs = record.get("logs")
        if not isinstance(logs, dict):
            return record
        for stream, meta in list(logs.items()):
            if not isinstance(stream, str) or not isinstance(meta, dict):
                continue
            file_name = meta.get("file")
            path = self.root / str(file_name) if isinstance(file_name, str) and file_name else self._log_path(job_id, stream)
            try:
                resolved = path.resolve()
                if not resolved.is_relative_to(self.root.resolve()) or not resolved.exists() or not resolved.is_file():
                    continue
                size = resolved.stat().st_size
            except OSError:
                continue
            meta["file"] = resolved.name
            meta["size_bytes"] = size
            meta.setdefault("updated_at", record.get("updated_at") or now_iso())
            meta["metadata_reconciled"] = True
        return record

    def write_workload_report(self, job_id: str | None, report: dict[str, Any]) -> dict[str, Any] | None:
        if not job_id:
            return None
        try:
            record = self.get(job_id)
        except KeyError:
            return None
        path = self._artifact_path(job_id, "workload_report.json")
        report_with_validation = {
            **report,
            "schema": workload_report_schema_record(),
            "transport_abi": transport_abi_schema_record(),
            "device_profiles": device_profiles_schema_record(),
            "metric_catalog": metric_catalog_schema_record(),
            "requirement_trace": requirement_trace_schema_record(),
        }
        validation_errors = validate_workload_report_shape(report_with_validation)
        publication_candidate = {
            **report_with_validation,
            "schema_validation": {
                "status": "ok" if not validation_errors else "failed",
                "errors": validation_errors,
                "publication_status": "not_requested",
                "publication_errors": [],
                "publication_error_count": 0,
                "publication_dry_run": True,
            },
        }
        publication_errors = validate_publication_workload_report(publication_candidate)
        report_with_validation = {
            **publication_candidate,
            "schema_validation": {
                "status": "ok" if not validation_errors else "failed",
                "errors": validation_errors,
                "publication_status": "ok" if not publication_errors else "not_ready",
                "publication_errors": publication_errors,
                "publication_error_count": len(publication_errors),
                "publication_dry_run": True,
            },
        }
        persisted_validation_errors = validate_workload_report_shape(report_with_validation)
        if persisted_validation_errors != validation_errors:
            publication_candidate = {
                **report_with_validation,
                "schema_validation": {
                    "status": "ok" if not persisted_validation_errors else "failed",
                    "errors": persisted_validation_errors,
                    "publication_status": "not_requested",
                    "publication_errors": [],
                    "publication_error_count": 0,
                    "publication_dry_run": True,
                },
            }
            publication_errors = validate_publication_workload_report(publication_candidate)
            report_with_validation["schema_validation"] = {
                "status": "ok" if not persisted_validation_errors else "failed",
                "errors": persisted_validation_errors,
                "publication_status": "ok" if not publication_errors else "not_ready",
                "publication_errors": publication_errors,
                "publication_error_count": len(publication_errors),
                "publication_dry_run": True,
            }
        try:
            from .project_workloads import build_schema_validation_summary

            report_with_validation.setdefault("summary", {})
            if isinstance(report_with_validation["summary"], dict):
                report_with_validation["summary"]["schema_validation"] = build_schema_validation_summary(
                    report_with_validation
                )
        except Exception:
            pass
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(report_with_validation, indent=2), encoding="utf-8")
        tmp.replace(path)
        recovery_contract = _recovery_contract(
            root=self.root,
            artifact_path=path,
            report=report_with_validation,
            schema_validation=report_with_validation["schema_validation"],
            resume_supported=bool(record.get("recovery", {}).get("resume_supported"))
            if isinstance(record.get("recovery"), dict)
            else False,
        )
        recovery_errors = validate_recovery_contract(recovery_contract)
        if recovery_errors:
            raise ValueError("invalid recovery contract: " + "; ".join(recovery_errors))
        artifact = {
            "file": path.name,
            "size_bytes": path.stat().st_size,
            "sha256": recovery_contract.get("artifact_sha256"),
            "updated_at": now_iso(),
            "status": report.get("status"),
            "schema": report_with_validation["schema"],
            "transport_abi": report_with_validation["transport_abi"],
            "device_profiles": report_with_validation["device_profiles"],
            "metric_catalog": report_with_validation["metric_catalog"],
            "requirement_trace": report_with_validation["requirement_trace"],
            "schema_validation": report_with_validation["schema_validation"],
            "summary": _workload_report_summary(report_with_validation),
            "recovery_contract": recovery_contract,
        }
        artifact["summary"]["recovery_contract_status"] = recovery_contract["status"]
        artifact["summary"]["recovery_artifact_sha256"] = recovery_contract.get("artifact_sha256")
        artifact["summary"]["resume_payload"] = recovery_contract.get("resume_payload")
        result = record.setdefault("result", {})
        result["partial_workload_report"] = artifact
        result["workload_summary"] = artifact["summary"]
        record["updated_at"] = now_iso()
        self._write(record)
        self.record_workload_artifacts(
            job_id,
            workload_report_file=path.name,
            execution_ledger_artifact=report_with_validation.get("execution_ledger_artifact")
            if isinstance(report_with_validation.get("execution_ledger_artifact"), dict)
            else None,
        )
        return artifact

    def _workload_run_dir_from_record(self, record: dict[str, Any]) -> str | None:
        value = record.get("workload_run_dir")
        if isinstance(value, str) and value:
            return value
        result = record.get("result") if isinstance(record.get("result"), dict) else {}
        meta_file = result.get("meta_file")
        if isinstance(meta_file, str) and meta_file.endswith(".json"):
            return f"{meta_file[:-5]}.workload"
        run_id = record.get("run_id")
        definition = record.get("definition") if isinstance(record.get("definition"), dict) else {}
        name = str(definition.get("name") or "experiment")
        safe_name = "".join(c if c.isalnum() or c in "-_" else "_" for c in name)[:40]
        if isinstance(run_id, str) and run_id:
            return f"{run_id}_{safe_name}.workload"
        return None

    def _source_recovery_contract(self, record: dict[str, Any]) -> dict[str, Any]:
        result = record.get("result") if isinstance(record.get("result"), dict) else {}
        partial = result.get("partial_workload_report") if isinstance(result.get("partial_workload_report"), dict) else {}
        contract = partial.get("recovery_contract") if isinstance(partial.get("recovery_contract"), dict) else None
        if contract:
            return contract
        recovery = record.get("recovery") if isinstance(record.get("recovery"), dict) else {}
        recovered = (
            recovery.get("recovered_workload_report")
            if isinstance(recovery.get("recovered_workload_report"), dict)
            else {}
        )
        contract = recovered.get("recovery_contract") if isinstance(recovered.get("recovery_contract"), dict) else None
        return contract or {}

    def create_resume_experiment(
        self,
        source_job_id: str,
        *,
        client_request_id: str | None = None,
    ) -> dict[str, Any]:
        source = self.get(source_job_id)
        definition_data = source.get("definition") if isinstance(source.get("definition"), dict) else None
        if not definition_data:
            raise ValueError("source job has no experiment definition")
        definition = ExperimentDefinition.model_validate(definition_data)
        contract = self._source_recovery_contract(source)
        payload = contract.get("resume_payload") if isinstance(contract.get("resume_payload"), dict) else None
        projection = contract.get("recovery_projection") if isinstance(contract.get("recovery_projection"), dict) else {}
        if not payload or not contract.get("resume_supported"):
            raise ValueError("source job has no resumable execution ledger")
        workload_run_dir = self._workload_run_dir_from_record(source)
        record = self.create_experiment(
            definition,
            source=f"resume:{source_job_id}",
            client_request_id=client_request_id,
        )
        if record.get("idempotent_replay"):
            return record
        resume_request = {
            **payload,
            "source_job_id": source_job_id,
            "source_definition_sha256": source.get("definition_sha256"),
            "workload_run_dir": workload_run_dir,
            "reusable_count": projection.get("reusable_count", len(payload.get("reusable_cell_ids", []))),
            "remaining_count": projection.get("remaining_count", len(payload.get("remaining_cell_ids", []))),
        }
        record["resumes_job_id"] = source_job_id
        record["resume_request"] = resume_request
        record["workload_run_dir"] = workload_run_dir
        record["recovery"] = {
            "resume_supported": True,
            "recovered": False,
            "resumes_job_id": source_job_id,
            "resume_policy": contract.get("resume_policy"),
            "resume_request": resume_request,
        }
        record.setdefault("events", []).append(
            {
                "at": now_iso(),
                "status": "submitted",
                "message": f"Resume submitted from {source_job_id}",
            }
        )
        self._write(record)
        return record

    def read_log(self, job_id: str, stream: str, offset: int = 0, limit: int = 65_536) -> dict[str, Any]:
        path = self._log_path(job_id, stream)
        if not path.exists():
            return {
                "job_id": job_id,
                "stream": stream,
                "offset": offset,
                "next_offset": offset,
                "size_bytes": 0,
                "text": "",
                "eof": True,
            }
        size = path.stat().st_size
        start = max(0, min(int(offset), size))
        max_len = max(0, min(int(limit), 262_144))
        with path.open("rb") as fh:
            fh.seek(start)
            data = fh.read(max_len)
            next_offset = fh.tell()
        return {
            "job_id": job_id,
            "stream": stream,
            "offset": start,
            "next_offset": next_offset,
            "size_bytes": size,
            "text": data.decode("utf-8", errors="replace"),
            "eof": next_offset >= size,
        }

    def list_log_streams(self, job_id: str) -> list[dict[str, Any]]:
        record = self.get(job_id)
        streams: dict[str, dict[str, Any]] = {}
        logs = record.get("logs")
        if isinstance(logs, dict):
            for stream, meta in logs.items():
                if not isinstance(stream, str) or not isinstance(meta, dict):
                    continue
                streams[stream] = {
                    "stream": stream,
                    "file": meta.get("file"),
                    "size_bytes": int(meta.get("size_bytes") or 0),
                    "updated_at": meta.get("updated_at"),
                }
        for path in self.root.glob(f"{''.join(c for c in job_id if c.isalnum() or c in '-_')}.*.log"):
            parts = path.name.rsplit(".", 2)
            if len(parts) != 3 or parts[2] != "log":
                continue
            stream = parts[1]
            streams.setdefault(
                stream,
                {
                    "stream": stream,
                    "file": path.name,
                    "size_bytes": path.stat().st_size,
                    "updated_at": None,
                },
            )
        return sorted(streams.values(), key=lambda item: (item["stream"] != "workload", item["stream"]))

    def get(self, job_id: str) -> dict[str, Any]:
        path = self._path(job_id)
        if not path.exists():
            raise KeyError(job_id)
        return self._reconcile_log_metadata(json.loads(path.read_text(encoding="utf-8")))

    def update(self, job_id: str | None, *, status: str | None = None, message: str | None = None, **fields: Any) -> None:
        if not job_id:
            return
        try:
            record = self.get(job_id)
        except KeyError:
            return
        if status is not None:
            record["status"] = status
        record["updated_at"] = now_iso()
        for key, value in fields.items():
            if value is not None:
                record[key] = value
        if message or status:
            record.setdefault("events", []).append(
                {"at": now_iso(), "status": status or record.get("status"), "message": message or status or ""}
            )
        self._write(record)

    def heartbeat(
        self,
        job_id: str | None,
        *,
        phase: str,
        message: str | None = None,
        status: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        if not job_id:
            return
        at = now_iso()
        lifecycle = {
            "phase": phase,
            "message": message or phase,
            "updated_at": at,
            "heartbeat_at": at,
        }
        if isinstance(details, dict):
            lifecycle["details"] = details
        fields: dict[str, Any] = {
            "lifecycle": lifecycle,
            "heartbeat_at": at,
            "last_heartbeat_at": at,
        }
        if details is not None:
            fields["lifecycle_details"] = details
        self.update(job_id, status=status, message=message or phase, **fields)

    def list(self, limit: int = 100) -> list[dict[str, Any]]:
        records = []
        for path in sorted(self.root.glob("*.json"), reverse=True):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not isinstance(data, dict) or "job_id" not in data:
                continue
            records.append(self._reconcile_log_metadata(data))
            if len(records) >= limit:
                break
        return records

    def _recovered_workload_report(self, record: dict[str, Any]) -> dict[str, Any] | None:
        result = record.get("result") if isinstance(record.get("result"), dict) else {}
        partial = result.get("partial_workload_report") if isinstance(result.get("partial_workload_report"), dict) else {}
        file_name = partial.get("file")
        if not file_name:
            return None
        path = (self.root / str(file_name)).resolve()
        try:
            if not path.is_relative_to(self.root.resolve()) or not path.exists():
                return None
        except OSError:
            return None
        summary = partial.get("summary") if isinstance(partial.get("summary"), dict) else {}
        try:
            persisted_report = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            recovery_contract = _recovery_contract(
                root=self.root,
                artifact_path=path,
                report={},
                schema_validation=partial.get("schema_validation") if isinstance(partial.get("schema_validation"), dict) else {},
                resume_supported=bool(record.get("recovery", {}).get("resume_supported"))
                if isinstance(record.get("recovery"), dict)
                else False,
            )
            recovery_contract["status"] = "partial"
            if "artifact_json" not in recovery_contract["blocking_fields"]:
                recovery_contract["blocking_fields"].append("artifact_json")
            return {
                "file": path.name,
                "size_bytes": path.stat().st_size if path.exists() else None,
                "sha256": recovery_contract.get("artifact_sha256"),
                "status": partial.get("status"),
                "updated_at": partial.get("updated_at"),
                "summary": summary,
                "recovery_contract": recovery_contract,
                "schema_validation_status": (partial.get("schema_validation") or {}).get("status")
                if isinstance(partial.get("schema_validation"), dict)
                else None,
            }
        recovery_contract = _recovery_contract(
            root=self.root,
            artifact_path=path,
            report=persisted_report,
            schema_validation=partial.get("schema_validation") if isinstance(partial.get("schema_validation"), dict) else {},
            resume_supported=bool(record.get("recovery", {}).get("resume_supported"))
            if isinstance(record.get("recovery"), dict)
            else False,
        )
        return {
            "file": path.name,
            "size_bytes": path.stat().st_size,
            "sha256": recovery_contract.get("artifact_sha256"),
            "status": partial.get("status"),
            "updated_at": partial.get("updated_at"),
            "summary": summary,
            "recovery_contract": recovery_contract,
            "schema_validation_status": (partial.get("schema_validation") or {}).get("status")
            if isinstance(partial.get("schema_validation"), dict)
            else None,
        }

    def recover_stale(self) -> int:
        recovered = 0
        for record in self.list(limit=10_000):
            if record.get("status") not in ACTIVE_STATUSES:
                continue
            previous_status = record.get("status")
            previous_lifecycle = record.get("lifecycle") if isinstance(record.get("lifecycle"), dict) else None
            recovered_report = self._recovered_workload_report(record)
            heartbeat_at = now_iso()
            record["status"] = "interrupted"
            record["updated_at"] = heartbeat_at
            record["heartbeat_at"] = heartbeat_at
            record["last_heartbeat_at"] = heartbeat_at
            record["lifecycle"] = {
                "phase": "interrupted_recovery",
                "message": "Marked interrupted during dashboard startup recovery",
                "updated_at": heartbeat_at,
                "heartbeat_at": heartbeat_at,
                "previous_lifecycle": previous_lifecycle,
            }
            record["recovery"] = {
                "resume_supported": False,
                "recovered": True,
                "recovered_at": heartbeat_at,
                "previous_status": previous_status,
                "previous_lifecycle": previous_lifecycle,
                "partial_result_available": recovered_report is not None,
                "recovered_workload_report": recovered_report,
            }
            record.setdefault("events", []).append(
                {
                    "at": heartbeat_at,
                    "status": "interrupted",
                    "message": "Marked interrupted during dashboard startup recovery",
                }
            )
            self._write(record)
            recovered += 1
        return recovered
