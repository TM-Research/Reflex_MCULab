"""Auto-split layer 2 of project_workloads (topological)."""
from __future__ import annotations
import hashlib
import json
import re
import sys as _sys
from datetime import datetime
from pathlib import Path
from typing import Any
from jsonschema import Draft202012Validator
from ..config import PROJECT_ROOT

from .layer1 import *  # noqa: F401,F403
from .layer1 import _read_json, _stable_json_sha256, _bench_execution_plan_sha256, _esp32_paper_project, _trace_path_covers, _json_path, _validate_publication_blocking_summary, _valid_sha256, _non_placeholder, _validate_physical_fault_drill_operator_evidence, _validate_fault_drill_report_semantics, _certifying_bench_power_phase, _numbers_match, _validate_frame_accounting_summary, _validate_fault_counter_summary, _validate_efficiency_threshold_summary, _resource_counter_value, _resource_row_has_evidence, _resource_row_is_certifying, _raw_onchip_requested, _raw_attestation_is_certifying, _validate_raw_onchip_consistency, _validate_repetition_evidence_consistency, _statistical_rigor_status_for_row, _validate_statistical_rigor_consistency, _run_lineage_status_for_row, _validate_run_lineage_consistency, _summary_stat_mean_value, _row_display_id_for_validation, _row_power_dispersion_for_validation, _comparison_ratio_for_validation, _comparison_diff_for_validation, _row_by_result_file, _dict_node, _validate_comparison_deltas, _validate_pipeline_comparison_consistency, _row_run_indices_for_validation, _row_pairing_lineage_for_validation, _pairing_lineage_key_for_validation, _pipeline_compare_key_for_validation, _pipeline_pairing_key_record_for_validation, _mcu_transport_compare_key_for_validation, _mcu_transport_pairing_key_record_for_validation, _pipeline_near_miss_base_key_for_validation, _mcu_transport_near_miss_base_key_for_validation, _row_publication_blockers_for_validation, _row_ref_for_pairing_diagnostic_validation, _pairing_identity_differences_for_validation, _near_miss_reasons_for_validation, _build_pairing_near_misses_for_validation, _rs, _validate_pairing_diagnostic_consistency, _validate_label_contract_consistency, _validate_pipeline_mode_consistency, _validate_matrix_completeness_consistency, _validate_evaluation_audit_consistency, _validate_publication_evidence_partition_consistency, _validate_publication_verification_projection_consistency, _validate_verification_cache_summary_consistency, _validate_recovery_summary_consistency, _validate_summary_status_alias_consistency, _validate_evidence_bundle_index_consistency, _validate_summary_hash_projection_consistency, _validate_serial_availability_consistency, _validate_mcu_transport_readiness_consistency, _iso_elapsed_for_validation, _duration_for_validation, _validate_wall_clock_summary_consistency  # noqa: F401

def validate_requirement_trace(
    manifest: dict[str, Any] | None = None,
    schema: dict[str, Any] | None = None,
) -> list[str]:
    manifest = manifest if manifest is not None else requirement_trace_manifest()
    schema = schema if schema is not None else requirement_trace_schema()
    errors = [
        f"{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(schema).iter_errors(manifest)
    ]
    requirements = manifest.get("requirements") if isinstance(manifest.get("requirements"), list) else []
    ids = [item.get("id") for item in requirements if isinstance(item, dict)]
    duplicates = sorted({req_id for req_id in ids if req_id and ids.count(req_id) > 1})
    for req_id in duplicates:
        errors.append(f"requirements.{req_id} must be unique")
    required_ids = {
        "REQ-FIVE-DEVICE-ESPIDF",
        "REQ-TRANSPORT-ABI",
        "REQ-TRANSPORT-PERFORMANCE",
        "REQ-METRIC-PROVENANCE",
        "REQ-RAW-ONCHIP",
        "REQ-RUNTIME-PHASES",
        "REQ-MODEL-RUNTIME",
        "REQ-POWER-ENERGY",
        "REQ-RESOURCE-EFFICIENCY",
        "REQ-CROSS-JOB-COMPARISON-EVIDENCE",
        "REQ-HARDWARE-FAULT-DRILLS",
        "REQ-CRASH-RECOVERY",
    }
    for req_id in sorted(required_ids - set(ids)):
        errors.append(f"requirements must include {req_id}")
    requirements_by_id = {
        str(item.get("id")): item
        for item in requirements
        if isinstance(item, dict) and item.get("id")
    }
    gate_owners: dict[str, list[str]] = {}
    all_evidence_paths: set[str] = set()
    for item in requirements:
        if not isinstance(item, dict):
            continue
        req_id = item.get("id")
        evidence_paths = item.get("evidence_paths") if isinstance(item.get("evidence_paths"), list) else []
        all_evidence_paths.update(str(path) for path in evidence_paths if path)
        frontend_paths = item.get("frontend_paths") if isinstance(item.get("frontend_paths"), list) else []
        if not frontend_paths:
            errors.append(f"{req_id}.frontend_paths must include at least one frontend-visible view")
        publication_gates = item.get("publication_gates") if isinstance(item.get("publication_gates"), list) else []
        duplicate_gates = sorted({gate for gate in publication_gates if gate and publication_gates.count(gate) > 1})
        for gate in duplicate_gates:
            errors.append(f"{req_id}.publication_gates.{gate} must be unique")
        for gate in publication_gates:
            gate_owners.setdefault(str(gate), []).append(str(req_id))
        duplicate_paths = sorted({path for path in evidence_paths if path and evidence_paths.count(path) > 1})
        for path in duplicate_paths:
            errors.append(f"{req_id}.evidence_paths.{path} must be unique")
        for step in item.get("verification_steps", []):
            if not isinstance(step, dict):
                continue
            if not step.get("cache_key"):
                errors.append(f"{req_id}.verification_steps cache_key is required")
            for field in ("command", "cache_key", "wall_clock_policy"):
                value = str(step.get(field) or "").strip()
                if value.lower() in {"todo", "tbd", "unknown", "n/a", "none"}:
                    errors.append(f"{req_id}.verification_steps.{field} must not be placeholder")
            for proof in step.get("proves", []):
                value = str(proof or "").strip()
                if value.lower() in {"todo", "tbd", "unknown", "n/a", "none"}:
                    errors.append(f"{req_id}.verification_steps.proves must not contain placeholders")
        proves = [
            str(value)
            for step in item.get("verification_steps", [])
            if isinstance(step, dict)
            for value in step.get("proves", [])
        ]
        if item.get("id") == "REQ-FIVE-DEVICE-ESPIDF":
            for path in (
                "workload_report.firmware_contract",
                "workload_report.firmware_contract.zero_overhead_abi",
                "workload_report.firmware_contract.zero_overhead_abi.checked_files",
                "workload_report.firmware_contract.lean_sdkconfig",
                "workload_report.firmware_contract.lean_sdkconfig.files",
                "summary.schema_validation.lean_sdkconfig_status",
                "summary.schema_validation.lean_sdkconfig_file_count",
                "summary.schema_validation.lean_sdkconfig_ok_file_count",
                "summary.schema_validation.lean_sdkconfig_error_count",
                "summary.evidence_matrix.lean_sdkconfig_status",
                "summary.evidence_matrix.lean_sdkconfig_file_count",
                "summary.evidence_matrix.lean_sdkconfig_ok_file_count",
                "summary.evidence_matrix.lean_sdkconfig_error_count",
                "summary.schema_validation.zero_overhead_abi_status",
                "summary.schema_validation.zero_overhead_abi_checked_file_count",
                "summary.schema_validation.zero_overhead_abi_hot_path_file_count",
                "summary.schema_validation.zero_overhead_abi_forbidden_pattern_count",
                "summary.evidence_matrix.zero_overhead_abi_status",
                "summary.evidence_matrix.zero_overhead_abi_checked_file_count",
                "summary.evidence_matrix.zero_overhead_abi_hot_path_file_count",
                "summary.evidence_matrix.zero_overhead_abi_forbidden_pattern_count",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-FIVE-DEVICE-ESPIDF.evidence_paths must include {path}")
            for proof in (
                "framework=espidf only",
                "exact five lean envs",
                "compile-time Arduino blockers",
                "portable platform ABI",
                "transport ABI mirror",
                "protocol wire ABI mirror",
                "zero-overhead command ABI",
                "zero-overhead summary audit",
                "frontend-visible zero-overhead audit",
                "lean generated sdkconfig audit",
                "no virtual dispatch in public ABI",
                "no dynamic allocation in command/transport hot paths",
            ):
                if proof not in proves:
                    errors.append(f"REQ-FIVE-DEVICE-ESPIDF.verification_steps must prove {proof}")
        if item.get("id") == "REQ-TRANSPORT-ABI":
            if "workload_report.transport_abi.runtime_bounds" not in evidence_paths:
                errors.append("REQ-TRANSPORT-ABI.evidence_paths must include workload_report.transport_abi.runtime_bounds")
            if "runtime bounds" not in proves:
                errors.append("REQ-TRANSPORT-ABI.verification_steps must prove runtime bounds")
        if item.get("id") == "REQ-TRANSPORT-PERFORMANCE":
            for path in (
                "summary.metrics[].transport_health.protocol_payload_efficiency",
                "summary.metrics[].transport_health.effective_payload_bps",
                "summary.metrics[].transport_health.theoretical_payload_bps",
                "summary.metrics[].transport_health.payload_bps_gap_ratio",
                "summary.metrics[].transport_health.payload_bps_gap",
                "summary.metrics[].transport_health.host_tx_bytes",
                "summary.metrics[].transport_health.bytes_per_sample",
                "summary.metrics[].transport_health.protocol_payload_bytes",
                "summary.metrics[].transport_health.protocol_overhead_bytes",
                "summary.metrics[].transport_health.protocol_overhead_bytes_per_frame",
                "summary.metrics[].transport_health.host_write_elapsed_s",
                "summary.metrics[].transport_health.host_write_calls",
                "summary.metrics[].transport_health.host_write_latency_ms",
                "summary.metrics[].transport_health.host_read_latency_ms",
                "summary.metrics[].transport_health.ack_latency_ms",
                "summary.metrics[].transport_health.done_latency_ms",
                "summary.metrics[].transport_health.sync_silence_retries",
                "summary.metrics[].transport_health.sync_silence_resend_interval_ms",
                "summary.metrics[].transport_health.sync_incomplete_retries",
                "summary.metrics[].transport_health.sync_timeout_count",
                "summary.metrics[].transport_health.sync_incomplete_backoff_ms",
                "summary.metrics[].transport_health.transport_service_frame_budget",
                "summary.metrics[].transport_health.zero_copy_hot_path_count",
                "summary.metrics[].transport_health.bounded_copy_path_count",
                "summary.metrics[].transport_health.bounded_copy_max_payload_bytes",
                "summary.metrics[].transport_health.max_tx_writes_per_frame",
                "summary.metrics[].transport_health.coalesced_payload_max_bytes",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-TRANSPORT-PERFORMANCE.evidence_paths must include {path}")
            for proof in (
                "payload efficiency",
                "effective payload bps",
                "theoretical payload bps",
                "payload gap ratio",
                "payload gap bps",
                "host tx bytes",
                "bytes per sample",
                "protocol payload bytes",
                "protocol overhead bytes",
                "ABI overhead per frame",
                "host write overhead",
                "host write calls",
                "host write latency",
                "host read latency",
                "ACK latency",
                "DONE latency",
                "sync silence retries",
                "sync silence resend interval",
                "sync incomplete retries",
                "sync timeout count",
                "sync incomplete backoff",
                "transport service frame budget",
                "zero-copy hot path count",
                "bounded-copy path count",
                "bounded-copy max payload",
                "max tx writes per frame",
                "coalesced payload max",
            ):
                if proof not in proves:
                    errors.append(f"REQ-TRANSPORT-PERFORMANCE.verification_steps must prove {proof}")
        if item.get("id") == "REQ-RAW-ONCHIP":
            for path in (
                "summary.metrics[].onchip_attestation",
                "summary.metrics[].onchip_attestation.raw_wire_frame_type",
                "summary.metrics[].onchip_attestation.raw_wire_payload_layout",
                "summary.evidence_matrix.cells[].onchip_attestation",
                "schemas.esp32-paper-workload-report.v1.$defs.rawOnchipAttestation",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-RAW-ONCHIP.evidence_paths must include {path}")
            for proof in (
                "schema-backed raw on-chip attestation",
                "raw frame proof",
                "raw f32 little-endian payload proof",
                "firmware input-real proof",
                "firmware preprocessing proof",
                "frontend-visible raw on-chip proof",
            ):
                if proof not in proves:
                    errors.append(f"REQ-RAW-ONCHIP.verification_steps must prove {proof}")
        if item.get("id") == "REQ-MODEL-RUNTIME":
            for path in (
                "projects/esp32_paper/include/core/experiment/model_api.h",
                "projects/esp32_paper/src/core/experiment/model_runtime_models.cpp",
                "workload_report.firmware_contract.model_runtime_contract",
                "summary.evidence_matrix.model_runtime_contract_status",
                "summary.evidence_matrix.model_runtime_c_model_abi",
                "summary.evidence_matrix.model_runtime_explicit_runtime_context",
                "summary.evidence_matrix.model_runtime_static_arena_admission",
                "summary.evidence_matrix.model_runtime_generic_model_config_extension_contract",
                "summary.evidence_matrix.model_runtime_raw_batch_zero_copy_contract",
                "summary.evidence_matrix.model_runtime_hot_path_no_heap_contract",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-MODEL-RUNTIME.evidence_paths must include {path}")
            for proof in (
                "generic model ops table",
                "pointer-and-length input views",
                "model IDs aligned with transport ABI",
                "schema-backed model runtime contract",
                "frontend-visible model runtime status and ABI checklist",
            ):
                if proof not in proves:
                    errors.append(f"REQ-MODEL-RUNTIME.verification_steps must prove {proof}")
        if item.get("id") == "REQ-RUNTIME-PHASES":
            for path in (
                "projects/esp32_paper/src/core/experiment/run_state.cpp",
                "projects/esp32_paper/src/core/experiment/run_phase_entry.h",
                "projects/esp32_paper/src/core/experiment/run_control.cpp",
                "summary.runtime_phase_evidence",
                "summary.runtime_phase_evidence.train_duration_rows",
                "summary.runtime_phase_evidence.test_duration_rows",
                "summary.runtime_phase_evidence.done_timing_rows",
                "summary.evidence_matrix.runtime_status",
                "summary.metrics[].train_duration_s",
                "summary.metrics[].test_duration_s",
                "summary.metrics[].train_cycles_per_sample",
                "summary.metrics[].test_cycles_per_sample",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-RUNTIME-PHASES.evidence_paths must include {path}")
            for proof in ("bounded transition drain", "explicit train phase", "explicit test phase", "phase duration evidence", "cycle-per-sample evidence", "ready/final telemetry", "runtime phase summary evidence", "matrix runtime phase status"):
                if proof not in proves:
                    errors.append(f"REQ-RUNTIME-PHASES.verification_steps must prove {proof}")
        if item.get("id") == "REQ-RESOURCE-EFFICIENCY":
            for path in (
                "projects/esp32_paper/include/core/platform.h",
                "projects/esp32_paper/src/core/platform_espidf_time.cpp",
                "summary.metrics[].environment.cpu_frequency_mhz",
                "summary.metrics[].environment.cpu_frequency_gap_mhz",
                "summary.metrics[].train_cycles_per_sample",
                "summary.metrics[].test_cycles_per_sample",
                "summary.metrics[].memory.malloc_calls_during_training",
                "summary.metrics[].memory.malloc_calls_during_testing",
                "summary.metrics[].memory.no_heap_after_init",
                "summary.resource_efficiency_evidence.no_heap_after_init_rows",
                "summary.resource_efficiency_evidence.malloc_calls_during_training",
                "summary.resource_efficiency_evidence.malloc_calls_during_testing",
                "summary.evidence_matrix.cells[].resource.no_heap_after_init",
                "summary.evidence_matrix.cells[].resource.resource_contract",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-RESOURCE-EFFICIENCY.evidence_paths must include {path}")
            for proof in (
                "portable cycle counter ABI",
                "train cycles per sample",
                "inference cycles per sample",
                "cpu frequency context",
                "cpu frequency gap",
                "MEMPROF v2 phase allocation counters",
                "zero train/test heap allocations after init",
                "per-cell resource contract blockers",
            ):
                if proof not in proves:
                    errors.append(f"REQ-RESOURCE-EFFICIENCY.verification_steps must prove {proof}")
        if item.get("id") == "REQ-CROSS-JOB-COMPARISON-EVIDENCE":
            for path in (
                "schemas.esp32-paper-cross-job-pipeline-comparisons.v1.schema.json",
                "schemas.esp32-paper-pipeline-comparison-artifact-index.v1.schema.json",
                "api./api/experiments/pipeline-comparisons",
                "api./api/experiments/artifacts/{name}/download",
                "api./api/experiments/artifacts/download?name={path}",
                "data/jobs/pipeline_comparisons.<sha256>.json",
                "data/jobs/pipeline_comparisons.index.json",
                "pipeline_comparison_report.artifact.immutable_file",
                "pipeline_comparison_report.artifact.index_file",
                "pipeline_comparison_artifact_index.latest_sha256",
                "pipeline_comparison_artifact_index.entries[].sha256",
                "summary.evidence_bundle_index",
                "summary.evidence_bundle_index.content_address",
                "summary.evidence_bundle_index.entries[].row_key",
                "summary.evidence_bundle_index.entries[].result_json.sha256",
                "summary.evidence_bundle_index.entries[].firmware_artifact.sha256",
                "frontend.experiment.renderPipelineComparisonProvenance",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-CROSS-JOB-COMPARISON-EVIDENCE.evidence_paths must include {path}")
            for proof in (
                "schema-valid cross-job comparison payload",
                "host/raw publication-ready pairing",
                "content-addressed immutable artifact",
                "schema-valid immutable artifact index",
                "latest pointer recovery after crash",
                "safe artifact download route",
                "frontend-visible comparison provenance",
                "five-device comparison matrix",
                "row-bound evidence bundle",
                "content-addressed workload evidence bundle",
            ):
                if proof not in proves:
                    errors.append(f"REQ-CROSS-JOB-COMPARISON-EVIDENCE.verification_steps must prove {proof}")
        if item.get("id") == "REQ-HARDWARE-FAULT-DRILLS":
            for path in (
                "workload_report.fault_drills",
                "workload_report.fault_drills.results[]",
                "workload_report.fault_drills.results[].evidence.procedure",
                "workload_report.fault_drills.results[].evidence.operator_evidence",
                "workload_report.fault_drills.results[].evidence.saturation_evidence",
                "workload_report.fault_drills.results[].evidence.saturation_evidence_artifact",
                "workload_report.fault_drills.results[].evidence.saturation_attempt",
                "workload_report.fault_drills.results[].evidence.saturation_attempt_artifact",
                "api./api/experiments/artifacts/download?name={path}",
                "workload_report.execution_ledger.cells[phase=fault_drill]",
                "workload_report.execution_ledger.cells[phase=fault_drill].artifact_proof",
                "schemas.esp32-paper-workload-report.v1.$defs.faultDrillPlan",
                "schemas.esp32-paper-workload-report.v1.$defs.queueSaturationAttempt",
                "schemas.esp32-paper-workload-report.v1.$defs.physicalFaultDrillEvidence",
                "schemas.esp32-paper-workload-report.v1.$defs.physicalFaultDrillOperatorEvidence",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-HARDWARE-FAULT-DRILLS.evidence_paths must include {path}")
            for proof in (
                "fault_drill ledger phase",
                "schema-backed fault drill plan",
                "schema-backed fault drill result",
                "physical drill procedure artifact",
                "operator evidence artifact",
                "operator evidence helper validation",
                "queue saturation runner attempt artifact",
                "queue saturation evidence validation",
                "blocked queue saturation attempt recovery evidence",
                "blocked missing operator evidence",
                "certified operator evidence path",
                "recoverable fault drill cell proof",
            ):
                if proof not in proves:
                    errors.append(f"REQ-HARDWARE-FAULT-DRILLS.verification_steps must prove {proof}")
        if item.get("id") == "REQ-CRASH-RECOVERY":
            for path in (
                "job.result.partial_workload_report",
                "workload_report.verification_cache",
                "workload_report.verification_cache.schema_record.sha256",
                "workload_report.verification_cache.devices[].build_skipped",
                "workload_report.verification_cache.devices[].build_skip_reason",
                "job.result.workload_summary.verification_cache_schema_sha256",
                "frontend.experiment.renderBuildCacheSummary.cacheSchemaHash",
                "frontend.experiment.renderBuildCacheSummary.skipped",
                "job.recovery",
            ):
                if path not in evidence_paths:
                    errors.append(f"REQ-CRASH-RECOVERY.evidence_paths must include {path}")
            for proof in (
                "partial report artifact",
                "recovery marker",
                "verification cache status",
                "schema-hash-addressed verification cache",
                "safe build-skip evidence",
                "frontend-visible build-skip count",
                "frontend-visible verification cache schema hash",
            ):
                if proof not in proves:
                    errors.append(f"REQ-CRASH-RECOVERY.verification_steps must prove {proof}")
    for gate, req_id in sorted(PUBLICATION_GATE_REQUIREMENTS.items()):
        owners = gate_owners.get(gate, [])
        if req_id not in owners:
            errors.append(f"publication_gates.{gate} must be owned by {req_id}")
        if len(owners) != 1:
            errors.append(f"publication_gates.{gate} must have exactly one owner")
    for gate in sorted(set(gate_owners) - set(PUBLICATION_GATE_REQUIREMENTS)):
        errors.append(f"publication_gates.{gate} is not a known publication readiness gate")
    for req_id in sorted(set(PUBLICATION_GATE_REQUIREMENTS.values())):
        requirement = requirements_by_id.get(req_id)
        frontend_paths = requirement.get("frontend_paths") if isinstance(requirement, dict) and isinstance(requirement.get("frontend_paths"), list) else []
        if not frontend_paths:
            errors.append(f"{req_id}.frontend_paths must cover publication gate frontend visibility")
    try:
        catalog = _rs.metric_catalog_manifest()
    except Exception as exc:
        errors.append(f"metric_catalog_manifest unavailable for requirement trace coverage: {exc}")
        catalog = {}
    catalog_paths: set[str] = set()
    for metric in catalog.get("metrics", []) if isinstance(catalog.get("metrics"), list) else []:
        if not isinstance(metric, dict) or metric.get("required_for_publication") is not True:
            continue
        metric_key = str(metric.get("key") or "<unknown>")
        path = str(metric.get("reproducibility_path") or "")
        if not path:
            errors.append(f"metric_catalog.{metric_key}.reproducibility_path must be covered by requirement trace")
            continue
        catalog_paths.add(path)
        if not any(_trace_path_covers(trace_path, path) for trace_path in all_evidence_paths):
            errors.append(f"metric_catalog.{metric_key}.reproducibility_path {path} must be covered by requirement trace evidence_paths")
    metric_trace_exemptions = {
        "summary.metrics[].device_preprocess",
        "summary.metrics[].latency_tail_source",
        "summary.metrics[].onchip_attestation",
        "summary.metrics[].onchip_attestation.raw_wire_frame_type",
        "summary.metrics[].onchip_attestation.raw_wire_payload_layout",
        "summary.metrics[].timing.train_throughput_samples_s",
        "summary.metrics[].timing.test_latency_ms",
    }
    for path in sorted(all_evidence_paths):
        if not path.startswith("summary.metrics[]"):
            continue
        if path in metric_trace_exemptions:
            continue
        if not any(_trace_path_covers(catalog_path, path) for catalog_path in catalog_paths):
            errors.append(f"requirement_trace.evidence_paths.{path} must map back to metric catalog reproducibility_path")
    return sorted(errors)

def validate_firmware_contract(contract: dict[str, Any]) -> list[str]:
    errors: list[str] = [
        f"json_schema.{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(firmware_contract_schema()).iter_errors(contract)
    ]
    if contract.get("schema") != FIRMWARE_CONTRACT_SCHEMA_ID:
        errors.append("schema must be esp32-paper-firmware-contract.v1")
    if contract.get("status") != "ok":
        errors.append("status must be ok for certifiable ESP-IDF firmware evidence")
    if contract.get("framework") != "espidf":
        errors.append("framework must be espidf")
    for key in ("required_envs", "envs", "default_envs"):
        values = contract.get(key)
        if not isinstance(values, list):
            errors.append(f"{key} must be an array")
        elif set(values) != REQUIRED_ESPIDF_ENVS:
            errors.append(f"{key} must be exactly the five lean ESP-IDF envs")
    framework_values = contract.get("framework_values")
    if not isinstance(framework_values, list) or not framework_values:
        errors.append("framework_values must contain espidf")
    elif any(value != "espidf" for value in framework_values):
        errors.append("framework_values must contain only espidf")
    blockers = contract.get("compile_time_blockers")
    if not isinstance(blockers, list) or not blockers:
        errors.append("compile_time_blockers must be present")
    else:
        for item in blockers:
            if not isinstance(item, dict) or item.get("arduino_blocker") is not True:
                errors.append("compile_time_blockers must all enforce ARDUINO compile errors")
                break
    hashes = contract.get("contract_hashes")
    if not isinstance(hashes, dict):
        errors.append("contract_hashes must be present")
    else:
        for key in (
            "platformio_ini_sha256",
            "zero_overhead_abi_sha256",
            "model_runtime_contract_sha256",
            "module_boundaries_sha256",
            "lean_sdkconfig_sha256",
            "direct_idf_build_info_sha256",
            "transport_abi_schema_sha256",
            "transport_abi_manifest_sha256",
            "firmware_contract_payload_sha256",
        ):
            value = hashes.get(key)
            if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
                errors.append(f"contract_hashes.{key} must be a sha256 hex digest")
    zero_overhead = contract.get("zero_overhead_abi")
    if not isinstance(zero_overhead, dict):
        errors.append("zero_overhead_abi must be present")
    else:
        if zero_overhead.get("status") != "ok":
            errors.append("zero_overhead_abi.status must be ok")
        checked_files = zero_overhead.get("checked_files")
        if not isinstance(checked_files, list) or not checked_files:
            errors.append("zero_overhead_abi.checked_files must be present")
        else:
            categories = {
                item.get("category")
                for item in checked_files
                if isinstance(item, dict)
            }
            if "public_abi" not in categories or "hot_path" not in categories:
                errors.append("zero_overhead_abi.checked_files must cover public_abi and hot_path")
            for item in checked_files:
                if not isinstance(item, dict):
                    errors.append("zero_overhead_abi.checked_files must contain objects")
                    break
                if item.get("exists") is not True:
                    errors.append("zero_overhead_abi.checked_files must all exist")
                    break
                if item.get("forbidden_patterns") not in ([], None):
                    errors.append("zero_overhead_abi.checked_files must have no forbidden patterns")
                    break
            if not any(
                isinstance(item, dict)
                and item.get("path") == "include/core/experiment/command_dispatcher.h"
                and item.get("function_pointer_table") is True
                for item in checked_files
            ):
                errors.append("zero_overhead_abi must prove command dispatcher function-pointer table")
        if zero_overhead.get("errors") not in ([], None):
            errors.append("zero_overhead_abi.errors must be empty")
    model_runtime = contract.get("model_runtime_contract")
    if not isinstance(model_runtime, dict):
        errors.append("model_runtime_contract must be present")
    else:
        if model_runtime.get("status") != "ok":
            errors.append("model_runtime_contract.status must be ok")
        if model_runtime.get("model_count", 0) < 3:
            errors.append("model_runtime_contract.model_count must cover current TM model families")
        model_ids = model_runtime.get("model_ids")
        if not isinstance(model_ids, dict) or not {"TM_SPARSE", "TM_VANILLA", "TM_BO"}.issubset(model_ids):
            errors.append("model_runtime_contract.model_ids must include TM_SPARSE, TM_VANILLA, and TM_BO")
        if model_runtime.get("pointer_length_input_view") is not True:
            errors.append("model_runtime_contract must prove pointer-length input view")
        if model_runtime.get("function_pointer_ops_table") is not True:
            errors.append("model_runtime_contract must prove function-pointer ops table")
        if model_runtime.get("c_model_abi") is not True:
            errors.append("model_runtime_contract must prove C ABI for select/config/train/predict/status")
        if model_runtime.get("explicit_runtime_context") is not True:
            errors.append("model_runtime_contract must prove explicit runtime context state")
        if model_runtime.get("runtime_global_violations") not in ([], None):
            errors.append("model_runtime_contract.runtime_global_violations must be empty")
        if model_runtime.get("inline_model_wrappers") is not True:
            errors.append("model_runtime_contract must prove inline model wrapper storage")
        if model_runtime.get("heap_wrapper_violations") not in ([], None):
            errors.append("model_runtime_contract.heap_wrapper_violations must be empty")
        if model_runtime.get("arena_backed_tm_allocation") is not True:
            errors.append("model_runtime_contract must prove arena-backed TM allocation")
        if model_runtime.get("tm_arena_allocation_violations") not in ([], None):
            errors.append("model_runtime_contract.tm_arena_allocation_violations must be empty")
        if model_runtime.get("static_arena_admission") is not True:
            errors.append("model_runtime_contract must prove static arena admission")
        if model_runtime.get("borrowed_record_payload_contract") is not True:
            errors.append("model_runtime_contract must prove borrowed record payload descriptors")
        if model_runtime.get("checksumed_batch_fast_path") is not True:
            errors.append("model_runtime_contract must prove checksumed batch fast path")
        if model_runtime.get("adaptive_ack_window_contract") is not True:
            errors.append("model_runtime_contract must prove adaptive ACK/window policy")
        if model_runtime.get("hot_path_no_heap_contract") is not True:
            errors.append("model_runtime_contract must prove no heap in train/test/sample hot paths")
        hot_path_files = model_runtime.get("hot_path_no_heap_checked_files")
        if not isinstance(hot_path_files, list) or not hot_path_files:
            errors.append("model_runtime_contract.hot_path_no_heap_checked_files must be present")
        else:
            for item in hot_path_files:
                if not isinstance(item, dict):
                    errors.append("model_runtime_contract.hot_path_no_heap_checked_files must contain objects")
                    break
                if item.get("exists") is not True:
                    errors.append("model_runtime_contract.hot_path_no_heap_checked_files must all exist")
                    break
                if item.get("forbidden_patterns") not in ([], None):
                    errors.append("model_runtime_contract hot paths must have no allocation patterns")
                    break
        if model_runtime.get("hot_path_allocation_violations") not in ([], None):
            errors.append("model_runtime_contract.hot_path_allocation_violations must be empty")
        if model_runtime.get("packed_and_feature_paths") is not True:
            errors.append("model_runtime_contract must prove packed and feature paths")
        if model_runtime.get("accepts_packed_bits_count", 0) < 3:
            errors.append("model_runtime_contract.accepts_packed_bits_count must cover all current models")
        if model_runtime.get("forbidden_public_abi_patterns") not in ([], None):
            errors.append("model_runtime_contract must have no forbidden public ABI patterns")
        if model_runtime.get("errors") not in ([], None):
            errors.append("model_runtime_contract.errors must be empty")
    module_boundaries = contract.get("module_boundaries")
    if not isinstance(module_boundaries, dict):
        errors.append("module_boundaries must be present")
    else:
        if module_boundaries.get("schema") != "esp32-paper-firmware-module-boundaries.v1":
            errors.append("module_boundaries.schema must be esp32-paper-firmware-module-boundaries.v1")
        if module_boundaries.get("status") != "ok":
            errors.append("module_boundaries.status must be ok")
        groups = module_boundaries.get("groups")
        if not isinstance(groups, list) or not groups:
            errors.append("module_boundaries.groups must be present")
        else:
            group_names = {item.get("group") for item in groups if isinstance(item, dict)}
            required_groups = {"platform", "protocol", "runtime", "parser", "metrics", "app_orchestration"}
            if not required_groups.issubset(group_names):
                errors.append("module_boundaries.groups must cover platform/protocol/runtime/parser/metrics/app_orchestration")
            for group in groups:
                files = group.get("files") if isinstance(group, dict) else None
                if not isinstance(files, list) or not files:
                    errors.append("module_boundaries.groups[].files must be present")
                    break
                bad_file = next(
                    (
                        item
                        for item in files
                        if not isinstance(item, dict)
                        or item.get("exists") is not True
                        or item.get("status") != "ok"
                    ),
                    None,
                )
                if bad_file is not None:
                    errors.append("module_boundaries files must all exist and satisfy line budgets")
                    break
        if module_boundaries.get("errors") not in ([], None):
            errors.append("module_boundaries.errors must be empty")
    lean_sdkconfig = contract.get("lean_sdkconfig")
    if not isinstance(lean_sdkconfig, dict):
        errors.append("lean_sdkconfig must be present")
    else:
        if lean_sdkconfig.get("status") != "ok":
            errors.append("lean_sdkconfig.status must be ok")
        file_count = lean_sdkconfig.get("file_count")
        ok_file_count = lean_sdkconfig.get("ok_file_count")
        if not isinstance(file_count, int) or file_count < 11:
            errors.append("lean_sdkconfig.file_count must cover base, target, and generated configs")
        if ok_file_count != file_count:
            errors.append("lean_sdkconfig.ok_file_count must match file_count")
        if lean_sdkconfig.get("errors") not in ([], None):
            errors.append("lean_sdkconfig.errors must be empty")
        disabled_flags = lean_sdkconfig.get("disabled_flags")
        required_flags = lean_sdkconfig.get("required_flags")
        if not isinstance(disabled_flags, list) or not disabled_flags:
            errors.append("lean_sdkconfig.disabled_flags must be present")
        if not isinstance(required_flags, dict) or not required_flags:
            errors.append("lean_sdkconfig.required_flags must be present")
        files = lean_sdkconfig.get("files")
        if not isinstance(files, list) or len(files) < 11:
            errors.append("lean_sdkconfig.files must cover base, target, and generated configs")
        else:
            for item in files:
                if not isinstance(item, dict):
                    errors.append("lean_sdkconfig.files must contain objects")
                    break
                if item.get("exists") is not True:
                    errors.append("lean_sdkconfig.files must all exist")
                    break
                if item.get("status") != "ok":
                    errors.append("lean_sdkconfig.files must all be ok")
                    break
                if item.get("enabled_forbidden_flags") not in ([], None):
                    errors.append("lean_sdkconfig.files must not enable forbidden flags")
                    break
                if item.get("missing_required_flags") not in ([], None):
                    errors.append("lean_sdkconfig.files must not miss required flags")
                    break
                if item.get("wrong_required_flags") not in ({}, [], None):
                    errors.append("lean_sdkconfig.files must not set required flags incorrectly")
                    break
    direct_idf = contract.get("direct_idf_build_info")
    if not isinstance(direct_idf, dict):
        errors.append("direct_idf_build_info must be present")
    else:
        if direct_idf.get("schema") != "esp32-paper-direct-idf-build-info-contract.v1":
            errors.append("direct_idf_build_info.schema must be esp32-paper-direct-idf-build-info-contract.v1")
        if direct_idf.get("status") != "ok":
            errors.append("direct_idf_build_info.status must be ok")
        if direct_idf.get("strict_components") != ["src", "__pio_env"]:
            errors.append("direct_idf_build_info.strict_components must be src,__pio_env")
        if direct_idf.get("shim_component") != "__pio_env":
            errors.append("direct_idf_build_info.shim_component must be __pio_env")
        if direct_idf.get("relaxes_project_components") is not False:
            errors.append("direct_idf_build_info must not relax project components")
        if "-DIDF_EXTRA_COMPONENT_DIRS=<shim-root>" not in str(direct_idf.get("idf_command_template")):
            errors.append("direct_idf_build_info.idf_command_template must use an external shim root")
        if direct_idf.get("errors") not in ([], None):
            errors.append("direct_idf_build_info.errors must be empty")
    raw_errors = contract.get("errors")
    if raw_errors not in ([], None):
        errors.append("errors must be empty for certifiable ESP-IDF firmware evidence")
    return sorted(set(errors))

def _row_energy_value_for_validation(row: dict[str, Any], phase: str, fallback_key: str) -> float | None:
    bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
    phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
    phase_node = phases.get(phase) if isinstance(phases.get(phase), dict) else {}
    value = _summary_stat_mean_value(phase_node.get("energy_uj_per_sample"))
    if value is not None:
        return value
    return _summary_stat_mean_value(row.get(fallback_key))

def _summary_stat_matches_values(stat: dict[str, Any], values: list[float]) -> bool:
    expected_n = len(values)
    if stat.get("n") not in {None, expected_n}:
        return False
    if not values:
        return stat.get("mean") in {None, 0}
    expected = {
        "mean": sum(values) / len(values),
        "min": min(values),
        "max": max(values),
    }
    return all(
        stat.get(key) is None or _numbers_match(stat.get(key), value)
        for key, value in expected.items()
    )

def _validate_power_evidence_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    power = summary.get("power_evidence") if isinstance(summary.get("power_evidence"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    if not power or not metrics:
        return []
    errors: list[str] = []
    rows = [row for row in metrics if isinstance(row, dict)]
    if power.get("rows") not in {None, len(rows)}:
        errors.append("summary.power_evidence.rows must match metric rows")
    train_phase_count = 0
    infer_phase_count = 0
    train_count = 0
    infer_count = 0
    aggregate_fallback_count = 0
    dispersion_count = 0
    blocking_reasons: dict[str, int] = {}
    train_energy = [
        value
        for row in rows
        if (value := _row_energy_value_for_validation(row, "train", "train_energy_uj_per_sample")) is not None
    ]
    infer_energy = [
        value
        for row in rows
        if (value := _row_energy_value_for_validation(row, "infer", "test_energy_uj_per_sample")) is not None
    ]
    for row in rows:
        bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
        phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
        train = phases.get("train") if isinstance(phases.get("train"), dict) else {}
        infer = phases.get("infer") if isinstance(phases.get("infer"), dict) else {}
        if train:
            train_phase_count += 1
        if infer:
            infer_phase_count += 1
        if _certifying_bench_power_phase(bench, "train"):
            train_count += 1
        if _certifying_bench_power_phase(bench, "infer"):
            infer_count += 1
        if bench.get("certification_mode") == "aggregate_fallback":
            aggregate_fallback_count += 1
        for reason in bench.get("blocking_reasons") or []:
            key = str(reason)
            blocking_reasons[key] = blocking_reasons.get(key, 0) + 1
        if any(
            phase.get(key) is not None
            for phase in (train, infer)
            for key in ("current_uA_std", "power_mW_std", "voltage_mV_std")
        ):
            dispersion_count += 1
    if power.get("bench_train_phase_rows") not in {None, train_phase_count}:
        errors.append("summary.power_evidence.bench_train_phase_rows must match metric power phases")
    if power.get("bench_infer_phase_rows") not in {None, infer_phase_count}:
        errors.append("summary.power_evidence.bench_infer_phase_rows must match metric power phases")
    if power.get("certifying_train_phase_rows") not in {None, train_count}:
        errors.append("summary.power_evidence.certifying_train_phase_rows must match certifying metric train phases")
    if power.get("certifying_infer_phase_rows") not in {None, infer_count}:
        errors.append("summary.power_evidence.certifying_infer_phase_rows must match certifying metric infer phases")
    if power.get("aggregate_fallback_rows") not in {None, aggregate_fallback_count}:
        errors.append("summary.power_evidence.aggregate_fallback_rows must match metric bench_power fallback rows")
    if power.get("dispersion_rows") not in {None, dispersion_count}:
        errors.append("summary.power_evidence.dispersion_rows must match metric power dispersion rows")
    expected_blocking_reasons = dict(sorted(blocking_reasons.items()))
    if power.get("blocking_reasons") is not None and power.get("blocking_reasons") != expected_blocking_reasons:
        errors.append("summary.power_evidence.blocking_reasons must match metric power blockers")
    for key, values in (
        ("train_energy_uj_per_sample", train_energy),
        ("infer_energy_uj_per_sample", infer_energy),
    ):
        stat = power.get(key) if isinstance(power.get(key), dict) else {}
        if stat and not _summary_stat_matches_values(stat, values):
            errors.append(f"summary.power_evidence.{key} must match metric power energy rows")
    expected_status = (
        "ok"
        if rows and train_count == len(rows) and infer_count == len(rows)
        else "partial"
        if train_phase_count or infer_phase_count or train_energy or infer_energy
        else "missing"
    )
    if power.get("status") not in {None, expected_status}:
        errors.append("summary.power_evidence.status must match metric power evidence")
    if power.get("status") == "ok" and expected_status != "ok":
        errors.append("summary.power_evidence.status ok requires every metric row to have certifying train and infer power phases")
    return errors

def _serial_adapter_benchmark_certificate_for_validation(benchmark: Any) -> dict[str, Any]:
    dimensions = (
        "rx_buffer_size_bytes",
        "tx_buffer_size_bytes",
        "read_timeout_ms",
        "write_timeout_ms",
        "drain_policy",
    )
    metrics = (
        "effective_uart_bps",
        "uart_utilization",
        "host_write_latency_ms",
        "host_read_latency_ms",
        "ack_latency_ms",
        "done_latency_ms",
        "drain_latency_ms",
    )
    if not isinstance(benchmark, dict) or not benchmark:
        return {"status": "missing", "blockers": ["serial_adapter_benchmark_missing"]}
    blockers: list[str] = []
    for key in ("adapter_id", "port", "baud", "sweep_sha256", "selected_config"):
        if not benchmark.get(key):
            blockers.append(f"{key}_missing")
    selected = benchmark.get("selected_config") if isinstance(benchmark.get("selected_config"), dict) else {}
    for key in dimensions:
        if selected.get(key) in (None, ""):
            blockers.append(f"selected_{key}_missing")
    sweep_points = benchmark.get("sweep_points")
    if not isinstance(sweep_points, list) or len(sweep_points) < 2:
        blockers.append("sweep_points_lt_2")
    for key in metrics:
        if _summary_stat_mean_value(benchmark.get(key)) is None and _summary_stat_mean_value(selected.get(key)) is None:
            blockers.append(f"{key}_missing")
    faults = benchmark.get("fault_counters") if isinstance(benchmark.get("fault_counters"), dict) else {}
    nonzero_faults = {
        str(key): value
        for key, value in faults.items()
        if isinstance(value, (int, float)) and not isinstance(value, bool) and float(value) != 0.0
    }
    if nonzero_faults:
        blockers.append("fault_counters_nonzero")
    return {
        "status": "ok" if not blockers else "partial",
        "adapter_id": benchmark.get("adapter_id"),
        "selected_config": selected,
        "blockers": sorted(set(blockers)),
    }

def _validate_serial_adapter_benchmark_summary(
    adapter_summary: dict[str, Any],
    transport_rows: list[dict[str, Any]],
) -> list[str]:
    certificates = [
        _serial_adapter_benchmark_certificate_for_validation(row.get("serial_adapter_benchmark"))
        for row in transport_rows
        if isinstance(row.get("serial_adapter_benchmark"), dict)
    ]
    if not adapter_summary or not certificates:
        return []

    status_counts: dict[str, int] = {}
    blockers: dict[str, int] = {}
    adapter_ids: dict[str, int] = {}
    selected_configs: list[dict[str, Any]] = []
    measured_rows = 0
    for cert in certificates:
        status = str(cert.get("status") or "missing")
        status_counts[status] = status_counts.get(status, 0) + 1
        if status != "missing":
            measured_rows += 1
        adapter_id = cert.get("adapter_id")
        if adapter_id:
            adapter_ids[str(adapter_id)] = adapter_ids.get(str(adapter_id), 0) + 1
        selected = cert.get("selected_config")
        if isinstance(selected, dict) and selected:
            selected_configs.append(selected)
        for blocker in cert.get("blockers", []) if isinstance(cert.get("blockers"), list) else []:
            blockers[str(blocker)] = blockers.get(str(blocker), 0) + 1

    errors: list[str] = []
    if adapter_summary.get("rows") not in {None, len(transport_rows)}:
        errors.append("summary.transport_performance_evidence.serial_adapter_benchmark.rows must match metric transport rows")
    if adapter_summary.get("measured_rows") not in {None, measured_rows}:
        errors.append(
            "summary.transport_performance_evidence.serial_adapter_benchmark.measured_rows must match row adapter evidence"
        )
    expected_status = "ok" if status_counts.get("ok", 0) == len(transport_rows) else "partial" if measured_rows else "missing"
    if adapter_summary.get("status") not in {None, expected_status}:
        errors.append("summary.transport_performance_evidence.serial_adapter_benchmark.status must match row adapter evidence")
    if isinstance(adapter_summary.get("status_counts"), dict) and adapter_summary.get("status_counts") != status_counts:
        errors.append("summary.transport_performance_evidence.serial_adapter_benchmark.status_counts must match row adapter evidence")
    if isinstance(adapter_summary.get("blocking_reasons"), dict) and adapter_summary.get("blocking_reasons") != blockers:
        errors.append("summary.transport_performance_evidence.serial_adapter_benchmark.blocking_reasons must match row adapter evidence")
    if isinstance(adapter_summary.get("adapter_ids"), dict) and adapter_summary.get("adapter_ids") != adapter_ids:
        errors.append("summary.transport_performance_evidence.serial_adapter_benchmark.adapter_ids must match row adapter evidence")
    if isinstance(adapter_summary.get("selected_configs"), list) and adapter_summary.get("selected_configs") != selected_configs:
        errors.append("summary.transport_performance_evidence.serial_adapter_benchmark.selected_configs must match row adapter evidence")
    if adapter_summary.get("status") == "ok" and status_counts.get("ok", 0) != len(transport_rows):
        errors.append(
            "summary.transport_performance_evidence.serial_adapter_benchmark.status ok requires every metric row to carry ok adapter evidence"
        )
    return errors

def _resource_number_value(node: dict[str, Any], key: str) -> float | None:
    value = _resource_counter_value(node, key)
    return _summary_stat_mean_value(value)

def _resource_contract_projection_for_validation(node: dict[str, Any]) -> dict[str, Any]:
    free_heap = _resource_number_value(node, "free_heap_bytes")
    max_alloc = _resource_number_value(node, "max_alloc_bytes")
    peak_allocated = _resource_number_value(node, "peak_allocated_bytes")
    stack_reserve = _resource_number_value(node, "stack_high_watermark_bytes")
    heap_pressure = (
        peak_allocated / (peak_allocated + free_heap)
        if peak_allocated is not None and peak_allocated >= 0 and free_heap is not None and free_heap > 0
        else None
    )
    max_alloc_to_free = (
        max_alloc / free_heap
        if max_alloc is not None and max_alloc >= 0 and free_heap is not None and free_heap > 0
        else None
    )
    contract = node.get("resource_contract") if isinstance(node.get("resource_contract"), dict) else {}
    return {
        "heap_pressure_ratio": heap_pressure,
        "max_alloc_to_free_heap_ratio": max_alloc_to_free,
        "stack_high_watermark_bytes": stack_reserve,
        "blocking_fields": contract.get("blocking_fields"),
        "limiting_resource": contract.get("limiting_resource"),
    }

def _validate_resource_efficiency_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    resource = (
        summary.get("resource_efficiency_evidence")
        if isinstance(summary.get("resource_efficiency_evidence"), dict)
        else {}
    )
    if not resource:
        return []
    required_fields = resource.get("required_memory_fields")
    required_fields = [str(item) for item in required_fields] if isinstance(required_fields, list) else []
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    metric_rows = [row for row in metrics if isinstance(row, dict)]
    memory_rows = [
        row.get("memory")
        for row in metric_rows
        if isinstance(row.get("memory"), dict)
        and _resource_row_has_evidence(row.get("memory"), required_fields)
    ]
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    cells = evidence.get("cells") if isinstance(evidence.get("cells"), list) else []
    cell_resources = [
        cell.get("resource")
        for cell in cells
        if isinstance(cell, dict)
        and isinstance(cell.get("resource"), dict)
        and _resource_row_has_evidence(cell.get("resource"), required_fields)
    ]
    rows = memory_rows or cell_resources
    contract_rows = cell_resources or rows
    if not rows:
        return []

    errors: list[str] = []
    if metric_rows and resource.get("rows") not in {None, len(metric_rows)}:
        errors.append("summary.resource_efficiency_evidence.rows must match metric rows")
    runtime_rows = sum(
        1
        for row in rows
        if all(_resource_counter_value(row, field) is not None for field in required_fields)
    )
    no_heap_rows = sum(1 for row in rows if row.get("no_heap_after_init") is True)
    train_alloc_rows = [
        row.get("malloc_calls_during_training")
        for row in rows
        if isinstance(row.get("malloc_calls_during_training"), (int, float))
        and not isinstance(row.get("malloc_calls_during_training"), bool)
    ]
    test_alloc_rows = [
        row.get("malloc_calls_during_testing")
        for row in rows
        if isinstance(row.get("malloc_calls_during_testing"), (int, float))
        and not isinstance(row.get("malloc_calls_during_testing"), bool)
    ]
    certified_rows = sum(1 for row in contract_rows if _resource_row_is_certifying(row))
    resource_stats = {
        "model_memory_bytes": [
            value for row in rows if (value := _resource_number_value(row, "model_memory_bytes")) is not None
        ],
        "free_heap_bytes": [
            value for row in rows if (value := _resource_number_value(row, "free_heap_bytes")) is not None
        ],
        "malloc_calls_during_training": [
            value for row in rows if (value := _resource_number_value(row, "malloc_calls_during_training")) is not None
        ],
        "malloc_calls_during_testing": [
            value for row in rows if (value := _resource_number_value(row, "malloc_calls_during_testing")) is not None
        ],
    }
    contract_projections = [_resource_contract_projection_for_validation(row) for row in contract_rows]
    contract_stats = {
        "heap_pressure_ratio": [
            value for item in contract_projections if (value := item.get("heap_pressure_ratio")) is not None
        ],
        "max_alloc_to_free_heap_ratio": [
            value for item in contract_projections if (value := item.get("max_alloc_to_free_heap_ratio")) is not None
        ],
        "stack_high_watermark_bytes": [
            value for item in contract_projections if (value := item.get("stack_high_watermark_bytes")) is not None
        ],
    }
    contract_blockers: dict[str, int] = {}
    limiting_resources: dict[str, int] = {}
    for item in contract_projections:
        blocking = item.get("blocking_fields")
        if isinstance(blocking, dict):
            for key, count in blocking.items():
                if isinstance(count, int):
                    contract_blockers[str(key)] = contract_blockers.get(str(key), 0) + count
        elif isinstance(blocking, list):
            for field in blocking:
                contract_blockers[str(field)] = contract_blockers.get(str(field), 0) + 1
        limiting = item.get("limiting_resource")
        if limiting:
            key = str(limiting)
            limiting_resources[key] = limiting_resources.get(key, 0) + 1
    if required_fields and resource.get("runtime_memory_rows") not in {None, runtime_rows}:
        errors.append("summary.resource_efficiency_evidence.runtime_memory_rows must match row resource evidence")
    if resource.get("no_heap_after_init_rows") not in {None, no_heap_rows}:
        errors.append("summary.resource_efficiency_evidence.no_heap_after_init_rows must match row resource evidence")
    for key, values in resource_stats.items():
        stat = resource.get(key) if isinstance(resource.get(key), dict) else {}
        if stat and not _summary_stat_matches_values(stat, values):
            errors.append(f"summary.resource_efficiency_evidence.{key} must match row resource stats")
    for key, values in (
        ("malloc_calls_during_training", train_alloc_rows),
        ("malloc_calls_during_testing", test_alloc_rows),
    ):
        stat = resource.get(key) if isinstance(resource.get(key), dict) else {}
        if stat and stat.get("n") not in {None, len(values)}:
            errors.append(f"summary.resource_efficiency_evidence.{key}.n must match row resource evidence")
        if resource.get("status") == "ok" and values and any(value != 0 for value in values):
            errors.append(f"summary.resource_efficiency_evidence.status ok requires zero {key} in every resource row")
    contract = resource.get("resource_contract") if isinstance(resource.get("resource_contract"), dict) else {}
    if contract:
        if contract.get("certified_rows") not in {None, certified_rows}:
            errors.append("summary.resource_efficiency_evidence.resource_contract.certified_rows must match row resource evidence")
        if contract.get("status") == "ok" and certified_rows != len(rows):
            errors.append("summary.resource_efficiency_evidence.resource_contract.status ok requires every resource row to certify")
        if isinstance(contract.get("blocking_fields"), dict) and contract.get("blocking_fields") != contract_blockers:
            errors.append("summary.resource_efficiency_evidence.resource_contract.blocking_fields must match row resource evidence")
        if isinstance(contract.get("limiting_resources"), dict) and contract.get("limiting_resources") != limiting_resources:
            errors.append("summary.resource_efficiency_evidence.resource_contract.limiting_resources must match row resource evidence")
        for key, values in contract_stats.items():
            stat = contract.get(key) if isinstance(contract.get(key), dict) else {}
            if stat and not _summary_stat_matches_values(stat, values):
                errors.append(f"summary.resource_efficiency_evidence.resource_contract.{key} must match row resource stats")
    if resource.get("status") == "ok":
        if metric_rows and len(rows) != len(metric_rows):
            errors.append("summary.resource_efficiency_evidence.status ok requires resource evidence on every metric row")
        if no_heap_rows != len(rows):
            errors.append("summary.resource_efficiency_evidence.status ok requires no_heap_after_init true in every resource row")
    return errors

def _validate_runtime_phase_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    runtime = (
        summary.get("runtime_phase_evidence")
        if isinstance(summary.get("runtime_phase_evidence"), dict)
        else {}
    )
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    if not runtime or not rows:
        return []

    train_duration_rows = sum(1 for row in rows if _summary_stat_mean_value(row.get("train_duration_s")) is not None)
    test_duration_rows = sum(1 for row in rows if _summary_stat_mean_value(row.get("test_duration_s")) is not None)
    train_cycle_rows = sum(1 for row in rows if _summary_stat_mean_value(row.get("train_cycles_per_sample")) is not None)
    test_cycle_rows = sum(1 for row in rows if _summary_stat_mean_value(row.get("test_cycles_per_sample")) is not None)
    train_duration_values = [
        value for row in rows if (value := _summary_stat_mean_value(row.get("train_duration_s"))) is not None
    ]
    test_duration_values = [
        value for row in rows if (value := _summary_stat_mean_value(row.get("test_duration_s"))) is not None
    ]
    train_cycle_values = [
        value for row in rows if (value := _summary_stat_mean_value(row.get("train_cycles_per_sample"))) is not None
    ]
    test_cycle_values = [
        value for row in rows if (value := _summary_stat_mean_value(row.get("test_cycles_per_sample"))) is not None
    ]
    done_latency_values = [
        value
        for row in rows
        if (
            value := _summary_stat_mean_value(
                (row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}).get(
                    "done_latency_ms"
                )
            )
        )
        is not None
    ]
    done_timing_rows = len(done_latency_values)
    bench_train_phase_rows = 0
    bench_infer_phase_rows = 0
    for row in rows:
        bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
        phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
        if isinstance(phases.get("train"), dict):
            bench_train_phase_rows += 1
        if isinstance(phases.get("infer"), dict):
            bench_infer_phase_rows += 1

    errors: list[str] = []
    expected_counts = {
        "rows": len(rows),
        "train_duration_rows": train_duration_rows,
        "test_duration_rows": test_duration_rows,
        "train_cycle_rows": train_cycle_rows,
        "test_cycle_rows": test_cycle_rows,
        "done_timing_rows": done_timing_rows,
        "bench_train_phase_rows": bench_train_phase_rows,
        "bench_infer_phase_rows": bench_infer_phase_rows,
    }
    for key, expected in expected_counts.items():
        if runtime.get(key) not in {None, expected}:
            errors.append(f"summary.runtime_phase_evidence.{key} must match metric runtime rows")
    for key, values in (
        ("train_duration_s", train_duration_values),
        ("test_duration_s", test_duration_values),
        ("train_cycles_per_sample", train_cycle_values),
        ("test_cycles_per_sample", test_cycle_values),
        ("done_latency_ms", done_latency_values),
    ):
        stat = runtime.get(key) if isinstance(runtime.get(key), dict) else {}
        if stat and not _summary_stat_matches_values(stat, values):
            errors.append(f"summary.runtime_phase_evidence.{key} must match metric runtime stats")
    complete = all(value == len(rows) for key, value in expected_counts.items() if key != "rows")
    partial = any(value > 0 for key, value in expected_counts.items() if key != "rows")
    expected_status = "ok" if complete else "partial" if partial else "missing"
    if runtime.get("status") == "ok" and expected_status != "ok":
        errors.append("summary.runtime_phase_evidence.status ok requires every metric row to have complete runtime phase evidence")
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    if evidence.get("runtime_status") not in {None, runtime.get("status")}:
        errors.append("summary.evidence_matrix.runtime_status must match runtime_phase_evidence.status")
    return errors

def _worst_cell_metric_specs_for_validation() -> list[dict[str, Any]]:
    return [
        {
            "key": "test_latency_ms",
            "label": "Worst inference latency",
            "unit": "ms",
            "direction": "high",
            "source": "summary.metrics[].test_latency_ms.mean",
            "value": lambda row: _summary_stat_mean_value(row.get("test_latency_ms")),
        },
        {
            "key": "train_cycles_per_sample",
            "label": "Worst train cycles",
            "unit": "cycles/sample",
            "direction": "high",
            "source": "summary.metrics[].train_cycles_per_sample.mean",
            "value": lambda row: _summary_stat_mean_value(row.get("train_cycles_per_sample")),
        },
        {
            "key": "test_cycles_per_sample",
            "label": "Worst infer cycles",
            "unit": "cycles/sample",
            "direction": "high",
            "source": "summary.metrics[].test_cycles_per_sample.mean",
            "value": lambda row: _summary_stat_mean_value(row.get("test_cycles_per_sample")),
        },
        {
            "key": "train_energy_uj_per_sample",
            "label": "Worst train energy",
            "unit": "uJ/sample",
            "direction": "high",
            "source": "summary.metrics[].bench_power.phases.train.energy_uj_per_sample or train_energy_uj_per_sample.mean",
            "value": lambda row: _row_energy_value_for_validation(row, "train", "train_energy_uj_per_sample"),
        },
        {
            "key": "infer_energy_uj_per_sample",
            "label": "Worst infer energy",
            "unit": "uJ/sample",
            "direction": "high",
            "source": "summary.metrics[].bench_power.phases.infer.energy_uj_per_sample or test_energy_uj_per_sample.mean",
            "value": lambda row: _row_energy_value_for_validation(row, "infer", "test_energy_uj_per_sample"),
        },
        {
            "key": "uart_utilization",
            "label": "Lowest UART utilization",
            "unit": "ratio",
            "direction": "low",
            "source": "summary.metrics[].transport_health.uart_utilization",
            "value": lambda row: _summary_stat_mean_value(
                (row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}).get("uart_utilization")
            ),
        },
        {
            "key": "queue_full_count",
            "label": "Worst queue full count",
            "unit": "count",
            "direction": "high",
            "source": "summary.metrics[].transport_health.queue_full_count",
            "value": lambda row: _summary_stat_mean_value(
                (row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}).get("queue_full_count")
            ),
        },
        {
            "key": "power_dispersion_mw_std",
            "label": "Worst power dispersion",
            "unit": "mW std",
            "direction": "high",
            "source": "summary.metrics[].bench_power.phases.{train,infer}.power_mW_std",
            "value": _row_power_dispersion_for_validation,
        },
    ]

def _worst_cell_expected_entries(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    entries: dict[str, dict[str, Any]] = {}
    for spec in _worst_cell_metric_specs_for_validation():
        candidates: list[tuple[float, dict[str, Any]]] = []
        for row in rows:
            value = spec["value"](row)
            if value is not None:
                candidates.append((float(value), row))
        if not candidates:
            entries[spec["key"]] = {
                "status": "missing",
                "value": None,
                "row": None,
                **{key: spec[key] for key in ("key", "label", "unit", "direction", "source")},
            }
            continue
        value, row = (min if spec["direction"] == "low" else max)(candidates, key=lambda item: item[0])
        entries[spec["key"]] = {
            "status": "ok",
            "value": value,
            "row": {
                "kind": row.get("kind"),
                "device": row.get("device"),
                "dataset": row.get("dataset"),
                "model": row.get("model"),
                "transport": row.get("transport"),
                "data_pipeline": row.get("data_pipeline"),
                "display": _row_display_id_for_validation(row),
            },
            **{key: spec[key] for key in ("key", "label", "unit", "direction", "source")},
        }
    return entries

def _validate_worst_cell_highlights_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    worst = summary.get("worst_cell_highlights") if isinstance(summary.get("worst_cell_highlights"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    if not worst or not rows:
        return []
    expected = _worst_cell_expected_entries(rows)
    present = sum(1 for item in expected.values() if item.get("status") == "ok")
    expected_status = "ok" if present == len(expected) else "partial" if present else "missing"
    errors: list[str] = []
    if worst.get("rows") not in {None, len(rows)}:
        errors.append("summary.worst_cell_highlights.rows must match metric rows")
    if worst.get("present_metrics") not in {None, present}:
        errors.append("summary.worst_cell_highlights.present_metrics must match metric rows")
    if worst.get("expected_metrics") not in {None, len(expected)}:
        errors.append("summary.worst_cell_highlights.expected_metrics must match supported worst-cell metrics")
    if worst.get("status") not in {None, expected_status}:
        errors.append("summary.worst_cell_highlights.status must match metric rows")

    def compare_entry(path: str, actual: dict[str, Any], expected_entry: dict[str, Any]) -> None:
        for field in ("status", "label", "unit", "direction", "source"):
            if actual.get(field) not in {None, expected_entry.get(field)}:
                errors.append(f"{path}.{field} must match recomputed worst-cell evidence")
        if expected_entry.get("value") is None:
            if actual.get("value") is not None:
                errors.append(f"{path}.value must match recomputed worst-cell evidence")
        elif actual.get("value") is not None and not _numbers_match(actual.get("value"), expected_entry.get("value")):
            errors.append(f"{path}.value must match recomputed worst-cell evidence")
        actual_row = actual.get("row") if isinstance(actual.get("row"), dict) else None
        expected_row = expected_entry.get("row") if isinstance(expected_entry.get("row"), dict) else None
        if expected_row is None:
            if actual_row not in (None, {}):
                errors.append(f"{path}.row must match recomputed worst-cell evidence")
        elif actual_row is not None:
            for field in ("kind", "device", "dataset", "model", "transport", "data_pipeline", "display"):
                if actual_row.get(field) not in {None, expected_row.get(field)}:
                    errors.append(f"{path}.row.{field} must match recomputed worst-cell evidence")

    by_metric = worst.get("by_metric") if isinstance(worst.get("by_metric"), dict) else {}
    for key, expected_entry in expected.items():
        actual = by_metric.get(key) if isinstance(by_metric.get(key), dict) else {}
        if actual:
            compare_entry(f"summary.worst_cell_highlights.by_metric.{key}", actual, expected_entry)
    highlights = worst.get("highlights") if isinstance(worst.get("highlights"), list) else []
    for index, item in enumerate(highlights):
        if not isinstance(item, dict):
            continue
        key = item.get("key")
        expected_entry = expected.get(key)
        if not expected_entry:
            errors.append(f"summary.worst_cell_highlights.highlights[{index}].key must be a supported worst-cell metric")
            continue
        compare_entry(f"summary.worst_cell_highlights.highlights[{index}]", item, expected_entry)
    return errors

def _validate_evidence_matrix_cell_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    cells = evidence.get("cells") if isinstance(evidence.get("cells"), list) else []
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    if not evidence or not cells:
        return []

    errors: list[str] = []
    if evidence.get("rows") not in {None, len(cells)}:
        errors.append("summary.evidence_matrix.rows must equal len(cells)")
    if rows and len(cells) != len(rows):
        errors.append("summary.evidence_matrix.cells must match metric row count")
        return errors
    for index, (row, cell) in enumerate(zip(rows, cells)):
        if not isinstance(cell, dict):
            continue
        for field in ("kind", "device", "dataset", "model", "transport", "data_pipeline", "stream_encoding"):
            expected = row.get(field)
            if expected is not None and cell.get(field) != expected:
                errors.append(f"summary.evidence_matrix.cells[{index}].{field} must match summary.metrics[{index}].{field}")
        row_attestation = row.get("onchip_attestation")
        if isinstance(row_attestation, dict) and isinstance(cell.get("onchip_attestation"), dict):
            if cell.get("onchip_attestation") != row_attestation:
                errors.append(f"summary.evidence_matrix.cells[{index}].onchip_attestation must match summary.metrics[{index}]")
        row_label_contract = row.get("label_contract")
        if isinstance(row_label_contract, dict) and isinstance(cell.get("label_contract"), dict):
            if cell.get("label_contract") != row_label_contract:
                errors.append(f"summary.evidence_matrix.cells[{index}].label_contract must match summary.metrics[{index}]")
        runs = cell.get("runs") if isinstance(cell.get("runs"), dict) else {}
        repetitions = row.get("repetitions") if isinstance(row.get("repetitions"), dict) else {}
        for field, expected in {
            "requested": repetitions.get("requested"),
            "observed": repetitions.get("observed"),
            "stddev": repetitions.get("stddev_available"),
            "ci95": repetitions.get("ci95_available"),
        }.items():
            if expected is not None and runs.get(field) is not None and not _numbers_match(runs.get(field), expected):
                errors.append(f"summary.evidence_matrix.cells[{index}].runs.{field} must match summary.metrics[{index}]")
        lineage = cell.get("run_lineage") if isinstance(cell.get("run_lineage"), dict) else {}
        row_lineage = row.get("run_lineage_evidence")
        if not isinstance(row_lineage, dict):
            row_lineage = _run_lineage_status_for_row(row)
        for field in ("status", "lineage_rows", "valid_lineage_rows", "unique_run_seeds", "blocking_reasons"):
            expected = row_lineage.get(field)
            if expected is not None and lineage.get(field) is not None and not _numbers_match(lineage.get(field), expected):
                errors.append(f"summary.evidence_matrix.cells[{index}].run_lineage.{field} must match summary.metrics[{index}]")
        rigor = cell.get("statistical_rigor") if isinstance(cell.get("statistical_rigor"), dict) else {}
        row_rigor = _statistical_rigor_status_for_row(row)
        for field in (
            "status",
            "n",
            "ci95_method",
            "confidence_level",
            "degrees_of_freedom",
            "ci95",
            "ci95_normal_approx",
            "blocking_reasons",
        ):
            expected = row_rigor.get(field)
            if expected is not None and rigor.get(field) is not None and not _numbers_match(rigor.get(field), expected):
                errors.append(f"summary.evidence_matrix.cells[{index}].statistical_rigor.{field} must match summary.metrics[{index}]")
        serial = cell.get("serial") if isinstance(cell.get("serial"), dict) else {}
        transport = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
        serial_cert = row.get("serial_certification") if isinstance(row.get("serial_certification"), dict) else {}
        serial_expected = {
            "status": serial_cert.get("status"),
            "source": serial_cert.get("source"),
            "effective_uart_bps": transport.get("effective_uart_bps"),
            "theoretical_uart_bps": transport.get("theoretical_uart_bps"),
            "uart_utilization": transport.get("uart_utilization"),
            "uart_gap_ratio": transport.get("uart_gap_ratio"),
            "uart_gap_bps": transport.get("uart_gap_bps"),
            "protocol_payload_efficiency": transport.get("protocol_payload_efficiency"),
            "effective_payload_bps": transport.get("effective_payload_bps"),
            "theoretical_payload_bps": transport.get("theoretical_payload_bps"),
            "payload_bps_gap": transport.get("payload_bps_gap"),
            "payload_bps_gap_ratio": transport.get("payload_bps_gap_ratio"),
            "host_tx_bytes": transport.get("host_tx_bytes"),
            "host_write_elapsed_s": transport.get("host_write_elapsed_s"),
            "host_write_calls": transport.get("host_write_calls"),
            "host_write_latency_ms": transport.get("host_write_latency_ms"),
            "host_read_latency_ms": transport.get("host_read_latency_ms"),
            "ack_latency_ms": transport.get("ack_latency_ms"),
            "done_latency_ms": transport.get("done_latency_ms"),
            "bytes_per_sample": transport.get("bytes_per_sample"),
            "sync_silence_retries": transport.get("sync_silence_retries"),
            "sync_incomplete_retries": transport.get("sync_incomplete_retries"),
            "sync_timeout_count": transport.get("sync_timeout_count"),
            "transport_service_frame_budget": transport.get("transport_service_frame_budget"),
            "zero_copy_hot_path_count": transport.get("zero_copy_hot_path_count"),
            "bounded_copy_path_count": transport.get("bounded_copy_path_count"),
            "bounded_copy_max_payload_bytes": transport.get("bounded_copy_max_payload_bytes"),
            "max_tx_writes_per_frame": transport.get("max_tx_writes_per_frame"),
            "coalesced_payload_max_bytes": transport.get("coalesced_payload_max_bytes"),
            "fault_counters": transport.get("fault_counters"),
            "queue_full_count": transport.get("queue_full_count"),
        }
        for field, expected in serial_expected.items():
            if expected is not None and serial.get(field) is not None and not _numbers_match(serial.get(field), expected):
                errors.append(f"summary.evidence_matrix.cells[{index}].serial.{field} must match summary.metrics[{index}]")
        performance = cell.get("performance") if isinstance(cell.get("performance"), dict) else {}
        for field, expected in {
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
        }.items():
            if expected is not None and performance.get(field) is not None and not _numbers_match(performance.get(field), expected):
                errors.append(f"summary.evidence_matrix.cells[{index}].performance.{field} must match summary.metrics[{index}]")
        power = cell.get("power") if isinstance(cell.get("power"), dict) else {}
        for field, expected in {
            "train_energy_uj_per_sample": _row_energy_value_for_validation(row, "train", "train_energy_uj_per_sample"),
            "infer_energy_uj_per_sample": _row_energy_value_for_validation(row, "infer", "test_energy_uj_per_sample"),
        }.items():
            if expected is not None and power.get(field) is not None and not _numbers_match(power.get(field), expected):
                errors.append(f"summary.evidence_matrix.cells[{index}].power.{field} must match summary.metrics[{index}]")
        resource = cell.get("resource") if isinstance(cell.get("resource"), dict) else {}
        memory = row.get("memory") if isinstance(row.get("memory"), dict) else {}
        for field, expected in {
            "model_memory_bytes": _resource_counter_value(memory, "model_memory_bytes"),
            "free_heap_bytes": _resource_counter_value(memory, "free_heap_bytes"),
            "max_alloc_bytes": _resource_counter_value(memory, "max_alloc_bytes"),
            "peak_allocated_bytes": _resource_counter_value(memory, "peak_allocated_bytes"),
            "stack_high_watermark_bytes": _resource_counter_value(memory, "stack_high_watermark_bytes"),
            "malloc_calls_during_training": _resource_counter_value(memory, "malloc_calls_during_training"),
            "malloc_calls_during_testing": _resource_counter_value(memory, "malloc_calls_during_testing"),
            "no_heap_after_init": memory.get("no_heap_after_init"),
        }.items():
            if expected is not None and resource.get(field) is not None and not _numbers_match(resource.get(field), expected):
                errors.append(f"summary.evidence_matrix.cells[{index}].resource.{field} must match summary.metrics[{index}]")
        environment = cell.get("environment") if isinstance(cell.get("environment"), dict) else {}
        row_environment = row.get("environment") if isinstance(row.get("environment"), dict) else {}
        for field in (
            "cpu_frequency_mhz",
            "configured_cpu_frequency_mhz",
            "cpu_frequency_gap_mhz",
            "psram_mode",
            "configured_psram_mode",
        ):
            expected = row_environment.get(field)
            if expected is not None and environment.get(field) is not None and not _numbers_match(environment.get(field), expected):
                errors.append(f"summary.evidence_matrix.cells[{index}].environment.{field} must match summary.metrics[{index}]")
    return errors
