"""Auto-split layer 0 of project_workloads (topological)."""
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

_rs = _sys.modules[__package__]
SCHEMAS_DIR = PROJECT_ROOT / "schemas"
PROJECTS_MANIFEST_PATH = PROJECT_ROOT / "projects" / "manifest.json"
WORKLOAD_REPORT_SCHEMA_ID = "esp32-paper-workload-report.v1"
WORKLOAD_REPORT_SCHEMA_VERSION = 1
WORKLOAD_REPORT_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-workload-report.v1.schema.json"
PUBLICATION_WORKLOAD_REPORT_SCHEMA_ID = "esp32-paper-workload-report.publication.v1"
PUBLICATION_WORKLOAD_REPORT_SCHEMA_VERSION = 1
PUBLICATION_WORKLOAD_REPORT_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-workload-report.publication.v1.schema.json"
EXPERIMENT_JOB_SCHEMA_ID = "experiment-job.v1"
EXPERIMENT_JOB_SCHEMA_VERSION = 1
EXPERIMENT_JOB_SCHEMA_PATH = SCHEMAS_DIR / "experiment-job.v1.schema.json"
RECOVERY_CONTRACT_SCHEMA_ID = "experiment-recovery-contract.v1"
RECOVERY_CONTRACT_SCHEMA_VERSION = 1
RECOVERY_CONTRACT_SCHEMA_PATH = SCHEMAS_DIR / "experiment-recovery-contract.v1.schema.json"
PIPELINE_COMPARISON_SCHEMA_ID = "esp32-paper-cross-job-pipeline-comparisons.v1"
PIPELINE_COMPARISON_SCHEMA_VERSION = 1
PIPELINE_COMPARISON_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-cross-job-pipeline-comparisons.v1.schema.json"
PIPELINE_COMPARISON_INDEX_SCHEMA_ID = "esp32-paper-pipeline-comparison-artifact-index.v1"
PIPELINE_COMPARISON_INDEX_SCHEMA_VERSION = 1
PIPELINE_COMPARISON_INDEX_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-pipeline-comparison-artifact-index.v1.schema.json"
TRANSPORT_ABI_SCHEMA_ID = "esp32-paper-transport-abi.v1"
TRANSPORT_ABI_SCHEMA_VERSION = 1
TRANSPORT_ABI_MANIFEST_PATH = SCHEMAS_DIR / "esp32-paper-transport-abi.v1.json"
TRANSPORT_ABI_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-transport-abi.v1.schema.json"
VERIFICATION_CACHE_SCHEMA_ID = "esp32-paper-verification-cache.v1"
VERIFICATION_CACHE_SCHEMA_VERSION = 1
VERIFICATION_CACHE_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-verification-cache.v1.schema.json"
EXECUTION_LEDGER_SCHEMA_ID = "esp32-paper-execution-ledger.v1"
EXECUTION_LEDGER_SCHEMA_VERSION = 1
EXECUTION_LEDGER_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-execution-ledger.v1.schema.json"
DEVICE_PROFILES_SCHEMA_ID = "esp32-paper-device-profiles.v1"
DEVICE_PROFILES_SCHEMA_VERSION = 1
DEVICE_PROFILES_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-device-profiles.v1.schema.json"
METRIC_CATALOG_SCHEMA_ID = "esp32-paper-metric-catalog.v1"
METRIC_CATALOG_SCHEMA_VERSION = 1
METRIC_CATALOG_PATH = SCHEMAS_DIR / "esp32-paper-metric-catalog.v1.json"
METRIC_CATALOG_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-metric-catalog.v1.schema.json"
REQUIREMENT_TRACE_SCHEMA_ID = "esp32-paper-requirement-trace.v1"
REQUIREMENT_TRACE_SCHEMA_VERSION = 1
REQUIREMENT_TRACE_PATH = SCHEMAS_DIR / "esp32-paper-requirement-trace.v1.json"
REQUIREMENT_TRACE_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-requirement-trace.v1.schema.json"
FIRMWARE_CONTRACT_SCHEMA_ID = "esp32-paper-firmware-contract.v1"
FIRMWARE_CONTRACT_SCHEMA_VERSION = 1
FIRMWARE_CONTRACT_SCHEMA_PATH = SCHEMAS_DIR / "esp32-paper-firmware-contract.v1.schema.json"
REQUIRED_ESPIDF_ENVS = {
    "prm_esp32_c2_fast_tm_lean",
    "prm_esp32_c3_fast_tm_lean",
    "prm_esp32_c6_fast_tm_lean",
    "prm_esp32_s3_fast_tm_lean",
    "prm_esp32_p4_fast_tm_lean",
}
PHYSICAL_FAULT_DRILL_EXPECTED_EVENTS = {
    "usb_disconnect": {
        "serial_disconnect_detected",
        "lease_released",
        "ledger_cell_failed_or_retried",
    },
    "power_cycle_ack_wait": {
        "ack_timeout_count_increments",
        "device_ready_reacquired",
        "result_not_certified",
    },
}
PUBLICATION_GATE_REQUIREMENTS = {
    "schema_validation": "REQ-METRIC-PROVENANCE",
    "expected_matrix_complete": "REQ-CROSS-JOB-COMPARISON-EVIDENCE",
    "all_runs_successful": "REQ-CRASH-RECOVERY",
    "repeated_run_stddev_ci95": "REQ-RUNTIME-PHASES",
    "per_run_seed_split_lineage": "REQ-CRASH-RECOVERY",
    "statistical_rigor_methods": "REQ-METRIC-PROVENANCE",
    "train_test_throughput_latency": "REQ-RUNTIME-PHASES",
    "bench_energy_per_train_infer_sample": "REQ-POWER-ENERGY",
    "serial_port_availability": "REQ-FIVE-DEVICE-ESPIDF",
    "transport_integrity": "REQ-TRANSPORT-ABI",
    "serial_link_certification": "REQ-TRANSPORT-PERFORMANCE",
    "transport_performance_evidence": "REQ-TRANSPORT-PERFORMANCE",
    "serial_adapter_benchmark": "REQ-TRANSPORT-PERFORMANCE",
    "raw_onchip_preproc_certification": "REQ-RAW-ONCHIP",
    "memory_footprint_heap_fragmentation": "REQ-RESOURCE-EFFICIENCY",
    "precision_recall_f1": "REQ-METRIC-PROVENANCE",
    "confusion_matrix_fpr_fnr": "REQ-METRIC-PROVENANCE",
    "latency_tail_jitter": "REQ-RUNTIME-PHASES",
    "dataset_split_hashes": "REQ-METRIC-PROVENANCE",
    "thermal_voltage_clock_context": "REQ-RESOURCE-EFFICIENCY",
    "five_device_matrix": "REQ-FIVE-DEVICE-ESPIDF",
    "execution_ledger": "REQ-CRASH-RECOVERY",
    "evidence_matrix": "REQ-METRIC-PROVENANCE",
    "repetition_policy": "REQ-RUNTIME-PHASES",
    "run_lineage_policy": "REQ-CRASH-RECOVERY",
    "statistical_rigor_policy": "REQ-METRIC-PROVENANCE",
    "publication_matrix_preset": "REQ-CROSS-JOB-COMPARISON-EVIDENCE",
    "remaining_bench_proof": "REQ-CROSS-JOB-COMPARISON-EVIDENCE",
    "hardware_fault_drill_evidence": "REQ-HARDWARE-FAULT-DRILLS",
}
PAIRING_IDENTITY_FIELDS_FOR_VALIDATION = (
    "run_indices",
    "run_index_start",
    "dataset_hash",
    "split_hash",
    "firmware_hash",
    "transport_abi_hash",
    "schema_hash",
    "rail_voltage_mv",
    "clock_hz",
    "psram_mode",
    "runner_version",
)

def _read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))

def _stable_json_sha256(value: Any) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()

def _bench_execution_plan_sha256(plan: dict[str, Any]) -> str:
    return _stable_json_sha256({key: value for key, value in plan.items() if key != "plan_sha256"})

def workload_report_schema() -> dict[str, Any]:
    return _read_json(WORKLOAD_REPORT_SCHEMA_PATH)

def workload_report_schema_sha256() -> str:
    return hashlib.sha256(WORKLOAD_REPORT_SCHEMA_PATH.read_bytes()).hexdigest()

def workload_report_schema_record() -> dict[str, Any]:
    return {
        "id": WORKLOAD_REPORT_SCHEMA_ID,
        "version": WORKLOAD_REPORT_SCHEMA_VERSION,
        "path": str(WORKLOAD_REPORT_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": workload_report_schema_sha256(),
    }

def publication_workload_report_schema() -> dict[str, Any]:
    return _read_json(PUBLICATION_WORKLOAD_REPORT_SCHEMA_PATH)

def publication_workload_report_schema_sha256() -> str:
    return hashlib.sha256(PUBLICATION_WORKLOAD_REPORT_SCHEMA_PATH.read_bytes()).hexdigest()

def publication_workload_report_schema_record() -> dict[str, Any]:
    return {
        "id": PUBLICATION_WORKLOAD_REPORT_SCHEMA_ID,
        "version": PUBLICATION_WORKLOAD_REPORT_SCHEMA_VERSION,
        "path": str(PUBLICATION_WORKLOAD_REPORT_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": publication_workload_report_schema_sha256(),
    }

def experiment_job_schema() -> dict[str, Any]:
    return _read_json(EXPERIMENT_JOB_SCHEMA_PATH)

def experiment_job_schema_sha256() -> str:
    return hashlib.sha256(EXPERIMENT_JOB_SCHEMA_PATH.read_bytes()).hexdigest()

def experiment_job_schema_record() -> dict[str, Any]:
    return {
        "id": EXPERIMENT_JOB_SCHEMA_ID,
        "version": EXPERIMENT_JOB_SCHEMA_VERSION,
        "path": str(EXPERIMENT_JOB_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": experiment_job_schema_sha256(),
    }

def recovery_contract_schema() -> dict[str, Any]:
    return _read_json(RECOVERY_CONTRACT_SCHEMA_PATH)

def recovery_contract_schema_sha256() -> str:
    return hashlib.sha256(RECOVERY_CONTRACT_SCHEMA_PATH.read_bytes()).hexdigest()

def recovery_contract_schema_record() -> dict[str, Any]:
    return {
        "id": RECOVERY_CONTRACT_SCHEMA_ID,
        "version": RECOVERY_CONTRACT_SCHEMA_VERSION,
        "path": str(RECOVERY_CONTRACT_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": recovery_contract_schema_sha256(),
    }

def pipeline_comparison_schema() -> dict[str, Any]:
    return _read_json(PIPELINE_COMPARISON_SCHEMA_PATH)

def pipeline_comparison_schema_sha256() -> str:
    return hashlib.sha256(PIPELINE_COMPARISON_SCHEMA_PATH.read_bytes()).hexdigest()

def pipeline_comparison_schema_record() -> dict[str, Any]:
    return {
        "id": PIPELINE_COMPARISON_SCHEMA_ID,
        "version": PIPELINE_COMPARISON_SCHEMA_VERSION,
        "path": str(PIPELINE_COMPARISON_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": pipeline_comparison_schema_sha256(),
    }

def pipeline_comparison_index_schema() -> dict[str, Any]:
    return _read_json(PIPELINE_COMPARISON_INDEX_SCHEMA_PATH)

def pipeline_comparison_index_schema_sha256() -> str:
    return hashlib.sha256(PIPELINE_COMPARISON_INDEX_SCHEMA_PATH.read_bytes()).hexdigest()

def pipeline_comparison_index_schema_record() -> dict[str, Any]:
    return {
        "id": PIPELINE_COMPARISON_INDEX_SCHEMA_ID,
        "version": PIPELINE_COMPARISON_INDEX_SCHEMA_VERSION,
        "path": str(PIPELINE_COMPARISON_INDEX_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": pipeline_comparison_index_schema_sha256(),
    }

def transport_abi_manifest() -> dict[str, Any]:
    return _read_json(TRANSPORT_ABI_MANIFEST_PATH)

def transport_abi_json_schema() -> dict[str, Any]:
    return _read_json(TRANSPORT_ABI_SCHEMA_PATH)

def transport_abi_manifest_sha256() -> str:
    return hashlib.sha256(TRANSPORT_ABI_MANIFEST_PATH.read_bytes()).hexdigest()

def transport_abi_schema_sha256() -> str:
    return hashlib.sha256(TRANSPORT_ABI_SCHEMA_PATH.read_bytes()).hexdigest()

def transport_abi_schema_record() -> dict[str, Any]:
    manifest = transport_abi_manifest()
    return {
        "id": TRANSPORT_ABI_SCHEMA_ID,
        "version": TRANSPORT_ABI_SCHEMA_VERSION,
        "manifest_path": str(TRANSPORT_ABI_MANIFEST_PATH.relative_to(PROJECT_ROOT)),
        "manifest_sha256": transport_abi_manifest_sha256(),
        "schema_path": str(TRANSPORT_ABI_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "schema_sha256": transport_abi_schema_sha256(),
        "runtime_bounds": manifest.get("runtime_bounds", {}),
    }

def verification_cache_schema() -> dict[str, Any]:
    return _read_json(VERIFICATION_CACHE_SCHEMA_PATH)

def verification_cache_schema_sha256() -> str:
    return hashlib.sha256(VERIFICATION_CACHE_SCHEMA_PATH.read_bytes()).hexdigest()

def verification_cache_schema_record() -> dict[str, Any]:
    return {
        "id": VERIFICATION_CACHE_SCHEMA_ID,
        "version": VERIFICATION_CACHE_SCHEMA_VERSION,
        "path": str(VERIFICATION_CACHE_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": verification_cache_schema_sha256(),
    }

def execution_ledger_schema() -> dict[str, Any]:
    return _read_json(EXECUTION_LEDGER_SCHEMA_PATH)

def execution_ledger_schema_sha256() -> str:
    return hashlib.sha256(EXECUTION_LEDGER_SCHEMA_PATH.read_bytes()).hexdigest()

def execution_ledger_schema_record() -> dict[str, Any]:
    return {
        "id": EXECUTION_LEDGER_SCHEMA_ID,
        "version": EXECUTION_LEDGER_SCHEMA_VERSION,
        "path": str(EXECUTION_LEDGER_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": execution_ledger_schema_sha256(),
    }

def device_profiles_manifest() -> dict[str, Any]:
    return _read_json(PROJECTS_MANIFEST_PATH)

def device_profiles_schema() -> dict[str, Any]:
    return _read_json(DEVICE_PROFILES_SCHEMA_PATH)

def device_profiles_manifest_sha256() -> str:
    return hashlib.sha256(PROJECTS_MANIFEST_PATH.read_bytes()).hexdigest()

def device_profiles_schema_sha256() -> str:
    return hashlib.sha256(DEVICE_PROFILES_SCHEMA_PATH.read_bytes()).hexdigest()

def device_profiles_schema_record() -> dict[str, Any]:
    return {
        "id": DEVICE_PROFILES_SCHEMA_ID,
        "version": DEVICE_PROFILES_SCHEMA_VERSION,
        "manifest_path": str(PROJECTS_MANIFEST_PATH.relative_to(PROJECT_ROOT)),
        "manifest_sha256": device_profiles_manifest_sha256(),
        "schema_path": str(DEVICE_PROFILES_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "schema_sha256": device_profiles_schema_sha256(),
    }

def metric_catalog_manifest() -> dict[str, Any]:
    return _read_json(METRIC_CATALOG_PATH)

def metric_catalog_schema() -> dict[str, Any]:
    return _read_json(METRIC_CATALOG_SCHEMA_PATH)

def metric_catalog_manifest_sha256() -> str:
    return hashlib.sha256(METRIC_CATALOG_PATH.read_bytes()).hexdigest()

def metric_catalog_schema_sha256() -> str:
    return hashlib.sha256(METRIC_CATALOG_SCHEMA_PATH.read_bytes()).hexdigest()

def metric_catalog_schema_record() -> dict[str, Any]:
    return {
        "id": METRIC_CATALOG_SCHEMA_ID,
        "version": METRIC_CATALOG_SCHEMA_VERSION,
        "manifest_path": str(METRIC_CATALOG_PATH.relative_to(PROJECT_ROOT)),
        "manifest_sha256": metric_catalog_manifest_sha256(),
        "schema_path": str(METRIC_CATALOG_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "schema_sha256": metric_catalog_schema_sha256(),
    }

def requirement_trace_manifest() -> dict[str, Any]:
    return _read_json(REQUIREMENT_TRACE_PATH)

def requirement_trace_schema() -> dict[str, Any]:
    return _read_json(REQUIREMENT_TRACE_SCHEMA_PATH)

def requirement_trace_manifest_sha256() -> str:
    return hashlib.sha256(REQUIREMENT_TRACE_PATH.read_bytes()).hexdigest()

def requirement_trace_schema_sha256() -> str:
    return hashlib.sha256(REQUIREMENT_TRACE_SCHEMA_PATH.read_bytes()).hexdigest()

def requirement_trace_schema_record() -> dict[str, Any]:
    return {
        "id": REQUIREMENT_TRACE_SCHEMA_ID,
        "version": REQUIREMENT_TRACE_SCHEMA_VERSION,
        "manifest_path": str(REQUIREMENT_TRACE_PATH.relative_to(PROJECT_ROOT)),
        "manifest_sha256": requirement_trace_manifest_sha256(),
        "schema_path": str(REQUIREMENT_TRACE_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "schema_sha256": requirement_trace_schema_sha256(),
    }

def firmware_contract_schema() -> dict[str, Any]:
    return _read_json(FIRMWARE_CONTRACT_SCHEMA_PATH)

def firmware_contract_schema_sha256() -> str:
    return hashlib.sha256(FIRMWARE_CONTRACT_SCHEMA_PATH.read_bytes()).hexdigest()

def firmware_contract_schema_record() -> dict[str, Any]:
    return {
        "id": FIRMWARE_CONTRACT_SCHEMA_ID,
        "version": FIRMWARE_CONTRACT_SCHEMA_VERSION,
        "path": str(FIRMWARE_CONTRACT_SCHEMA_PATH.relative_to(PROJECT_ROOT)),
        "sha256": firmware_contract_schema_sha256(),
    }

def _esp32_paper_project(manifest: dict[str, Any]) -> dict[str, Any]:
    projects = manifest.get("projects") if isinstance(manifest.get("projects"), list) else []
    for project in projects:
        if isinstance(project, dict) and project.get("name") == "esp32_paper":
            return project
    return {}

def canonical_esp32_device_ids(manifest: dict[str, Any] | None = None) -> list[str]:
    manifest = manifest if manifest is not None else device_profiles_manifest()
    project = _esp32_paper_project(manifest)
    devices = project.get("supported_devices") if isinstance(project.get("supported_devices"), dict) else {}
    return sorted(str(device_id) for device_id in devices if device_id)

def _trace_path_covers(trace_path: str, required_path: str) -> bool:
    if trace_path == required_path:
        return True
    if required_path.startswith(trace_path + ".") or trace_path.startswith(required_path + "."):
        return True
    if "+" in trace_path:
        return any(_trace_path_covers(part.strip(), required_path) for part in trace_path.split("+"))
    return False

def _json_path(parts: Any) -> str:
    path = "".join(f"[{part}]" if isinstance(part, int) else f".{part}" for part in parts)
    return path.lstrip(".") or "$"

def validate_transport_abi_manifest(
    manifest: dict[str, Any] | None = None,
    schema: dict[str, Any] | None = None,
) -> list[str]:
    """Validate the transport ABI manifest and its optimization invariants."""
    manifest = manifest if manifest is not None else transport_abi_manifest()
    schema = schema if schema is not None else transport_abi_json_schema()

    errors = [
        f"{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(schema).iter_errors(manifest)
    ]
    errors.sort()

    protocol = manifest.get("protocol") if isinstance(manifest.get("protocol"), dict) else {}
    payloads = manifest.get("payloads") if isinstance(manifest.get("payloads"), dict) else {}
    contract = (
        manifest.get("optimization_contract")
        if isinstance(manifest.get("optimization_contract"), dict)
        else {}
    )
    runtime_bounds = (
        manifest.get("runtime_bounds")
        if isinstance(manifest.get("runtime_bounds"), dict)
        else {}
    )
    verification = (
        manifest.get("verification_strategy")
        if isinstance(manifest.get("verification_strategy"), dict)
        else {}
    )

    header_size = protocol.get("header_size")
    checksum_size = protocol.get("checksum_size")
    if isinstance(header_size, int) and isinstance(checksum_size, int):
        if contract.get("checksummed_frame_overhead_bytes") != header_size + checksum_size:
            errors.append("optimization_contract.checksummed_frame_overhead_bytes must equal header_size + checksum_size")
        if contract.get("unchecked_frame_overhead_bytes") != header_size:
            errors.append("optimization_contract.unchecked_frame_overhead_bytes must equal header_size")
        decoder_default = runtime_bounds.get("decoder_default_capacity_bytes")
        decoder_max = runtime_bounds.get("decoder_max_payload_len")
        if isinstance(decoder_default, dict) and isinstance(decoder_max, dict):
            if decoder_default.get("value") != header_size + checksum_size + decoder_max.get("value", 0):
                errors.append("runtime_bounds.decoder_default_capacity_bytes must equal header_size + checksum_size + decoder_max_payload_len")

    protocol_stats = payloads.get("protocol_stats") if isinstance(payloads.get("protocol_stats"), dict) else {}
    protocol_stats_size = protocol_stats.get("size")
    if isinstance(protocol_stats_size, int):
        if contract.get("coalesced_payload_max_bytes") != protocol_stats_size:
            errors.append("optimization_contract.coalesced_payload_max_bytes must equal payloads.protocol_stats.size")
        decoder_default = runtime_bounds.get("decoder_default_capacity_bytes")
        decoder_max = runtime_bounds.get("decoder_max_payload_len")
        decoder_default_value = decoder_default.get("value") if isinstance(decoder_default, dict) else None
        decoder_max_value = decoder_max.get("value") if isinstance(decoder_max, dict) else None
        coalesced_payload_max = contract.get("coalesced_payload_max_bytes")
        checksummed_overhead = contract.get("checksummed_frame_overhead_bytes")
        if isinstance(coalesced_payload_max, int) and isinstance(decoder_max_value, int):
            if coalesced_payload_max > decoder_max_value:
                errors.append("optimization_contract.coalesced_payload_max_bytes must not exceed decoder_max_payload_len")
        if (
            isinstance(coalesced_payload_max, int)
            and isinstance(checksummed_overhead, int)
            and isinstance(decoder_default_value, int)
        ):
            if coalesced_payload_max + checksummed_overhead > decoder_default_value:
                errors.append("optimization_contract.coalesced_payload_max_bytes plus checksummed overhead must fit decoder_default_capacity_bytes")

    bounded_copy_paths = contract.get("bounded_copy_paths")
    if isinstance(bounded_copy_paths, list):
        bounded_paths = {
            item.get("path"): item
            for item in bounded_copy_paths
            if isinstance(item, dict) and isinstance(item.get("path"), str)
        }
        coalesced_payload_max = contract.get("coalesced_payload_max_bytes")
        checksummed_overhead = contract.get("checksummed_frame_overhead_bytes")
        small_telemetry = bounded_paths.get("small_telemetry_tx")
        if isinstance(small_telemetry, dict) and isinstance(coalesced_payload_max, int):
            if small_telemetry.get("max_payload_bytes") != coalesced_payload_max:
                errors.append("optimization_contract.bounded_copy_paths.small_telemetry_tx.max_payload_bytes must equal coalesced_payload_max_bytes")
        header_checksum = bounded_paths.get("header_checksum_tx")
        if isinstance(header_checksum, dict) and isinstance(checksummed_overhead, int):
            if header_checksum.get("max_payload_bytes") != checksummed_overhead:
                errors.append("optimization_contract.bounded_copy_paths.header_checksum_tx.max_payload_bytes must equal checksummed_frame_overhead_bytes")

    hot_path_constraints = contract.get("hot_path_constraints")
    if isinstance(hot_path_constraints, list):
        for required in ("no_dynamic_allocation", "caller_owned_encode_plan", "single_tx_lock_per_frame"):
            if required not in hot_path_constraints:
                errors.append(f"optimization_contract.hot_path_constraints must include {required}")

    build_policy = verification.get("build_policy") if isinstance(verification.get("build_policy"), dict) else {}
    if build_policy.get("serialize_platformio") is not True:
        errors.append("verification_strategy.build_policy.serialize_platformio must be true")
    evidence_keys = verification.get("evidence_keys")
    if isinstance(evidence_keys, list):
        for required in (
            "manifest_sha256",
            "schema_sha256",
            "firmware_binary_sha256",
            "device_id",
            "serial_port",
            "result_artifact_sha256",
        ):
            if required not in evidence_keys:
                errors.append(f"verification_strategy.evidence_keys must include {required}")

    return sorted(errors)

def _validate_publication_blocking_summary(profile: dict[str, Any], path: str) -> list[str]:
    errors: list[str] = []
    blockers = profile.get("blocking_gates") if isinstance(profile.get("blocking_gates"), list) else []
    summary = profile.get("blocking_summary") if isinstance(profile.get("blocking_summary"), dict) else {}
    if not summary:
        return errors
    if summary.get("total") != len(blockers):
        errors.append(f"{path}.blocking_summary.total must equal len(blocking_gates)")
    by_status = summary.get("by_status") if isinstance(summary.get("by_status"), dict) else {}
    expected_by_status: dict[str, int] = {}
    expected_by_source: dict[str, int] = {}
    expected_by_cost: dict[str, int] = {}
    for item in blockers:
        if not isinstance(item, dict):
            continue
        hint = item.get("verification_hint") if isinstance(item.get("verification_hint"), dict) else {}
        verification_input = hint.get("verification_input") if isinstance(hint.get("verification_input"), dict) else None
        verification_sha = hint.get("verification_input_sha256")
        if verification_input is not None and isinstance(verification_sha, str):
            encoded = json.dumps(verification_input, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
            expected_sha = hashlib.sha256(encoded).hexdigest()
            if verification_sha != expected_sha:
                errors.append(f"{path}.blocking_gates.{item.get('name')}.verification_hint.verification_input_sha256 mismatch")
            if hint.get("verification_input_content_address") != f"sha256:{verification_sha}":
                errors.append(
                    f"{path}.blocking_gates.{item.get('name')}.verification_hint.verification_input_content_address must match verification_input_sha256"
                )
        status = str(item.get("status") or "missing")
        expected_by_status[status] = expected_by_status.get(status, 0) + 1
        source = str(item.get("source") or "unspecified")
        expected_by_source[source] = expected_by_source.get(source, 0) + 1
        hint = item.get("verification_hint") if isinstance(item.get("verification_hint"), dict) else {}
        cost = str(hint.get("verification_cost_class") or "uncategorized")
        expected_by_cost[cost] = expected_by_cost.get(cost, 0) + 1
    if by_status != dict(sorted(expected_by_status.items())):
        errors.append(f"{path}.blocking_summary.by_status must match blocking_gates")
    by_source = summary.get("by_source") if isinstance(summary.get("by_source"), dict) else {}
    if by_source != dict(sorted(expected_by_source.items())):
        errors.append(f"{path}.blocking_summary.by_source must match blocking_gates")
    by_cost = summary.get("by_cost_class") if isinstance(summary.get("by_cost_class"), dict) else {}
    if by_cost and by_cost != dict(sorted(expected_by_cost.items())):
        errors.append(f"{path}.blocking_summary.by_cost_class must match blocking_gates")
    if "hardware_required_count" in summary and summary.get("hardware_required_count") != expected_by_cost.get("hardware_required", 0):
        errors.append(f"{path}.blocking_summary.hardware_required_count must match by_cost_class.hardware_required")
    top = summary.get("top") if isinstance(summary.get("top"), list) else []
    if len(top) > min(8, len(blockers)):
        errors.append(f"{path}.blocking_summary.top must contain at most the first eight prioritized blockers")
    blocker_names = {item.get("name") for item in blockers if isinstance(item, dict)}
    for index, item in enumerate(top):
        if not isinstance(item, dict):
            continue
        if item.get("name") not in blocker_names:
            errors.append(f"{path}.blocking_summary.top[{index}] must reference blocking_gates")
    queue = summary.get("verification_queue") if isinstance(summary.get("verification_queue"), list) else []
    if len(queue) > min(8, len(blockers)):
        errors.append(f"{path}.blocking_summary.verification_queue must contain at most the first eight verification blockers")
    cost_rank = {"host_only_fast": 0, "cached_or_replayable": 1, "hardware_required": 2}
    prior_rank = -1
    for index, item in enumerate(queue):
        if not isinstance(item, dict):
            continue
        if item.get("name") not in blocker_names:
            errors.append(f"{path}.blocking_summary.verification_queue[{index}] must reference blocking_gates")
        hint = item.get("verification_hint") if isinstance(item.get("verification_hint"), dict) else {}
        rank = cost_rank.get(str(hint.get("verification_cost_class") or ""), 3)
        if rank < prior_rank:
            errors.append(f"{path}.blocking_summary.verification_queue must be ordered by verification_cost_class")
            break
        prior_rank = rank
    next_verification = summary.get("next_verification")
    if next_verification is not None:
        if not isinstance(next_verification, dict):
            errors.append(f"{path}.blocking_summary.next_verification must be an object or null")
        elif not queue or next_verification.get("name") != queue[0].get("name"):
            errors.append(f"{path}.blocking_summary.next_verification must match verification_queue[0]")
    return errors

def _valid_sha256(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None

def _non_placeholder(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip()) and not value.strip().startswith("<")

def _validate_physical_fault_drill_operator_evidence(
    *,
    result: dict[str, Any],
    result_index: int,
) -> list[str]:
    path = f"fault_drills.results[{result_index}].evidence.operator_evidence"
    errors: list[str] = []
    drill = str(result.get("drill") or "")
    expected = PHYSICAL_FAULT_DRILL_EXPECTED_EVENTS.get(drill)
    evidence_container = result.get("evidence") if isinstance(result.get("evidence"), dict) else {}
    evidence = (
        evidence_container.get("operator_evidence")
        if isinstance(evidence_container.get("operator_evidence"), dict)
        else None
    )
    validation_errors = (
        evidence_container.get("validation_errors")
        if isinstance(evidence_container.get("validation_errors"), list)
        else []
    )
    if evidence is None:
        if result.get("status") == "ok":
            errors.append(f"{path} is required when physical fault drill result status is ok")
        return errors
    if expected is None:
        errors.append(f"{path}.drill is not a supported physical fault drill")
        expected = set()
    if evidence.get("device") != result.get("device"):
        errors.append(f"{path}.device must match fault_drills.results[{result_index}].device")
    if evidence.get("drill") != result.get("drill"):
        errors.append(f"{path}.drill must match fault_drills.results[{result_index}].drill")
    if evidence.get("performed") is not True:
        errors.append(f"{path}.performed must be true")
    if evidence.get("recovery_complete") is not True:
        errors.append(f"{path}.recovery_complete must be true")
    created_at = evidence.get("created_at")
    if not isinstance(created_at, str) or not created_at.strip():
        errors.append(f"{path}.created_at is required")
    else:
        try:
            datetime.fromisoformat(created_at.replace("Z", "+00:00"))
        except ValueError:
            errors.append(f"{path}.created_at must be ISO-8601 parseable")
    observed = {str(item) for item in evidence.get("observed_events", []) if item}
    recorded_expected = {str(item) for item in evidence.get("expected_events", []) if item}
    if recorded_expected != expected:
        errors.append(f"{path}.expected_events must match the physical drill catalog")
    missing = sorted(expected - observed)
    if missing:
        errors.append(f"{path}.observed_events missing expected events: {','.join(missing)}")
    operator_valid = _non_placeholder(evidence.get("operator"))
    actuator_valid = _non_placeholder(evidence.get("actuator_id"))
    if not operator_valid and not actuator_valid:
        errors.append(f"{path}.operator or actuator_id must be present and non-placeholder")
    if operator_valid and actuator_valid:
        errors.append(f"{path}.operator and actuator_id are mutually exclusive certifying identities")
    source = evidence.get("source") if isinstance(evidence.get("source"), dict) else {}
    if not _non_placeholder(source.get("tool")):
        errors.append(f"{path}.source.tool is required")
    observed_artifact = source.get("procedure_artifact") if isinstance(source.get("procedure_artifact"), dict) else {}
    if observed_artifact.get("exists") is not True:
        errors.append(f"{path}.source.procedure_artifact.exists must be true")
    if not isinstance(observed_artifact.get("path"), str) or not observed_artifact.get("path"):
        errors.append(f"{path}.source.procedure_artifact.path is required")
    if not _valid_sha256(observed_artifact.get("sha256")):
        errors.append(f"{path}.source.procedure_artifact.sha256 must be a sha256 hex digest")
    procedure = evidence_container.get("procedure") if isinstance(evidence_container.get("procedure"), dict) else {}
    procedure_artifact = procedure.get("artifact") if isinstance(procedure.get("artifact"), dict) else {}
    if procedure_artifact:
        if procedure_artifact.get("path") and observed_artifact.get("path") != procedure_artifact.get("path"):
            errors.append(f"{path}.source.procedure_artifact.path must match procedure.artifact.path")
        if procedure_artifact.get("sha256") and observed_artifact.get("sha256") != procedure_artifact.get("sha256"):
            errors.append(f"{path}.source.procedure_artifact.sha256 must match procedure.artifact.sha256")
    operator_artifact = (
        evidence_container.get("operator_evidence_artifact")
        if isinstance(evidence_container.get("operator_evidence_artifact"), dict)
        else {}
    )
    if result.get("status") == "ok":
        if validation_errors:
            errors.append(f"fault_drills.results[{result_index}].evidence.validation_errors must be empty when status is ok")
        if operator_artifact.get("exists") is not True:
            errors.append(
                f"fault_drills.results[{result_index}].evidence.operator_evidence_artifact.exists must be true when status is ok"
            )
        if not _valid_sha256(operator_artifact.get("sha256")):
            errors.append(
                f"fault_drills.results[{result_index}].evidence.operator_evidence_artifact.sha256 must be a sha256 hex digest when status is ok"
            )
    return errors

def _validate_fault_drill_report_semantics(report: dict[str, Any]) -> list[str]:
    fault_drills = report.get("fault_drills") if isinstance(report.get("fault_drills"), dict) else {}
    results = fault_drills.get("results") if isinstance(fault_drills.get("results"), list) else []
    errors: list[str] = []
    for index, item in enumerate(results):
        if isinstance(item, dict) and item.get("drill") in PHYSICAL_FAULT_DRILL_EXPECTED_EVENTS:
            errors.extend(_validate_physical_fault_drill_operator_evidence(result=item, result_index=index))
    return errors

def _certifying_bench_power_phase(bench: dict[str, Any], phase: str) -> bool:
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

def _numbers_match(left: Any, right: Any, *, tolerance: float = 1e-9) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return left == right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return abs(float(left) - float(right)) <= tolerance
    return left == right

def _validate_frame_accounting_summary(
    frame_accounting: dict[str, Any],
    transport_rows: list[dict[str, Any]],
) -> list[str]:
    row_accounting = [
        row.get("frame_accounting")
        for row in transport_rows
        if isinstance(row.get("frame_accounting"), dict)
    ]
    if not frame_accounting or not row_accounting:
        return []

    status_counts: dict[str, int] = {}
    missing_categories: dict[str, int] = {}
    derived_categories: dict[str, int] = {}
    totals = {
        "total_frames": 0.0,
        "checked_frames": 0.0,
        "unchecked_frames": 0.0,
        "overhead_bytes": 0.0,
        "payload_bytes": 0.0,
        "wire_bytes": 0.0,
        "observed_wire_bytes": 0.0,
    }
    for item in row_accounting:
        status = str(item.get("status") or "missing")
        status_counts[status] = status_counts.get(status, 0) + 1
        for name in item.get("missing_categories", []) if isinstance(item.get("missing_categories"), list) else []:
            missing_categories[str(name)] = missing_categories.get(str(name), 0) + 1
        for name in item.get("derived_categories", []) if isinstance(item.get("derived_categories"), list) else []:
            derived_categories[str(name)] = derived_categories.get(str(name), 0) + 1
        for key in totals:
            value = item.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                totals[key] += float(value)

    errors: list[str] = []
    if frame_accounting.get("rows") not in {None, len(transport_rows)}:
        errors.append("summary.transport_performance_evidence.frame_accounting.rows must match metric transport rows")
    expected_status = "ok" if status_counts.get("ok", 0) == len(transport_rows) else "partial" if row_accounting else "missing"
    if frame_accounting.get("status") not in {None, expected_status}:
        errors.append("summary.transport_performance_evidence.frame_accounting.status must match row frame accounting")
    if isinstance(frame_accounting.get("status_counts"), dict) and frame_accounting.get("status_counts") != status_counts:
        errors.append("summary.transport_performance_evidence.frame_accounting.status_counts must match row frame accounting")
    if isinstance(frame_accounting.get("missing_categories"), dict) and frame_accounting.get("missing_categories") != missing_categories:
        errors.append("summary.transport_performance_evidence.frame_accounting.missing_categories must match row frame accounting")
    if isinstance(frame_accounting.get("derived_categories"), dict) and frame_accounting.get("derived_categories") != derived_categories:
        errors.append("summary.transport_performance_evidence.frame_accounting.derived_categories must match row frame accounting")
    for key, expected in totals.items():
        observed = frame_accounting.get(key)
        expected_value = expected if expected else None if key in {"wire_bytes", "observed_wire_bytes"} else expected
        if observed is not None and not _numbers_match(observed, expected_value):
            errors.append(f"summary.transport_performance_evidence.frame_accounting.{key} must match row frame accounting")
    payload = totals["payload_bytes"]
    wire = totals["wire_bytes"]
    observed_wire = totals["observed_wire_bytes"]
    expected_efficiency = payload / wire if wire else None
    expected_observed_efficiency = payload / observed_wire if observed_wire else None
    if frame_accounting.get("payload_efficiency") is not None and not _numbers_match(
        frame_accounting.get("payload_efficiency"), expected_efficiency
    ):
        errors.append("summary.transport_performance_evidence.frame_accounting.payload_efficiency must equal payload_bytes / wire_bytes")
    if frame_accounting.get("observed_payload_efficiency") is not None and not _numbers_match(
        frame_accounting.get("observed_payload_efficiency"), expected_observed_efficiency
    ):
        errors.append(
            "summary.transport_performance_evidence.frame_accounting.observed_payload_efficiency must equal payload_bytes / observed_wire_bytes"
        )
    if frame_accounting.get("status") == "ok" and status_counts.get("ok", 0) != len(transport_rows):
        errors.append(
            "summary.transport_performance_evidence.frame_accounting.status ok requires every metric row to carry ok frame accounting"
        )
    return errors

def _validate_fault_counter_summary(
    fault_counters: dict[str, Any],
    transport_rows: list[dict[str, Any]],
) -> list[str]:
    row_counters = [
        row.get("fault_counters")
        for row in transport_rows
        if isinstance(row.get("fault_counters"), dict)
    ]
    if not fault_counters or not row_counters:
        return []

    status_counts: dict[str, int] = {}
    missing_counters: dict[str, int] = {}
    nonzero_counters: dict[str, float] = {}
    counter_totals: dict[str, float] = {}
    present_rows = 0
    for item in row_counters:
        status = str(item.get("status") or "missing")
        status_counts[status] = status_counts.get(status, 0) + 1
        if status != "missing":
            present_rows += 1
        for name in item.get("missing_counters", []) if isinstance(item.get("missing_counters"), list) else []:
            missing_counters[str(name)] = missing_counters.get(str(name), 0) + 1
        nonzero = item.get("nonzero_counters") if isinstance(item.get("nonzero_counters"), dict) else {}
        for name, value in nonzero.items():
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                nonzero_counters[str(name)] = nonzero_counters.get(str(name), 0.0) + float(value)
        counters = item.get("counters") if isinstance(item.get("counters"), dict) else {}
        for name, counter in counters.items():
            if isinstance(counter, dict) and isinstance(counter.get("value"), (int, float)) and not isinstance(counter.get("value"), bool):
                counter_totals[str(name)] = counter_totals.get(str(name), 0.0) + float(counter["value"])

    errors: list[str] = []
    if fault_counters.get("rows") not in {None, len(transport_rows)}:
        errors.append("summary.transport_performance_evidence.fault_counters.rows must match metric transport rows")
    if fault_counters.get("present_rows") not in {None, present_rows}:
        errors.append("summary.transport_performance_evidence.fault_counters.present_rows must match row fault-counter evidence")
    expected_status = "ok" if status_counts.get("ok", 0) == len(transport_rows) else "partial" if present_rows else "missing"
    if fault_counters.get("status") not in {None, expected_status}:
        errors.append("summary.transport_performance_evidence.fault_counters.status must match row fault-counter evidence")
    if isinstance(fault_counters.get("status_counts"), dict) and fault_counters.get("status_counts") != status_counts:
        errors.append("summary.transport_performance_evidence.fault_counters.status_counts must match row fault-counter evidence")
    if isinstance(fault_counters.get("missing_counters"), dict) and fault_counters.get("missing_counters") != missing_counters:
        errors.append("summary.transport_performance_evidence.fault_counters.missing_counters must match row fault-counter evidence")
    if isinstance(fault_counters.get("nonzero_counters"), dict) and fault_counters.get("nonzero_counters") != nonzero_counters:
        errors.append("summary.transport_performance_evidence.fault_counters.nonzero_counters must match row fault-counter evidence")
    if isinstance(fault_counters.get("counter_totals"), dict):
        for name, expected in counter_totals.items():
            observed = fault_counters["counter_totals"].get(name)
            if observed is not None and not _numbers_match(observed, expected):
                errors.append("summary.transport_performance_evidence.fault_counters.counter_totals must match row fault-counter evidence")
                break
    expected_total = sum(counter_totals.values()) if present_rows else None
    if fault_counters.get("total_fault_count") is not None and not _numbers_match(
        fault_counters.get("total_fault_count"), expected_total
    ):
        errors.append("summary.transport_performance_evidence.fault_counters.total_fault_count must match row fault-counter evidence")
    if fault_counters.get("status") == "ok" and status_counts.get("ok", 0) != len(transport_rows):
        errors.append(
            "summary.transport_performance_evidence.fault_counters.status ok requires every metric row to carry ok fault counters"
        )
    return errors

def _validate_efficiency_threshold_summary(
    thresholds: dict[str, Any],
    transport_rows: list[dict[str, Any]],
) -> list[str]:
    row_thresholds = [
        row.get("efficiency_thresholds")
        for row in transport_rows
        if isinstance(row.get("efficiency_thresholds"), dict)
    ]
    if not thresholds or not row_thresholds:
        return []

    status_counts: dict[str, int] = {}
    blocking_reasons: dict[str, int] = {}
    threshold_policy: dict[str, Any] = {}
    for item in row_thresholds:
        status = str(item.get("status") or "missing")
        status_counts[status] = status_counts.get(status, 0) + 1
        for reason in item.get("blocking_reasons", []) if isinstance(item.get("blocking_reasons"), list) else []:
            blocking_reasons[str(reason)] = blocking_reasons.get(str(reason), 0) + 1
        row_policy = item.get("thresholds") if isinstance(item.get("thresholds"), dict) else {}
        for key, value in row_policy.items():
            threshold_policy.setdefault(str(key), value)

    errors: list[str] = []
    if thresholds.get("rows") not in {None, len(transport_rows)}:
        errors.append("summary.transport_performance_evidence.efficiency_thresholds.rows must match metric transport rows")
    expected_status = "ok" if status_counts.get("ok", 0) == len(transport_rows) else "partial" if row_thresholds else "missing"
    if thresholds.get("status") not in {None, expected_status}:
        errors.append("summary.transport_performance_evidence.efficiency_thresholds.status must match row threshold evidence")
    if isinstance(thresholds.get("status_counts"), dict) and thresholds.get("status_counts") != status_counts:
        errors.append("summary.transport_performance_evidence.efficiency_thresholds.status_counts must match row threshold evidence")
    if isinstance(thresholds.get("blocking_reasons"), dict) and thresholds.get("blocking_reasons") != blocking_reasons:
        errors.append("summary.transport_performance_evidence.efficiency_thresholds.blocking_reasons must match row threshold evidence")
    if threshold_policy and isinstance(thresholds.get("thresholds"), dict):
        for key, expected in threshold_policy.items():
            if thresholds["thresholds"].get(key) != expected:
                errors.append("summary.transport_performance_evidence.efficiency_thresholds.thresholds must match row threshold evidence")
                break
    if thresholds.get("status") == "ok" and status_counts.get("ok", 0) != len(transport_rows):
        errors.append(
            "summary.transport_performance_evidence.efficiency_thresholds.status ok requires every metric row to carry ok threshold evidence"
        )
    return errors

def _resource_counter_value(node: dict[str, Any], key: str) -> Any:
    aliases = {
        "model_memory_bytes": ("model_memory_bytes", "tm_memory"),
        "free_heap_bytes": ("free_heap_bytes", "free_heap"),
        "max_alloc_bytes": ("max_alloc_bytes", "max_alloc"),
        "peak_allocated_bytes": ("peak_allocated_bytes", "peak_allocated"),
        "stack_high_watermark_bytes": ("stack_high_watermark_bytes", "stack_high_watermark"),
    }
    value = None
    for candidate in aliases.get(key, (key,)):
        value = node.get(candidate)
        if value is not None:
            break
    return value

def _resource_row_has_evidence(node: dict[str, Any], required_fields: list[str]) -> bool:
    if not node:
        return False
    fields = {
        "model_memory_bytes",
        "free_heap",
        "free_heap_bytes",
        "max_alloc",
        "max_alloc_bytes",
        "fragmentation",
        "peak_allocated",
        "peak_allocated_bytes",
        "stack_high_watermark",
        "stack_high_watermark_bytes",
        "malloc_calls_during_training",
        "malloc_calls_during_testing",
        "no_heap_after_init",
    }
    fields.update(required_fields)
    return any(node.get(field) is not None for field in fields)

def _resource_row_is_certifying(node: dict[str, Any]) -> bool:
    contract = node.get("resource_contract") if isinstance(node.get("resource_contract"), dict) else {}
    return (
        node.get("no_heap_after_init") is True
        and node.get("malloc_calls_during_training") == 0
        and node.get("malloc_calls_during_testing") == 0
        and contract.get("status") in {None, "ok"}
        and contract.get("blocking_fields") in (None, [], {})
    )

def _raw_onchip_requested(report: dict[str, Any]) -> bool:
    request = report.get("request") if isinstance(report.get("request"), dict) else {}
    design = report.get("experiment_design") if isinstance(report.get("experiment_design"), dict) else {}
    factors = design.get("factors") if isinstance(design.get("factors"), dict) else {}
    transports = factors.get("transports") if isinstance(factors.get("transports"), list) else []
    return (
        request.get("data_pipeline") == "onchip_online_preproc"
        or design.get("data_pipeline") == "onchip_online_preproc"
        or "raw" in transports
    )

def _raw_attestation_is_certifying(attestation: dict[str, Any]) -> bool:
    return (
        attestation.get("status") == "ok"
        and attestation.get("blocking_reasons") == []
        and attestation.get("raw_float_stream") is True
        and attestation.get("raw_wire_frame_type") in {"sample_raw", "record_raw_batch"}
        and attestation.get("raw_wire_payload_layout") in {"raw_f32_le_record", "raw_f32_le_batch"}
        and attestation.get("raw_wire_dtype") == "float32_le"
        and attestation.get("host_standardize") is False
        and attestation.get("device_preprocess_mode") in {"standardize", "twine"}
        and attestation.get("firmware_preprocess_mode") in {"standardize", "twine"}
        and attestation.get("firmware_input_real") is True
        and isinstance(attestation.get("firmware_config_count"), (int, float))
        and not isinstance(attestation.get("firmware_config_count"), bool)
        and attestation.get("firmware_config_count") > 0
    )

def _validate_raw_onchip_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    metric_rows = [row for row in metrics if isinstance(row, dict)]
    metric_attestations = [
        row.get("onchip_attestation")
        for row in metric_rows
        if isinstance(row.get("onchip_attestation"), dict)
    ]
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    cells = evidence.get("cells") if isinstance(evidence.get("cells"), list) else []
    cell_attestations = [
        cell.get("onchip_attestation")
        for cell in cells
        if isinstance(cell, dict) and isinstance(cell.get("onchip_attestation"), dict)
    ]
    if not _raw_onchip_requested(report) and not metric_attestations and not cell_attestations:
        return []

    errors: list[str] = []
    rows = metric_attestations or cell_attestations
    certifying_rows = sum(1 for item in rows if _raw_attestation_is_certifying(item))
    expected_status = (
        "missing"
        if not rows
        else "ok"
        if certifying_rows == len(rows)
        else "partial"
    )
    observed_status = evidence.get("raw_onchip_status") or summary.get("raw_onchip_status")
    if observed_status is not None and observed_status != expected_status:
        errors.append("summary.evidence_matrix.raw_onchip_status must match row raw on-chip attestation")
    if metric_rows and metric_attestations and len(metric_attestations) != len(metric_rows):
        errors.append("summary.metrics[].onchip_attestation must cover every metric row when raw evidence is present")
    if observed_status == "ok":
        if metric_rows and len(metric_attestations) != len(metric_rows):
            errors.append("summary.evidence_matrix.raw_onchip_status ok requires onchip_attestation on every metric row")
        if certifying_rows != len(rows):
            errors.append("summary.evidence_matrix.raw_onchip_status ok requires every raw on-chip attestation to certify")
    if _raw_onchip_requested(report) and not rows:
        errors.append("raw on-chip workload reports must include row-level onchip_attestation evidence")
    return errors

def _validate_repetition_evidence_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    repetition = (
        summary.get("repetition_evidence")
        if isinstance(summary.get("repetition_evidence"), dict)
        else {}
    )
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    metric_rows = [row for row in metrics if isinstance(row, dict)]
    repetition_rows = [
        row.get("repetitions")
        for row in metric_rows
        if isinstance(row.get("repetitions"), dict)
    ]
    study_repetition_rows = [
        row.get("repetitions")
        for row in metric_rows
        if row.get("kind") == "study" and isinstance(row.get("repetitions"), dict)
    ]
    rows = study_repetition_rows or repetition_rows
    if not repetition or not rows:
        return []

    errors: list[str] = []
    requested_values = [
        int(row.get("requested") or 1)
        for row in rows
        if isinstance(row.get("requested") or 1, (int, float))
        and not isinstance(row.get("requested"), bool)
    ]
    requested = max(requested_values) if requested_values else 1
    observed_values = [
        int(row.get("observed") or 0)
        for row in rows
        if isinstance(row.get("observed") or 0, (int, float))
        and not isinstance(row.get("observed"), bool)
    ]
    observed_min = min(observed_values) if observed_values else 0
    stddev_rows = sum(1 for row in rows if row.get("stddev_available") is True)
    ci95_rows = sum(1 for row in rows if row.get("ci95_available") is True)
    if repetition.get("rows") not in {None, len(rows)}:
        errors.append("summary.repetition_evidence.rows must match metric repetition rows")
    if repetition.get("requested") not in {None, requested}:
        errors.append("summary.repetition_evidence.requested must match metric repetition rows")
    if repetition.get("observed_min") not in {None, observed_min}:
        errors.append("summary.repetition_evidence.observed_min must match metric repetition rows")
    if repetition.get("stddev_rows") not in {None, stddev_rows}:
        errors.append("summary.repetition_evidence.stddev_rows must match metric repetition rows")
    if repetition.get("ci95_rows") not in {None, ci95_rows}:
        errors.append("summary.repetition_evidence.ci95_rows must match metric repetition rows")
    row_status_ok = requested > 1 and all(
        int(row.get("observed") or 0) >= int(row.get("requested") or requested)
        and row.get("stddev_available") is True
        and row.get("ci95_available") is True
        for row in rows
    )
    expected_status = "ok" if row_status_ok else "partial"
    if repetition.get("status") == "ok" and expected_status != "ok":
        errors.append("summary.repetition_evidence.status ok requires complete repeated-run stddev and CI95 rows")
    return errors

def _statistical_rigor_status_for_row(row: dict[str, Any]) -> dict[str, Any]:
    stats_node = row.get("accuracy_final_test") if isinstance(row.get("accuracy_final_test"), dict) else {}
    n = int(stats_node.get("n") or 0) if isinstance(stats_node.get("n") or 0, (int, float)) else 0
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
    if n > 1 and stats_node.get("degrees_of_freedom") != n - 1:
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

def _validate_statistical_rigor_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    rigor = (
        summary.get("statistical_rigor_evidence")
        if isinstance(summary.get("statistical_rigor_evidence"), dict)
        else {}
    )
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    metric_rows = [row for row in metrics if isinstance(row, dict)]
    study_rows = [
        row for row in metric_rows if row.get("kind") == "study" and isinstance(row.get("accuracy_final_test"), dict)
    ]
    rows = study_rows or [row for row in metric_rows if isinstance(row.get("accuracy_final_test"), dict)]
    if not rigor or not rows:
        return []

    statuses = [_statistical_rigor_status_for_row(row) for row in rows]
    methods: dict[str, int] = {}
    blockers: dict[str, int] = {}
    for status in statuses:
        method = status.get("ci95_method")
        if method:
            methods[str(method)] = methods.get(str(method), 0) + 1
        for reason in status.get("blocking_reasons") or []:
            blockers[str(reason)] = blockers.get(str(reason), 0) + 1
    valid_rows = sum(1 for status in statuses if status.get("status") == "ok")
    errors: list[str] = []
    if rigor.get("rows") not in {None, len(rows)}:
        errors.append("summary.statistical_rigor_evidence.rows must match metric statistical rows")
    if rigor.get("valid_rows") not in {None, valid_rows}:
        errors.append("summary.statistical_rigor_evidence.valid_rows must match metric statistical rows")
    if rigor.get("student_t_rows") not in {None, methods.get("student_t", 0)}:
        errors.append("summary.statistical_rigor_evidence.student_t_rows must match metric statistical rows")
    for key, expected in (
        ("paired_ci_ready_rows", sum(1 for status in statuses if status.get("paired_ci_ready") is True)),
        ("bootstrap_ci_ready_rows", sum(1 for status in statuses if status.get("bootstrap_ci_ready") is True)),
        ("effect_size_ready_rows", sum(1 for status in statuses if status.get("effect_size_ready") is True)),
    ):
        if rigor.get(key) not in {None, expected}:
            errors.append(f"summary.statistical_rigor_evidence.{key} must match metric statistical rows")
    if isinstance(rigor.get("ci95_methods"), dict) and rigor.get("ci95_methods") != methods:
        errors.append("summary.statistical_rigor_evidence.ci95_methods must match metric statistical rows")
    if isinstance(rigor.get("blocking_reasons"), dict) and rigor.get("blocking_reasons") != blockers:
        errors.append("summary.statistical_rigor_evidence.blocking_reasons must match metric statistical rows")
    if rigor.get("confidence_level") not in {None, 0.95}:
        errors.append("summary.statistical_rigor_evidence.confidence_level must remain 0.95")
    for key, expected in (
        ("paired_ci_scope", "cross-row comparisons"),
        ("bootstrap_ci_scope", "optional resampling extension"),
        ("effect_size_scope", "cross-row comparisons"),
    ):
        if rigor.get(key) not in {None, expected}:
            errors.append(f"summary.statistical_rigor_evidence.{key} must match statistical rigor contract")
    if rigor.get("status") == "ok" and valid_rows != len(rows):
        errors.append("summary.statistical_rigor_evidence.status ok requires every statistical row to certify")
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    if evidence.get("statistical_rigor_status") not in {None, rigor.get("status")}:
        errors.append("summary.evidence_matrix.statistical_rigor_status must match statistical_rigor_evidence.status")
    return errors

def _run_lineage_status_for_row(row: dict[str, Any]) -> dict[str, Any]:
    runs = row.get("runs") if isinstance(row.get("runs"), dict) else {}
    repetitions = row.get("repetitions") if isinstance(row.get("repetitions"), dict) else {}
    requested = int(repetitions.get("requested") or runs.get("successful") or 0)
    observed = int(runs.get("successful") or repetitions.get("observed") or 0)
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
        "lineage_rows": len(lineage),
        "valid_lineage_rows": len(valid),
        "unique_run_seeds": len(unique_seeds),
        "blocking_reasons": sorted(set(blockers)),
    }

def _validate_run_lineage_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    lineage_evidence = (
        summary.get("run_lineage_evidence")
        if isinstance(summary.get("run_lineage_evidence"), dict)
        else {}
    )
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    metric_rows = [row for row in metrics if isinstance(row, dict)]
    study_rows = [
        row for row in metric_rows if row.get("kind") == "study" and isinstance(row.get("run_lineage"), list)
    ]
    rows = study_rows or [row for row in metric_rows if isinstance(row.get("run_lineage"), list)]
    if not lineage_evidence or not rows:
        return []

    statuses = [_run_lineage_status_for_row(row) for row in rows]
    blockers: dict[str, int] = {}
    for status in statuses:
        for reason in status.get("blocking_reasons") or []:
            blockers[str(reason)] = blockers.get(str(reason), 0) + 1
    valid_rows = sum(1 for status in statuses if status.get("status") == "ok")
    lineage_rows = sum(int(status.get("lineage_rows") or 0) for status in statuses)
    valid_lineage_rows = sum(int(status.get("valid_lineage_rows") or 0) for status in statuses)
    unique_run_seeds_min = min(int(status.get("unique_run_seeds") or 0) for status in statuses)

    errors: list[str] = []
    if lineage_evidence.get("rows") not in {None, len(rows)}:
        errors.append("summary.run_lineage_evidence.rows must match metric run-lineage rows")
    if lineage_evidence.get("valid_rows") not in {None, valid_rows}:
        errors.append("summary.run_lineage_evidence.valid_rows must match metric run-lineage rows")
    if lineage_evidence.get("lineage_rows") not in {None, lineage_rows}:
        errors.append("summary.run_lineage_evidence.lineage_rows must match metric run-lineage rows")
    if lineage_evidence.get("valid_lineage_rows") not in {None, valid_lineage_rows}:
        errors.append("summary.run_lineage_evidence.valid_lineage_rows must match metric run-lineage rows")
    if lineage_evidence.get("unique_run_seeds_min") not in {None, unique_run_seeds_min}:
        errors.append("summary.run_lineage_evidence.unique_run_seeds_min must match metric run-lineage rows")
    if isinstance(lineage_evidence.get("blocking_reasons"), dict) and lineage_evidence.get("blocking_reasons") != blockers:
        errors.append("summary.run_lineage_evidence.blocking_reasons must match metric run-lineage rows")
    if lineage_evidence.get("status") == "ok" and valid_rows != len(rows):
        errors.append("summary.run_lineage_evidence.status ok requires every run-lineage row to certify")
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    if evidence.get("run_lineage_status") not in {None, lineage_evidence.get("status")}:
        errors.append("summary.evidence_matrix.run_lineage_status must match run_lineage_evidence.status")
    return errors

def _summary_stat_mean_value(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, dict):
        mean = value.get("mean")
        if isinstance(mean, bool):
            return None
        if isinstance(mean, (int, float)):
            return float(mean)
    return None

def _row_display_id_for_validation(row: dict[str, Any]) -> str:
    parts = [
        row.get("device"),
        row.get("dataset"),
        row.get("model"),
        row.get("transport"),
        row.get("data_pipeline"),
    ]
    return " / ".join(str(part) for part in parts if part not in (None, ""))

def _row_power_dispersion_for_validation(row: dict[str, Any]) -> float | None:
    bench = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
    phases = bench.get("phases") if isinstance(bench.get("phases"), dict) else {}
    values = [
        _summary_stat_mean_value((phases.get("train") if isinstance(phases.get("train"), dict) else {}).get("power_mW_std")),
        _summary_stat_mean_value((phases.get("infer") if isinstance(phases.get("infer"), dict) else {}).get("power_mW_std")),
    ]
    present = [value for value in values if value is not None]
    return max(present) if present else None

def _comparison_ratio_for_validation(numerator: float | None, denominator: float | None) -> float | None:
    if numerator is None or denominator in (None, 0):
        return None
    return numerator / denominator

def _comparison_diff_for_validation(a: float | None, b: float | None) -> float | None:
    if a is None or b is None:
        return None
    return a - b

def _row_by_result_file(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {
        str(row.get("file")): row
        for row in rows
        if isinstance(row.get("file"), str) and row.get("file")
    }

def _dict_node(node: Any) -> dict[str, Any]:
    return node if isinstance(node, dict) else {}

def _validate_comparison_deltas(
    *,
    path: str,
    actual: dict[str, Any],
    expected: dict[str, float | None],
    errors: list[str],
) -> None:
    deltas = actual.get("deltas") if isinstance(actual.get("deltas"), dict) else {}
    for key, expected_value in expected.items():
        if key not in deltas:
            continue
        actual_value = deltas.get(key)
        if expected_value is None:
            if actual_value is not None:
                errors.append(f"{path}.deltas.{key} must match paired metric rows")
        elif actual_value is None or not _numbers_match(actual_value, expected_value):
            errors.append(f"{path}.deltas.{key} must match paired metric rows")

def _validate_pipeline_comparison_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    if not rows:
        return []
    by_file = _row_by_result_file(rows)
    errors: list[str] = []
    for index, comparison in enumerate(summary.get("pipeline_comparisons") or []):
        if not isinstance(comparison, dict):
            continue
        path = f"summary.pipeline_comparisons[{index}]"
        host = by_file.get(str(comparison.get("host_file")))
        raw = by_file.get(str(comparison.get("raw_file")))
        if not host or not raw:
            continue
        host_train_power = _dict_node(_dict_node(host.get("bench_power")).get("phases")).get("train")
        raw_train_power = _dict_node(_dict_node(raw.get("bench_power")).get("phases")).get("train")
        host_infer_power = _dict_node(_dict_node(host.get("bench_power")).get("phases")).get("infer")
        raw_infer_power = _dict_node(_dict_node(raw.get("bench_power")).get("phases")).get("infer")
        host_transport = _dict_node(host.get("transport_health"))
        raw_transport = _dict_node(raw.get("transport_health"))
        expected_identity = {
            "device": host.get("device"),
            "dataset": host.get("dataset"),
            "model": (_dict_node(host.get("configuration")).get("model") or _dict_node(host.get("configuration")).get("model_tag") or host.get("model")),
            "runs": _dict_node(host.get("runs")).get("successful"),
            "host_encoding": host.get("stream_encoding"),
            "raw_encoding": raw.get("stream_encoding"),
            "host_transport": host.get("transport"),
            "raw_transport": raw.get("transport"),
        }
        for key, expected_value in expected_identity.items():
            if expected_value is not None and comparison.get(key) not in {None, expected_value}:
                errors.append(f"{path}.{key} must match paired metric rows")
        _validate_comparison_deltas(
            path=path,
            actual=comparison,
            expected={
                "accuracy": _comparison_diff_for_validation(
                    _summary_stat_mean_value(raw.get("accuracy_final_test")),
                    _summary_stat_mean_value(host.get("accuracy_final_test")),
                ),
                "train_sps_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(raw.get("train_throughput_samples_s")),
                    _summary_stat_mean_value(host.get("train_throughput_samples_s")),
                ),
                "test_latency_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(raw.get("test_latency_ms")),
                    _summary_stat_mean_value(host.get("test_latency_ms")),
                ),
                "train_energy_uj_per_sample": _comparison_diff_for_validation(
                    _summary_stat_mean_value(_dict_node(raw_train_power).get("energy_uj_per_sample")),
                    _summary_stat_mean_value(_dict_node(host_train_power).get("energy_uj_per_sample")),
                ),
                "infer_energy_uj_per_sample": _comparison_diff_for_validation(
                    _summary_stat_mean_value(_dict_node(raw_infer_power).get("energy_uj_per_sample")),
                    _summary_stat_mean_value(_dict_node(host_infer_power).get("energy_uj_per_sample")),
                ),
                "bytes_per_sample_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(raw_transport.get("bytes_per_sample")),
                    _summary_stat_mean_value(host_transport.get("bytes_per_sample")),
                ),
                "uart_utilization_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(raw_transport.get("host_uart_utilization")),
                    _summary_stat_mean_value(host_transport.get("host_uart_utilization")),
                ),
            },
            errors=errors,
        )

    for index, comparison in enumerate(summary.get("mcu_transport_comparisons") or []):
        if not isinstance(comparison, dict):
            continue
        path = f"summary.mcu_transport_comparisons[{index}]"
        py_row = by_file.get(str(comparison.get("python_file")))
        rust_row = by_file.get(str(comparison.get("rust_file")))
        if not py_row or not rust_row:
            continue
        py_transport = _dict_node(py_row.get("transport_health"))
        rust_transport = _dict_node(rust_row.get("transport_health"))
        py_power = _dict_node(_dict_node(_dict_node(py_row.get("bench_power")).get("phases")).get("train"))
        rust_power = _dict_node(_dict_node(_dict_node(rust_row.get("bench_power")).get("phases")).get("train"))
        expected_identity = {
            "device": py_row.get("device"),
            "dataset": py_row.get("dataset"),
            "model": (_dict_node(py_row.get("configuration")).get("model") or _dict_node(py_row.get("configuration")).get("model_tag") or py_row.get("model")),
            "data_pipeline": py_row.get("data_pipeline"),
            "transport": py_row.get("transport"),
            "encoding": py_row.get("stream_encoding"),
            "runs": _dict_node(py_row.get("runs")).get("successful"),
            "python_binary": py_row.get("mcu_transport_binary"),
            "rust_binary": rust_row.get("mcu_transport_binary"),
        }
        for key, expected_value in expected_identity.items():
            if expected_value is not None and comparison.get(key) not in {None, expected_value}:
                errors.append(f"{path}.{key} must match paired metric rows")
        _validate_comparison_deltas(
            path=path,
            actual=comparison,
            expected={
                "accuracy": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_row.get("accuracy_final_test")),
                    _summary_stat_mean_value(py_row.get("accuracy_final_test")),
                ),
                "train_sps_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(rust_row.get("train_throughput_samples_s")),
                    _summary_stat_mean_value(py_row.get("train_throughput_samples_s")),
                ),
                "test_latency_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(rust_row.get("test_latency_ms")),
                    _summary_stat_mean_value(py_row.get("test_latency_ms")),
                ),
                "effective_uart_bps_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(rust_transport.get("effective_uart_bps")),
                    _summary_stat_mean_value(py_transport.get("effective_uart_bps")),
                ),
                "host_uart_utilization_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(rust_transport.get("host_uart_utilization")),
                    _summary_stat_mean_value(py_transport.get("host_uart_utilization")),
                ),
                "host_write_latency_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(rust_transport.get("host_write_latency_ms")),
                    _summary_stat_mean_value(py_transport.get("host_write_latency_ms")),
                ),
                "host_read_latency_ratio": _comparison_ratio_for_validation(
                    _summary_stat_mean_value(rust_transport.get("host_read_latency_ms")),
                    _summary_stat_mean_value(py_transport.get("host_read_latency_ms")),
                ),
                "ack_latency_delta_ms": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_transport.get("ack_latency_ms")),
                    _summary_stat_mean_value(py_transport.get("ack_latency_ms")),
                ),
                "done_latency_delta_ms": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_transport.get("done_latency_ms")),
                    _summary_stat_mean_value(py_transport.get("done_latency_ms")),
                ),
                "contention_events_delta": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_transport.get("contention_events")),
                    _summary_stat_mean_value(py_transport.get("contention_events")),
                ),
                "serial_fault_count_delta": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_transport.get("serial_fault_count")),
                    _summary_stat_mean_value(py_transport.get("serial_fault_count")),
                ),
                "ack_timeout_delta": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_transport.get("ack_timeout_count")),
                    _summary_stat_mean_value(py_transport.get("ack_timeout_count")),
                ),
                "sync_timeout_delta": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_transport.get("sync_timeout_count")),
                    _summary_stat_mean_value(py_transport.get("sync_timeout_count")),
                ),
                "write_timeout_delta": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_transport.get("write_timeout_count")),
                    _summary_stat_mean_value(py_transport.get("write_timeout_count")),
                ),
                "backoff_delta": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_transport.get("backoff_count")),
                    _summary_stat_mean_value(py_transport.get("backoff_count")),
                ),
                "train_energy_uj_per_sample": _comparison_diff_for_validation(
                    _summary_stat_mean_value(rust_power.get("energy_uj_per_sample")),
                    _summary_stat_mean_value(py_power.get("energy_uj_per_sample")),
                ),
            },
            errors=errors,
        )
    return errors

def _row_run_indices_for_validation(row: dict[str, Any]) -> tuple[int, ...] | None:
    indices = row.get("run_indices") if isinstance(row.get("run_indices"), dict) else {}
    observed = indices.get("observed") if isinstance(indices.get("observed"), list) else []
    cleaned = sorted({int(index) for index in observed if isinstance(index, int)})
    return tuple(cleaned) if cleaned else None

def _row_pairing_lineage_for_validation(row: dict[str, Any]) -> dict[str, Any]:
    cfg = row.get("configuration") if isinstance(row.get("configuration"), dict) else {}
    transport = row.get("transport_health") if isinstance(row.get("transport_health"), dict) else {}
    run_indices = _row_run_indices_for_validation(row)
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

def _pairing_lineage_key_for_validation(row: dict[str, Any]) -> tuple[Any, ...]:
    lineage = _row_pairing_lineage_for_validation(row)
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

def _pipeline_compare_key_for_validation(row: dict[str, Any]) -> tuple[Any, ...]:
    cfg = row.get("configuration") if isinstance(row.get("configuration"), dict) else {}
    runs = row.get("runs") if isinstance(row.get("runs"), dict) else {}
    return (
        row.get("device"),
        row.get("dataset"),
        cfg.get("model") or cfg.get("model_tag"),
        cfg.get("shuffle_seed"),
        cfg.get("train_samples"),
        cfg.get("test_samples"),
        runs.get("successful"),
        *_pairing_lineage_key_for_validation(row),
    )

def _pipeline_pairing_key_record_for_validation(key: tuple[Any, ...]) -> dict[str, Any]:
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

def _mcu_transport_compare_key_for_validation(row: dict[str, Any]) -> tuple[Any, ...]:
    cfg = row.get("configuration") if isinstance(row.get("configuration"), dict) else {}
    runs = row.get("runs") if isinstance(row.get("runs"), dict) else {}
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
        *_pairing_lineage_key_for_validation(row),
    )

def _mcu_transport_pairing_key_record_for_validation(key: tuple[Any, ...]) -> dict[str, Any]:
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

def _pipeline_near_miss_base_key_for_validation(row: dict[str, Any]) -> tuple[Any, ...]:
    return _pipeline_compare_key_for_validation(row)[:7]

def _mcu_transport_near_miss_base_key_for_validation(row: dict[str, Any]) -> tuple[Any, ...]:
    return _mcu_transport_compare_key_for_validation(row)[:10]

def _row_publication_blockers_for_validation(row: dict[str, Any]) -> list[str]:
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

def _row_ref_for_pairing_diagnostic_validation(row: dict[str, Any], role: str) -> dict[str, Any]:
    cfg = row.get("configuration") if isinstance(row.get("configuration"), dict) else {}
    return {
        "role": role,
        "file": row.get("file"),
        "device": row.get("device"),
        "dataset": row.get("dataset"),
        "model": cfg.get("model") or cfg.get("model_tag") or row.get("model"),
        "lineage": _row_pairing_lineage_for_validation(row),
        "publication_blockers": _row_publication_blockers_for_validation(row),
    }

def _pairing_identity_differences_for_validation(left: dict[str, Any], right: dict[str, Any]) -> list[dict[str, Any]]:
    left_lineage = _row_pairing_lineage_for_validation(left)
    right_lineage = _row_pairing_lineage_for_validation(right)
    differences: list[dict[str, Any]] = []
    for field in PAIRING_IDENTITY_FIELDS_FOR_VALIDATION:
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

def _near_miss_reasons_for_validation(
    differences: list[dict[str, Any]],
    left: dict[str, Any],
    right: dict[str, Any],
) -> list[str]:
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
    if _row_publication_blockers_for_validation(left) or _row_publication_blockers_for_validation(right):
        reasons.add("blocked_device_or_noncertifying_row")
    return sorted(reasons)

def _build_pairing_near_misses_for_validation(
    rows: list[dict[str, Any]],
    *,
    base_key_fn: Any,
    role_fn: Any,
    wanted_left: str,
    wanted_right: str,
    limit: int = 3,
) -> dict[tuple[Any, ...], list[dict[str, Any]]]:
    by_base: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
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
                differences = _pairing_identity_differences_for_validation(left, right)
                if not differences:
                    continue
                candidates.append(
                    {
                        "status": "near_miss",
                        "incompatible_identity_fields": differences,
                        "blocking_reasons": _near_miss_reasons_for_validation(differences, left, right),
                        "left": _row_ref_for_pairing_diagnostic_validation(left, wanted_left),
                        "right": _row_ref_for_pairing_diagnostic_validation(right, wanted_right),
                    }
                )
        if candidates:
            candidates.sort(key=lambda item: (len(item["incompatible_identity_fields"]), str(item.get("blocking_reasons"))))
            near_misses[base_key] = candidates[:limit]
    return near_misses
