"""Auto-split layer 1 of project_workloads (topological)."""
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

from .base import *  # noqa: F401,F403
from .base import _read_json, _stable_json_sha256, _bench_execution_plan_sha256, _esp32_paper_project, _trace_path_covers, _json_path, _validate_publication_blocking_summary, _valid_sha256, _non_placeholder, _validate_physical_fault_drill_operator_evidence, _validate_fault_drill_report_semantics, _certifying_bench_power_phase, _numbers_match, _validate_frame_accounting_summary, _validate_fault_counter_summary, _validate_efficiency_threshold_summary, _resource_counter_value, _resource_row_has_evidence, _resource_row_is_certifying, _raw_onchip_requested, _raw_attestation_is_certifying, _validate_raw_onchip_consistency, _validate_repetition_evidence_consistency, _statistical_rigor_status_for_row, _validate_statistical_rigor_consistency, _run_lineage_status_for_row, _validate_run_lineage_consistency, _summary_stat_mean_value, _row_display_id_for_validation, _row_power_dispersion_for_validation, _comparison_ratio_for_validation, _comparison_diff_for_validation, _row_by_result_file, _dict_node, _validate_comparison_deltas, _validate_pipeline_comparison_consistency, _row_run_indices_for_validation, _row_pairing_lineage_for_validation, _pairing_lineage_key_for_validation, _pipeline_compare_key_for_validation, _pipeline_pairing_key_record_for_validation, _mcu_transport_compare_key_for_validation, _mcu_transport_pairing_key_record_for_validation, _pipeline_near_miss_base_key_for_validation, _mcu_transport_near_miss_base_key_for_validation, _row_publication_blockers_for_validation, _row_ref_for_pairing_diagnostic_validation, _pairing_identity_differences_for_validation, _near_miss_reasons_for_validation, _build_pairing_near_misses_for_validation, _rs  # noqa: F401

def _validate_pairing_diagnostic_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    if not rows:
        return []
    errors: list[str] = []

    pipeline_groups: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
        mode = row.get("certification_mode")
        if mode in {"host_preprocessed_stream", "raw_onchip_preproc"}:
            pipeline_groups.setdefault(_pipeline_compare_key_for_validation(row), {}).setdefault(str(mode), []).append(row)
    for index, diagnostic in enumerate(summary.get("pipeline_comparison_diagnostics") or []):
        if not isinstance(diagnostic, dict):
            continue
        path = f"summary.pipeline_comparison_diagnostics[{index}]"
        matching: tuple[Any, ...] | None = None
        for key in pipeline_groups:
            if _pipeline_pairing_key_record_for_validation(key) == diagnostic.get("pairing_key"):
                matching = key
                break
        if matching is None:
            continue
        hosts = pipeline_groups[matching].get("host_preprocessed_stream") or []
        raws = pipeline_groups[matching].get("raw_onchip_preproc") or []
        expected_files = [
            row.get("file")
            for row in [*hosts, *raws]
            if isinstance(row.get("file"), str) and row.get("file")
        ]
        expected_reasons = [
            *([] if hosts else ["missing_host_preprocessed_row"]),
            *([] if raws else ["missing_raw_onchip_row"]),
        ]
        if diagnostic.get("kind") not in {None, "host_raw_pairing"}:
            errors.append(f"{path}.kind must match paired metric rows")
        if diagnostic.get("status") not in {None, "blocked"}:
            errors.append(f"{path}.status must match paired metric rows")
        if diagnostic.get("host_rows") not in {None, len(hosts)}:
            errors.append(f"{path}.host_rows must match paired metric rows")
        if diagnostic.get("raw_rows") not in {None, len(raws)}:
            errors.append(f"{path}.raw_rows must match paired metric rows")
        if diagnostic.get("blocking_reasons") is not None and diagnostic.get("blocking_reasons") != expected_reasons:
            errors.append(f"{path}.blocking_reasons must match paired metric rows")
        if diagnostic.get("files") is not None and diagnostic.get("files") != expected_files:
            errors.append(f"{path}.files must match paired metric rows")

    pipeline_near_misses = _build_pairing_near_misses_for_validation(
        rows,
        base_key_fn=_pipeline_near_miss_base_key_for_validation,
        role_fn=lambda row: (
            str(row.get("certification_mode"))
            if row.get("certification_mode") in {"host_preprocessed_stream", "raw_onchip_preproc"}
            else None
        ),
        wanted_left="host_preprocessed_stream",
        wanted_right="raw_onchip_preproc",
    )
    for index, diagnostic in enumerate(summary.get("pipeline_comparison_diagnostics") or []):
        if not isinstance(diagnostic, dict):
            continue
        pairing_key = diagnostic.get("pairing_key")
        matching = None
        for key in pipeline_groups:
            if _pipeline_pairing_key_record_for_validation(key) == pairing_key:
                matching = key
                break
        if matching is None:
            continue
        expected = pipeline_near_misses.get(tuple(matching[:7]), [])
        if diagnostic.get("near_misses") is not None and diagnostic.get("near_misses") != expected:
            errors.append(f"summary.pipeline_comparison_diagnostics[{index}].near_misses must match metric row near misses")

    mcu_groups: dict[tuple[Any, ...], dict[str, list[dict[str, Any]]]] = {}
    for row in rows:
        backend = str(row.get("mcu_transport_backend") or "python")
        mcu_groups.setdefault(_mcu_transport_compare_key_for_validation(row), {}).setdefault(backend, []).append(row)
    for index, diagnostic in enumerate(summary.get("mcu_transport_comparison_diagnostics") or []):
        if not isinstance(diagnostic, dict):
            continue
        path = f"summary.mcu_transport_comparison_diagnostics[{index}]"
        matching = None
        for key in mcu_groups:
            if _mcu_transport_pairing_key_record_for_validation(key) == diagnostic.get("pairing_key"):
                matching = key
                break
        if matching is None:
            continue
        py_rows = mcu_groups[matching].get("python") or []
        rust_rows = mcu_groups[matching].get("rust") or []
        expected_files = [
            row.get("file")
            for row in [*py_rows, *rust_rows]
            if isinstance(row.get("file"), str) and row.get("file")
        ]
        expected_reasons = [
            *([] if py_rows else ["missing_python_transport_row"]),
            *([] if rust_rows else ["missing_rust_transport_row"]),
        ]
        if diagnostic.get("kind") not in {None, "python_rust_pairing"}:
            errors.append(f"{path}.kind must match paired metric rows")
        if diagnostic.get("status") not in {None, "blocked"}:
            errors.append(f"{path}.status must match paired metric rows")
        if diagnostic.get("python_rows") not in {None, len(py_rows)}:
            errors.append(f"{path}.python_rows must match paired metric rows")
        if diagnostic.get("rust_rows") not in {None, len(rust_rows)}:
            errors.append(f"{path}.rust_rows must match paired metric rows")
        if diagnostic.get("blocking_reasons") is not None and diagnostic.get("blocking_reasons") != expected_reasons:
            errors.append(f"{path}.blocking_reasons must match paired metric rows")
        if diagnostic.get("files") is not None and diagnostic.get("files") != expected_files:
            errors.append(f"{path}.files must match paired metric rows")
    mcu_near_misses = _build_pairing_near_misses_for_validation(
        rows,
        base_key_fn=_mcu_transport_near_miss_base_key_for_validation,
        role_fn=lambda row: str(row.get("mcu_transport_backend") or "python"),
        wanted_left="python",
        wanted_right="rust",
    )
    for index, diagnostic in enumerate(summary.get("mcu_transport_comparison_diagnostics") or []):
        if not isinstance(diagnostic, dict):
            continue
        pairing_key = diagnostic.get("pairing_key")
        matching = None
        for key in mcu_groups:
            if _mcu_transport_pairing_key_record_for_validation(key) == pairing_key:
                matching = key
                break
        if matching is None:
            continue
        expected = mcu_near_misses.get(tuple(matching[:10]), [])
        if diagnostic.get("near_misses") is not None and diagnostic.get("near_misses") != expected:
            errors.append(f"summary.mcu_transport_comparison_diagnostics[{index}].near_misses must match metric row near misses")
    return errors

def _validate_label_contract_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    label_summary = summary.get("label_contract") if isinstance(summary.get("label_contract"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [
        row.get("label_contract")
        for row in metrics
        if isinstance(row, dict) and isinstance(row.get("label_contract"), dict)
    ]
    if not label_summary or not rows:
        return []

    observed: set[str] = set()
    blockers: dict[str, int] = {}
    for contract in rows:
        for label in contract.get("observed_labels", []) if isinstance(contract.get("observed_labels"), list) else []:
            observed.add(str(label))
        for reason in contract.get("blocking_reasons", []) if isinstance(contract.get("blocking_reasons"), list) else []:
            blockers[str(reason)] = blockers.get(str(reason), 0) + 1

    errors: list[str] = []
    if label_summary.get("rows") not in {None, len(rows)}:
        errors.append("summary.label_contract.rows must match metric label-contract rows")
    if label_summary.get("observed_labels") is not None and label_summary.get("observed_labels") != sorted(observed):
        errors.append("summary.label_contract.observed_labels must match metric label-contract rows")
    binary_only_rows = sum(1 for contract in rows if contract.get("mode") == "binary")
    if label_summary.get("binary_only_rows") not in {None, binary_only_rows}:
        errors.append("summary.label_contract.binary_only_rows must match metric label-contract rows")
    multiclass_rows = sum(
        1 for contract in rows if "multiclass_requested" in (contract.get("blocking_reasons") or [])
    )
    if label_summary.get("multiclass_rows") not in {None, multiclass_rows}:
        errors.append("summary.label_contract.multiclass_rows must match metric label-contract rows")
    if isinstance(label_summary.get("blocking_reasons"), dict) and label_summary.get("blocking_reasons") != blockers:
        errors.append("summary.label_contract.blocking_reasons must match metric label-contract rows")
    all_rows_ok = all(contract.get("status") == "ok" for contract in rows)
    if label_summary.get("status") == "ok" and not all_rows_ok:
        errors.append("summary.label_contract.status ok requires every metric label contract to certify")
    if label_summary.get("mode") not in {None, "binary"}:
        errors.append("summary.label_contract.mode must remain binary")
    if label_summary.get("allowed_labels") is not None and label_summary.get("allowed_labels") != [0, 1]:
        errors.append("summary.label_contract.allowed_labels must remain [0, 1]")
    if label_summary.get("multiclass_certifying") not in {None, False}:
        errors.append("summary.label_contract.multiclass_certifying must remain false")
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    if evidence.get("label_contract_status") not in {None, label_summary.get("status")}:
        errors.append("summary.evidence_matrix.label_contract_status must match label_contract.status")
    return errors

def _validate_pipeline_mode_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    pipeline_modes = summary.get("pipeline_modes") if isinstance(summary.get("pipeline_modes"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    if not pipeline_modes or not rows:
        return []

    errors: list[str] = []
    for field in ("data_pipeline", "stream_encoding", "certification_mode"):
        observed: dict[str, int] = {}
        for row in rows:
            value = row.get(field)
            if value is not None:
                observed[str(value)] = observed.get(str(value), 0) + 1
        declared = pipeline_modes.get(field) if isinstance(pipeline_modes.get(field), dict) else None
        if declared is not None and declared != observed:
            errors.append(f"summary.pipeline_modes.{field} must match metric rows")
    return errors

def _validate_matrix_completeness_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    matrix = summary.get("matrix_completeness") if isinstance(summary.get("matrix_completeness"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    if not matrix:
        return []

    errors: list[str] = []
    if rows and matrix.get("actual_rows") not in {None, len(rows)}:
        errors.append("summary.matrix_completeness.actual_rows must match metric rows")
    expected_cells = matrix.get("expected_cells")
    actual_expected = matrix.get("actual_expected_cells")
    if isinstance(expected_cells, (int, float)) and not isinstance(expected_cells, bool):
        if isinstance(actual_expected, (int, float)) and not isinstance(actual_expected, bool):
            if actual_expected > expected_cells:
                errors.append("summary.matrix_completeness.actual_expected_cells must not exceed expected_cells")
            if rows and actual_expected > len(rows):
                errors.append("summary.matrix_completeness.actual_expected_cells must not exceed metric rows")
    missing = matrix.get("missing") if isinstance(matrix.get("missing"), list) else []
    incomplete = matrix.get("incomplete_runs") if isinstance(matrix.get("incomplete_runs"), list) else []
    unexpected = matrix.get("unexpected") if isinstance(matrix.get("unexpected"), list) else []
    if matrix.get("status") == "ok":
        if missing:
            errors.append("summary.matrix_completeness.status ok cannot have missing cells")
        if incomplete:
            errors.append("summary.matrix_completeness.status ok cannot have incomplete runs")
        if unexpected:
            errors.append("summary.matrix_completeness.status ok cannot have unexpected cells")
        if (
            isinstance(expected_cells, (int, float))
            and not isinstance(expected_cells, bool)
            and isinstance(actual_expected, (int, float))
            and not isinstance(actual_expected, bool)
            and expected_cells > 0
            and actual_expected != expected_cells
        ):
            errors.append("summary.matrix_completeness.status ok requires actual_expected_cells to equal expected_cells")
    return errors

def _validate_evaluation_audit_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    audit = summary.get("evaluation_audit") if isinstance(summary.get("evaluation_audit"), dict) else {}
    if not audit:
        return []

    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    checks = audit.get("paper_metrics_checked") if isinstance(audit.get("paper_metrics_checked"), list) else []
    gaps = audit.get("remaining_gaps") if isinstance(audit.get("remaining_gaps"), list) else []
    verdict = audit.get("verdict") if isinstance(audit.get("verdict"), dict) else {}
    check_status = {
        str(item.get("name")): item.get("status")
        for item in checks
        if isinstance(item, dict) and item.get("name") and item.get("status")
    }
    gap_status = {
        str(item.get("name")): item.get("status")
        for item in gaps
        if isinstance(item, dict) and item.get("name") and item.get("status")
    }
    errors: list[str] = []
    if rows and check_status:
        def field_present(value: Any) -> bool:
            if isinstance(value, dict) and ("n" in value or "mean" in value):
                return _summary_stat_mean_value(value) is not None
            return value is not None

        def any_row_fields(*keys: str) -> bool:
            return any(any(field_present(row.get(key)) for key in keys) for row in rows)

        def all_row_fields(*keys: str) -> bool:
            return bool(rows) and all(all(field_present(row.get(key)) for key in keys) for row in rows)

        precision_status = (
            "ok"
            if all(row.get("precision") is not None and row.get("recall") is not None and row.get("f1_score") is not None for row in rows)
            else "partial"
        )
        if check_status.get("precision_recall_f1") not in {None, precision_status}:
            errors.append("summary.evaluation_audit.paper_metrics_checked.precision_recall_f1 must match metric rows")

        confusion_keys = ("confusion_matrix", "false_positive_rate", "false_negative_rate", "specificity", "mcc")
        confusion_status = (
            "ok"
            if all(all(row.get(key) is not None for key in confusion_keys) for row in rows)
            else "partial"
            if any(any(row.get(key) is not None for key in confusion_keys) for row in rows)
            else "missing"
        )
        if check_status.get("confusion_matrix_fpr_fnr") not in {None, confusion_status}:
            errors.append("summary.evaluation_audit.paper_metrics_checked.confusion_matrix_fpr_fnr must match metric rows")

        train_timing_keys = (
            "train_throughput_samples_s",
            "test_throughput_samples_s",
            "train_latency_ms",
            "test_latency_ms",
        )
        train_timing_status = "ok" if all_row_fields(*train_timing_keys) else "partial"
        if check_status.get("train_test_throughput_latency") not in {None, train_timing_status}:
            errors.append("summary.evaluation_audit.paper_metrics_checked.train_test_throughput_latency must match metric rows")

        tail_keys = ("latency_p95_ms", "latency_p99_ms", "latency_jitter_ms")
        measured_sources = {"firmware", "per_sample", "firmware_per_sample", "host_per_sample"}
        tail_status = (
            "ok"
            if all_row_fields(*tail_keys)
            and all(row.get("latency_tail_source") in measured_sources for row in rows)
            else "partial"
            if any_row_fields(*tail_keys)
            else "missing"
        )
        if check_status.get("latency_tail_jitter") not in {None, tail_status}:
            errors.append("summary.evaluation_audit.paper_metrics_checked.latency_tail_jitter must match metric rows")

        dataset_hash_ok = all(
            isinstance(row.get("provenance"), dict)
            and row["provenance"].get("dataset_sha256")
            and row["provenance"].get("split_sha256")
            and row["provenance"].get("class_distribution") is not None
            for row in rows
        )
        request = report.get("request") if isinstance(report.get("request"), dict) else {}
        dataset_hash_status = "ok" if dataset_hash_ok else "partial" if request.get("safe_checksum", True) else "missing"
        if check_status.get("dataset_split_hashes") not in {None, dataset_hash_status}:
            errors.append("summary.evaluation_audit.paper_metrics_checked.dataset_split_hashes must match metric rows")

        environment_rows = [row.get("environment") for row in rows if isinstance(row.get("environment"), dict)]
        environment_status = (
            "ok"
            if len(environment_rows) == len(rows)
            and all(
                environment.get("rail_voltage_mV") is not None
                and environment.get("cpu_frequency_mhz") is not None
                and environment.get("psram_mode") is not None
                for environment in environment_rows
            )
            else "partial"
            if any(
                environment.get(key) is not None
                for environment in environment_rows
                for key in ("rail_voltage_mV", "cpu_frequency_mhz", "temperature_c", "psram_mode")
            )
            else "missing"
        )
        if check_status.get("thermal_voltage_clock_context") not in {None, environment_status}:
            errors.append("summary.evaluation_audit.paper_metrics_checked.thermal_voltage_clock_context must match metric rows")

    if check_status and gap_status != {name: status for name, status in check_status.items() if status != "ok"}:
        errors.append("summary.evaluation_audit.remaining_gaps must match non-ok paper_metrics_checked")
    if verdict:
        if verdict.get("blocking_gaps") not in {None, len(gaps)}:
            errors.append("summary.evaluation_audit.verdict.blocking_gaps must equal len(remaining_gaps)")
        if "expected_matrix_complete" in check_status and verdict.get("matrix") != check_status["expected_matrix_complete"]:
            errors.append("summary.evaluation_audit.verdict.matrix must match expected_matrix_complete")
        if "serial_link_certification" in check_status and verdict.get("serial_transport") != check_status["serial_link_certification"]:
            errors.append("summary.evaluation_audit.verdict.serial_transport must match serial_link_certification")
        raw_requested = (
            (report.get("request") if isinstance(report.get("request"), dict) else {}).get("data_pipeline")
            == "onchip_online_preproc"
        )
        if raw_requested and "raw_onchip_preproc_certification" in check_status:
            if verdict.get("raw_onchip") != check_status["raw_onchip_preproc_certification"]:
                errors.append("summary.evaluation_audit.verdict.raw_onchip must match raw_onchip_preproc_certification")
        elif not raw_requested and verdict.get("raw_onchip") not in {None, "not_requested"}:
            errors.append("summary.evaluation_audit.verdict.raw_onchip must be not_requested when raw on-chip is not requested")
        required = [str(name) for name in verdict.get("required_gates", []) if name]
        required_statuses = [check_status[name] for name in required if name in check_status]
        if verdict.get("publication_ready") == "ok" and any(status != "ok" for status in required_statuses):
            errors.append("summary.evaluation_audit.verdict.publication_ready ok requires all required gates to be ok")
    profile = (
        summary.get("publication_readiness_profile")
        if isinstance(summary.get("publication_readiness_profile"), dict)
        else {}
    )
    if profile and verdict:
        if profile.get("audit_publication_ready") not in {None, verdict.get("publication_ready")}:
            errors.append("summary.publication_readiness_profile.audit_publication_ready must match evaluation_audit verdict")
        blockers = profile.get("blocking_gates") if isinstance(profile.get("blocking_gates"), list) else []
        if profile.get("blocking_gate_count") not in {None, len(blockers)}:
            errors.append("summary.publication_readiness_profile.blocking_gate_count must equal len(blocking_gates)")
    return errors

def _validate_publication_evidence_partition_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    profile = (
        summary.get("publication_readiness_profile")
        if isinstance(summary.get("publication_readiness_profile"), dict)
        else {}
    )
    partition = (
        summary.get("publication_evidence_partition")
        if isinstance(summary.get("publication_evidence_partition"), dict)
        else {}
    )
    if not profile or not partition:
        return []

    gates = profile.get("required_gates") if isinstance(profile.get("required_gates"), list) else []
    gate_items = [item for item in gates if isinstance(item, dict) and item.get("name")]
    certifying_names = [str(item.get("name")) for item in gate_items if item.get("status") == "ok"]
    partial_names = [str(item.get("name")) for item in gate_items if item.get("status") != "ok"]
    certifying = partition.get("certifying_evidence") if isinstance(partition.get("certifying_evidence"), list) else []
    partial = partition.get("partial_evidence") if isinstance(partition.get("partial_evidence"), list) else []
    blockers = partition.get("blockers") if isinstance(partition.get("blockers"), list) else []
    observed_certifying = [str(item.get("name")) for item in certifying if isinstance(item, dict) and item.get("name")]
    observed_partial = [str(item.get("name")) for item in partial if isinstance(item, dict) and item.get("name")]
    observed_blockers = [str(item.get("name")) for item in blockers if isinstance(item, dict) and item.get("name")]
    errors: list[str] = []
    if observed_certifying != certifying_names:
        errors.append("summary.publication_evidence_partition.certifying_evidence must match ok required gates")
    if observed_partial != partial_names:
        errors.append("summary.publication_evidence_partition.partial_evidence must match non-ok required gates")
    if observed_blockers != partial_names:
        errors.append("summary.publication_evidence_partition.blockers must match non-ok required gates")
    if partition.get("certifying_count") not in {None, len(certifying_names)}:
        errors.append("summary.publication_evidence_partition.certifying_count must match certifying_evidence")
    if partition.get("partial_count") not in {None, len(partial_names)}:
        errors.append("summary.publication_evidence_partition.partial_count must match partial_evidence")
    if partition.get("total_gates") not in {None, len(gate_items)}:
        errors.append("summary.publication_evidence_partition.total_gates must match publication_readiness_profile.required_gates")
    expected_status = "ok" if not partial_names and certifying_names else "partial" if gate_items else "missing"
    if partition.get("status") not in {None, expected_status}:
        errors.append("summary.publication_evidence_partition.status must match required gate partition")
    expected_ready = profile.get("publication_ready") or profile.get("status")
    if partition.get("publication_ready") not in {None, expected_ready}:
        errors.append("summary.publication_evidence_partition.publication_ready must match publication_readiness_profile")
    blocking_summary = profile.get("blocking_summary") if isinstance(profile.get("blocking_summary"), dict) else {}
    next_verification = blocking_summary.get("next_verification") if isinstance(blocking_summary.get("next_verification"), dict) else {}
    expected_next = next_verification.get("name") or next_verification.get("gate") or (partial_names[0] if partial_names else None)
    if partition.get("next_partial_gate") not in {None, expected_next}:
        errors.append("summary.publication_evidence_partition.next_partial_gate must match publication readiness next verification")
    return errors

def _validate_publication_verification_projection_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    profile = (
        summary.get("publication_readiness_profile")
        if isinstance(summary.get("publication_readiness_profile"), dict)
        else {}
    )
    projection = (
        summary.get("publication_verification")
        if isinstance(summary.get("publication_verification"), dict)
        else {}
    )
    if not profile or not projection:
        return []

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

    errors: list[str] = []
    expected_ready = profile.get("publication_ready") or profile.get("status")
    if projection.get("publication_ready") not in {None, expected_ready}:
        errors.append("summary.publication_verification.publication_ready must match publication_readiness_profile.publication_ready")
    if projection.get("blocking_gate_count") not in {None, profile.get("blocking_gate_count")}:
        errors.append("summary.publication_verification.blocking_gate_count must match publication_readiness_profile.blocking_gate_count")
    if projection.get("queue_count") not in {None, len(queue)}:
        errors.append("summary.publication_verification.queue_count must match publication readiness verification_queue")
    if projection.get("hardware_required_count") not in {None, blocking.get("hardware_required_count")}:
        errors.append("summary.publication_verification.hardware_required_count must match publication readiness hardware_required_count")
    if projection.get("by_status") is not None and projection.get("by_status") != blocking.get("by_status"):
        errors.append("summary.publication_verification.by_status must match publication readiness blocking_summary.by_status")
    if projection.get("by_cost_class") is not None and projection.get("by_cost_class") != blocking.get("by_cost_class"):
        errors.append("summary.publication_verification.by_cost_class must match publication readiness blocking_summary.by_cost_class")

    expected_next_gate = next_verification.get("name") if isinstance(next_verification, dict) else None
    expected_next_status = next_verification.get("status") if isinstance(next_verification, dict) else None
    if projection.get("next_gate") not in {None, expected_next_gate}:
        errors.append("summary.publication_verification.next_gate must match publication readiness next_verification")
    if projection.get("next_status") not in {None, expected_next_status}:
        errors.append("summary.publication_verification.next_status must match publication readiness next_verification")
    for projection_key, hint_key in (
        ("next_requirement_id", "requirement_id"),
        ("next_command", "verification_command"),
        ("next_cache_key", "verification_cache_key"),
        ("next_cost_class", "verification_cost_class"),
        ("next_hardware_required", "verification_hardware_required"),
        ("next_input_sha256", "verification_input_sha256"),
        ("next_input_content_address", "verification_input_content_address"),
    ):
        if projection.get(projection_key) not in {None, next_hint.get(hint_key)}:
            errors.append(f"summary.publication_verification.{projection_key} must match publication readiness next_verification")

    projected_queue = projection.get("queue") if isinstance(projection.get("queue"), list) else None
    if projected_queue is not None:
        expected_queue = []
        for item in queue[:8]:
            if not isinstance(item, dict):
                continue
            hint = item.get("verification_hint") if isinstance(item.get("verification_hint"), dict) else {}
            expected_queue.append(
                {
                    "gate": item.get("name"),
                    "status": item.get("status"),
                    "requirement_id": hint.get("requirement_id"),
                    "cost_class": hint.get("verification_cost_class"),
                    "hardware_required": hint.get("verification_hardware_required"),
                    "input_sha256": hint.get("verification_input_sha256"),
                }
            )
        if projected_queue != expected_queue:
            errors.append("summary.publication_verification.queue must match publication readiness verification_queue")

    return errors

def _validate_verification_cache_summary_consistency(report: dict[str, Any]) -> list[str]:
    cache = report.get("verification_cache") if isinstance(report.get("verification_cache"), dict) else {}
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    if not cache or not summary:
        return []

    errors: list[str] = []
    cache_status = cache.get("status")
    schema_record = cache.get("schema_record") if isinstance(cache.get("schema_record"), dict) else {}
    if summary.get("verification_cache_status") not in {None, cache_status}:
        errors.append("summary.verification_cache_status must match verification_cache.status")
    if summary.get("verification_cache_schema_id") not in {None, schema_record.get("id")}:
        errors.append("summary.verification_cache_schema_id must match verification_cache.schema_record.id")
    if summary.get("verification_cache_schema_sha256") not in {None, schema_record.get("sha256")}:
        errors.append("summary.verification_cache_schema_sha256 must match verification_cache.schema_record.sha256")
    devices = [
        item
        for item in (cache.get("devices") or {}).values()
        if isinstance(item, dict)
    ] if isinstance(cache.get("devices"), dict) else []
    expected_counts = {
        "verification_cache_device_count": len(devices),
        "verification_cache_reused_device_count": sum(1 for item in devices if item.get("status") == "reused"),
        "verification_cache_build_required_device_count": sum(
            1 for item in devices if item.get("status") == "build_required"
        ),
        "verification_cache_flash_ready_device_count": sum(1 for item in devices if item.get("flash_ready") is True),
        "verification_cache_build_skipped_device_count": sum(1 for item in devices if item.get("build_skipped") is True),
    }
    for key, expected in expected_counts.items():
        if summary.get(key) not in {None, expected}:
            errors.append(f"summary.{key} must match verification_cache.devices")
    evidence_statuses = summary.get("evidence_statuses") if isinstance(summary.get("evidence_statuses"), dict) else {}
    if evidence_statuses.get("verification_cache") not in {None, cache_status}:
        errors.append("summary.evidence_statuses.verification_cache must match verification_cache.status")
    return errors

def _validate_recovery_summary_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    ledger = report.get("execution_ledger") if isinstance(report.get("execution_ledger"), dict) else {}
    ledger_artifact = (
        report.get("execution_ledger_artifact")
        if isinstance(report.get("execution_ledger_artifact"), dict)
        else {}
    )
    contract = report.get("recovery_contract") if isinstance(report.get("recovery_contract"), dict) else {}
    if not summary and not contract:
        return []

    errors: list[str] = []
    projection = (
        contract.get("recovery_projection")
        if isinstance(contract.get("recovery_projection"), dict)
        else summary.get("recovery_projection")
        if isinstance(summary.get("recovery_projection"), dict)
        else {}
    )
    if ledger:
        if contract.get("execution_ledger_status") not in {None, ledger.get("status")}:
            errors.append("recovery_contract.execution_ledger_status must match execution_ledger.status")
        if contract.get("execution_ledger_plan_sha256") not in {None, ledger.get("plan_sha256")}:
            errors.append("recovery_contract.execution_ledger_plan_sha256 must match execution_ledger.plan_sha256")
    if ledger_artifact:
        if contract.get("execution_ledger_artifact_sha256") not in {None, ledger_artifact.get("sha256")}:
            errors.append("recovery_contract.execution_ledger_artifact_sha256 must match execution_ledger_artifact.sha256")
        summary_artifact = (
            summary.get("execution_ledger_artifact")
            if isinstance(summary.get("execution_ledger_artifact"), dict)
            else {}
        )
        if summary_artifact and summary_artifact.get("sha256") != ledger_artifact.get("sha256"):
            errors.append("summary.execution_ledger_artifact.sha256 must match execution_ledger_artifact.sha256")
    if projection:
        for summary_key, projection_key in (
            ("recovery_reusable_cells", "reusable_count"),
            ("recovery_remaining_cells", "remaining_count"),
            ("recovery_failed_cells", "failed_count"),
            ("recovery_blocked_cells", "blocked_count"),
        ):
            if summary.get(summary_key) not in {None, projection.get(projection_key)}:
                errors.append(f"summary.{summary_key} must match recovery_projection.{projection_key}")
        resume_payload = summary.get("resume_payload") if isinstance(summary.get("resume_payload"), dict) else {}
        contract_payload = contract.get("resume_payload") if isinstance(contract.get("resume_payload"), dict) else {}
        if resume_payload and contract_payload:
            for key in ("execution_ledger_plan_sha256", "execution_ledger_artifact_sha256"):
                if resume_payload.get(key) != contract_payload.get(key):
                    errors.append(f"summary.resume_payload.{key} must match recovery_contract.resume_payload.{key}")
            for key in (
                "reusable_cell_ids",
                "remaining_cell_ids",
                "failed_cell_ids",
                "blocked_cell_ids",
                "ignored_cell_ids",
            ):
                if key in resume_payload and resume_payload.get(key) != contract_payload.get(key):
                    errors.append(f"summary.resume_payload.{key} must match recovery_contract.resume_payload.{key}")
            if "next_run_plan" in resume_payload and resume_payload.get("next_run_plan") != contract_payload.get("next_run_plan"):
                errors.append("summary.resume_payload.next_run_plan must match recovery_contract.resume_payload.next_run_plan")
        if contract_payload:
            for payload_key, projection_key in (
                ("reusable_cell_ids", "reusable_cells"),
                ("remaining_cell_ids", "remaining_cells"),
                ("failed_cell_ids", "failed_cells"),
                ("blocked_cell_ids", "blocked_cells"),
                ("ignored_cell_ids", "ignored_cells"),
            ):
                expected = [
                    str(item.get("id"))
                    for item in projection.get(projection_key, [])
                    if isinstance(item, dict) and item.get("id")
                ]
                if (expected or payload_key in contract_payload) and contract_payload.get(payload_key) != expected:
                    errors.append(f"recovery_contract.resume_payload.{payload_key} must match recovery_projection.{projection_key}")
            next_plan = projection.get("next_run_plan") if isinstance(projection.get("next_run_plan"), dict) else None
            if (
                next_plan is not None
                and contract_payload.get("next_run_plan") is not None
                and contract_payload.get("next_run_plan") != next_plan
            ):
                errors.append("recovery_contract.resume_payload.next_run_plan must match recovery_projection.next_run_plan")
            if (
                next_plan is not None
                and summary.get("resume_payload")
                and resume_payload.get("next_run_plan") is not None
                and resume_payload.get("next_run_plan") != next_plan
            ):
                errors.append("summary.resume_payload.next_run_plan must match recovery_projection.next_run_plan")
    if summary.get("recovery_contract_status") not in {None, contract.get("status")}:
        errors.append("summary.recovery_contract_status must match recovery_contract.status")
    if summary.get("recovery_artifact_sha256") not in {None, contract.get("artifact_sha256")}:
        errors.append("summary.recovery_artifact_sha256 must match recovery_contract.artifact_sha256")
    return errors

def _validate_summary_status_alias_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    bundle = summary.get("evidence_bundle_index") if isinstance(summary.get("evidence_bundle_index"), dict) else {}
    if not summary:
        return []

    errors: list[str] = []
    alias_pairs = (
        ("status", "status"),
        ("evidence_matrix_status", "status"),
        ("evidence_matrix_rows", "rows"),
        ("matrix_status", "matrix_status"),
        ("repetition_status", "repetition_status"),
        ("statistical_rigor_status", "statistical_rigor_status"),
        ("label_contract_status", "label_contract_status"),
        ("serial_certification_status", "serial_status"),
        ("transport_performance_status", "transport_status"),
        ("power_evidence_status", "power_status"),
        ("resource_efficiency_status", "resource_status"),
        ("runtime_phase_status", "runtime_status"),
        ("raw_onchip_status", "raw_onchip_status"),
        ("schema_validation_status", "schema_status"),
    )
    if evidence:
        for alias, source in alias_pairs:
            if summary.get(alias) not in {None, evidence.get(source)}:
                errors.append(f"summary.{alias} must match evidence_matrix.{source}")
    if bundle:
        if summary.get("evidence_bundle_status") not in {None, bundle.get("status")}:
            errors.append("summary.evidence_bundle_status must match evidence_bundle_index.status")
        if summary.get("evidence_bundle_sha256") not in {None, bundle.get("sha256")}:
            errors.append("summary.evidence_bundle_sha256 must match evidence_bundle_index.sha256")

    evidence_statuses = summary.get("evidence_statuses") if isinstance(summary.get("evidence_statuses"), dict) else {}
    if evidence_statuses:
        audit = summary.get("evaluation_audit") if isinstance(summary.get("evaluation_audit"), dict) else {}
        verdict = audit.get("verdict") if isinstance(audit.get("verdict"), dict) else {}
        schema_validation = (
            report.get("schema_validation")
            if isinstance(report.get("schema_validation"), dict)
            else summary.get("schema_validation")
            if isinstance(summary.get("schema_validation"), dict)
            else {}
        )
        source_statuses = {
            "matrix": (summary.get("matrix_completeness") or {}).get("status")
            if isinstance(summary.get("matrix_completeness"), dict)
            else None,
            "repetition": (summary.get("repetition_evidence") or {}).get("status")
            if isinstance(summary.get("repetition_evidence"), dict)
            else None,
            "serial": (summary.get("serial_certification") or {}).get("status")
            if isinstance(summary.get("serial_certification"), dict)
            else verdict.get("serial_transport"),
            "transport": (summary.get("transport_performance_evidence") or {}).get("status")
            if isinstance(summary.get("transport_performance_evidence"), dict)
            else None,
            "runtime": (summary.get("runtime_phase_evidence") or {}).get("status")
            if isinstance(summary.get("runtime_phase_evidence"), dict)
            else None,
            "power": (summary.get("power_evidence") or {}).get("status")
            if isinstance(summary.get("power_evidence"), dict)
            else None,
            "resource": (summary.get("resource_efficiency_evidence") or {}).get("status")
            if isinstance(summary.get("resource_efficiency_evidence"), dict)
            else None,
            "raw_onchip": evidence.get("raw_onchip_status") if evidence else verdict.get("raw_onchip"),
            "schema": schema_validation.get("status"),
            "transport_abi": schema_validation.get("transport_abi_status"),
            "device_profiles": schema_validation.get("device_profile_status"),
            "metric_catalog": schema_validation.get("metric_catalog_status"),
            "requirement_trace": schema_validation.get("requirement_trace_status"),
            "firmware_contract": schema_validation.get("firmware_contract_status"),
            "model_runtime": schema_validation.get("model_runtime_contract_status"),
            "zero_overhead_abi": schema_validation.get("zero_overhead_abi_status"),
            "lean_sdkconfig": schema_validation.get("lean_sdkconfig_status"),
            "remaining_bench_proof": (summary.get("remaining_bench_proof") or {}).get("status")
            if isinstance(summary.get("remaining_bench_proof"), dict)
            else None,
            "verification_cache": (
                report.get("verification_cache", {}).get("status")
                if isinstance(report.get("verification_cache"), dict)
                else summary.get("verification_cache_status")
            ),
            "publication": verdict.get("publication_ready"),
        }
        for key, expected in source_statuses.items():
            if expected is not None and evidence_statuses.get(key) not in {None, expected}:
                errors.append(f"summary.evidence_statuses.{key} must match canonical evidence status")
    return errors

def _validate_evidence_bundle_index_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    bundle = summary.get("evidence_bundle_index") if isinstance(summary.get("evidence_bundle_index"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    rows = [row for row in metrics if isinstance(row, dict)]
    if not bundle:
        return []

    errors: list[str] = []
    if bundle.get("schema") not in {None, "esp32-paper-evidence-bundle-index.v1"}:
        errors.append("summary.evidence_bundle_index.schema must be esp32-paper-evidence-bundle-index.v1")
    sha = bundle.get("sha256")
    if sha is not None and not _valid_sha256(sha):
        errors.append("summary.evidence_bundle_index.sha256 must be a sha256 hex digest")
    if sha is not None and bundle.get("content_address") not in {None, f"sha256:{sha}"}:
        errors.append("summary.evidence_bundle_index.content_address must match sha256")
    if rows and bundle.get("row_count") not in {None, len(rows)}:
        errors.append("summary.evidence_bundle_index.row_count must match summary.metrics")

    entries = bundle.get("entries") if isinstance(bundle.get("entries"), list) else []
    if entries:
        if bundle.get("entry_count") not in {None, len(entries)}:
            errors.append("summary.evidence_bundle_index.entry_count must match entries")
        if rows and len(entries) != len(rows):
            errors.append("summary.evidence_bundle_index.entries must match summary.metrics")
        entry_blockers: dict[str, int] = {}
        ok_entries = 0
        for index, entry in enumerate(entries):
            if not isinstance(entry, dict):
                errors.append(f"summary.evidence_bundle_index.entries[{index}] must be an object")
                continue
            if entry.get("status") == "ok":
                ok_entries += 1
            for reason in entry.get("blocking_reasons") or []:
                entry_blockers[str(reason)] = entry_blockers.get(str(reason), 0) + 1
            if rows and index < len(rows):
                metric = rows[index]
                row_key = entry.get("row_key") if isinstance(entry.get("row_key"), dict) else {}
                for field in ("kind", "device", "dataset", "transport", "model", "data_pipeline", "file"):
                    expected = metric.get(field)
                    if expected is not None and row_key.get(field) not in {None, expected}:
                        errors.append(
                            f"summary.evidence_bundle_index.entries[{index}].row_key.{field} must match summary.metrics[{index}].{field}"
                        )
        expected_status = "ok" if ok_entries == len(entries) and not entry_blockers else "partial"
        if bundle.get("status") not in {None, expected_status}:
            errors.append("summary.evidence_bundle_index.status must match entries")
        if isinstance(bundle.get("blocking_reasons"), dict) and bundle.get("blocking_reasons") != entry_blockers:
            errors.append("summary.evidence_bundle_index.blocking_reasons must match entries")
    return errors

def _validate_summary_hash_projection_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    if not summary:
        return []

    errors: list[str] = []
    schema_hashes = summary.get("schema_hashes") if isinstance(summary.get("schema_hashes"), dict) else {}
    evidence_hashes = summary.get("evidence_hashes") if isinstance(summary.get("evidence_hashes"), dict) else {}
    summary_schema = summary.get("schema_validation") if isinstance(summary.get("schema_validation"), dict) else {}
    transport_abi = report.get("transport_abi") if isinstance(report.get("transport_abi"), dict) else {}
    device_profiles = report.get("device_profiles") if isinstance(report.get("device_profiles"), dict) else {}
    metric_catalog = report.get("metric_catalog") if isinstance(report.get("metric_catalog"), dict) else {}
    requirement_trace = report.get("requirement_trace") if isinstance(report.get("requirement_trace"), dict) else {}
    verification_cache = report.get("verification_cache") if isinstance(report.get("verification_cache"), dict) else {}
    verification_cache_schema_record = (
        verification_cache.get("schema_record")
        if isinstance(verification_cache.get("schema_record"), dict)
        else {}
    )

    if schema_hashes:
        expected_schema_hashes = {
            "workload_report_schema": (report.get("schema") or {}).get("sha256")
            if isinstance(report.get("schema"), dict)
            else None,
            "publication_workload_report_schema": summary_schema.get("publication_schema_sha256"),
            "transport_abi_schema": transport_abi.get("schema_sha256"),
            "transport_abi_manifest": transport_abi.get("manifest_sha256"),
            "device_profiles_schema": device_profiles.get("schema_sha256"),
            "device_profiles_manifest": device_profiles.get("manifest_sha256"),
            "metric_catalog_schema": metric_catalog.get("schema_sha256"),
            "metric_catalog_manifest": metric_catalog.get("manifest_sha256"),
            "requirement_trace_schema": requirement_trace.get("schema_sha256"),
            "requirement_trace_manifest": requirement_trace.get("manifest_sha256"),
            "verification_cache_schema": verification_cache_schema_record.get("sha256"),
        }
        for key, expected in expected_schema_hashes.items():
            if expected is not None and schema_hashes.get(key) not in {None, expected}:
                errors.append(f"summary.schema_hashes.{key} must match canonical schema source")

    if evidence_hashes:
        bench_plan = report.get("bench_execution_plan") if isinstance(report.get("bench_execution_plan"), dict) else {}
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
        expected_evidence_hashes = {
            "evidence_bundle": evidence_bundle.get("sha256"),
            "bench_execution_plan": bench_plan.get("plan_sha256"),
            "execution_ledger_artifact": execution_ledger_artifact.get("sha256"),
            "verification_cache_schema": verification_cache_schema_record.get("sha256"),
            "workload_report_schema": schema_hashes.get("workload_report_schema")
            or ((report.get("schema") or {}).get("sha256") if isinstance(report.get("schema"), dict) else None),
            "transport_abi_manifest": schema_hashes.get("transport_abi_manifest") or transport_abi.get("manifest_sha256"),
            "device_profiles_manifest": schema_hashes.get("device_profiles_manifest") or device_profiles.get("manifest_sha256"),
            "metric_catalog_manifest": schema_hashes.get("metric_catalog_manifest") or metric_catalog.get("manifest_sha256"),
            "requirement_trace_manifest": schema_hashes.get("requirement_trace_manifest") or requirement_trace.get("manifest_sha256"),
        }
        for key, expected in expected_evidence_hashes.items():
            if expected is not None and evidence_hashes.get(key) not in {None, expected}:
                errors.append(f"summary.evidence_hashes.{key} must match canonical evidence source")

    return errors

def _validate_serial_availability_consistency(report: dict[str, Any]) -> list[str]:
    availability = report.get("serial_availability") if isinstance(report.get("serial_availability"), dict) else {}
    preflight = report.get("serial_preflight") if isinstance(report.get("serial_preflight"), dict) else {}
    if not availability and not preflight:
        return []

    errors: list[str] = []
    expected_ports = [
        str(port)
        for port in availability.get("expected_ports", [])
        if isinstance(port, str) and port
    ]
    available_ports = [
        str(port)
        for port in availability.get("available_ports", [])
        if isinstance(port, str) and port
    ]
    missing_ports = [
        str(port)
        for port in availability.get("missing_expected_ports", [])
        if isinstance(port, str) and port
    ]
    port_details = availability.get("port_details") if isinstance(availability.get("port_details"), list) else []
    port_detail_devices = [
        str(item.get("device"))
        for item in port_details
        if isinstance(item, dict) and isinstance(item.get("device"), str) and item.get("device")
    ]
    design = report.get("experiment_design") if isinstance(report.get("experiment_design"), dict) else {}
    factors = design.get("factors") if isinstance(design.get("factors"), dict) else {}
    factor_devices = factors.get("devices") if isinstance(factors.get("devices"), list) else []
    expected_devices = [str(device) for device in factor_devices if isinstance(device, str) and device]
    if not expected_devices and isinstance(report.get("devices"), dict):
        expected_devices = [str(device) for device in report.get("devices", {}) if str(device)]
    expected_device_set = set(expected_devices)
    expected_missing = sorted(set(expected_ports) - set(available_ports))
    if availability:
        if len(expected_ports) != len(set(expected_ports)):
            errors.append("serial_availability.expected_ports must be unique")
        if len(available_ports) != len(set(available_ports)):
            errors.append("serial_availability.available_ports must be unique")
        if availability.get("missing_expected_ports") is not None and sorted(set(missing_ports)) != expected_missing:
            errors.append("serial_availability.missing_expected_ports must equal expected_ports minus available_ports")
        expected_status = "ok" if not expected_missing else "missing"
        if availability.get("status") not in {None, expected_status}:
            errors.append("serial_availability.status must match missing_expected_ports")
        ch9344_expected = sorted(port for port in expected_ports if "ttyCH9344USB" in port)
        ch9344_available = sorted(port for port in available_ports if "ttyCH9344USB" in port)
        ch9344_extra = sorted(set(ch9344_available) - set(ch9344_expected))
        if availability.get("ch9344_expected_ports") is not None and availability.get("ch9344_expected_ports") != ch9344_expected:
            errors.append("serial_availability.ch9344_expected_ports must match expected_ports")
        if availability.get("ch9344_available_ports") is not None and availability.get("ch9344_available_ports") != ch9344_available:
            errors.append("serial_availability.ch9344_available_ports must match available_ports")
        if availability.get("ch9344_extra_ports") is not None and availability.get("ch9344_extra_ports") != ch9344_extra:
            errors.append("serial_availability.ch9344_extra_ports must match available_ports minus expected_ports")
        if port_details and sorted(set(port_detail_devices)) != sorted(set(available_ports)):
            errors.append("serial_availability.port_details devices must match available_ports")

    preflight_ports: list[str] = []
    if preflight and expected_devices:
        preflight_devices = [str(device) for device, state in preflight.items() if isinstance(state, dict)]
        if sorted(set(preflight_devices)) != sorted(set(expected_devices)):
            errors.append("serial_preflight devices must match experiment_design.factors.devices")
    for device, state in preflight.items():
        if not isinstance(state, dict):
            continue
        if expected_device_set and str(device) not in expected_device_set:
            errors.append(f"serial_preflight.{device} must be declared in experiment_design.factors.devices")
        if state.get("dashboard_device_id") not in {None, device}:
            errors.append(f"serial_preflight.{device}.dashboard_device_id must match device id")
        port = state.get("serial_port")
        if not isinstance(port, str) or not port:
            continue
        preflight_ports.append(port)
        if expected_ports and port not in expected_ports:
            errors.append(f"serial_preflight.{device}.serial_port must be listed in serial_availability.expected_ports")
        if state.get("status") == "ok" and expected_missing and port in expected_missing:
            errors.append(f"serial_preflight.{device}.status ok requires serial port to be physically available")
    if expected_ports and preflight_ports and sorted(set(preflight_ports)) != sorted(set(expected_ports)):
        errors.append("serial_availability.expected_ports must match serial_preflight serial ports")
    return sorted(errors)

def _validate_mcu_transport_readiness_consistency(report: dict[str, Any]) -> list[str]:
    mcu = report.get("mcu_transport") if isinstance(report.get("mcu_transport"), dict) else {}
    if not mcu:
        return []

    errors: list[str] = []
    request = report.get("request") if isinstance(report.get("request"), dict) else {}
    requested_backend = request.get("mcu_transport")
    backend = mcu.get("backend")
    if requested_backend in {"python", "rust"} and backend not in {None, requested_backend}:
        errors.append("mcu_transport.backend must match request.mcu_transport")

    preflight = mcu.get("preflight") if isinstance(mcu.get("preflight"), dict) else {}
    ownership = (
        mcu.get("sidecar_serial_ownership")
        if isinstance(mcu.get("sidecar_serial_ownership"), dict)
        else {}
    )

    if backend == "python":
        if preflight.get("phase_delegation_enabled") is True:
            errors.append("mcu_transport.preflight.phase_delegation_enabled must be false for python backend")
        if ownership.get("status") not in {None, "not_applicable", "not_delegating"}:
            errors.append("mcu_transport.sidecar_serial_ownership.status must not delegate for python backend")
    elif backend == "rust":
        if preflight.get("status") == "ready_for_delegation":
            for field in ("rust_available", "native_serial_backend", "phase_delegation_enabled"):
                if preflight.get(field) is not True:
                    errors.append(f"mcu_transport.preflight.status ready_for_delegation requires {field}=true")
            if preflight.get("ready") is None:
                errors.append("mcu_transport.preflight.status ready_for_delegation requires ready event")
            if preflight.get("event_count") in {None, 0, 0.0}:
                errors.append("mcu_transport.preflight.status ready_for_delegation requires events")
        if preflight.get("phase_delegation_enabled") is True and preflight.get("status") != "ready_for_delegation":
            errors.append("mcu_transport.preflight.phase_delegation_enabled true requires ready_for_delegation status")
        if ownership:
            if ownership.get("backend") not in {None, "rust"}:
                errors.append("mcu_transport.sidecar_serial_ownership.backend must match rust backend")
            if ownership.get("status") == "ready_pending_dashboard_gate":
                expected = {
                    "lock_contract": "serial-port-lock.v1",
                    "preflight_acquires_serial": False,
                    "run_phase_requires_lease": True,
                    "serial_open_check_event": "serial_open",
                    "serial_open_check_lock_field": "serial_lock",
                }
                for field, value in expected.items():
                    if ownership.get(field) not in {None, value}:
                        errors.append(
                            f"mcu_transport.sidecar_serial_ownership.{field} must match sidecar lease contract"
                        )
    return errors

def _iso_elapsed_for_validation(started_at: Any, finished_at: Any) -> float | None:
    if not started_at or not finished_at:
        return None
    try:
        start = datetime.fromisoformat(str(started_at).replace("Z", "+00:00"))
        finish = datetime.fromisoformat(str(finished_at).replace("Z", "+00:00"))
    except ValueError:
        return None
    return max(0.0, round((finish - start).total_seconds(), 3))

def _duration_for_validation(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) and value >= 0:
        return float(value)
    return None

def _validate_wall_clock_summary_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    wall = summary.get("wall_clock_summary") if isinstance(summary.get("wall_clock_summary"), dict) else {}
    ledger = report.get("execution_ledger") if isinstance(report.get("execution_ledger"), dict) else {}
    cells = [cell for cell in ledger.get("cells", []) if isinstance(cell, dict)]
    if not wall or not cells:
        return []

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
        row = by_phase.setdefault(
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
        row["cells"] += 1
        row["attempts"] += int(cell.get("attempts") or 0)
        retries = cell.get("retry_attempts") if isinstance(cell.get("retry_attempts"), list) else []
        if retries:
            retry_cells += 1
            retry_attempts += len(retries)
            row["retry_attempts"] += len(retries)
        if status in {"ok", "skipped"}:
            row["completed_cells"] += 1
        elif status in {"failed", "partial", "running", "pending", "stopped"}:
            row["remaining_cells"] += 1
            remaining_cells += 1
        if status == "failed":
            row["failed_cells"] += 1
        if status == "skipped":
            row["skipped_cells"] += 1
        duration = _duration_for_validation(cell.get("duration_s"))
        if duration is not None:
            row["duration_s"] = round(float(row["duration_s"]) + duration, 3)
            observed_total += duration
            if status in {"ok", "skipped"}:
                completed_durations.append(duration)

    phase_rows = [
        {"phase": phase, **values}
        for phase, values in sorted(by_phase.items(), key=lambda item: item[0])
    ]
    phase_durations = {row["phase"]: row["duration_s"] for row in phase_rows}
    completed_count = sum(1 for cell in cells if cell.get("status") in {"ok", "skipped"})
    cache_skipped = sum(int(row.get("skipped_cells") or 0) for row in phase_rows)
    avg_completed = sum(completed_durations) / len(completed_durations) if completed_durations else None
    projected_remaining = round(avg_completed * remaining_cells, 3) if avg_completed is not None else None
    total_elapsed = _iso_elapsed_for_validation(report.get("started_at"), report.get("finished_at"))
    critical_path = total_elapsed if total_elapsed is not None else round(observed_total, 3)
    expected_status = "ok" if cells and remaining_cells == 0 else "partial" if cells else "missing"

    errors: list[str] = []
    expected_scalars = {
        "status": expected_status,
        "total_elapsed_s": total_elapsed,
        "observed_cell_duration_s": round(observed_total, 3),
        "critical_path_elapsed_s": critical_path,
        "cell_count": len(cells),
        "completed_cell_count": completed_count,
        "remaining_cell_count": remaining_cells,
        "projected_remaining_s": projected_remaining,
    }
    for key, expected in expected_scalars.items():
        if key in wall and not _numbers_match(wall.get(key), expected):
            errors.append(f"summary.wall_clock_summary.{key} must match execution_ledger")
    if isinstance(wall.get("status_counts"), dict) and wall.get("status_counts") != status_counts:
        errors.append("summary.wall_clock_summary.status_counts must match execution_ledger")
    if isinstance(wall.get("phase_durations_s"), dict) and wall.get("phase_durations_s") != phase_durations:
        errors.append("summary.wall_clock_summary.phase_durations_s must match execution_ledger")
    if isinstance(wall.get("phases"), list) and wall.get("phases") != phase_rows:
        errors.append("summary.wall_clock_summary.phases must match execution_ledger")
    cache = wall.get("cache") if isinstance(wall.get("cache"), dict) else {}
    if cache:
        cache_hit_phases = [
            row["phase"]
            for row in phase_rows
            if int(row.get("skipped_cells") or 0) > 0
        ]
        if cache.get("skipped_cell_count") not in {None, cache_skipped}:
            errors.append("summary.wall_clock_summary.cache.skipped_cell_count must match execution_ledger")
        if cache.get("cache_hit_phases") is not None and cache.get("cache_hit_phases") != cache_hit_phases:
            errors.append("summary.wall_clock_summary.cache.cache_hit_phases must match execution_ledger")
    retry = wall.get("retry") if isinstance(wall.get("retry"), dict) else {}
    if retry:
        if retry.get("retry_cell_count") not in {None, retry_cells}:
            errors.append("summary.wall_clock_summary.retry.retry_cell_count must match execution_ledger")
        if retry.get("retry_attempt_count") not in {None, retry_attempts}:
            errors.append("summary.wall_clock_summary.retry.retry_attempt_count must match execution_ledger")
    return errors

def validate_recovery_contract(contract: dict[str, Any]) -> list[str]:
    """Validate a persisted recovery contract object."""
    errors = [
        f"recovery_contract_json_schema.{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(recovery_contract_schema()).iter_errors(contract)
    ]
    errors.sort()
    return errors

def validate_experiment_job_record(record: dict[str, Any]) -> list[str]:
    """Validate a persisted experiment job envelope."""
    schema = experiment_job_schema()
    errors = [
        f"experiment_job_json_schema.{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(schema).iter_errors(record)
    ]
    result = record.get("result") if isinstance(record.get("result"), dict) else {}
    partial = result.get("partial_workload_report") if isinstance(result.get("partial_workload_report"), dict) else {}
    recovery_contract = partial.get("recovery_contract") if isinstance(partial.get("recovery_contract"), dict) else None
    if recovery_contract is not None:
        errors.extend(f"result.partial_workload_report.{error}" for error in validate_recovery_contract(recovery_contract))
    recovery = record.get("recovery") if isinstance(record.get("recovery"), dict) else {}
    recovered = recovery.get("recovered_workload_report") if isinstance(recovery.get("recovered_workload_report"), dict) else {}
    recovered_contract = recovered.get("recovery_contract") if isinstance(recovered.get("recovery_contract"), dict) else None
    if recovered_contract is not None:
        errors.extend(f"recovery.recovered_workload_report.{error}" for error in validate_recovery_contract(recovered_contract))
    errors.sort()
    return errors

def validate_pipeline_comparison_report(report: dict[str, Any]) -> list[str]:
    """Validate the cross-job comparison contract consumed by the frontend."""
    errors: list[str] = [
        f"pipeline_comparison_json_schema.{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(pipeline_comparison_schema()).iter_errors(report)
    ]
    errors.sort()

    if report.get("schema_id") != PIPELINE_COMPARISON_SCHEMA_ID:
        errors.append("schema_id must be esp32-paper-cross-job-pipeline-comparisons.v1")
    if report.get("schema_version") != PIPELINE_COMPARISON_SCHEMA_VERSION:
        errors.append("schema_version must be 1")

    schema = report.get("schema")
    if not isinstance(schema, dict):
        errors.append("schema record is required")
    else:
        if schema.get("id") != PIPELINE_COMPARISON_SCHEMA_ID:
            errors.append("schema.id mismatch")
        if schema.get("version") != PIPELINE_COMPARISON_SCHEMA_VERSION:
            errors.append("schema.version mismatch")
        if schema.get("sha256") != pipeline_comparison_schema_sha256():
            errors.append("schema.sha256 mismatch")

    device_profiles = report.get("device_profiles")
    if not isinstance(device_profiles, dict):
        errors.append("device_profiles record is required")
    else:
        if device_profiles.get("id") != DEVICE_PROFILES_SCHEMA_ID:
            errors.append("device_profiles.id mismatch")
        if device_profiles.get("version") != DEVICE_PROFILES_SCHEMA_VERSION:
            errors.append("device_profiles.version mismatch")
        if device_profiles.get("manifest_sha256") != device_profiles_manifest_sha256():
            errors.append("device_profiles.manifest_sha256 mismatch")
        if device_profiles.get("schema_sha256") != device_profiles_schema_sha256():
            errors.append("device_profiles.schema_sha256 mismatch")

    metric_catalog = report.get("metric_catalog")
    if not isinstance(metric_catalog, dict):
        errors.append("metric_catalog record is required")
    else:
        if metric_catalog.get("id") != METRIC_CATALOG_SCHEMA_ID:
            errors.append("metric_catalog.id mismatch")
        if metric_catalog.get("version") != METRIC_CATALOG_SCHEMA_VERSION:
            errors.append("metric_catalog.version mismatch")
        if metric_catalog.get("manifest_sha256") != metric_catalog_manifest_sha256():
            errors.append("metric_catalog.manifest_sha256 mismatch")
        if metric_catalog.get("schema_sha256") != metric_catalog_schema_sha256():
            errors.append("metric_catalog.schema_sha256 mismatch")

    requirement_trace = report.get("requirement_trace")
    if not isinstance(requirement_trace, dict):
        errors.append("requirement_trace record is required")
    else:
        if requirement_trace.get("id") != REQUIREMENT_TRACE_SCHEMA_ID:
            errors.append("requirement_trace.id mismatch")
        if requirement_trace.get("version") != REQUIREMENT_TRACE_SCHEMA_VERSION:
            errors.append("requirement_trace.version mismatch")
        if requirement_trace.get("manifest_sha256") != requirement_trace_manifest_sha256():
            errors.append("requirement_trace.manifest_sha256 mismatch")
        if requirement_trace.get("schema_sha256") != requirement_trace_schema_sha256():
            errors.append("requirement_trace.schema_sha256 mismatch")

    comparisons = report.get("comparisons") if isinstance(report.get("comparisons"), list) else []
    if report.get("comparison_count") != len(comparisons):
        errors.append("comparison_count must match comparisons length")
    mcu_comparisons = (
        report.get("mcu_transport_comparisons")
        if isinstance(report.get("mcu_transport_comparisons"), list)
        else []
    )
    if report.get("mcu_transport_comparison_count", 0) != len(mcu_comparisons):
        errors.append("mcu_transport_comparison_count must match mcu_transport_comparisons length")
    expected_status = "ok" if comparisons else "missing"
    if report.get("status") != expected_status:
        errors.append("status must be ok when comparisons exist, otherwise missing")

    return errors

def validate_pipeline_comparison_index(index: dict[str, Any]) -> list[str]:
    """Validate the durable index of immutable comparison artifacts."""
    errors: list[str] = [
        f"pipeline_comparison_index_json_schema.{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(pipeline_comparison_index_schema()).iter_errors(index)
    ]
    errors.sort()

    if index.get("schema_id") != PIPELINE_COMPARISON_INDEX_SCHEMA_ID:
        errors.append("schema_id must be esp32-paper-pipeline-comparison-artifact-index.v1")
    if index.get("schema_version") != PIPELINE_COMPARISON_INDEX_SCHEMA_VERSION:
        errors.append("schema_version must be 1")

    schema = index.get("schema")
    if not isinstance(schema, dict):
        errors.append("schema record is required")
    else:
        if schema.get("id") != PIPELINE_COMPARISON_INDEX_SCHEMA_ID:
            errors.append("schema.id mismatch")
        if schema.get("version") != PIPELINE_COMPARISON_INDEX_SCHEMA_VERSION:
            errors.append("schema.version mismatch")
        if schema.get("sha256") != pipeline_comparison_index_schema_sha256():
            errors.append("schema.sha256 mismatch")

    entries = index.get("entries") if isinstance(index.get("entries"), list) else []
    entry_hashes = [item.get("sha256") for item in entries if isinstance(item, dict)]
    duplicate_hashes = sorted({value for value in entry_hashes if value and entry_hashes.count(value) > 1})
    for value in duplicate_hashes:
        errors.append(f"entries.{value} must be unique")
    latest = index.get("latest_sha256")
    if latest and latest not in entry_hashes:
        errors.append("latest_sha256 must reference an indexed entry")

    return errors

def validate_device_profiles(
    manifest: dict[str, Any] | None = None,
    schema: dict[str, Any] | None = None,
) -> list[str]:
    manifest = manifest if manifest is not None else device_profiles_manifest()
    schema = schema if schema is not None else device_profiles_schema()
    errors = [
        f"{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(schema).iter_errors(manifest)
    ]
    project = _esp32_paper_project(manifest)
    devices = project.get("supported_devices") if isinstance(project.get("supported_devices"), dict) else {}
    expected = {"esp32-p4", "esp32-s3", "esp32-c6", "esp32-c3", "esp32-c2"}
    if set(devices) != expected:
        errors.append("esp32_paper.supported_devices must be exactly esp32-p4, esp32-s3, esp32-c6, esp32-c3, esp32-c2")
    serial_ports = [cfg.get("serial_port") for cfg in devices.values() if isinstance(cfg, dict)]
    if len(serial_ports) != len(set(serial_ports)):
        errors.append("esp32_paper.supported_devices serial_port values must be unique")
    dashboard_ids = [cfg.get("dashboard_device_id") for cfg in devices.values() if isinstance(cfg, dict)]
    if len(dashboard_ids) != len(set(dashboard_ids)):
        errors.append("esp32_paper.supported_devices dashboard_device_id values must be unique")
    for name, cfg in devices.items():
        if not isinstance(cfg, dict):
            continue
        for key in ("pio_env", "optimized_pio_env", "espidf_minimal_pio_env", "espidf_minimal_optimized_pio_env"):
            if cfg.get(key) != cfg.get("pio_env"):
                errors.append(f"esp32_paper.supported_devices.{name}.{key} must match pio_env for the single lean ESP-IDF profile")
        if cfg.get("firmware_framework_abi") != "espidf_minimal":
            errors.append(f"esp32_paper.supported_devices.{name}.firmware_framework_abi must be espidf_minimal")
    if devices.get("esp32-p4", {}).get("bootloader_flash_address") != "0x2000":
        errors.append("esp32_paper.supported_devices.esp32-p4.bootloader_flash_address must be 0x2000")
    for name in expected - {"esp32-p4"}:
        if devices.get(name, {}).get("bootloader_flash_address") != "0x0":
            errors.append(f"esp32_paper.supported_devices.{name}.bootloader_flash_address must be 0x0")
    if devices.get("esp32-c2", {}).get("runner_baud") != 921600:
        errors.append("esp32_paper.supported_devices.esp32-c2.runner_baud must be 921600")
    if devices.get("esp32-c2", {}).get("flash_baud") != 115200:
        errors.append("esp32_paper.supported_devices.esp32-c2.flash_baud must be 115200")
    return sorted(errors)

def validate_verification_cache(cache: dict[str, Any]) -> list[str]:
    errors = [
        f"{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(verification_cache_schema()).iter_errors(cache)
    ]
    devices = cache.get("devices") if isinstance(cache.get("devices"), dict) else {}
    schema_record = cache.get("schema_record")
    if not isinstance(schema_record, dict):
        errors.append("schema_record must be present")
    else:
        expected = verification_cache_schema_record()
        for key in ("id", "version", "path", "sha256"):
            if schema_record.get(key) != expected.get(key):
                errors.append(f"schema_record.{key} mismatch")
    statuses = [
        item.get("status")
        for item in devices.values()
        if isinstance(item, dict) and item.get("status") is not None
    ]
    reused_devices = [
        item
        for item in devices.values()
        if isinstance(item, dict) and item.get("status") == "reused"
    ]
    if cache.get("status") == "reused" and any(status != "reused" for status in statuses):
        errors.append("status reused requires every device status to be reused")
    if cache.get("status") == "reused" and any(item.get("flash_ready") is not True for item in reused_devices):
        errors.append("status reused requires every reused device to be flash_ready")
    for item in reused_devices:
        if item.get("artifact_freshness_status") != "source_matched":
            errors.append("reused device status requires artifact_freshness_status source_matched")
            break
        if item.get("build_skipped") is not True:
            errors.append("reused device status requires build_skipped true")
            break
        if item.get("no_build_requested") is not True:
            errors.append("reused device status requires no_build_requested true")
            break
    for item in devices.values():
        if not isinstance(item, dict):
            continue
        expected_hashes = {
            "firmware_contract_schema_sha256": firmware_contract_schema_record().get("sha256"),
            "transport_abi_schema_sha256": transport_abi_schema_sha256(),
            "transport_abi_manifest_sha256": transport_abi_manifest_sha256(),
            "device_profiles_schema_sha256": device_profiles_schema_sha256(),
            "device_profiles_manifest_sha256": device_profiles_manifest_sha256(),
            "metric_catalog_schema_sha256": metric_catalog_schema_sha256(),
            "metric_catalog_manifest_sha256": metric_catalog_manifest_sha256(),
            "requirement_trace_schema_sha256": requirement_trace_schema_sha256(),
            "requirement_trace_manifest_sha256": requirement_trace_manifest_sha256(),
        }
        for key, expected_value in expected_hashes.items():
            if item.get(key) != expected_value:
                errors.append(f"devices.{key} mismatch")
        if item.get("build_skipped") is True and (
            item.get("status") != "reused"
            or item.get("flash_ready") is not True
            or item.get("artifact_freshness_status") != "source_matched"
        ):
            errors.append("build_skipped true requires reused, flash_ready, source_matched cache evidence")
            break
    if cache.get("status") == "build_required" and statuses and all(status == "reused" for status in statuses):
        errors.append("status build_required requires at least one device status to be build_required")
    return sorted(errors)

def validate_execution_ledger(ledger: dict[str, Any]) -> list[str]:
    errors = [
        f"{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(execution_ledger_schema()).iter_errors(ledger)
    ]
    if ledger.get("schema_id") != EXECUTION_LEDGER_SCHEMA_ID:
        errors.append("schema_id must be esp32-paper-execution-ledger.v1")
    if ledger.get("schema_version") != EXECUTION_LEDGER_SCHEMA_VERSION:
        errors.append("schema_version must be 1")
    schema_record = ledger.get("schema")
    if not isinstance(schema_record, dict):
        errors.append("schema record must be present")
    else:
        expected = execution_ledger_schema_record()
        for key in ("id", "version", "path", "sha256"):
            if schema_record.get(key) != expected.get(key):
                errors.append(f"schema.{key} mismatch")
    cells = ledger.get("cells")
    if isinstance(cells, list):
        if ledger.get("cell_count") != len(cells):
            errors.append("cell_count must equal len(cells)")
        ids = [cell.get("id") for cell in cells if isinstance(cell, dict)]
        for cell_id in sorted({item for item in ids if item and ids.count(item) > 1}):
            errors.append(f"cells.id duplicate: {cell_id}")
        completed = sum(1 for cell in cells if isinstance(cell, dict) and cell.get("status") in {"ok", "skipped"})
        failed = sum(1 for cell in cells if isinstance(cell, dict) and cell.get("status") == "failed")
        partial = sum(1 for cell in cells if isinstance(cell, dict) and cell.get("status") == "partial")
        if "completed_count" in ledger and ledger.get("completed_count") != completed:
            errors.append("completed_count must equal ok/skipped cells")
        if "failed_count" in ledger and ledger.get("failed_count") != failed:
            errors.append("failed_count must equal failed cells")
        if "partial_count" in ledger and ledger.get("partial_count") != partial:
            errors.append("partial_count must equal partial cells")
    return sorted(errors)

def validate_metric_catalog(
    manifest: dict[str, Any] | None = None,
    schema: dict[str, Any] | None = None,
) -> list[str]:
    manifest = manifest if manifest is not None else _rs.metric_catalog_manifest()
    schema = schema if schema is not None else metric_catalog_schema()
    errors = [
        f"{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(schema).iter_errors(manifest)
    ]
    metrics = manifest.get("metrics") if isinstance(manifest.get("metrics"), list) else []
    keys = [item.get("key") for item in metrics if isinstance(item, dict)]
    duplicates = sorted({key for key in keys if key and keys.count(key) > 1})
    for key in duplicates:
        errors.append(f"metrics.{key} must be unique")
    valid_categories = {
        "accuracy",
        "timing",
        "transport",
        "runtime",
        "power",
        "memory",
        "artifact",
        "reliability",
        "environment",
        "comparison",
    }
    placeholder_values = {"todo", "tbd", "unknown", "n/a", "none"}
    required = {
        "accuracy.final_test",
        "timing.train_throughput",
        "timing.inference_latency",
        "timing.train_duration",
        "timing.inference_duration",
        "timing.train_cycles_per_sample",
        "timing.inference_cycles_per_sample",
        "transport.effective_uart_bps",
        "transport.uart_utilization",
        "transport.uart_gap_ratio",
        "transport.uart_gap_bps",
        "transport.protocol_payload_efficiency",
        "transport.effective_payload_bps",
        "transport.theoretical_payload_bps",
        "transport.payload_bps_gap",
        "transport.payload_bps_gap_ratio",
        "transport.host_tx_bytes",
        "transport.bytes_per_sample",
        "transport.protocol_payload_bytes",
        "transport.protocol_overhead_bytes",
        "transport.host_write_elapsed",
        "transport.host_write_calls",
        "transport.host_write_latency",
        "transport.host_read_latency",
        "transport.ack_latency",
        "transport.done_latency",
        "transport.fault_count",
        "transport.sync_silence_retries",
        "transport.sync_silence_resend_interval",
        "transport.sync_incomplete_retries",
        "transport.sync_timeout_count",
        "transport.sync_incomplete_backoff",
        "transport.service_frame_budget",
        "transport.zero_copy_hot_path_count",
        "transport.bounded_copy_path_count",
        "transport.bounded_copy_max_payload",
        "transport.max_tx_writes_per_frame",
        "transport.coalesced_payload_max",
        "runtime.train_phase_rows",
        "runtime.infer_phase_rows",
        "runtime.phase_cycle_rows",
        "runtime.phase_done_timing_rows",
        "runtime.raw_onchip_attestation_status",
        "runtime.raw_onchip_blockers",
        "runtime.firmware_input_real",
        "runtime.firmware_preprocess_mode",
        "power.train_energy",
        "power.inference_energy",
        "memory.model_memory",
        "memory.free_heap",
        "memory.stack_high_water",
        "memory.malloc_calls_during_training",
        "memory.malloc_calls_during_testing",
        "memory.no_heap_after_init",
        "artifact.firmware_size",
        "artifact.firmware_flash_utilization",
        "environment.cpu_frequency",
        "environment.cpu_frequency_gap",
        "comparison.accuracy_delta",
        "comparison.train_sps_ratio",
        "comparison.test_latency_ratio",
        "comparison.train_energy_delta",
        "comparison.infer_energy_delta",
        "comparison.bytes_per_sample_ratio",
        "comparison.uart_utilization_ratio",
        "accuracy.precision",
        "accuracy.recall",
        "accuracy.f1_score",
        "accuracy.confusion_matrix",
        "accuracy.false_positive_rate",
        "accuracy.false_negative_rate",
        "transport.protocol_overhead_bytes_per_frame",
        "memory.model_memory_nested",
    }
    present_required = {
        item.get("key")
        for item in metrics
        if isinstance(item, dict) and item.get("required_for_publication") is True
    }
    for key in sorted(required - present_required):
        errors.append(f"metrics must include publication metric {key}")
    for item in metrics:
        if not isinstance(item, dict):
            continue
        key = str(item.get("key") or "")
        category = item.get("category")
        if "." in key and category in valid_categories:
            prefix = key.split(".", 1)[0]
            if prefix != category:
                errors.append(f"metrics.{key}.category must match key prefix {prefix}")
        if item.get("required_for_publication") is True:
            for field in ("unit", "source", "reproducibility_path"):
                value = str(item.get(field) or "").strip()
                if value.lower() in placeholder_values:
                    errors.append(f"metrics.{key}.{field} must not be placeholder")
            aggregation = item.get("aggregation")
            if not isinstance(aggregation, list) or not aggregation:
                errors.append(f"metrics.{key}.aggregation must be non-empty")
    return sorted(errors)
