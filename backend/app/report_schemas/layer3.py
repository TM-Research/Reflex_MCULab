"""Auto-split layer 3 of project_workloads (topological)."""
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

from .layer2 import *  # noqa: F401,F403
from .layer2 import _read_json, _stable_json_sha256, _bench_execution_plan_sha256, _esp32_paper_project, _trace_path_covers, _json_path, _validate_publication_blocking_summary, _valid_sha256, _non_placeholder, _validate_physical_fault_drill_operator_evidence, _validate_fault_drill_report_semantics, _certifying_bench_power_phase, _numbers_match, _validate_frame_accounting_summary, _validate_fault_counter_summary, _validate_efficiency_threshold_summary, _resource_counter_value, _resource_row_has_evidence, _resource_row_is_certifying, _raw_onchip_requested, _raw_attestation_is_certifying, _validate_raw_onchip_consistency, _validate_repetition_evidence_consistency, _statistical_rigor_status_for_row, _validate_statistical_rigor_consistency, _run_lineage_status_for_row, _validate_run_lineage_consistency, _summary_stat_mean_value, _row_display_id_for_validation, _row_power_dispersion_for_validation, _comparison_ratio_for_validation, _comparison_diff_for_validation, _row_by_result_file, _dict_node, _validate_comparison_deltas, _validate_pipeline_comparison_consistency, _row_run_indices_for_validation, _row_pairing_lineage_for_validation, _pairing_lineage_key_for_validation, _pipeline_compare_key_for_validation, _pipeline_pairing_key_record_for_validation, _mcu_transport_compare_key_for_validation, _mcu_transport_pairing_key_record_for_validation, _pipeline_near_miss_base_key_for_validation, _mcu_transport_near_miss_base_key_for_validation, _row_publication_blockers_for_validation, _row_ref_for_pairing_diagnostic_validation, _pairing_identity_differences_for_validation, _near_miss_reasons_for_validation, _build_pairing_near_misses_for_validation, _rs, _validate_pairing_diagnostic_consistency, _validate_label_contract_consistency, _validate_pipeline_mode_consistency, _validate_matrix_completeness_consistency, _validate_evaluation_audit_consistency, _validate_publication_evidence_partition_consistency, _validate_publication_verification_projection_consistency, _validate_verification_cache_summary_consistency, _validate_recovery_summary_consistency, _validate_summary_status_alias_consistency, _validate_evidence_bundle_index_consistency, _validate_summary_hash_projection_consistency, _validate_serial_availability_consistency, _validate_mcu_transport_readiness_consistency, _iso_elapsed_for_validation, _duration_for_validation, _validate_wall_clock_summary_consistency, _row_energy_value_for_validation, _summary_stat_matches_values, _validate_power_evidence_consistency, _serial_adapter_benchmark_certificate_for_validation, _validate_serial_adapter_benchmark_summary, _resource_number_value, _resource_contract_projection_for_validation, _validate_resource_efficiency_consistency, _validate_runtime_phase_consistency, _worst_cell_metric_specs_for_validation, _worst_cell_expected_entries, _validate_worst_cell_highlights_consistency, _validate_evidence_matrix_cell_consistency  # noqa: F401

def _validate_serial_transport_consistency(report: dict[str, Any]) -> list[str]:
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    serial = summary.get("serial_certification") if isinstance(summary.get("serial_certification"), dict) else {}
    transport = (
        summary.get("transport_performance_evidence")
        if isinstance(summary.get("transport_performance_evidence"), dict)
        else {}
    )
    errors: list[str] = []
    serial_rows = [
        row.get("serial_certification")
        for row in metrics
        if isinstance(row, dict) and isinstance(row.get("serial_certification"), dict)
    ]
    if serial and serial_rows:
        if serial.get("rows") not in {None, len(serial_rows)}:
            errors.append("summary.serial_certification.rows must match metric serial_certification rows")
        firmware_rows = sum(1 for item in serial_rows if str(item.get("source") or "").startswith("firmware_"))
        if serial.get("firmware_sourced_rows") not in {None, firmware_rows}:
            errors.append("summary.serial_certification.firmware_sourced_rows must match firmware-sourced metric serial rows")
        if serial.get("status") == "ok" and (
            len(serial_rows) != len([row for row in metrics if isinstance(row, dict)])
            or any(item.get("status") != "ok" for item in serial_rows)
        ):
            errors.append("summary.serial_certification.status ok requires every metric row to have ok serial certification")
    transport_rows = [
        row.get("transport_health")
        for row in metrics
        if isinstance(row, dict) and isinstance(row.get("transport_health"), dict)
    ]
    if transport and transport_rows:
        if transport.get("rows") not in {None, len(transport_rows)}:
            errors.append("summary.transport_performance_evidence.rows must match metric transport_health rows")
        expected_clean = sum(
            1
            for item in transport_rows
            if (item.get("transport_optimization_evidence") or {}).get("status") == "clean"
        )
        if transport.get("clean_rows") not in {None, expected_clean}:
            errors.append("summary.transport_performance_evidence.clean_rows must match clean metric transport rows")
        transport_stat_sources = {
            "effective_uart_bps": "effective_uart_bps",
            "uart_utilization": "uart_utilization",
            "uart_gap_ratio": "uart_gap_ratio",
            "uart_gap_bps": "uart_gap_bps",
            "protocol_payload_efficiency": "protocol_payload_efficiency",
            "effective_payload_bps": "effective_payload_bps",
            "theoretical_payload_bps": "theoretical_payload_bps",
            "payload_bps_gap_ratio": "payload_bps_gap_ratio",
            "payload_bps_gap": "payload_bps_gap",
            "bytes_per_sample": "bytes_per_sample",
            "protocol_payload_bytes": "protocol_payload_bytes",
            "protocol_overhead_bytes": "protocol_overhead_bytes",
            "protocol_overhead_bytes_per_frame": "protocol_overhead_bytes_per_frame",
            "host_write_latency_ms": "host_write_latency_ms",
            "host_read_latency_ms": "host_read_latency_ms",
            "ack_latency_ms": "ack_latency_ms",
            "done_latency_ms": "done_latency_ms",
            "sync_silence_retries": "sync_silence_retries",
            "sync_incomplete_retries": "sync_incomplete_retries",
            "sync_timeout_count": "sync_timeout_count",
            "transport_service_frame_budget": "transport_service_frame_budget",
            "sync_silence_resend_interval_ms": "sync_silence_resend_interval_ms",
            "sync_incomplete_backoff_ms": "sync_incomplete_backoff_ms",
            "zero_copy_hot_path_count": "zero_copy_hot_path_count",
            "bounded_copy_path_count": "bounded_copy_path_count",
            "bounded_copy_max_payload_bytes": "bounded_copy_max_payload_bytes",
            "max_tx_writes_per_frame": "max_tx_writes_per_frame",
            "coalesced_payload_max_bytes": "coalesced_payload_max_bytes",
        }
        for summary_key, row_key in transport_stat_sources.items():
            stat = transport.get(summary_key)
            if not isinstance(stat, dict):
                continue
            values = [
                value
                for value in (_summary_stat_mean_value(row.get(row_key)) for row in transport_rows)
                if value is not None
            ]
            if not _summary_stat_matches_values(stat, values):
                errors.append(f"summary.transport_performance_evidence.{summary_key} must match metric transport rows")
        host_tx_values = []
        for row in transport_rows:
            value = _summary_stat_mean_value(row.get("host_tx_bytes"))
            if value is None:
                value = _summary_stat_mean_value(row.get("firmware_rx_bytes"))
            if value is None:
                value = _summary_stat_mean_value(row.get("firmware_uart_bytes_read"))
            if value is not None:
                host_tx_values.append(value)
        if isinstance(transport.get("host_tx_bytes"), dict) and not _summary_stat_matches_values(
            transport["host_tx_bytes"], host_tx_values
        ):
            errors.append("summary.transport_performance_evidence.host_tx_bytes must match metric transport rows")
        if transport.get("status") == "ok":
            if len(transport_rows) != len([row for row in metrics if isinstance(row, dict)]):
                errors.append("summary.transport_performance_evidence.status ok requires transport_health on every metric row")
            if transport.get("ack_timing_missing_rows") not in {None, 0, 0.0}:
                errors.append("summary.transport_performance_evidence.status ok requires no missing ACK timing rows")
            if transport.get("done_timing_missing_rows") not in {None, 0, 0.0}:
                errors.append("summary.transport_performance_evidence.status ok requires no missing DONE timing rows")
            fault_counters = transport.get("fault_counters") if isinstance(transport.get("fault_counters"), dict) else {}
            if fault_counters and fault_counters.get("status") != "ok":
                errors.append("summary.transport_performance_evidence.status ok requires ok fault counter summary")
            thresholds = transport.get("efficiency_thresholds") if isinstance(transport.get("efficiency_thresholds"), dict) else {}
            if thresholds and thresholds.get("status") != "ok":
                errors.append("summary.transport_performance_evidence.status ok requires ok efficiency thresholds")
            frame_accounting = transport.get("frame_accounting") if isinstance(transport.get("frame_accounting"), dict) else {}
            if frame_accounting and frame_accounting.get("status") != "ok":
                errors.append("summary.transport_performance_evidence.status ok requires ok frame accounting summary")
        optimality = transport.get("transport_optimality") if isinstance(transport.get("transport_optimality"), dict) else {}
        if optimality:
            row_optimality = [
                item.get("transport_optimality")
                for item in transport_rows
                if isinstance(item.get("transport_optimality"), dict)
            ]
            measured_rows = sum(1 for item in row_optimality if item.get("status") == "ok")
            near_theoretical_rows = sum(1 for item in row_optimality if item.get("near_theoretical") is True)
            gap_classes: dict[str, int] = {}
            limiting_factors: dict[str, int] = {}
            gap_ratio_values: list[float] = []
            utilization_values: list[float] = []
            for item in row_optimality:
                gap_class = item.get("gap_class")
                if gap_class:
                    gap_classes[str(gap_class)] = gap_classes.get(str(gap_class), 0) + 1
                limiting_factor = item.get("limiting_factor")
                if limiting_factor:
                    limiting_factors[str(limiting_factor)] = limiting_factors.get(str(limiting_factor), 0) + 1
                gap_ratio = _summary_stat_mean_value(item.get("payload_bps_gap_ratio"))
                if gap_ratio is not None:
                    gap_ratio_values.append(gap_ratio)
                utilization = _summary_stat_mean_value(item.get("payload_utilization"))
                if utilization is not None:
                    utilization_values.append(utilization)
            if optimality.get("rows") not in {None, len(transport_rows)}:
                errors.append("summary.transport_performance_evidence.transport_optimality.rows must match metric transport rows")
            if optimality.get("measured_rows") not in {None, measured_rows}:
                errors.append(
                    "summary.transport_performance_evidence.transport_optimality.measured_rows must match row optimality evidence"
                )
            if optimality.get("near_theoretical_rows") not in {None, near_theoretical_rows}:
                errors.append(
                    "summary.transport_performance_evidence.transport_optimality.near_theoretical_rows must match row optimality evidence"
                )
            if isinstance(optimality.get("gap_classes"), dict) and optimality.get("gap_classes") != gap_classes:
                errors.append("summary.transport_performance_evidence.transport_optimality.gap_classes must match row optimality evidence")
            if isinstance(optimality.get("limiting_factors"), dict) and optimality.get("limiting_factors") != limiting_factors:
                errors.append(
                    "summary.transport_performance_evidence.transport_optimality.limiting_factors must match row optimality evidence"
                )
            expected_status = "ok" if measured_rows == len(transport_rows) else "partial" if measured_rows else "missing"
            if optimality.get("status") not in {None, expected_status}:
                errors.append("summary.transport_performance_evidence.transport_optimality.status must match row optimality evidence")
            if optimality.get("status") == "ok" and measured_rows != len(transport_rows):
                errors.append(
                    "summary.transport_performance_evidence.transport_optimality.status ok requires every metric row to carry ok optimality evidence"
                )
            if isinstance(optimality.get("payload_bps_gap_ratio"), dict) and not _summary_stat_matches_values(
                optimality["payload_bps_gap_ratio"], gap_ratio_values
            ):
                errors.append(
                    "summary.transport_performance_evidence.transport_optimality.payload_bps_gap_ratio must match row optimality evidence"
                )
            if isinstance(optimality.get("payload_utilization"), dict) and not _summary_stat_matches_values(
                optimality["payload_utilization"], utilization_values
            ):
                errors.append(
                    "summary.transport_performance_evidence.transport_optimality.payload_utilization must match row optimality evidence"
                )
            throughput = (
                transport_abi_manifest()
                .get("optimization_contract", {})
                .get("throughput_formula", {})
            )
            theoretical_contract = {
                "limit_model": "configured_uart_8n1_payload_line_rate",
                "theoretical_limit_assumption": (
                    "configured UART baud is the 8N1 line-rate limit; USB, driver, scheduler, framing, and ACK stalls are measured as gap"
                ),
                "theoretical_uart_bps_formula": "configured_runner_baud",
                "uart_gap_bps_formula": "theoretical_uart_bps - effective_uart_bps",
                "uart_gap_ratio_formula": "1 - effective_uart_bps / theoretical_uart_bps",
                "protocol_overhead_source": "transport_abi.optimization_contract.checksummed_frame_overhead_bytes",
                "protocol_payload_efficiency_formula": str(
                    throughput.get("payload_efficiency")
                    or "protocol_payload_bytes / observed_wire_bytes"
                ),
                "theoretical_payload_bps_formula": str(
                    throughput.get("theoretical_payload_bps")
                    or "theoretical_uart_bps * protocol_payload_efficiency"
                ),
                "payload_bps_gap_formula": "theoretical_payload_bps - effective_payload_bps",
                "payload_bps_gap_ratio_formula": "1 - effective_payload_bps / theoretical_payload_bps",
            }
            for key, expected in theoretical_contract.items():
                if optimality.get(key) not in {None, expected}:
                    errors.append(
                        f"summary.transport_performance_evidence.transport_optimality.{key} must match theoretical transport contract"
                    )
        frame_accounting = transport.get("frame_accounting") if isinstance(transport.get("frame_accounting"), dict) else {}
        if frame_accounting:
            errors.extend(_validate_frame_accounting_summary(frame_accounting, transport_rows))
        fault_counters = transport.get("fault_counters") if isinstance(transport.get("fault_counters"), dict) else {}
        if fault_counters:
            errors.extend(_validate_fault_counter_summary(fault_counters, transport_rows))
        thresholds = transport.get("efficiency_thresholds") if isinstance(transport.get("efficiency_thresholds"), dict) else {}
        if thresholds:
            errors.extend(_validate_efficiency_threshold_summary(thresholds, transport_rows))
        adapter = transport.get("serial_adapter_benchmark") if isinstance(transport.get("serial_adapter_benchmark"), dict) else {}
        if adapter:
            errors.extend(_validate_serial_adapter_benchmark_summary(adapter, transport_rows))
    return errors

def validate_workload_report_shape(report: dict[str, Any]) -> list[str]:
    """Fast dependency-free validation for the invariants recovery relies on."""
    errors: list[str] = [
        f"workload_json_schema.{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(workload_report_schema()).iter_errors(report)
    ]
    errors.extend(_validate_fault_drill_report_semantics(report))
    errors.extend(_validate_power_evidence_consistency(report))
    errors.extend(_validate_serial_transport_consistency(report))
    errors.extend(_validate_resource_efficiency_consistency(report))
    errors.extend(_validate_raw_onchip_consistency(report))
    errors.extend(_validate_repetition_evidence_consistency(report))
    errors.extend(_validate_statistical_rigor_consistency(report))
    errors.extend(_validate_run_lineage_consistency(report))
    errors.extend(_validate_runtime_phase_consistency(report))
    errors.extend(_validate_worst_cell_highlights_consistency(report))
    errors.extend(_validate_pipeline_comparison_consistency(report))
    errors.extend(_validate_pairing_diagnostic_consistency(report))
    errors.extend(_validate_label_contract_consistency(report))
    errors.extend(_validate_pipeline_mode_consistency(report))
    errors.extend(_validate_matrix_completeness_consistency(report))
    errors.extend(_validate_evidence_matrix_cell_consistency(report))
    errors.extend(_validate_evaluation_audit_consistency(report))
    errors.extend(_validate_publication_evidence_partition_consistency(report))
    errors.extend(_validate_publication_verification_projection_consistency(report))
    errors.extend(_validate_verification_cache_summary_consistency(report))
    errors.extend(_validate_recovery_summary_consistency(report))
    errors.extend(_validate_evidence_bundle_index_consistency(report))
    errors.extend(_validate_summary_status_alias_consistency(report))
    errors.extend(_validate_summary_hash_projection_consistency(report))
    errors.extend(_validate_serial_availability_consistency(report))
    errors.extend(_validate_mcu_transport_readiness_consistency(report))
    errors.extend(_validate_wall_clock_summary_consistency(report))
    errors.sort()

    if report.get("schema_id") != WORKLOAD_REPORT_SCHEMA_ID:
        errors.append("schema_id must be esp32-paper-workload-report.v1")
    if report.get("schema_version") != WORKLOAD_REPORT_SCHEMA_VERSION:
        errors.append("schema_version must be 1")
    if report.get("project") != "esp32_paper":
        errors.append("project must be esp32_paper")

    schema = report.get("schema")
    if not isinstance(schema, dict):
        errors.append("schema record is required")
    else:
        if schema.get("id") != WORKLOAD_REPORT_SCHEMA_ID:
            errors.append("schema.id mismatch")
        if schema.get("version") != WORKLOAD_REPORT_SCHEMA_VERSION:
            errors.append("schema.version mismatch")
        if schema.get("sha256") != workload_report_schema_sha256():
            errors.append("schema.sha256 mismatch")

    transport_abi = report.get("transport_abi")
    if transport_abi is not None:
        if not isinstance(transport_abi, dict):
            errors.append("transport_abi must be an object")
        else:
            if transport_abi.get("id") != TRANSPORT_ABI_SCHEMA_ID:
                errors.append("transport_abi.id mismatch")
            if transport_abi.get("version") != TRANSPORT_ABI_SCHEMA_VERSION:
                errors.append("transport_abi.version mismatch")
            if transport_abi.get("manifest_sha256") != transport_abi_manifest_sha256():
                errors.append("transport_abi.manifest_sha256 mismatch")
            if transport_abi.get("schema_sha256") != transport_abi_schema_sha256():
                errors.append("transport_abi.schema_sha256 mismatch")
            if transport_abi.get("runtime_bounds") != transport_abi_manifest().get("runtime_bounds"):
                errors.append("transport_abi.runtime_bounds mismatch")

    metric_catalog = report.get("metric_catalog")
    if metric_catalog is not None:
        if not isinstance(metric_catalog, dict):
            errors.append("metric_catalog must be an object")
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
    if requirement_trace is not None:
        if not isinstance(requirement_trace, dict):
            errors.append("requirement_trace must be an object")
        else:
            if requirement_trace.get("id") != REQUIREMENT_TRACE_SCHEMA_ID:
                errors.append("requirement_trace.id mismatch")
            if requirement_trace.get("version") != REQUIREMENT_TRACE_SCHEMA_VERSION:
                errors.append("requirement_trace.version mismatch")
            if requirement_trace.get("manifest_sha256") != requirement_trace_manifest_sha256():
                errors.append("requirement_trace.manifest_sha256 mismatch")
            if requirement_trace.get("schema_sha256") != requirement_trace_schema_sha256():
                errors.append("requirement_trace.schema_sha256 mismatch")

    for error in validate_transport_abi_manifest():
        errors.append(f"transport_abi_manifest.{error}")
    for error in validate_device_profiles():
        errors.append(f"device_profiles_manifest.{error}")
    for error in validate_metric_catalog():
        errors.append(f"metric_catalog_manifest.{error}")
    for error in validate_requirement_trace():
        errors.append(f"requirement_trace_manifest.{error}")

    verification_cache = report.get("verification_cache")
    if verification_cache is not None:
        if not isinstance(verification_cache, dict):
            errors.append("verification_cache must be an object")
        else:
            for error in validate_verification_cache(verification_cache):
                errors.append(f"verification_cache.{error}")

    execution_ledger = report.get("execution_ledger")
    if execution_ledger is not None:
        if not isinstance(execution_ledger, dict):
            errors.append("execution_ledger must be an object")
        else:
            for error in validate_execution_ledger(execution_ledger):
                errors.append(f"execution_ledger.{error}")

    firmware_contract = report.get("firmware_contract")
    if firmware_contract is not None:
        if not isinstance(firmware_contract, dict):
            errors.append("firmware_contract must be an object")
        else:
            for error in validate_firmware_contract(firmware_contract):
                errors.append(f"firmware_contract.{error}")

    for key in ("request", "experiment_design", "devices", "summary"):
        if not isinstance(report.get(key), dict):
            errors.append(f"{key} must be an object")

    request = report.get("request") if isinstance(report.get("request"), dict) else {}
    if request.get("project") != "esp32_paper":
        errors.append("request.project must be esp32_paper")
    if request.get("schema_version") != 1:
        errors.append("request.schema_version must be 1")
    if request.get("data_pipeline") not in {"host_preprocessed", "onchip_online_preproc"}:
        errors.append("request.data_pipeline is invalid")
    if request.get("mcu_transport") not in {"python", "rust"}:
        errors.append("request.mcu_transport is invalid")

    design = report.get("experiment_design") if isinstance(report.get("experiment_design"), dict) else {}
    factors = design.get("factors") if isinstance(design.get("factors"), dict) else {}
    if not isinstance(factors.get("devices"), list):
        errors.append("experiment_design.factors.devices must be an array")
    if not isinstance(factors.get("models"), list):
        errors.append("experiment_design.factors.models must be an array")
    if not isinstance(factors.get("datasets"), list):
        errors.append("experiment_design.factors.datasets must be an array")
    if not isinstance(factors.get("transports"), list):
        errors.append("experiment_design.factors.transports must be an array")

    bench_plan = report.get("bench_execution_plan") if isinstance(report.get("bench_execution_plan"), dict) else {}
    if bench_plan:
        plan_sha = bench_plan.get("plan_sha256")
        if not isinstance(plan_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", plan_sha):
            errors.append("bench_execution_plan.plan_sha256 must be a sha256 hex digest")
        elif plan_sha != _bench_execution_plan_sha256(bench_plan):
            errors.append("bench_execution_plan.plan_sha256 mismatch")
        factor_devices = [str(item) for item in factors.get("devices", [])] if isinstance(factors.get("devices"), list) else []
        factor_models = [str(item) for item in factors.get("models", [])] if isinstance(factors.get("models"), list) else []
        factor_datasets = [str(item) for item in factors.get("datasets", [])] if isinstance(factors.get("datasets"), list) else []
        factor_transports = [str(item) for item in factors.get("transports", [])] if isinstance(factors.get("transports"), list) else []
        try:
            factor_runs = int(factors.get("runs"))
        except (TypeError, ValueError):
            factor_runs = None
        expected_cells = (
            len(factor_devices)
            * len(factor_models)
            * len(factor_datasets)
            * len(factor_transports)
            * factor_runs
            if factor_runs is not None
            else None
        )
        plan_lists = (
            ("devices", factor_devices),
            ("models", factor_models),
            ("datasets", factor_datasets),
            ("transports", factor_transports),
        )
        for key, expected in plan_lists:
            if expected and bench_plan.get(key) != expected:
                errors.append(f"bench_execution_plan.{key} must match experiment_design.factors.{key}")
        if factor_runs is not None and bench_plan.get("runs") != factor_runs:
            errors.append("bench_execution_plan.runs must match experiment_design.factors.runs")
        if expected_cells is not None and bench_plan.get("expected_matrix_cells") != expected_cells:
            errors.append("bench_execution_plan.expected_matrix_cells must match experiment_design factors")
        groups = bench_plan.get("execution_groups") if isinstance(bench_plan.get("execution_groups"), list) else []
        group_by_name = {
            item.get("name"): item
            for item in groups
            if isinstance(item, dict) and isinstance(item.get("name"), str)
        }
        if expected_cells is not None:
            for group_name in ("all_device_repeated_statistics_matrix", "ppk2_phase_power_matrix"):
                group = group_by_name.get(group_name)
                if isinstance(group, dict) and group.get("cell_count") != expected_cells:
                    errors.append(f"bench_execution_plan.execution_groups.{group_name}.cell_count must match expected_matrix_cells")
        per_device_cells = (
            len(factor_models) * len(factor_datasets) * len(factor_transports) * factor_runs
            if factor_runs is not None
            else None
        )
        power_group = group_by_name.get("ppk2_phase_power_matrix")
        if isinstance(power_group, dict) and per_device_cells is not None and power_group.get("per_device_cell_count") != per_device_cells:
            errors.append("bench_execution_plan.execution_groups.ppk2_phase_power_matrix.per_device_cell_count must match per-device matrix cells")
        adapter_group = group_by_name.get("per_device_serial_adapter_sweeps")
        if isinstance(adapter_group, dict) and factor_devices and adapter_group.get("cell_count") not in {0, len(factor_devices)}:
            errors.append("bench_execution_plan.execution_groups.per_device_serial_adapter_sweeps.cell_count must be zero or one per device")

    valid_statuses = {"ok", "partial", "missing", "failed"}
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    summary_schema = summary.get("schema_validation") if isinstance(summary.get("schema_validation"), dict) else {}
    if summary_schema:
        if summary_schema.get("status") not in valid_statuses:
            errors.append("summary.schema_validation.status is invalid")
        valid_publication_statuses = valid_statuses | {"not_ready", "not_requested"}
        if summary_schema.get("publication_schema_status") not in valid_publication_statuses:
            errors.append("summary.schema_validation.publication_schema_status is invalid")
        if summary_schema.get("publication_schema_id") not in {PUBLICATION_WORKLOAD_REPORT_SCHEMA_ID, None}:
            errors.append("summary.schema_validation.publication_schema_id mismatch")
        if not isinstance(summary_schema.get("publication_schema_error_count", 0), int):
            errors.append("summary.schema_validation.publication_schema_error_count must be an integer")
        if summary_schema.get("transport_abi_status") not in valid_statuses:
            errors.append("summary.schema_validation.transport_abi_status is invalid")
        if summary_schema.get("transport_abi_id") not in {TRANSPORT_ABI_SCHEMA_ID, None}:
            errors.append("summary.schema_validation.transport_abi_id mismatch")
        if not isinstance(summary_schema.get("transport_abi_error_count", 0), int):
            errors.append("summary.schema_validation.transport_abi_error_count must be an integer")
        if summary_schema.get("device_profile_status") not in valid_statuses:
            errors.append("summary.schema_validation.device_profile_status is invalid")
        if summary_schema.get("device_profile_id") not in {DEVICE_PROFILES_SCHEMA_ID, None}:
            errors.append("summary.schema_validation.device_profile_id mismatch")
        if not isinstance(summary_schema.get("device_profile_error_count", 0), int):
            errors.append("summary.schema_validation.device_profile_error_count must be an integer")
        if summary_schema.get("metric_catalog_status") not in valid_statuses:
            errors.append("summary.schema_validation.metric_catalog_status is invalid")
        if summary_schema.get("metric_catalog_id") not in {METRIC_CATALOG_SCHEMA_ID, None}:
            errors.append("summary.schema_validation.metric_catalog_id mismatch")
        if not isinstance(summary_schema.get("metric_catalog_error_count", 0), int):
            errors.append("summary.schema_validation.metric_catalog_error_count must be an integer")
        if summary_schema.get("requirement_trace_status") not in valid_statuses:
            errors.append("summary.schema_validation.requirement_trace_status is invalid")
        if summary_schema.get("requirement_trace_id") not in {REQUIREMENT_TRACE_SCHEMA_ID, None}:
            errors.append("summary.schema_validation.requirement_trace_id mismatch")
        if not isinstance(summary_schema.get("requirement_trace_error_count", 0), int):
            errors.append("summary.schema_validation.requirement_trace_error_count must be an integer")
        if summary_schema.get("firmware_contract_status") not in valid_statuses:
            errors.append("summary.schema_validation.firmware_contract_status is invalid")
        if summary_schema.get("firmware_contract_id") not in {FIRMWARE_CONTRACT_SCHEMA_ID, None}:
            errors.append("summary.schema_validation.firmware_contract_id mismatch")
        if not isinstance(summary_schema.get("firmware_contract_error_count", 0), int):
            errors.append("summary.schema_validation.firmware_contract_error_count must be an integer")
        if summary_schema.get("bench_execution_plan_status") not in {"ready", "blocked", "missing", None}:
            errors.append("summary.schema_validation.bench_execution_plan_status is invalid")
        summary_plan_sha = summary_schema.get("bench_execution_plan_sha256")
        if summary_plan_sha is not None and (
            not isinstance(summary_plan_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", summary_plan_sha)
        ):
            errors.append("summary.schema_validation.bench_execution_plan_sha256 must be a sha256 hex digest")
        elif bench_plan and summary_plan_sha is not None and summary_plan_sha != _bench_execution_plan_sha256(bench_plan):
            errors.append("summary.schema_validation.bench_execution_plan_sha256 must match bench_execution_plan.plan_sha256")
        zero_status = summary_schema.get("zero_overhead_abi_status")
        if zero_status is not None and zero_status not in valid_statuses:
            errors.append("summary.schema_validation.zero_overhead_abi_status is invalid")
        model_status = summary_schema.get("model_runtime_contract_status")
        if model_status is not None and model_status not in valid_statuses:
            errors.append("summary.schema_validation.model_runtime_contract_status is invalid")
        lean_status = summary_schema.get("lean_sdkconfig_status")
        if lean_status is not None and lean_status not in valid_statuses:
            errors.append("summary.schema_validation.lean_sdkconfig_status is invalid")
        for key in (
            "zero_overhead_abi_checked_file_count",
            "zero_overhead_abi_public_abi_file_count",
            "zero_overhead_abi_hot_path_file_count",
            "zero_overhead_abi_forbidden_pattern_count",
            "lean_sdkconfig_file_count",
            "lean_sdkconfig_ok_file_count",
            "lean_sdkconfig_error_count",
            "model_runtime_model_count",
            "model_runtime_accepts_packed_bits_count",
        ):
            if key in summary_schema and not isinstance(summary_schema.get(key), int):
                errors.append(f"summary.schema_validation.{key} must be an integer")
        for key in (
            "model_runtime_pointer_length_input_view",
            "model_runtime_function_pointer_ops_table",
            "model_runtime_packed_and_feature_paths",
            "model_runtime_c_model_abi",
            "model_runtime_explicit_runtime_context",
            "model_runtime_static_arena_admission",
            "model_runtime_generic_model_config_extension_contract",
            "model_runtime_raw_batch_zero_copy_contract",
            "model_runtime_hot_path_no_heap_contract",
        ):
            if key in summary_schema and summary_schema.get(key) not in {True, False, None}:
                errors.append(f"summary.schema_validation.{key} must be a boolean or null")

    firmware_contract = report.get("firmware_contract") if isinstance(report.get("firmware_contract"), dict) else {}
    if summary_schema and firmware_contract:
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
        expected_checked = len(checked_files)
        expected_public = sum(
            1
            for item in checked_files
            if isinstance(item, dict) and item.get("category") == "public_abi"
        )
        expected_hot = sum(
            1
            for item in checked_files
            if isinstance(item, dict) and item.get("category") == "hot_path"
        )
        expected_forbidden = sum(
            len(item.get("forbidden_patterns") or [])
            for item in checked_files
            if isinstance(item, dict) and isinstance(item.get("forbidden_patterns"), list)
        )
        if summary_schema.get("zero_overhead_abi_status") not in {zero_overhead.get("status"), None}:
            errors.append("summary.schema_validation.zero_overhead_abi_status must match firmware_contract.zero_overhead_abi.status")
        expected_counts = (
            ("zero_overhead_abi_checked_file_count", expected_checked),
            ("zero_overhead_abi_public_abi_file_count", expected_public),
            ("zero_overhead_abi_hot_path_file_count", expected_hot),
            ("zero_overhead_abi_forbidden_pattern_count", expected_forbidden),
        )
        for key, expected in expected_counts:
            if summary_schema.get(key) not in {expected, None}:
                errors.append(f"summary.schema_validation.{key} must match firmware_contract.zero_overhead_abi.checked_files")
        model_runtime = (
            firmware_contract.get("model_runtime_contract")
            if isinstance(firmware_contract.get("model_runtime_contract"), dict)
            else {}
        )
        if summary_schema.get("model_runtime_contract_status") not in {model_runtime.get("status"), None}:
            errors.append(
                "summary.schema_validation.model_runtime_contract_status must match firmware_contract.model_runtime_contract.status"
            )
        for key, expected in (
            ("model_runtime_model_count", model_runtime.get("model_count")),
            ("model_runtime_accepts_packed_bits_count", model_runtime.get("accepts_packed_bits_count")),
            ("model_runtime_pointer_length_input_view", model_runtime.get("pointer_length_input_view")),
            ("model_runtime_function_pointer_ops_table", model_runtime.get("function_pointer_ops_table")),
            ("model_runtime_packed_and_feature_paths", model_runtime.get("packed_and_feature_paths")),
            ("model_runtime_c_model_abi", model_runtime.get("c_model_abi")),
            ("model_runtime_explicit_runtime_context", model_runtime.get("explicit_runtime_context")),
            ("model_runtime_static_arena_admission", model_runtime.get("static_arena_admission")),
            (
                "model_runtime_generic_model_config_extension_contract",
                model_runtime.get("generic_model_config_extension_contract"),
            ),
            ("model_runtime_raw_batch_zero_copy_contract", model_runtime.get("raw_batch_zero_copy_contract")),
            ("model_runtime_hot_path_no_heap_contract", model_runtime.get("hot_path_no_heap_contract")),
        ):
            if expected is not None and summary_schema.get(key) not in {expected, None}:
                errors.append(f"summary.schema_validation.{key} must match firmware_contract.model_runtime_contract")
        lean_sdkconfig = (
            firmware_contract.get("lean_sdkconfig")
            if isinstance(firmware_contract.get("lean_sdkconfig"), dict)
            else {}
        )
        if summary_schema.get("lean_sdkconfig_status") not in {lean_sdkconfig.get("status"), None}:
            errors.append("summary.schema_validation.lean_sdkconfig_status must match firmware_contract.lean_sdkconfig.status")
        lean_files = lean_sdkconfig.get("files") if isinstance(lean_sdkconfig.get("files"), list) else []
        lean_errors = lean_sdkconfig.get("errors") if isinstance(lean_sdkconfig.get("errors"), list) else []
        for key, expected in (
            ("lean_sdkconfig_file_count", lean_sdkconfig.get("file_count", len(lean_files))),
            ("lean_sdkconfig_ok_file_count", lean_sdkconfig.get("ok_file_count")),
            ("lean_sdkconfig_error_count", len(lean_errors)),
        ):
            if expected is not None and summary_schema.get(key) not in {expected, None}:
                errors.append(f"summary.schema_validation.{key} must match firmware_contract.lean_sdkconfig")

    resource = (
        summary.get("resource_efficiency_evidence")
        if isinstance(summary.get("resource_efficiency_evidence"), dict)
        else {}
    )
    if resource:
        if resource.get("status") not in valid_statuses:
            errors.append("summary.resource_efficiency_evidence.status is invalid")
        required_fields = resource.get("required_memory_fields")
        if not isinstance(required_fields, list) or "model_memory_bytes" not in required_fields:
            errors.append("summary.resource_efficiency_evidence.required_memory_fields must include model_memory_bytes")
        for key in (
            "rows",
            "runtime_memory_rows",
            "heap_rows",
            "stack_rows",
            "firmware_artifact_devices",
            "firmware_artifact_count",
            "firmware_flash_budget_devices",
        ):
            if not isinstance(resource.get(key), int):
                errors.append(f"summary.resource_efficiency_evidence.{key} must be an integer")
        artifacts = resource.get("firmware_artifacts")
        if artifacts is not None and not isinstance(artifacts, list):
            errors.append("summary.resource_efficiency_evidence.firmware_artifacts must be an array")

    repetition = (
        summary.get("repetition_evidence")
        if isinstance(summary.get("repetition_evidence"), dict)
        else {}
    )
    if repetition and repetition.get("status") not in valid_statuses:
        errors.append("summary.repetition_evidence.status is invalid")

    matrix = summary.get("matrix_completeness") if isinstance(summary.get("matrix_completeness"), dict) else {}
    serial = summary.get("serial_certification") if isinstance(summary.get("serial_certification"), dict) else {}
    transport = (
        summary.get("transport_performance_evidence")
        if isinstance(summary.get("transport_performance_evidence"), dict)
        else {}
    )
    power = summary.get("power_evidence") if isinstance(summary.get("power_evidence"), dict) else {}
    for source_name, source in (
        ("matrix_completeness", matrix),
        ("serial_certification", serial),
        ("transport_performance_evidence", transport),
        ("power_evidence", power),
    ):
        if source and source.get("status") not in valid_statuses:
            errors.append(f"summary.{source_name}.status is invalid")

    remaining = summary.get("remaining_bench_proof") if isinstance(summary.get("remaining_bench_proof"), dict) else {}
    if remaining:
        def validate_remaining_batch_summary(summary_value: Any, expected_total: int, path: str) -> None:
            if summary_value in (None, {}):
                return
            if not isinstance(summary_value, dict):
                errors.append(f"{path}.remaining_batch_summary must be an object or null")
                return
            if summary_value.get("schema") != "esp32-paper-remaining-bench-batch-summary.v1":
                errors.append(f"{path}.remaining_batch_summary.schema is invalid")
            total = summary_value.get("total_cells")
            if not isinstance(total, int) or total < 0:
                errors.append(f"{path}.remaining_batch_summary.total_cells must be a non-negative integer")
                return
            if total != expected_total:
                errors.append(f"{path}.remaining_batch_summary.total_cells must match remaining_example_count")
            for key in ("by_device", "by_dataset", "by_transport", "by_model", "by_drill", "by_reason"):
                counts = summary_value.get(key)
                if counts is None:
                    continue
                if not isinstance(counts, dict):
                    errors.append(f"{path}.remaining_batch_summary.{key} must be an object")
                    continue
                count_sum = 0
                for count_key, count in counts.items():
                    if not isinstance(count_key, str) or not count_key:
                        errors.append(f"{path}.remaining_batch_summary.{key} keys must be non-empty strings")
                    if not isinstance(count, int) or count < 1:
                        errors.append(f"{path}.remaining_batch_summary.{key}.{count_key} must be a positive integer")
                    else:
                        count_sum += count
                if counts and count_sum > total:
                    errors.append(f"{path}.remaining_batch_summary.{key} count sum must not exceed total_cells")
            batches = summary_value.get("device_batches") if isinstance(summary_value.get("device_batches"), list) else []
            batch_total = 0
            for batch_index, batch in enumerate(batches):
                if not isinstance(batch, dict):
                    errors.append(f"{path}.remaining_batch_summary.device_batches[{batch_index}] must be an object")
                    continue
                count = batch.get("count")
                if not isinstance(count, int) or count < 1:
                    errors.append(f"{path}.remaining_batch_summary.device_batches[{batch_index}].count must be a positive integer")
                else:
                    batch_total += count
                if not batch.get("device"):
                    errors.append(f"{path}.remaining_batch_summary.device_batches[{batch_index}].device is required")
                if not batch.get("reason"):
                    errors.append(f"{path}.remaining_batch_summary.device_batches[{batch_index}].reason is required")
            if batches and batch_total != total:
                errors.append(f"{path}.remaining_batch_summary.device_batches count sum must equal total_cells")
            commands = summary_value.get("suggested_commands")
            if commands is not None and not isinstance(commands, list):
                errors.append(f"{path}.remaining_batch_summary.suggested_commands must be an array")
            for command_index, command in enumerate(commands if isinstance(commands, list) else []):
                if not isinstance(command, dict):
                    errors.append(f"{path}.remaining_batch_summary.suggested_commands[{command_index}] must be an object")
                    continue
                if not command.get("command"):
                    errors.append(f"{path}.remaining_batch_summary.suggested_commands[{command_index}].command is required")
                if not isinstance(command.get("count"), int) or command.get("count") < 1:
                    errors.append(f"{path}.remaining_batch_summary.suggested_commands[{command_index}].count must be a positive integer")

        if remaining.get("status") not in valid_statuses | {"not_requested"}:
            errors.append("summary.remaining_bench_proof.status is invalid")
        components = remaining.get("components") if isinstance(remaining.get("components"), list) else []
        for index, item in enumerate(components):
            if not isinstance(item, dict):
                errors.append(f"summary.remaining_bench_proof.components[{index}] must be an object")
                continue
            required = item.get("required_cells")
            certifying = item.get("certifying_cells")
            component_remaining = item.get("remaining_cells")
            if not isinstance(required, int) or required < 0:
                errors.append(f"summary.remaining_bench_proof.components[{index}].required_cells must be a non-negative integer")
                required = None
            if not isinstance(certifying, int) or certifying < 0:
                errors.append(f"summary.remaining_bench_proof.components[{index}].certifying_cells must be a non-negative integer")
                certifying = None
            if not isinstance(component_remaining, int) or component_remaining < 0:
                errors.append(f"summary.remaining_bench_proof.components[{index}].remaining_cells must be a non-negative integer")
                component_remaining = None
            if isinstance(required, int) and isinstance(certifying, int):
                if certifying > required and required > 0:
                    errors.append(
                        f"summary.remaining_bench_proof.components[{index}].certifying_cells must not exceed required_cells"
                    )
                expected_remaining = max(0, required - min(certifying, required) if required > 0 else 0)
                if isinstance(component_remaining, int) and component_remaining != expected_remaining:
                    errors.append(
                        f"summary.remaining_bench_proof.components[{index}].remaining_cells must equal required_cells - certifying_cells"
                    )
                expected_status = (
                    "not_requested"
                    if required <= 0
                    else "ok"
                    if expected_remaining == 0
                    else "missing"
                    if certifying == 0
                    else "partial"
                )
                if item.get("status") != expected_status:
                    errors.append(f"summary.remaining_bench_proof.components[{index}].status must match cell counts")
            examples = item.get("remaining_examples")
            if examples is not None and not isinstance(examples, list):
                errors.append(f"summary.remaining_bench_proof.components[{index}].remaining_examples must be an array")
                examples = []
            examples = examples if isinstance(examples, list) else []
            example_count = item.get("remaining_example_count")
            if not isinstance(example_count, int):
                errors.append(f"summary.remaining_bench_proof.components[{index}].remaining_example_count must be an integer")
            elif example_count < len(examples):
                errors.append(
                    f"summary.remaining_bench_proof.components[{index}].remaining_example_count must cover remaining_examples"
                )
                example_count = len(examples)
            if component_remaining == 0 and (examples or int(example_count or 0) != 0):
                errors.append(f"summary.remaining_bench_proof.components[{index}] with no remaining cells must not carry examples")
            validate_remaining_batch_summary(
                item.get("remaining_batch_summary"),
                int(example_count or 0) if isinstance(example_count, int) else len(examples),
                f"summary.remaining_bench_proof.components[{index}]",
            )
        blocking_components = remaining.get("blocking_components")
        blocking_list = blocking_components if isinstance(blocking_components, list) else []
        blocking_names = [item.get("name") for item in blocking_list if isinstance(item, dict)]
        expected_blocking_names = [
            item.get("name")
            for item in components
            if isinstance(item, dict) and isinstance(item.get("remaining_cells"), int) and item.get("remaining_cells") > 0
        ]
        if components and blocking_names != expected_blocking_names:
            errors.append("summary.remaining_bench_proof.blocking_components must mirror components with remaining cells")
        component_by_name = {
            item.get("name"): item
            for item in components
            if isinstance(item, dict) and item.get("name")
        }
        blocking_count = remaining.get("blocking_component_count")
        if not isinstance(blocking_count, int):
            errors.append("summary.remaining_bench_proof.blocking_component_count must be an integer")
        elif blocking_count != len(blocking_list):
            errors.append("summary.remaining_bench_proof.blocking_component_count must equal len(blocking_components)")
        remaining_cells_total = 0
        for index, item in enumerate(blocking_list):
            if not isinstance(item, dict):
                errors.append(f"summary.remaining_bench_proof.blocking_components[{index}] must be an object")
                continue
            cells = item.get("remaining_cells")
            if not isinstance(cells, int) or cells < 1:
                errors.append(
                    f"summary.remaining_bench_proof.blocking_components[{index}].remaining_cells must be a positive integer"
                )
            else:
                remaining_cells_total += cells
            component = component_by_name.get(item.get("name"))
            if isinstance(component, dict):
                for key in (
                    "label",
                    "status",
                    "required_cells",
                    "certifying_cells",
                    "remaining_cells",
                    "source",
                    "hardware_required",
                    "power_required",
                    "serial_required",
                    "next_command",
                    "next_actuator_command",
                    "wall_clock_rationale",
                    "remaining_examples",
                    "remaining_example_count",
                    "remaining_batch_summary",
                ):
                    if item.get(key) != component.get(key):
                        errors.append(
                            f"summary.remaining_bench_proof.blocking_components[{index}].{key} must match component row"
                        )
        if remaining.get("status") == "ok":
            if blocking_list or int(blocking_count or 0) != 0:
                errors.append("summary.remaining_bench_proof ok status cannot have blocking components")
            components = remaining.get("components") if isinstance(remaining.get("components"), list) else []
            if any(
                isinstance(item, dict) and int(item.get("remaining_cells") or 0) > 0
                for item in components
            ):
                errors.append("summary.remaining_bench_proof ok status cannot have remaining component cells")
        if remaining.get("status") in {"partial", "missing"} and not blocking_list and int(blocking_count or 0) == 0:
            errors.append("summary.remaining_bench_proof partial/missing status must include blocking components")
        next_group = remaining.get("next_hardware_group")
        if blocking_list:
            if not isinstance(next_group, dict):
                errors.append("summary.remaining_bench_proof.next_hardware_group must match first blocking component")
            elif next_group.get("name") != blocking_list[0].get("name"):
                errors.append("summary.remaining_bench_proof.next_hardware_group must match first blocking component")
            elif next_group != blocking_list[0]:
                errors.append("summary.remaining_bench_proof.next_hardware_group must equal first blocking component")
        elif next_group not in (None, {}):
            errors.append("summary.remaining_bench_proof.next_hardware_group must be null when no blockers remain")
        if bench_plan:
            if remaining.get("plan_sha256") not in {None, bench_plan.get("plan_sha256")}:
                errors.append("summary.remaining_bench_proof.plan_sha256 must match bench_execution_plan.plan_sha256")
            if remaining.get("expected_matrix_cells") not in {None, bench_plan.get("expected_matrix_cells")}:
                errors.append("summary.remaining_bench_proof.expected_matrix_cells must match bench_execution_plan.expected_matrix_cells")
        for key, flag in (
            ("hardware_required_remaining_count", "hardware_required"),
            ("power_required_remaining_count", "power_required"),
            ("serial_required_remaining_count", "serial_required"),
        ):
            value = remaining.get(key)
            expected = sum(1 for item in blocking_list if isinstance(item, dict) and item.get(flag) is True)
            if not isinstance(value, int):
                errors.append(f"summary.remaining_bench_proof.{key} must be an integer")
            elif value != expected:
                errors.append(f"summary.remaining_bench_proof.{key} must match blocking_components.{flag}")

    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    if evidence:
        for key in (
            "status",
            "matrix_status",
            "repetition_status",
            "serial_status",
            "transport_status",
            "power_status",
            "resource_status",
            "schema_status",
            "transport_abi_status",
            "device_profile_status",
            "metric_catalog_status",
            "requirement_trace_status",
            "firmware_contract_status",
            "model_runtime_contract_status",
            "zero_overhead_abi_status",
            "lean_sdkconfig_status",
        ):
            if key in evidence and evidence.get(key) not in valid_statuses:
                errors.append(f"summary.evidence_matrix.{key} is invalid")
        status_pairs = (
            ("matrix_status", "matrix_completeness.status", matrix.get("status") if matrix else None),
            ("serial_status", "serial_certification.status", serial.get("status") if serial else None),
            (
                "transport_status",
                "transport_performance_evidence.status",
                transport.get("status") if transport else None,
            ),
            ("power_status", "power_evidence.status", power.get("status") if power else None),
            ("schema_status", "schema_validation.status", summary_schema.get("status") if summary_schema else None),
        )
        for evidence_key, source_path, source_status in status_pairs:
            if source_status is not None and evidence.get(evidence_key) != source_status:
                errors.append(f"summary.evidence_matrix.{evidence_key} must match {source_path}")
        if resource and evidence.get("resource_status") != resource.get("status"):
            errors.append("summary.evidence_matrix.resource_status must match resource_efficiency_evidence.status")
        if repetition and evidence.get("repetition_status") != repetition.get("status"):
            errors.append("summary.evidence_matrix.repetition_status must match repetition_evidence.status")
        if summary_schema and evidence.get("transport_abi_status") != summary_schema.get("transport_abi_status"):
            errors.append("summary.evidence_matrix.transport_abi_status must match schema_validation.transport_abi_status")
        if summary_schema and evidence.get("device_profile_status") != summary_schema.get("device_profile_status"):
            errors.append("summary.evidence_matrix.device_profile_status must match schema_validation.device_profile_status")
        if summary_schema and evidence.get("metric_catalog_status") != summary_schema.get("metric_catalog_status"):
            errors.append("summary.evidence_matrix.metric_catalog_status must match schema_validation.metric_catalog_status")
        if summary_schema and evidence.get("requirement_trace_status") != summary_schema.get("requirement_trace_status"):
            errors.append("summary.evidence_matrix.requirement_trace_status must match schema_validation.requirement_trace_status")
        if summary_schema and evidence.get("firmware_contract_status") != summary_schema.get("firmware_contract_status"):
            errors.append("summary.evidence_matrix.firmware_contract_status must match schema_validation.firmware_contract_status")
        if summary_schema and evidence.get("model_runtime_contract_status") not in {summary_schema.get("model_runtime_contract_status"), None}:
            errors.append(
                "summary.evidence_matrix.model_runtime_contract_status must match schema_validation.model_runtime_contract_status"
            )
        if summary_schema and evidence.get("zero_overhead_abi_status") not in {summary_schema.get("zero_overhead_abi_status"), None}:
            errors.append("summary.evidence_matrix.zero_overhead_abi_status must match schema_validation.zero_overhead_abi_status")
        if summary_schema and evidence.get("lean_sdkconfig_status") not in {summary_schema.get("lean_sdkconfig_status"), None}:
            errors.append("summary.evidence_matrix.lean_sdkconfig_status must match schema_validation.lean_sdkconfig_status")
        for key in (
            "model_runtime_model_count",
            "model_runtime_accepts_packed_bits_count",
            "model_runtime_pointer_length_input_view",
            "model_runtime_function_pointer_ops_table",
            "model_runtime_packed_and_feature_paths",
            "model_runtime_c_model_abi",
            "model_runtime_explicit_runtime_context",
            "model_runtime_static_arena_admission",
            "model_runtime_generic_model_config_extension_contract",
            "model_runtime_raw_batch_zero_copy_contract",
            "model_runtime_hot_path_no_heap_contract",
            "zero_overhead_abi_checked_file_count",
            "zero_overhead_abi_public_abi_file_count",
            "zero_overhead_abi_hot_path_file_count",
            "zero_overhead_abi_forbidden_pattern_count",
            "lean_sdkconfig_file_count",
            "lean_sdkconfig_ok_file_count",
            "lean_sdkconfig_error_count",
        ):
            if summary_schema and evidence.get(key) not in {summary_schema.get(key), None}:
                errors.append(f"summary.evidence_matrix.{key} must match schema_validation.{key}")

    profile = (
        summary.get("publication_readiness_profile")
        if isinstance(summary.get("publication_readiness_profile"), dict)
        else {}
    )
    if profile:
        errors.extend(_validate_publication_blocking_summary(profile, "summary.publication_readiness_profile"))

    return errors

def validate_publication_workload_report(report: dict[str, Any]) -> list[str]:
    """Validate the stricter certifying publication contract."""
    errors: list[str] = [
        f"publication_json_schema.{_json_path(error.absolute_path)}: {error.message}"
        for error in Draft202012Validator(publication_workload_report_schema()).iter_errors(report)
    ]
    errors.extend(validate_workload_report_shape(report))
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    profile = (
        summary.get("publication_readiness_profile")
        if isinstance(summary.get("publication_readiness_profile"), dict)
        else {}
    )
    if summary.get("publication_ready") != "ok":
        errors.append("summary.publication_ready must be ok")
    if profile.get("publication_ready") != "ok" or profile.get("status") != "ok":
        errors.append("summary.publication_readiness_profile must be ok")
    errors.extend(_validate_publication_blocking_summary(profile, "summary.publication_readiness_profile"))
    if profile.get("blocking_gate_count") not in (0, 0.0):
        errors.append("summary.publication_readiness_profile.blocking_gate_count must be 0")
    blocking = profile.get("blocking_gates")
    if blocking not in ([], None):
        errors.append("summary.publication_readiness_profile.blocking_gates must be empty")
    observed_devices = profile.get("observed_devices")
    if not isinstance(observed_devices, list) or len(set(observed_devices)) < 5:
        errors.append("summary.publication_readiness_profile.observed_devices must include at least five unique devices")
    canonical_devices = canonical_esp32_device_ids()
    if sorted(set(str(item) for item in observed_devices or [])) != canonical_devices:
        errors.append(
            "summary.publication_readiness_profile.observed_devices must exactly match canonical manifest devices: "
            + ", ".join(canonical_devices)
        )
    gates = profile.get("required_gates") if isinstance(profile.get("required_gates"), list) else []
    for item in gates:
        if isinstance(item, dict) and item.get("status") != "ok":
            errors.append(f"publication gate {item.get('name') or '<unknown>'} must be ok")
    execution_ledger = report.get("execution_ledger") if isinstance(report.get("execution_ledger"), dict) else {}
    if execution_ledger.get("status") != "ok":
        errors.append("execution_ledger.status must be ok")
    if not execution_ledger.get("plan_sha256"):
        errors.append("execution_ledger.plan_sha256 is required")
    evidence = summary.get("evidence_matrix") if isinstance(summary.get("evidence_matrix"), dict) else {}
    if evidence.get("status") != "ok":
        errors.append("summary.evidence_matrix.status must be ok")
    if not evidence.get("cells"):
        errors.append("summary.evidence_matrix.cells must be non-empty")
    remaining = summary.get("remaining_bench_proof") if isinstance(summary.get("remaining_bench_proof"), dict) else {}
    blocking_components = remaining.get("blocking_components")
    blocking_list = blocking_components if isinstance(blocking_components, list) else []
    blocking_count = remaining.get("blocking_component_count")
    if isinstance(blocking_count, int) and blocking_count != len(blocking_list):
        errors.append("summary.remaining_bench_proof.blocking_component_count must equal len(blocking_components)")
    if remaining.get("status") == "ok" and any(int(item.get("remaining_cells") or 0) > 0 for item in blocking_list if isinstance(item, dict)):
        errors.append("summary.remaining_bench_proof ok status cannot have remaining blocking cells")
    if remaining.get("status") in {"partial", "missing"} and not blocking_list and int(blocking_count or 0) == 0:
        errors.append("summary.remaining_bench_proof partial/missing status must include blocking components")
    if remaining.get("status") != "ok":
        errors.append("summary.remaining_bench_proof.status must be ok")
    if int(blocking_count or 0) != 0:
        errors.append("summary.remaining_bench_proof.blocking_component_count must be 0")
    if blocking_components not in ([], None):
        errors.append("summary.remaining_bench_proof.blocking_components must be empty")
    metrics = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
    evidence_bundle = (
        summary.get("evidence_bundle_index")
        if isinstance(summary.get("evidence_bundle_index"), dict)
        else {}
    )
    if evidence_bundle.get("schema") != "esp32-paper-evidence-bundle-index.v1":
        errors.append("summary.evidence_bundle_index.schema must be esp32-paper-evidence-bundle-index.v1")
    if evidence_bundle.get("status") != "ok":
        errors.append("summary.evidence_bundle_index.status must be ok")
    bundle_sha = evidence_bundle.get("sha256")
    if not isinstance(bundle_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", bundle_sha):
        errors.append("summary.evidence_bundle_index.sha256 must be a sha256 hex digest")
    if evidence_bundle.get("content_address") != f"sha256:{bundle_sha}":
        errors.append("summary.evidence_bundle_index.content_address must match sha256")
    bundle_blockers = evidence_bundle.get("blocking_reasons")
    if bundle_blockers not in ({}, None):
        errors.append("summary.evidence_bundle_index.blocking_reasons must be empty")
    bundle_entries = evidence_bundle.get("entries") if isinstance(evidence_bundle.get("entries"), list) else []
    if evidence_bundle.get("row_count") != len(metrics):
        errors.append("summary.evidence_bundle_index.row_count must match summary.metrics")
    if evidence_bundle.get("entry_count") != len(metrics):
        errors.append("summary.evidence_bundle_index.entry_count must match summary.metrics")
    if len(bundle_entries) != len(metrics):
        errors.append("summary.evidence_bundle_index.entries must match summary.metrics")
    for index, entry in enumerate(bundle_entries):
        if not isinstance(entry, dict):
            errors.append(f"summary.evidence_bundle_index.entries[{index}] must be an object")
            continue
        if entry.get("status") != "ok":
            errors.append(f"summary.evidence_bundle_index.entries[{index}].status must be ok")
        entry_id = entry.get("entry_id")
        if not isinstance(entry_id, str) or not re.fullmatch(r"[0-9a-f]{64}", entry_id):
            errors.append(f"summary.evidence_bundle_index.entries[{index}].entry_id must be a sha256 hex digest")
        if entry.get("blocking_reasons") not in ([], None):
            errors.append(f"summary.evidence_bundle_index.entries[{index}].blocking_reasons must be empty")
        for field in ("dataset_sha256", "split_sha256", "execution_ledger_artifact_sha256"):
            value = entry.get(field)
            if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
                errors.append(f"summary.evidence_bundle_index.entries[{index}].{field} must be a sha256 hex digest")
        for field in ("result_json", "stdout_log", "workload_log", "ppk_csv"):
            evidence_file = entry.get(field) if isinstance(entry.get(field), dict) else {}
            if evidence_file.get("exists") is not True:
                errors.append(f"summary.evidence_bundle_index.entries[{index}].{field}.exists must be true")
            if not isinstance(evidence_file.get("path"), str) or not evidence_file.get("path"):
                errors.append(f"summary.evidence_bundle_index.entries[{index}].{field}.path must be present")
            if not isinstance(evidence_file.get("size_bytes"), int) or evidence_file.get("size_bytes") <= 0:
                errors.append(f"summary.evidence_bundle_index.entries[{index}].{field}.size_bytes must be positive")
            if not isinstance(evidence_file.get("sha256"), str) or not re.fullmatch(r"[0-9a-f]{64}", evidence_file.get("sha256", "")):
                errors.append(f"summary.evidence_bundle_index.entries[{index}].{field}.sha256 must be a sha256 hex digest")
        ppk_summary = entry.get("ppk_power_summary") if isinstance(entry.get("ppk_power_summary"), dict) else {}
        if ppk_summary.get("present") is not True:
            errors.append(f"summary.evidence_bundle_index.entries[{index}].ppk_power_summary.present must be true")
        if not isinstance(ppk_summary.get("sha256"), str) or not re.fullmatch(r"[0-9a-f]{64}", ppk_summary.get("sha256", "")):
            errors.append(f"summary.evidence_bundle_index.entries[{index}].ppk_power_summary.sha256 must be a sha256 hex digest")
        metric = metrics[index] if index < len(metrics) and isinstance(metrics[index], dict) else {}
        row_key = entry.get("row_key") if isinstance(entry.get("row_key"), dict) else {}
        for field in ("kind", "device", "dataset", "transport", "model", "data_pipeline", "file"):
            expected = metric.get(field)
            if expected is not None and row_key.get(field) != expected:
                errors.append(
                    f"summary.evidence_bundle_index.entries[{index}].row_key.{field} must match summary.metrics[{index}].{field}"
                )

    canonical_device_set = set(canonical_devices)
    resource = (
        summary.get("resource_efficiency_evidence")
        if isinstance(summary.get("resource_efficiency_evidence"), dict)
        else {}
    )
    artifacts = resource.get("firmware_artifacts") if isinstance(resource.get("firmware_artifacts"), list) else []
    artifact_by_device = {
        item.get("device"): item
        for item in artifacts
        if isinstance(item, dict) and item.get("device") in canonical_device_set
    }
    if len(artifact_by_device) != len(canonical_device_set):
        errors.append("summary.resource_efficiency_evidence.firmware_artifacts must include one artifact per canonical device")
    if resource.get("firmware_artifact_devices") != len(canonical_device_set):
        errors.append("summary.resource_efficiency_evidence.firmware_artifact_devices must equal canonical device count")
    if resource.get("firmware_artifact_count") not in {len(canonical_device_set), float(len(canonical_device_set))}:
        errors.append("summary.resource_efficiency_evidence.firmware_artifact_count must equal canonical device count")
    if resource.get("firmware_flash_budget_devices") != len(canonical_device_set):
        errors.append("summary.resource_efficiency_evidence.firmware_flash_budget_devices must equal canonical device count")
    required_artifact_fields = (
        "path",
        "size_bytes",
        "sha256",
        "flash_budget_bytes",
        "flash_spare_bytes",
        "flash_utilization",
        "flash_budget_source",
        "flash_utilization_formula",
        "flash_spare_bytes_formula",
    )
    for device in canonical_devices:
        artifact = artifact_by_device.get(device)
        if not isinstance(artifact, dict):
            continue
        missing = [
            key
            for key in required_artifact_fields
            if artifact.get(key) in (None, "")
        ]
        if artifact.get("exists") is not True:
            missing.append("exists")
        if missing:
            errors.append(
                f"summary.resource_efficiency_evidence.firmware_artifacts[{device}] missing certifying fields: "
                + ", ".join(missing)
            )
        for key in ("path", "sha256"):
            value = artifact.get(key)
            if not isinstance(value, str) or not value:
                continue
            if key == "path" and (".." in Path(value).parts or value.startswith("/")):
                errors.append(f"summary.resource_efficiency_evidence.firmware_artifacts[{device}].path must be project-relative")
            if key == "sha256" and not re.fullmatch(r"[0-9a-f]{64}", value):
                errors.append(f"summary.resource_efficiency_evidence.firmware_artifacts[{device}].sha256 must be a sha256 hex digest")

    for index, entry in enumerate(bundle_entries):
        if not isinstance(entry, dict):
            continue
        firmware_artifact = entry.get("firmware_artifact") if isinstance(entry.get("firmware_artifact"), dict) else {}
        device = firmware_artifact.get("device")
        if device not in canonical_device_set:
            errors.append(f"summary.evidence_bundle_index.entries[{index}].firmware_artifact.device must be canonical")
            continue
        resource_artifact = artifact_by_device.get(device) if isinstance(artifact_by_device.get(device), dict) else {}
        if firmware_artifact.get("sha256") != resource_artifact.get("sha256"):
            errors.append(
                f"summary.evidence_bundle_index.entries[{index}].firmware_artifact.sha256 must match resource firmware artifact"
            )
        if firmware_artifact.get("exists") is not True:
            errors.append(f"summary.evidence_bundle_index.entries[{index}].firmware_artifact.exists must be true")

    resource_rows = resource.get("rows")
    row_count = resource_rows if isinstance(resource_rows, (int, float)) and not isinstance(resource_rows, bool) else None
    if row_count is None or row_count <= 0:
        errors.append("summary.resource_efficiency_evidence.rows must be positive for publication")
    elif resource.get("no_heap_after_init_rows") != row_count:
        errors.append("summary.resource_efficiency_evidence.no_heap_after_init_rows must equal rows")
    for key in ("malloc_calls_during_training", "malloc_calls_during_testing"):
        stat = resource.get(key) if isinstance(resource.get(key), dict) else {}
        if stat.get("n") != row_count:
            errors.append(f"summary.resource_efficiency_evidence.{key}.n must equal rows")
        for stat_key in ("mean", "min", "max"):
            if stat.get(stat_key) != 0:
                errors.append(f"summary.resource_efficiency_evidence.{key}.{stat_key} must be 0")
    resource_contract = resource.get("resource_contract") if isinstance(resource.get("resource_contract"), dict) else {}
    if resource_contract.get("status") != "ok":
        errors.append("summary.resource_efficiency_evidence.resource_contract.status must be ok")
    if row_count is not None:
        if resource_contract.get("rows") != row_count:
            errors.append("summary.resource_efficiency_evidence.resource_contract.rows must equal rows")
        if resource_contract.get("certified_rows") != row_count:
            errors.append("summary.resource_efficiency_evidence.resource_contract.certified_rows must equal rows")
    blocking_fields = resource_contract.get("blocking_fields")
    if blocking_fields not in ({}, [], None):
        errors.append("summary.resource_efficiency_evidence.resource_contract.blocking_fields must be empty")

    cells = evidence.get("cells") if isinstance(evidence.get("cells"), list) else []
    for index, cell in enumerate(cells):
        if not isinstance(cell, dict):
            continue
        cell_resource = cell.get("resource") if isinstance(cell.get("resource"), dict) else {}
        if not cell_resource:
            errors.append(f"summary.evidence_matrix.cells[{index}].resource must include MEMPROF v2 no-heap evidence")
            continue
        for key in ("malloc_calls_during_training", "malloc_calls_during_testing"):
            if cell_resource.get(key) != 0:
                errors.append(f"summary.evidence_matrix.cells[{index}].resource.{key} must be 0")
        if cell_resource.get("no_heap_after_init") is not True:
            errors.append(f"summary.evidence_matrix.cells[{index}].resource.no_heap_after_init must be true")
        cell_contract = (
            cell_resource.get("resource_contract")
            if isinstance(cell_resource.get("resource_contract"), dict)
            else {}
        )
        if cell_contract.get("status") != "ok":
            errors.append(f"summary.evidence_matrix.cells[{index}].resource.resource_contract.status must be ok")
        if cell_contract.get("no_heap_after_init") is not True:
            errors.append(
                f"summary.evidence_matrix.cells[{index}].resource.resource_contract.no_heap_after_init must be true"
            )
        if cell_contract.get("blocking_fields") not in ({}, [], None):
            errors.append(f"summary.evidence_matrix.cells[{index}].resource.resource_contract.blocking_fields must be empty")

    certifying_latency_sources = {"firmware", "protocol", "firmware_timer", "device_timer"}
    for index, row in enumerate(metrics):
        if not isinstance(row, dict):
            continue
        device = row.get("device")
        if device not in canonical_device_set:
            errors.append(f"summary.metrics[{index}].device must be a canonical manifest device")
        tail_source = row.get("latency_tail_source")
        timing = row.get("timing") if isinstance(row.get("timing"), dict) else {}
        tail_source = tail_source or timing.get("latency_tail_source")
        if tail_source not in certifying_latency_sources:
            errors.append(f"summary.metrics[{index}].latency_tail_source must be firmware or protocol")
        bench_power = row.get("bench_power") if isinstance(row.get("bench_power"), dict) else {}
        phases = bench_power.get("phases") if isinstance(bench_power.get("phases"), dict) else {}
        if (
            bench_power.get("source") != "ppk2"
            or bench_power.get("scope") != "model_phase"
            or bench_power.get("certification_mode") != "model_phase_label"
            or not {"train", "infer"}.issubset(set(phases))
        ):
            errors.append(f"summary.metrics[{index}].bench_power must be PPK2 model-phase evidence")

    for index, comparison in enumerate(summary.get("pipeline_comparisons") or []):
        if not isinstance(comparison, dict):
            continue
        if comparison.get("verdict") != "paired":
            errors.append(f"summary.pipeline_comparisons[{index}].verdict must be paired")
        if not comparison.get("host_file") or not comparison.get("raw_file"):
            errors.append(f"summary.pipeline_comparisons[{index}] must include host_file and raw_file evidence")
    return sorted(set(errors))
