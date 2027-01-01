"""Auto-split layer 0 of project_workloads (topological)."""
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

log = logging.getLogger("project")
MANIFEST = PROJECT_ROOT / "projects" / "manifest.json"
DEVICES_FILE = PROJECT_ROOT / "devices.json"
PROJECT = PROJECT_ROOT / "projects" / "esp32_paper"
RESULTS_DIR = PROJECT / "results"
_pw = _sys.modules[__package__]
PIO = PROJECT_ROOT / "venv" / "bin" / "platformio"
PIO_BUILD_LOCK = PROJECT_ROOT / ".locks" / "esp32-paper-platformio-build.lock"
BUILD_EVIDENCE_FILE = "prm_build_evidence.v1.json"
EXECUTION_LEDGER_SCHEMA_ID = "esp32-paper-execution-ledger.v1"
EXECUTION_LEDGER_SCHEMA_PATH = PROJECT_ROOT / "schemas" / "esp32-paper-execution-ledger.v1.schema.json"
EXECUTION_LEDGER_FILE = "esp32_paper_execution_ledger.v1.json"
UART_BITS_PER_BYTE = 10
MAX_REPETITION_RETRY_ATTEMPTS = 3
VENV_PYTHON = PROJECT_ROOT / "venv" / "bin" / "python"
PYTHON = str(VENV_PYTHON if VENV_PYTHON.exists() else Path(sys.executable))
ARDUINO_BOOT_APP0 = (
    Path.home()
    / ".platformio"
    / "packages"
    / "framework-arduinoespressif32"
    / "tools"
    / "partitions"
    / "boot_app0.bin"
)
FIRMWARE_ABI_LEGACY_ARDUINO = "arduino_legacy"
FIRMWARE_ABI_ESPIDF_MINIMAL = "espidf_minimal"
REQUIRED_ESPIDF_ENVS = {
    "prm_esp32_c2_fast_tm_lean",
    "prm_esp32_c3_fast_tm_lean",
    "prm_esp32_c6_fast_tm_lean",
    "prm_esp32_s3_fast_tm_lean",
    "prm_esp32_p4_fast_tm_lean",
}
LEAN_SDKCONFIG_DISABLED_FLAGS = {
    "CONFIG_BT_ENABLED",
    "CONFIG_ESP_WIFI_ENABLED",
    "CONFIG_WIFI_PROV_ENABLE",
    "CONFIG_MBEDTLS_CERTIFICATE_BUNDLE",
    "CONFIG_MBEDTLS_CERTIFICATE_BUNDLE_DEFAULT_FULL",
    "CONFIG_MBEDTLS_CERTIFICATE_BUNDLE_DEFAULT_CMN",
    "CONFIG_MBEDTLS_CUSTOM_CERTIFICATE_BUNDLE",
    "CONFIG_MBEDTLS_CERTIFICATE_BUNDLE_DEPRECATED_LIST",
    "CONFIG_MBEDTLS_TLS_SERVER_AND_CLIENT",
    "CONFIG_MBEDTLS_TLS_SERVER_ONLY",
    "CONFIG_MBEDTLS_TLS_CLIENT_ONLY",
    "CONFIG_MBEDTLS_TLS_SERVER",
    "CONFIG_MBEDTLS_TLS_CLIENT",
    "CONFIG_MBEDTLS_TLS_ENABLED",
    "CONFIG_ESP_HTTP_CLIENT_ENABLE_HTTPS",
    "CONFIG_ESP_HTTPS_SERVER_ENABLE",
    "CONFIG_ESP_CONSOLE_UART",
    "CONFIG_ESP_CONSOLE_UART_DEFAULT",
    "CONFIG_ESP_CONSOLE_UART_CUSTOM",
    "CONFIG_ESP_CONSOLE_USB_SERIAL_JTAG",
    "CONFIG_ESP_COREDUMP_ENABLE_TO_FLASH",
    "CONFIG_ESP_COREDUMP_ENABLE_TO_UART",
    "CONFIG_COMPILER_CXX_EXCEPTIONS",
}
LEAN_SDKCONFIG_REQUIRED_FLAGS = {
    "CONFIG_MBEDTLS_CERTIFICATE_BUNDLE_DEFAULT_NONE": "y",
    "CONFIG_MBEDTLS_TLS_DISABLED": "y",
    "CONFIG_APPTRACE_DEST_NONE": "y",
    "CONFIG_APPTRACE_DEST_UART_NONE": "y",
    "CONFIG_ESP_CONSOLE_NONE": "y",
    "CONFIG_ESP_COREDUMP_ENABLE_TO_NONE": "y",
}
ZERO_OVERHEAD_ABI_FORBIDDEN_PATTERNS = {
    "virtual_dispatch": r"\bvirtual\b",
    "std_namespace": r"\bstd::",
    "std_string_header": r"#\s*include\s*[<\"]string[>\"]",
    "std_function": r"\bstd::function\b",
    "std_vector_header": r"#\s*include\s*[<\"]vector[>\"]",
    "std_vector": r"\bstd::vector\b",
    "heap_malloc": r"\b(?:malloc|calloc|realloc)\s*\(",
    "heap_free": r"\bfree\s*\(",
    "owning_new": r"\bnew\s+(?!\()",
    "delete_expression": r"\bdelete\s+(?:\[\]\s*)?[\w(*]",
    "arduino_serial": r"\bSerial\b",
    "legacy_log_serial": r"\bLOG_SERIAL\b",
}
ZERO_OVERHEAD_ABI_FILES = (
    "include/core/platform.h",
    "include/core/protocol/abi.h",
    "include/core/protocol/wire.h",
    "include/core/transport.h",
    "include/core/transport/abi.h",
    "include/core/experiment/command_dispatcher.h",
    "include/core/experiment/model_api.h",
    "src/core/transport/port.h",
)
ZERO_OVERHEAD_HOT_PATH_FILES = (
    "src/core/experiment/command_dispatcher.cpp",
    "src/core/experiment/command_ingress.cpp",
    "src/core/experiment/frame_io.cpp",
    "src/core/experiment/record_batch_ingress.cpp",
    "src/core/experiment/record_payload_ingress.cpp",
    "src/core/experiment/transport_runtime.cpp",
    "src/core/experiment/transport_session.cpp",
    "src/core/transport.cpp",
    "src/core/transport_io.cpp",
    "src/core/transport_tx.cpp",
)
MODEL_RUNTIME_NO_HEAP_HOT_PATH_FILES = (
    "src/core/experiment/model_runtime_models.cpp",
    "src/core/experiment/sample_processor.cpp",
    "src/core/experiment/sample_view.cpp",
    "src/core/experiment/record_flow.cpp",
    "src/core/experiment/record_ingress.cpp",
    "src/core/experiment/record_payload_ingress.cpp",
    "src/core/experiment/record_batch_ingress.cpp",
)
MODEL_RUNTIME_HOT_PATH_ALLOCATION_FORBIDDEN_PATTERNS = {
    "heap_malloc": r"\b(?:malloc|calloc|realloc)\s*\(",
    "heap_free": r"\bfree\s*\(",
    "std_string_header": r"#\s*include\s*[<\"]string[>\"]",
    "std_function": r"\bstd::function\b",
    "std_vector_header": r"#\s*include\s*[<\"]vector[>\"]",
    "std_vector": r"\bstd::vector\b",
    "owning_new": r"\bnew\s+(?!\()",
    "delete_expression": r"\bdelete\s+(?:\[\]\s*)?[\w(*]",
}
_FLASH_BUDGET_CACHE: dict[str, int] | None = None
_PLATFORMIO_CAPABILITY_CACHE: dict[str, dict[str, Any]] | None = None
BENCH_POWER_PHASES = {"train", "infer", "ready"}
TM_MODEL_ALIASES = {"TM_BO", "TM_VANILLA", "TM_SPARSE", "VTM", "BO-TM", "BTM"}
RUNTIME_MODEL_ALIASES = {
    "TM_BO",
    "TM_VANILLA",
    "TM_SPARSE",
    "BNN",
    "EFDT",
    "HOEFFDING",
    "HAT",
    "SGT",
    "VTM",
    "BO-TM",
    "BTM",
}
UART_FAULT_COUNTERS = (
    "uart_driver_fault_count",
    "uart_rx_fifo_overflow_count",
    "uart_rx_buffer_full_count",
    "uart_rx_break_count",
    "uart_parity_error_count",
    "uart_frame_error_count",
    "uart_pattern_detect_count",
)
PREPROC_BY_ID = {
    0: "none",
    1: "standardize",
    2: "twine",
}
CPU_MHZ_BY_CHIP = {
    "esp32p4": 360,
    "esp32s3": 240,
    "esp32c6": 160,
    "esp32c3": 160,
    "esp32c2": 120,
}
PSRAM_MODE_BY_CHIP = {
    "esp32p4": "enabled",
    "esp32s3": "opi",
}
MCU_TRANSPORT_ENV = "ESP32_STREAMER_BIN"
MCU_TRANSPORT_BINARY_NAME = "esp32-streamer"
MCU_TRANSPORT_EVENT_SCHEMA_ID = "esp32-streamer.event.v1"
MCU_TRANSPORT_EVENT_SCHEMA_VERSION = 1
FAULT_DRILL_CATALOG: dict[str, dict[str, Any]] = {
    "usb_disconnect": {
        "trigger": "disconnect_usb_uart_during_active_phase",
        "expected_evidence": ["serial_disconnect_detected", "lease_released", "ledger_cell_failed_or_retried"],
        "recovery": "reconnect_port_then_rerun_failed_cell_only",
    },
    "power_cycle_ack_wait": {
        "trigger": "cut_and_restore_dut_power_while_host_waits_for_ack",
        "expected_evidence": ["ack_timeout_count_increments", "device_ready_reacquired", "result_not_certified"],
        "recovery": "power_restore_and_restart_phase_from_checkpoint",
    },
    "serial_busy_console": {
        "trigger": "hold_dashboard_console_serial_lock_before_workload_serial_open",
        "expected_evidence": ["serial_lock_contention_reported", "no_unlocked_serial_open", "clear_user_message"],
        "recovery": "release_console_lock_or_force_release_with_admin_reason",
        "runner": "dashboard_serial_lock_contention",
    },
    "bad_baud": {
        "trigger": "open_runner_serial_with_intentionally_wrong_baud",
        "expected_evidence": ["ready_timeout", "decoder_resync_or_incomplete_counter", "no_false_success"],
        "recovery": "restore_profile_baud_and_retry_preflight",
    },
    "queue_overflow": {
        "trigger": "send_record_window_above_firmware_queue_capacity",
        "expected_evidence": ["queue_full_count_increments", "backpressure_or_error_frame", "bounded_recovery"],
        "recovery": "rerun_with_profile_window_and_confirm_zero_queue_faults",
    },
}
SOFTWARE_FAULT_DRILLS = {"serial_busy_console", "bad_baud", "queue_overflow"}
PHYSICAL_FAULT_DRILLS = {"usb_disconnect", "power_cycle_ack_wait"}
PhaseCallback = Callable[[str, str], None]
OutputCallback = Callable[[str, str], None]
SnapshotCallback = Callable[[dict[str, Any]], None]
TerminalCallback = Callable[[dict[str, Any]], None]
SIDECAR_PAYLOAD_FRAMES_MAGIC = b"PRMPAY1\n"
SIDECAR_PAYLOAD_FRAMES_SCHEMA = "esp32-streamer.payload-frames.v1"
SIDECAR_FRAME_TYPE_RAW_SAMPLE = 0x06
SIDECAR_FRAME_TYPE_BATCH_BITPACK = 0x09
SIDECAR_FRAME_TYPE_BATCH_RAW_F32 = 0x0A
SIDECAR_PROFILE_BATCH_RECORDS = {
    "prm_esp32_p4": {"bitpack": 128, "raw": 128},
    "prm_esp32_s3": {"bitpack": 32, "raw": 128},
    "prm_esp32_c6": {"bitpack": 32, "raw": 32},
    "prm_esp32_c3": {"bitpack": 64, "raw": 16},
    "prm_esp32_c2": {"bitpack": 32, "raw": 16},
}
CERTIFIED_WORKLOAD_IO_FALLBACKS = {
    "prm_esp32_p4": {"bitpack": {"window": 128, "batch_records": 128}, "raw": {"window": 128, "batch_records": 128}},
    "prm_esp32_s3": {"bitpack": {"window": 32, "batch_records": 32}, "raw": {"window": 128, "batch_records": 128}},
    "prm_esp32_c6": {"bitpack": {"window": 32, "batch_records": 32}, "raw": {"window": 32, "batch_records": 32}},
    "prm_esp32_c3": {"bitpack": {"window": 32, "batch_records": 32}, "raw": {"window": 32, "batch_records": 16}},
    "prm_esp32_c2": {"bitpack": {"window": 32, "batch_records": 32}, "raw": {"window": 16, "batch_records": 16}},
}
SIDECAR_DEFAULT_NFEAT = 256
SIDECAR_DATASET_SPLIT_SCHEMA = "esp32-paper-dataset-split-index.v1"
SIDECAR_DATASET_SPLIT_CACHE_DIR = DATA_DIR / "esp32_paper_dataset_indexes"
T95_CRITICAL_BY_DF = {
    1: 12.706204736432095,
    2: 4.302652729911275,
    3: 3.182446305284263,
    4: 2.7764451051977987,
    5: 2.5705818366147395,
    6: 2.4469118511449692,
    7: 2.3646242515927844,
    8: 2.3060041350333704,
    9: 2.2621571627409915,
    10: 2.2281388519649385,
    11: 2.200985160082949,
    12: 2.1788128296634177,
    13: 2.1603686564610127,
    14: 2.1447866879169273,
    15: 2.131449545559323,
    16: 2.1199052992210112,
    17: 2.109815577833181,
    18: 2.10092204024104,
    19: 2.093024054408263,
    20: 2.0859634472658364,
    21: 2.079613844727662,
    22: 2.0738730679040147,
    23: 2.0686576104190406,
    24: 2.0638985616280205,
    25: 2.059538552753294,
    26: 2.055529438642871,
    27: 2.0518305164802833,
    28: 2.048407141795244,
    29: 2.045229642132703,
    30: 2.0422724563012373,
}
FRAME_ACCOUNTING_CATEGORIES = {
    "data": {
        "checked": True,
        "count_keys": ("data_frame_count", "data_frames", "record_frame_count", "record_frames", "sample_frame_count", "sample_frames", "batch_frame_count", "batch_frames"),
        "byte_keys": ("data_wire_bytes", "sample_wire_bytes", "record_wire_bytes"),
        "payload_keys": ("data_payload_bytes", "sample_payload_bytes", "record_payload_bytes"),
    },
    "command": {
        "checked": True,
        "count_keys": ("command_frame_count", "command_frames", "cmd_count", "cmd_frames"),
        "byte_keys": ("command_wire_bytes", "cmd_wire_bytes"),
        "payload_keys": ("command_payload_bytes", "cmd_payload_bytes"),
    },
    "sync": {
        "checked": True,
        "count_keys": ("sync_frame_count", "sync_frames", "sync_count", "sync_request_count"),
        "byte_keys": ("sync_wire_bytes",),
        "payload_keys": ("sync_payload_bytes",),
    },
    "ack": {
        "checked": False,
        "count_keys": ("ack_frame_count", "ack_frames", "ack_count"),
        "byte_keys": ("ack_wire_bytes",),
        "payload_keys": ("ack_payload_bytes",),
    },
    "done": {
        "checked": False,
        "count_keys": ("done_frame_count", "done_frames", "done_count"),
        "byte_keys": ("done_wire_bytes",),
        "payload_keys": ("done_payload_bytes",),
    },
    "stats": {
        "checked": False,
        "count_keys": ("stats_frame_count", "stat_frame_count", "protocol_stats_frame_count", "stats_frames", "stat_frames"),
        "byte_keys": ("stats_wire_bytes", "stat_wire_bytes", "protocol_stats_wire_bytes"),
        "payload_keys": ("stats_payload_bytes", "stat_payload_bytes", "protocol_stats_payload_bytes"),
    },
    "telemetry": {
        "checked": False,
        "count_keys": ("telemetry_frame_count", "telemetry_frames", "metric_frame_count", "metric_frames", "memprof_frame_count", "memprof_frames", "log_frame_count", "log_frames", "ready_frame_count", "ready_frames"),
        "byte_keys": ("telemetry_wire_bytes", "metric_wire_bytes", "memprof_wire_bytes", "log_wire_bytes", "ready_wire_bytes"),
        "payload_keys": ("telemetry_payload_bytes", "metric_payload_bytes", "memprof_payload_bytes", "log_payload_bytes", "ready_payload_bytes"),
    },
    "retries": {
        "checked": True,
        "count_keys": ("retry_frame_count", "retry_frames", "retransmit_frame_count", "retransmit_frames"),
        "byte_keys": ("retry_wire_bytes", "retransmit_wire_bytes"),
        "payload_keys": ("retry_payload_bytes", "retransmit_payload_bytes"),
    },
    "invalid": {
        "checked": True,
        "count_keys": ("invalid_frame_count", "invalid_frames"),
        "byte_keys": ("invalid_wire_bytes",),
        "payload_keys": ("invalid_payload_bytes",),
    },
}
TRANSPORT_EFFICIENCY_THRESHOLDS = {
    "min_uart_utilization": 0.70,
    "max_payload_bps_gap_ratio": 0.35,
    "max_serial_fault_count": 0.0,
    "max_backoff_timeout_count": 0.0,
    "max_decoder_resync_bytes": 0.0,
    "max_decoder_overflow_count": 0.0,
    "required_sync_done_matched_min": 1.0,
}
SERIAL_ADAPTER_BENCHMARK_DIMENSIONS = (
    "rx_buffer_size_bytes",
    "tx_buffer_size_bytes",
    "read_timeout_ms",
    "write_timeout_ms",
    "drain_policy",
)
SERIAL_ADAPTER_BENCHMARK_METRICS = (
    "effective_uart_bps",
    "uart_utilization",
    "host_write_latency_ms",
    "host_read_latency_ms",
    "ack_latency_ms",
    "done_latency_ms",
    "drain_latency_ms",
)
SERIAL_ADAPTER_BENCHMARK_SWEEP = (
    {
        "rx_buffer_size_bytes": 4096,
        "tx_buffer_size_bytes": 4096,
        "read_timeout_ms": 10,
        "write_timeout_ms": 1000,
        "drain_policy": "none",
    },
    {
        "rx_buffer_size_bytes": 65536,
        "tx_buffer_size_bytes": 65536,
        "read_timeout_ms": 5,
        "write_timeout_ms": 1000,
        "drain_policy": "none",
    },
    {
        "rx_buffer_size_bytes": 65536,
        "tx_buffer_size_bytes": 65536,
        "read_timeout_ms": 5,
        "write_timeout_ms": 1000,
        "drain_policy": "tcdrain_after_batch",
    },
    {
        "rx_buffer_size_bytes": 65536,
        "tx_buffer_size_bytes": 65536,
        "read_timeout_ms": 5,
        "write_timeout_ms": 1000,
        "drain_policy": "tcdrain_after_phase",
    },
)
SERIAL_ADAPTER_BENCHMARK_FAULTS = (
    "ack_timeout_count",
    "checksum_failure_count",
    "decoder_resync_bytes",
    "dropped_byte_count",
    "incomplete_frame_count",
    "bad_length_frame_count",
    "stale_ack_count",
    "stale_done_count",
    "sync_timeout_count",
    "write_timeout_count",
)
ALL_DEVICE_SELECTORS = {"", "all", "*", "all-supported", "supported"}
TRANSPORT_FAULT_COUNTERS = {
    "checksum_failures": ("checksum_failure_count", "checksum_failures", "rejected_checksum", "frames_rejected_checksum"),
    "decoder_resync_bytes": ("decoder_resync_bytes", "resync_bytes"),
    "retry_events": (
        "retry_frame_count",
        "retry_frames",
        "ack_timeout_count",
        "backoff_count",
        "sync_timeout_count",
        "sync_incomplete_retries",
        "write_timeout_count",
    ),
    "stale_frames": ("stale_frame_count", "stale_frames", "stale_ack_count", "stale_done_count", "sync_done_unmatched"),
    "dropped_bytes": ("dropped_byte_count", "dropped_bytes", "decoder_dropped_bytes"),
    "incomplete_frames": ("incomplete_frame_count", "incomplete_frames", "incomplete_count"),
    "bad_length_frames": ("bad_length_frame_count", "bad_length_frames", "rejected_size", "overflow_count", "decoder_overflow_count"),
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
PAIRING_IDENTITY_FIELDS = (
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

def intentionally_wrong_baud(expected_baud: int) -> int:
    for candidate in (115200, 2000000, 921600, 1000000, 460800, 74880, 9600):
        if candidate != expected_baud:
            return candidate
    return 9600 if expected_baud != 9600 else 115200

def firmware_queue_capacity_for_drill(cfg: dict[str, Any]) -> int:
    for key in ("queue_capacity", "record_queue_capacity", "firmware_queue_capacity"):
        try:
            value = int(cfg.get(key) or 0)
        except (TypeError, ValueError):
            value = 0
        if value > 0:
            return min(value, 65534)
    return 16

def _execution_cell(
    *,
    device: str,
    phase: str,
    dataset: str | None = None,
    transport: str | None = None,
    models: list[str] | None = None,
    runs: int | None = None,
    run_index_start: int | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    parts = [device, phase]
    if dataset:
        parts.append(dataset)
    if transport:
        parts.append(transport)
    return {
        "id": ":".join(parts),
        "device": device,
        "phase": phase,
        "dataset": dataset,
        "transport": transport,
        "models": list(models or []),
        "runs": runs,
        "run_index_start": run_index_start,
        "dry_run": bool(dry_run),
        "status": "pending",
        "attempts": 0,
        "started_at": None,
        "finished_at": None,
        "duration_s": None,
        "error": None,
        "tag_prefix": None,
        "log_file": None,
        "result_files": [],
        "artifact_proof": None,
        "repetition_summary": None,
    }

def physical_fault_drill_paths(run_dir: Path | None, device: str, drill: str) -> dict[str, Path | None]:
    if run_dir is None:
        return {"procedure": None, "operator_evidence": None}
    root = run_dir / "fault_drills"
    return {
        "procedure": root / f"{device}.{drill}.procedure.json",
        "operator_evidence": root / f"{device}.{drill}.operator-evidence.json",
    }

def physical_fault_drill_record_command(run_dir: str | Path, device: str, drill: str) -> str:
    return shlex.join(
        [
            "./scripts/record-fault-drill-evidence.py",
            "--run-dir",
            str(run_dir),
            "--device",
            str(device),
            "--drill",
            str(drill),
            "--operator",
            "<human-operator-id>",
            "--all-expected",
        ]
    )

def physical_fault_drill_actuator_record_command(run_dir: str | Path, device: str, drill: str) -> str:
    return shlex.join(
        [
            "./scripts/record-fault-drill-evidence.py",
            "--run-dir",
            str(run_dir),
            "--device",
            str(device),
            "--drill",
            str(drill),
            "--actuator-id",
            "<bench-actuator-id>",
            "--all-expected",
        ]
    )

def queue_saturation_evidence_path(run_dir: Path | None, device: str) -> Path | None:
    if run_dir is None:
        return None
    return run_dir / "fault_drills" / f"{device}.queue_overflow.saturation-evidence.json"

def queue_saturation_attempt_path(run_dir: Path | None, device: str) -> Path | None:
    if run_dir is None:
        return None
    return run_dir / "fault_drills" / f"{device}.queue_overflow.runner-attempt.json"

def validate_queue_saturation_evidence(evidence: dict[str, Any] | None, *, device: str) -> list[str]:
    if evidence is None:
        return ["queue_saturation_evidence_missing"]
    errors: list[str] = []
    if evidence.get("schema") != "esp32-paper-queue-saturation-evidence.v1":
        errors.append("queue_saturation_evidence_schema_mismatch")
    if evidence.get("device") != device:
        errors.append("queue_saturation_evidence_device_mismatch")
    if evidence.get("drill") != "queue_overflow":
        errors.append("queue_saturation_evidence_drill_mismatch")
    if evidence.get("performed") is not True:
        errors.append("queue_saturation_evidence_not_performed")
    if evidence.get("backpressure_or_error_frame") is not True:
        errors.append("queue_saturation_backpressure_or_error_frame_missing")
    if evidence.get("recovery_complete") is not True:
        errors.append("queue_saturation_recovery_incomplete")
    delta = evidence.get("queue_full_count_delta")
    if not isinstance(delta, (int, float)) or delta <= 0:
        errors.append("queue_saturation_queue_full_count_delta_not_positive")
    post_recovery_faults = evidence.get("post_recovery_queue_full_count")
    if post_recovery_faults not in (0, 0.0):
        errors.append("queue_saturation_post_recovery_queue_full_count_nonzero")
    source = evidence.get("source") if isinstance(evidence.get("source"), dict) else {}
    for name in ("stress_result", "recovery_result"):
        artifact = source.get(name) if isinstance(source.get(name), dict) else {}
        if not artifact:
            errors.append(f"queue_saturation_{name}_artifact_missing")
            continue
        if not isinstance(artifact.get("path"), str) or not artifact.get("path"):
            errors.append(f"queue_saturation_{name}_artifact_path_missing")
        sha = artifact.get("sha256")
        if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha):
            errors.append(f"queue_saturation_{name}_artifact_sha256_invalid")
        size = artifact.get("size_bytes")
        if not isinstance(size, int) or size <= 0:
            errors.append(f"queue_saturation_{name}_artifact_size_invalid")
    return errors

def validate_physical_fault_drill_operator_evidence(
    evidence: dict[str, Any] | None,
    *,
    device: str,
    drill: str,
    procedure_artifact: dict[str, Any] | None = None,
) -> list[str]:
    if evidence is None:
        return ["physical_fault_drill_operator_evidence_missing"]
    errors: list[str] = []
    if evidence.get("schema") != "esp32-paper-physical-fault-drill-operator-evidence.v1":
        errors.append("operator_evidence_schema_mismatch")
    if evidence.get("device") != device:
        errors.append("operator_evidence_device_mismatch")
    if evidence.get("drill") != drill:
        errors.append("operator_evidence_drill_mismatch")
    if evidence.get("performed") is not True:
        errors.append("operator_evidence_not_performed")
    if evidence.get("recovery_complete") is not True:
        errors.append("operator_evidence_recovery_incomplete")
    created_at = evidence.get("created_at")
    if not isinstance(created_at, str) or not created_at.strip():
        errors.append("operator_evidence_created_at_missing")
    else:
        try:
            datetime.fromisoformat(created_at.replace("Z", "+00:00"))
        except ValueError:
            errors.append("operator_evidence_created_at_invalid")
    observed = {str(item) for item in evidence.get("observed_events", []) if item}
    expected = set(FAULT_DRILL_CATALOG.get(drill, {}).get("expected_evidence") or [])
    recorded_expected = {str(item) for item in evidence.get("expected_events", []) if item}
    if recorded_expected != expected:
        errors.append("operator_evidence_expected_events_mismatch")
    missing = sorted(expected - observed)
    if missing:
        errors.append("operator_evidence_missing_observed_events:" + ",".join(missing))
    operator = evidence.get("operator")
    actuator_id = evidence.get("actuator_id")
    operator_valid = isinstance(operator, str) and operator.strip() and not operator.strip().startswith("<")
    actuator_valid = isinstance(actuator_id, str) and actuator_id.strip() and not actuator_id.strip().startswith("<")
    if not operator_valid and not actuator_valid:
        errors.append("operator_or_actuator_id_missing_or_placeholder")
    if operator_valid and actuator_valid:
        errors.append("operator_and_actuator_id_both_set")
    source = evidence.get("source") if isinstance(evidence.get("source"), dict) else {}
    if not isinstance(source.get("tool"), str) or not source.get("tool"):
        errors.append("operator_evidence_source_tool_missing")
    observed_artifact = source.get("procedure_artifact") if isinstance(source.get("procedure_artifact"), dict) else {}
    if not observed_artifact:
        errors.append("operator_evidence_procedure_artifact_missing")
    else:
        if observed_artifact.get("exists") is not True:
            errors.append("operator_evidence_procedure_artifact_not_existing")
        if not isinstance(observed_artifact.get("path"), str) or not observed_artifact.get("path"):
            errors.append("operator_evidence_procedure_artifact_path_missing")
        sha = observed_artifact.get("sha256")
        if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha):
            errors.append("operator_evidence_procedure_artifact_sha256_invalid")
    if procedure_artifact:
        expected_sha = procedure_artifact.get("sha256")
        expected_path = procedure_artifact.get("path")
        if expected_sha and observed_artifact.get("sha256") != expected_sha:
            errors.append("operator_evidence_procedure_artifact_sha256_mismatch")
        if expected_path and observed_artifact.get("path") != expected_path:
            errors.append("operator_evidence_procedure_artifact_path_mismatch")
    return errors

def _ledger_cell(report: dict[str, Any], cell_id: str) -> dict[str, Any] | None:
    ledger = report.get("execution_ledger")
    if not isinstance(ledger, dict):
        return None
    for cell in ledger.get("cells", []):
        if isinstance(cell, dict) and cell.get("id") == cell_id:
            return cell
    return None

def execution_cell_completed(report: dict[str, Any], cell_id: str) -> bool:
    cell = _ledger_cell(report, cell_id)
    repetition = cell.get("repetition_summary") if isinstance(cell, dict) else None
    retry_needed = isinstance(repetition, dict) and repetition.get("retry_needed") is True
    return bool(cell and cell.get("status") == "ok" and cell.get("resume_reused") is True and not retry_needed)

def contiguous_ranges(indices: list[int]) -> list[dict[str, int]]:
    cleaned = sorted({int(index) for index in indices if isinstance(index, int) and index > 0})
    if not cleaned:
        return []
    ranges: list[dict[str, int]] = []
    start = prev = cleaned[0]
    for index in cleaned[1:]:
        if index == prev + 1:
            prev = index
            continue
        ranges.append({"run_index_start": start, "runs": prev - start + 1})
        start = prev = index
    ranges.append({"run_index_start": start, "runs": prev - start + 1})
    return ranges

def cell_retry_ranges(cell: dict[str, Any] | None) -> list[dict[str, int]]:
    if not isinstance(cell, dict):
        return []
    summary = cell.get("repetition_summary")
    if not isinstance(summary, dict) or summary.get("retry_needed") is not True:
        return []
    missing = summary.get("missing_run_indices")
    return contiguous_ranges(missing if isinstance(missing, list) else [])

def append_execution_cell_retry_attempt(
    report: dict[str, Any],
    cell_id: str,
    attempt: dict[str, Any],
) -> None:
    cell = _ledger_cell(report, cell_id)
    if cell is None:
        return
    retry_attempt = {
        "attempt": attempt.get("attempt"),
        "status": attempt.get("status"),
        "tag_prefix": attempt.get("tag_prefix"),
        "runs": attempt.get("runs"),
        "run_index_start": attempt.get("run_index_start"),
        "result_discovery": attempt.get("result_discovery"),
        "result_files": list(attempt.get("result_files") or []),
        "metrics_count": len(attempt.get("metrics") or []),
        "error": attempt.get("error"),
        "reset_before_attempt": attempt.get("reset_before_attempt"),
        "retry_for_cell": attempt.get("retry_for_cell"),
    }
    cell.setdefault("retry_attempts", []).append(
        {key: value for key, value in retry_attempt.items() if value is not None}
    )
    summary = cell.get("repetition_summary")
    if isinstance(summary, dict):
        confidence = summary.get("statistical_confidence")
        if isinstance(confidence, dict):
            confidence["retry_attempts_used"] = len(cell.get("retry_attempts") or [])
            confidence["confidence_met"] = summary.get("status") == "ok"

def sync_repetition_confidence_attempts(report: dict[str, Any], cell_id: str) -> None:
    cell = _ledger_cell(report, cell_id)
    if not isinstance(cell, dict):
        return
    summary = cell.get("repetition_summary")
    if not isinstance(summary, dict):
        return
    confidence = summary.get("statistical_confidence")
    if not isinstance(confidence, dict):
        return
    confidence["retry_attempts_used"] = len(cell.get("retry_attempts") or [])
    confidence["confidence_met"] = summary.get("status") == "ok"
    confidence["retry_exhausted"] = (
        summary.get("retry_needed") is True
        and confidence["retry_attempts_used"] >= int(confidence.get("max_retry_attempts") or 0)
    )

def set_execution_cell_exhaustion_blockers(
    report: dict[str, Any],
    cell_id: str,
    blockers: list[dict[str, Any]],
) -> None:
    cell = _ledger_cell(report, cell_id)
    if cell is not None:
        cell["exhaustion_blockers"] = blockers

def artifact_proof_from_build_decision(decision: dict[str, Any], *, source: str, reason: str | None = None) -> dict[str, Any]:
    return {
        "status": "ok" if decision.get("flash_ready") else "partial",
        "source": source,
        "input_sha256": decision.get("input_sha256"),
        "firmware_source_sha256": (decision.get("firmware_source") or {}).get("sha256")
        if isinstance(decision.get("firmware_source"), dict)
        else None,
        "artifact_freshness_status": decision.get("artifact_freshness_status"),
        "flash_ready": bool(decision.get("flash_ready")),
        "build_skipped": bool(decision.get("build_skipped")),
        "artifact_count": decision.get("artifact_count"),
        "reason": reason or decision.get("reason"),
    }

def attach_flash_attestation(proof: dict[str, Any], attestation: dict[str, Any]) -> dict[str, Any]:
    enriched = dict(proof)
    enriched["board_attestation"] = attestation
    enriched["board_attestation_status"] = attestation.get("status")
    if attestation.get("status") != "ok":
        enriched["status"] = "partial" if enriched.get("status") == "ok" else enriched.get("status", "partial")
    return enriched

def attach_flash_execution_metadata(proof: dict[str, Any], flash_record: dict[str, Any]) -> dict[str, Any]:
    enriched = dict(proof)
    for key in ("flash_command", "esptool_version", "serial_lease_id", "reset_timing"):
        value = flash_record.get(key)
        if value is not None:
            enriched[key] = value
    attestation = flash_record.get("board_attestation")
    readback = attestation.get("readback") if isinstance(attestation, dict) else None
    if isinstance(readback, dict):
        for source_key, proof_key in (
            ("serial_lease_id", "readback_serial_lease_id"),
            ("reset_timing", "readback_reset_timing"),
            ("esptool_version", "readback_esptool_version"),
        ):
            value = readback.get(source_key)
            if value is not None:
                enriched[proof_key] = value
    return enriched

def set_cell_artifact_proof(report: dict[str, Any], cell_id: str, proof: dict[str, Any]) -> None:
    cell = _ledger_cell(report, cell_id)
    if cell is not None:
        cell["artifact_proof"] = proof

def previous_flash_attestation_matches(proof: dict[str, Any], decision: dict[str, Any]) -> bool:
    attestation = proof.get("board_attestation")
    if not isinstance(attestation, dict):
        return False
    firmware_source = decision.get("firmware_source") if isinstance(decision.get("firmware_source"), dict) else {}
    return bool(
        attestation.get("status") == "ok"
        and attestation.get("input_sha256") == decision.get("input_sha256")
        and attestation.get("firmware_source_sha256") == firmware_source.get("sha256")
    )

def previous_artifact_proof_matches(
    report: dict[str, Any],
    cell_id: str,
    decision: dict[str, Any],
    *,
    require_flash_attestation: bool = False,
) -> bool:
    cell = _ledger_cell(report, cell_id)
    if not isinstance(cell, dict):
        return False
    proof = cell.get("previous_artifact_proof")
    if not isinstance(proof, dict):
        return False
    firmware_source = decision.get("firmware_source") if isinstance(decision.get("firmware_source"), dict) else {}
    base_match = bool(
        cell.get("previous_status") == "ok"
        and proof.get("status") == "ok"
        and decision.get("flash_ready")
        and proof.get("input_sha256") == decision.get("input_sha256")
        and proof.get("firmware_source_sha256") == firmware_source.get("sha256")
    )
    if not base_match:
        return False
    if require_flash_attestation:
        return previous_flash_attestation_matches(proof, decision)
    return True

def resumed_cell_record(
    report: dict[str, Any],
    cell_id: str,
    *,
    device: str,
    dataset: str | None,
    transport: str | None,
    models: list[str],
    runs: int,
    seed: int,
    dry_run: bool,
) -> dict[str, Any]:
    cell = _ledger_cell(report, cell_id) or {}
    tag_prefix = cell.get("tag_prefix")
    result_files = cell.get("result_files") if isinstance(cell.get("result_files"), list) else []
    metrics: list[dict[str, Any]] = []
    discovery = "execution_ledger_resume"
    if tag_prefix and not dry_run:
        bundle = _pw.result_metrics_for_phase(set(), dry_run, str(tag_prefix))
        result_files = bundle["result_files"] or result_files
        metrics = bundle["metrics"]
        discovery = bundle["discovery"] or discovery
    return {
        "status": "skipped_resume",
        "resume_reused": True,
        "device": device,
        "dataset": dataset,
        "transport": transport,
        "models": list(models),
        "runs": runs,
        "seed": seed,
        "tag_prefix": tag_prefix,
        "result_discovery": discovery,
        "result_files": result_files,
        "metrics": metrics,
        "log_file": cell.get("log_file"),
        "repetition_summary": cell.get("repetition_summary"),
    }

class WorkloadError(RuntimeError):
    def __init__(self, record: dict[str, Any]):
        super().__init__(f"workload command failed: {' '.join(record.get('command', []))}")
        self.record = record

class WorkloadRunError(RuntimeError):
    def __init__(self, report: dict[str, Any]):
        super().__init__("project workload failed")
        self.report = report

def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")

def rel(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(PROJECT_ROOT))
    except ValueError:
        return str(path)

def load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))

def git_read(cwd: Path, args: list[str], fallback: str = "unknown") -> str:
    try:
        cp = subprocess.run(["git"] + args, cwd=str(cwd), capture_output=True, text=True, check=False)
    except Exception:
        return fallback
    if cp.returncode != 0:
        return fallback
    return cp.stdout.strip() or fallback

def sha256_file(path: Path) -> str | None:
    if not path.exists() or not path.is_file():
        return None
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()

def artifact_record(path: Path) -> dict[str, Any]:
    exists = path.exists()
    return {
        "path": rel(path),
        "exists": exists,
        "size_bytes": path.stat().st_size if exists and path.is_file() else None,
        "sha256": sha256_file(path) if exists and path.is_file() else None,
    }

def artifact_record_for_reference(reference: Any) -> dict[str, Any]:
    if not isinstance(reference, str) or not reference:
        return {"path": None, "exists": False, "size_bytes": None, "sha256": None}
    path = Path(reference)
    if not path.is_absolute():
        candidates = [PROJECT_ROOT / path, DATA_DIR / path]
        path = next((candidate for candidate in candidates if candidate.exists()), candidates[0])
    return artifact_record(path)

def stable_json_sha256(value: Any) -> str:
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(data).hexdigest()

def bench_execution_plan_sha256(plan: dict[str, Any]) -> str:
    return stable_json_sha256({key: value for key, value in plan.items() if key != "plan_sha256"})

def frontend_runtime_tooling_gap() -> list[dict[str, Any]]:
    node_path = shutil.which("node")
    npm_path = shutil.which("npm")
    if node_path and npm_path:
        return []
    return [
        {
            "name": "frontend_runtime_tooling",
            "status": "skipped",
            "required": False,
            "node": node_path,
            "npm": npm_path,
            "command": "npm test -- --runInBand frontend-runtime",
            "detail": "Node/npm not installed; frontend runtime rendering tests remain unavailable and are not publication-certifying.",
        }
    ]

def firmware_source_fingerprint(project_dir: Path = PROJECT) -> dict[str, Any]:
    roots = [
        "platformio.ini",
        "sdkconfig.defaults",
        "partitions.csv",
        "partition_n16r8.csv",
        "include",
        "lib",
        "src",
    ]
    files: list[dict[str, Any]] = []
    for root_name in roots:
        root = project_dir / root_name
        if root.is_file():
            candidates = [root]
        elif root.is_dir():
            candidates = [path for path in root.rglob("*") if path.is_file()]
        else:
            candidates = []
        for path in sorted(candidates, key=lambda item: str(item.relative_to(project_dir))):
            rel_path = str(path.relative_to(project_dir))
            files.append(
                {
                    "path": rel_path,
                    "size_bytes": path.stat().st_size,
                    "sha256": sha256_file(path),
                }
            )
    return {
        "algorithm": "esp32-paper-firmware-source-tree-v1",
        "root": rel(project_dir),
        "file_count": len(files),
        "sha256": stable_json_sha256(files),
        "files": files,
    }

def firmware_source_summary(fingerprint: dict[str, Any]) -> dict[str, Any]:
    return {
        "algorithm": fingerprint.get("algorithm"),
        "root": fingerprint.get("root"),
        "file_count": fingerprint.get("file_count"),
        "sha256": fingerprint.get("sha256"),
    }

def mcu_transport_candidates() -> list[Path]:
    candidates: list[Path] = []
    env_bin = os.environ.get(MCU_TRANSPORT_ENV)
    if env_bin:
        candidates.append(Path(env_bin).expanduser())
    for path in [
        PROJECT_ROOT / "vendor" / "esp32-streamer" / MCU_TRANSPORT_BINARY_NAME,
        PROJECT_ROOT / "mcu_transport" / "target" / "release" / MCU_TRANSPORT_BINARY_NAME,
        PROJECT_ROOT / "mcu-transport" / "target" / "release" / MCU_TRANSPORT_BINARY_NAME,
        PROJECT_ROOT / "tools" / "esp32-streamer" / "target" / "release" / MCU_TRANSPORT_BINARY_NAME,
        _pw.PROJECT / "tools" / "esp32-streamer" / "target" / "release" / MCU_TRANSPORT_BINARY_NAME,
        _pw.PROJECT / "mcu_transport" / "target" / "release" / MCU_TRANSPORT_BINARY_NAME,
        _pw.PROJECT / "mcu-transport" / "target" / "release" / MCU_TRANSPORT_BINARY_NAME,
    ]:
        candidates.append(path)
    resolved = shutil.which(MCU_TRANSPORT_BINARY_NAME)
    if resolved:
        candidates.append(Path(resolved))
    unique: list[Path] = []
    seen: set[str] = set()
    for candidate in candidates:
        key = str(candidate)
        if key not in seen:
            unique.append(candidate)
            seen.add(key)
    return unique

def resolve_mcu_transport_binary() -> Path | None:
    for candidate in mcu_transport_candidates():
        try:
            path = candidate.resolve()
        except OSError:
            path = candidate
        if path.exists() and os.access(path, os.X_OK):
            return path
    return None

def command_result(cmd: list[str], *, cwd: Path | None = None, timeout_s: float = 2.0) -> dict[str, Any]:
    try:
        cp = subprocess.run(
            cmd,
            cwd=str(cwd) if cwd else None,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except Exception as exc:
        return {"returncode": None, "stdout": "", "stderr": "", "error": str(exc)}
    return {
        "returncode": cp.returncode,
        "stdout": cp.stdout or "",
        "stderr": cp.stderr or "",
    }

def command_output(cmd: list[str], *, cwd: Path | None = None, timeout_s: float = 2.0) -> str | None:
    result = command_result(cmd, cwd=cwd, timeout_s=timeout_s)
    if result.get("error"):
        return None
    text = (str(result.get("stdout") or "") or str(result.get("stderr") or "")).strip()
    return text or None

def command_combined_output(result: dict[str, Any]) -> str | None:
    text = (str(result.get("stdout") or "") + "\n" + str(result.get("stderr") or "")).strip()
    return text or None

def parse_json_lines(text: str | None) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    if not text:
        return events
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict):
            events.append(event)
    return events

def parse_json_lines_with_errors(text: str | None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    events: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    if not text:
        return events, errors
    for line_no, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as exc:
            errors.append({"line": line_no, "error": str(exc)})
            continue
        if not isinstance(event, dict):
            errors.append({"line": line_no, "error": "json_line_is_not_object"})
            continue
        events.append(event)
    return events, errors

def mcu_transport_preflight_summary(output: str | None, *, returncode: int | None = 0) -> dict[str, Any]:
    events, parse_errors = parse_json_lines_with_errors(output)
    errors = [f"invalid_json_line_{item['line']}: {item['error']}" for item in parse_errors]
    if returncode not in (0, None):
        errors.append(f"preflight_exit_code_{returncode}")
    for idx, event in enumerate(events):
        if event.get("schema_id") != MCU_TRANSPORT_EVENT_SCHEMA_ID:
            errors.append(f"event_{idx}_schema_id_invalid")
        if event.get("schema_version") != MCU_TRANSPORT_EVENT_SCHEMA_VERSION:
            errors.append(f"event_{idx}_schema_version_invalid")
    ready_events = [event for event in events if event.get("type") == "ready"]
    telemetry_events = [event for event in events if event.get("type") == "telemetry"]
    if len(ready_events) != 1:
        errors.append(f"ready_event_count_{len(ready_events)}")
    if not telemetry_events:
        errors.append("telemetry_event_missing")
    ready = ready_events[0] if len(ready_events) == 1 else None
    telemetry = telemetry_events[0] if telemetry_events else None
    if ready:
        for field in ("rust_available", "native_serial_backend", "phase_delegation_enabled"):
            if not isinstance(ready.get(field), bool):
                errors.append(f"ready_{field}_missing_or_not_bool")
    schema_ids = sorted({str(event.get("schema_id")) for event in events if event.get("schema_id")})
    phase_enabled = bool(not errors and ready and ready.get("phase_delegation_enabled") is True)
    native_serial = bool(not errors and ready and ready.get("native_serial_backend") is True)
    rust_available = bool(not errors and ready and ready.get("rust_available") is True)
    status = "unparseable" if errors else "ready_for_delegation" if phase_enabled else "preflight_only"
    return {
        "status": status,
        "schema_ids": schema_ids,
        "event_count": len(events),
        "error_count": len(errors),
        "errors": errors,
        "invalid_json_line_count": len(parse_errors),
        "ready_event_count": len(ready_events),
        "telemetry_event_count": len(telemetry_events),
        "returncode": returncode,
        "ready": ready,
        "telemetry": telemetry,
        "rust_available": rust_available,
        "native_serial_backend": native_serial,
        "phase_delegation_enabled": phase_enabled,
    }

def mcu_transport_serial_open_summary(output: str | None, *, returncode: int | None = 0) -> dict[str, Any]:
    events, parse_errors = parse_json_lines_with_errors(output)
    errors = [f"invalid_json_line_{item['line']}: {item['error']}" for item in parse_errors]
    if returncode not in (0, None):
        errors.append(f"serial_open_exit_code_{returncode}")
    for idx, event in enumerate(events):
        if event.get("schema_id") != MCU_TRANSPORT_EVENT_SCHEMA_ID:
            errors.append(f"event_{idx}_schema_id_invalid")
        if event.get("schema_version") != MCU_TRANSPORT_EVENT_SCHEMA_VERSION:
            errors.append(f"event_{idx}_schema_version_invalid")
    serial_events = [event for event in events if event.get("type") == "serial_open"]
    if len(serial_events) != 1:
        errors.append(f"serial_open_event_count_{len(serial_events)}")
    serial_open = serial_events[0] if len(serial_events) == 1 else None
    lock = serial_open.get("serial_lock") if isinstance(serial_open, dict) else None
    if serial_open and serial_open.get("status") != "ok":
        errors.append("serial_open_status_not_ok")
    if serial_open and not serial_open.get("port"):
        errors.append("serial_open_port_missing")
    if serial_open and not isinstance(serial_open.get("baud"), int):
        errors.append("serial_open_baud_missing_or_not_int")
    if serial_open and not isinstance(lock, dict):
        errors.append("serial_open_lock_missing")
    elif isinstance(lock, dict):
        if lock.get("schema_id") != "serial-port-lock.v1":
            errors.append("serial_open_lock_schema_invalid")
        if lock.get("acquired") is not True:
            errors.append("serial_open_lock_not_acquired")
        if lock.get("released") is not True:
            errors.append("serial_open_lock_not_released")
    status = "ok" if not errors else "failed"
    return {
        "schema": "esp32-paper-sidecar-serial-open-check.v1",
        "status": status,
        "event_count": len(events),
        "serial_open_event_count": len(serial_events),
        "invalid_json_line_count": len(parse_errors),
        "returncode": returncode,
        "errors": errors,
        "serial_open": serial_open,
        "serial_lock": lock if isinstance(lock, dict) else None,
    }

def mcu_transport_ready_check_summary(output: str | None, *, returncode: int | None = 0) -> dict[str, Any]:
    events, parse_errors = parse_json_lines_with_errors(output)
    errors = [f"invalid_json_line_{item['line']}: {item['error']}" for item in parse_errors]
    if returncode not in (0, None):
        errors.append(f"ready_check_exit_code_{returncode}")
    for idx, event in enumerate(events):
        if event.get("schema_id") != MCU_TRANSPORT_EVENT_SCHEMA_ID:
            errors.append(f"event_{idx}_schema_id_invalid")
        if event.get("schema_version") != MCU_TRANSPORT_EVENT_SCHEMA_VERSION:
            errors.append(f"event_{idx}_schema_version_invalid")
    ready_events = [event for event in events if event.get("type") == "ready_check"]
    if len(ready_events) != 1:
        errors.append(f"ready_check_event_count_{len(ready_events)}")
    ready_check = ready_events[0] if len(ready_events) == 1 else None
    lock = ready_check.get("serial_lock") if isinstance(ready_check, dict) else None
    telemetry = ready_check.get("telemetry") if isinstance(ready_check, dict) else None
    if ready_check and ready_check.get("status") != "ok":
        errors.append("ready_check_status_not_ok")
    if ready_check and not ready_check.get("port"):
        errors.append("ready_check_port_missing")
    if ready_check and not isinstance(ready_check.get("baud"), int):
        errors.append("ready_check_baud_missing_or_not_int")
    if ready_check and not isinstance(lock, dict):
        errors.append("ready_check_lock_missing")
    elif isinstance(lock, dict):
        if lock.get("schema_id") != "serial-port-lock.v1":
            errors.append("ready_check_lock_schema_invalid")
        if lock.get("acquired") is not True:
            errors.append("ready_check_lock_not_acquired")
        if lock.get("released") is not True:
            errors.append("ready_check_lock_not_released")
    status = "ok" if not errors else "failed"
    return {
        "schema": "esp32-paper-sidecar-ready-check.v1",
        "status": status,
        "event_count": len(events),
        "ready_check_event_count": len(ready_events),
        "invalid_json_line_count": len(parse_errors),
        "returncode": returncode,
        "errors": errors,
        "ready_check": ready_check,
        "serial_lock": lock if isinstance(lock, dict) else None,
        "telemetry": telemetry if isinstance(telemetry, dict) else None,
    }

def mcu_transport_phase_summary(output: str | None, *, returncode: int | None = 0) -> dict[str, Any]:
    events, parse_errors = parse_json_lines_with_errors(output)
    errors = [f"invalid_json_line_{item['line']}: {item['error']}" for item in parse_errors]
    if returncode not in (0, None):
        errors.append(f"phase_exit_code_{returncode}")
    for idx, event in enumerate(events):
        if event.get("schema_id") != MCU_TRANSPORT_EVENT_SCHEMA_ID:
            errors.append(f"event_{idx}_schema_id_invalid")
        if event.get("schema_version") != MCU_TRANSPORT_EVENT_SCHEMA_VERSION:
            errors.append(f"event_{idx}_schema_version_invalid")
    start_events = [event for event in events if event.get("type") == "phase_start"]
    done_events = [event for event in events if event.get("type") == "phase_done"]
    error_events = [event for event in events if event.get("type") == "phase_error"]
    telemetry_events = [event for event in events if event.get("type") == "telemetry"]
    if len(start_events) != 1:
        errors.append(f"phase_start_event_count_{len(start_events)}")
    if len(done_events) > 1:
        errors.append(f"phase_done_event_count_{len(done_events)}")
    if not done_events and not error_events:
        errors.append("phase_terminal_event_missing")
    for event in start_events + done_events:
        if event.get("contract") != "esp32-streamer.phase-jsonl.v1":
            errors.append(f"{event.get('type')}_contract_invalid")
    telemetry = telemetry_events[-1] if telemetry_events else None
    fault_counters = {
        "ack_timeout_count": telemetry.get("ack_timeout_count") if isinstance(telemetry, dict) else None,
        "backoff_count": telemetry.get("backoff_count") if isinstance(telemetry, dict) else None,
        "sync_done_unmatched": telemetry.get("sync_done_unmatched") if isinstance(telemetry, dict) else None,
        "checksum_failure_count": telemetry.get("checksum_failure_count") if isinstance(telemetry, dict) else None,
        "disconnect_count": telemetry.get("disconnect_count") if isinstance(telemetry, dict) else None,
    }
    status = "ok"
    if errors or error_events:
        status = "failed"
    elif done_events and done_events[0].get("status") == "dry_run":
        status = "dry_run"
    return {
        "schema": "esp32-paper-sidecar-phase-check.v1",
        "status": status,
        "event_count": len(events),
        "phase_start_event_count": len(start_events),
        "phase_done_event_count": len(done_events),
        "phase_error_event_count": len(error_events),
        "telemetry_event_count": len(telemetry_events),
        "invalid_json_line_count": len(parse_errors),
        "returncode": returncode,
        "errors": errors,
        "phase_start": start_events[0] if len(start_events) == 1 else None,
        "phase_done": done_events[0] if len(done_events) == 1 else None,
        "phase_error": error_events[0] if error_events else None,
        "telemetry": telemetry,
        "fault_counters": fault_counters,
    }

def run_mcu_transport_phase_check(
    binary: str | Path,
    request: dict[str, Any],
    *,
    timeout_s: float = 5.0,
    request_dir: Path | None = None,
) -> dict[str, Any]:
    root = request_dir or DATA_DIR / "mcu_transport_phase_checks"
    root.mkdir(parents=True, exist_ok=True)
    request_path = root / f"phase-request-{stable_json_sha256(request)[:16]}.json"
    request_path.write_text(json.dumps(request, sort_keys=True, indent=2), encoding="utf-8")
    cmd = [str(binary), "run-phase", "--request", str(request_path)]
    command = command_result(cmd, timeout_s=timeout_s)
    summary = mcu_transport_phase_summary(
        command_combined_output(command),
        returncode=command.get("returncode"),
    )
    return {
        **summary,
        "request_path": rel(request_path),
        "request_sha256": sha256_file(request_path),
        "command": cmd,
        "raw": command_combined_output(command),
    }

def sidecar_phase_result_to_runner_result(data: dict[str, Any]) -> dict[str, Any]:
    phase_name = str(data.get("phase") or "")
    configuration = dict(data.get("configuration") or {})
    configuration.setdefault("dataset", data.get("dataset"))
    configuration.setdefault("transport", data.get("transport") or "raw")
    configuration.setdefault("model", data.get("model") or "TM_BO")
    configuration.setdefault("mcu_transport", "rust")
    configuration.setdefault("mcu_transport_binary", data.get("mcu_transport_binary"))
    metadata = dict(data.get("metadata") or {})
    if data.get("baud") is not None:
        metadata.setdefault("baud", data.get("baud"))
    summary = dict(data.get("summary") or {})
    samples = data.get("samples")
    duration_s = data.get("duration_s")
    throughput = data.get("throughput_samples_s")
    latency_ms = data.get("latency_ms")
    if throughput is None and isinstance(samples, (int, float)) and isinstance(duration_s, (int, float)) and duration_s > 0:
        throughput = float(samples) / float(duration_s)
    if latency_ms is None and isinstance(samples, (int, float)) and samples > 0 and isinstance(duration_s, (int, float)):
        latency_ms = 1000.0 * float(duration_s) / float(samples)
    if phase_name == "train":
        summary.setdefault("train_duration_sec", duration_s)
        summary.setdefault("train_throughput_sps", throughput)
        summary.setdefault("train_latency_ms", latency_ms)
    elif phase_name == "test":
        summary.setdefault("test_duration_sec", duration_s)
        summary.setdefault("test_throughput_sps", throughput)
        summary.setdefault("test_latency_ms", latency_ms)
    summary.setdefault("total_duration_sec", duration_s)
    summary.setdefault("total_samples_sent", samples)
    summary.setdefault("avg_throughput_sps", throughput)
    summary.setdefault("avg_latency_ms", latency_ms)
    summary.setdefault("final_test_accuracy", data.get("accuracy"))
    summary.setdefault("failed", False)
    run_number = int(data.get("run_index") or data.get("run_number") or 1)
    protocol_statistics = dict(data.get("protocol_statistics") or {})
    protocol_statistics.setdefault("source", "rust_sidecar_phase_result")
    if data.get("baud") is not None:
        protocol_statistics.setdefault("configured_baud", data.get("baud"))
    if data.get("host_tx_bytes") is not None:
        protocol_statistics.setdefault("host_tx_bytes", data.get("host_tx_bytes"))
    if data.get("host_write_elapsed_s") is not None:
        protocol_statistics.setdefault("host_write_elapsed_s", data.get("host_write_elapsed_s"))
    return {
        "schema": "esp32-paper-normalized-sidecar-result.v1",
        "source_schema": data.get("schema_id"),
        "configuration": configuration,
        "metadata": metadata,
        "dataset_sha256": data.get("dataset_sha256"),
        "split_sha256": data.get("split_sha256"),
        "runs": [
            {
                "run_number": run_number,
                "local_run_number": data.get("local_run_number") or 1,
                "run_index_start": data.get("run_index_start") or run_number,
                "run_seed": data.get("run_seed"),
                "dataset_sha256": data.get("dataset_sha256"),
                "split_sha256": data.get("split_sha256"),
                "summary": summary,
            }
        ],
        "comprehensive_analysis": {
            "protocol_stats_source": protocol_statistics.get("source"),
            "protocol_statistics": protocol_statistics,
            "performance_benchmarks": data.get("performance_benchmarks") or {},
            "memory_efficiency": data.get("memory_efficiency") or {},
        },
        "sidecar_phase_result": data,
    }

def sidecar_ingested_record(
    *,
    device: str,
    kind: str,
    dataset: str | None,
    transport: str | None,
    models: list[str],
    runs: int,
    seed: int,
    tag_prefix: str,
    ingestions: list[dict[str, Any]],
    log_file: str | None = None,
) -> dict[str, Any]:
    metrics = [item["metric"] for item in ingestions if isinstance(item.get("metric"), dict)]
    source_files = [
        item.get("evidence", {}).get("source", {}).get("path")
        for item in ingestions
        if isinstance(item.get("evidence"), dict)
    ]
    normalized_files = [
        item.get("evidence", {}).get("normalized_result", {}).get("path")
        for item in ingestions
        if isinstance(item.get("evidence"), dict)
    ]
    evidence = {
        "schema": "esp32-paper-sidecar-ingested-record.v1",
        "status": "ok" if ingestions and all(item.get("status") == "ok" for item in ingestions) else "failed",
        "kind": kind,
        "device": device,
        "dataset": dataset,
        "transport": transport,
        "ingestion_count": len(ingestions),
        "metric_count": len(metrics),
        "source_result_files": [path for path in source_files if path],
        "normalized_result_files": [path for path in normalized_files if path],
        "errors": [
            error
            for item in ingestions
            for error in (item.get("evidence", {}).get("errors") or [])
            if isinstance(item.get("evidence"), dict)
        ],
        "policy": "attach sidecar-ingested metrics to the same smoke/study record shape used by Python runner result attribution",
    }
    return {
        "status": evidence["status"],
        "device": device,
        "dataset": dataset,
        "transport": transport,
        "models": list(models),
        "runs": runs,
        "seed": seed,
        "tag_prefix": tag_prefix,
        "result_discovery": "sidecar_phase_result_ingestion",
        "certifying_result_attribution": evidence["status"] == "ok",
        "result_files": evidence["normalized_result_files"],
        "sidecar_result_files": evidence["source_result_files"],
        "metrics": metrics,
        "log_file": log_file,
        "sidecar_ingestion": evidence,
    }

def write_sidecar_payload_manifest(
    path: Path,
    *,
    device: str,
    phase_name: str,
    dataset: str | None,
    transport: str | None,
    model: str,
    run_index: int,
    sample_count: int,
    frame_count: int,
    payload_bytes: int,
    payload_frames: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Persist the sidecar payload manifest before any non-dry hardware phase."""
    payload = {
        "schema_id": "esp32-streamer.payload-manifest.v1",
        "schema_version": 1,
        "device": device,
        "phase": phase_name,
        "dataset": dataset,
        "transport": transport,
        "model": model,
        "run_index": run_index,
        "sample_count": int(sample_count),
        "frame_count": int(frame_count),
        "payload_bytes": int(payload_bytes),
    }
    if isinstance(payload_frames, dict):
        payload["payload_frames"] = payload_frames
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, sort_keys=True, indent=2), encoding="utf-8")
    return payload

def sidecar_float(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0

def sidecar_binary_label(value: Any, label_map: dict[str, int]) -> int:
    try:
        return int(float(value)) & 1
    except (TypeError, ValueError):
        return int(label_map.get(str(value), 0)) & 1

def esp32_paper_dataset_csv_path(dataset: str | None) -> Path | None:
    if not dataset:
        return None
    candidates = [
        _pw.PROJECT / "data" / f"{dataset}.csv",
        _pw.PROJECT / "data" / str(dataset) / f"{dataset}.csv",
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    dataset_dir = _pw.PROJECT / "data" / str(dataset)
    if dataset_dir.exists() and dataset_dir.is_dir():
        csv_files = sorted(dataset_dir.glob("*.csv"))
        if len(csv_files) == 1:
            return csv_files[0]
    return None

def sidecar_dataset_split_index(dataset: str | None, *, train_frac: float = 0.8, seed: int = 42) -> dict[str, Any]:
    path = esp32_paper_dataset_csv_path(dataset)
    if path is None:
        return {
            "schema": SIDECAR_DATASET_SPLIT_SCHEMA,
            "status": "missing",
            "dataset": dataset,
            "reason": "dataset CSV was not found under projects/esp32_paper/data",
        }

    dataset_sha = sha256_file(path)
    stat = path.stat()
    cache_key = stable_json_sha256(
        {
            "schema": SIDECAR_DATASET_SPLIT_SCHEMA,
            "dataset": dataset,
            "path": str(path.resolve()),
            "sha256": dataset_sha,
            "size_bytes": stat.st_size,
            "mtime_ns": stat.st_mtime_ns,
            "train_frac": train_frac,
            "seed": seed,
            "split_policy": "test_serial.load_csv_dataset shuffle=True np.default_rng(seed)",
        }
    )
    cache_path = SIDECAR_DATASET_SPLIT_CACHE_DIR / f"{cache_key}.json"
    if cache_path.exists():
        try:
            cached = load_json(cache_path)
            if isinstance(cached, dict) and cached.get("cache_key_sha256") == cache_key:
                cached["cache_status"] = "hit"
                return cached
        except Exception:
            pass

    row_count = 0
    feature_count = 0
    label_column = None
    with path.open("r", encoding="utf-8", errors="ignore", newline="") as fh:
        reader = csv.reader(fh)
        try:
            header = next(reader)
        except StopIteration:
            header = []
        if header:
            feature_count = max(0, len(header) - 1)
            label_column = header[-1]
        for row in reader:
            if any(str(cell).strip() for cell in row):
                row_count += 1

    train_count = int(row_count * train_frac)
    test_count = max(0, row_count - train_count)
    payload = {
        "schema": SIDECAR_DATASET_SPLIT_SCHEMA,
        "status": "ok" if row_count > 0 and feature_count > 0 else "failed",
        "dataset": dataset,
        "path": rel(path),
        "dataset_sha256": dataset_sha,
        "size_bytes": stat.st_size,
        "mtime_ns": stat.st_mtime_ns,
        "row_count": row_count,
        "feature_count": feature_count,
        "label_column": label_column,
        "train_fraction": train_frac,
        "split_seed": seed,
        "shuffle": True,
        "split_policy": "matches projects/esp32_paper/test_serial.py load_csv_dataset(train_frac=0.8, shuffle=True, seed=42)",
        "train_count": train_count,
        "test_count": test_count,
        "cache_key_sha256": cache_key,
        "cache_path": rel(cache_path),
        "cache_status": "miss",
    }
    SIDECAR_DATASET_SPLIT_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(json.dumps(payload, sort_keys=True, indent=2), encoding="utf-8")
    return payload

def sidecar_phase_payload_plan(
    cfg: dict[str, Any],
    *,
    phase_name: str,
    dataset: str | None = None,
    transport: str | None,
    sample_count: int | None,
) -> dict[str, Any]:
    """Estimate the sidecar phase payload from the firmware ABI and workload caps."""
    split_index = None
    if dataset:
        split_index = sidecar_dataset_split_index(dataset)
        if sample_count is None and split_index.get("status") == "ok":
            sample_count = split_index.get("train_count") if phase_name == "train" else split_index.get("test_count")
    samples = max(0, int(sample_count or 0))
    transport_mode = "raw" if transport == "raw" else "bitpack"
    profile = str(cfg.get("run_all_profile") or "")
    profile_records = SIDECAR_PROFILE_BATCH_RECORDS.get(profile, {})
    batch_records = max(1, int(profile_records.get(transport_mode) or 1))
    indexed_features = split_index.get("feature_count") if isinstance(split_index, dict) else None
    nfeat = max(1, int(cfg.get("feature_count") or cfg.get("max_features") or indexed_features or SIDECAR_DEFAULT_NFEAT))
    nfeat_source = (
        "device_profile"
        if cfg.get("feature_count") or cfg.get("max_features")
        else "dataset_split_index"
        if indexed_features
        else "firmware_abi_max_features"
    )

    if samples == 0:
        return {
            "schema": "esp32-paper-sidecar-payload-plan.v1",
            "phase": phase_name,
            "dataset": dataset,
            "sample_count": 0,
            "frame_count": 0,
            "payload_bytes": 0,
            "payload_format": transport_mode,
            "batch_records": batch_records,
            "nfeat": nfeat,
            "nfeat_source": nfeat_source,
            "dataset_split_index": split_index,
            "status": "uncapped",
            "reason": "workload phase sample cap is not set and dataset split index is unavailable",
        }

    if transport_mode == "bitpack":
        packed_bytes = (nfeat + 7) // 8
        bytes_per_record = 1 + packed_bytes
        frame_count = (samples + batch_records - 1) // batch_records
        payload_bytes = 0
        remaining = samples
        while remaining > 0:
            in_frame = min(batch_records, remaining)
            payload_bytes += 4 + in_frame * bytes_per_record
            remaining -= in_frame
        layout = "batch_bitpack:<count:u16><nfeat:u16> + count * ([label:u8] + packed_bits)"
    else:
        bytes_per_record = 4 + nfeat * 4
        frame_count = samples
        payload_bytes = samples * bytes_per_record
        layout = "raw_sample_f32:<nfeat:u16><dtype:u8><label:u8> + nfeat * f32_le"

    return {
        "schema": "esp32-paper-sidecar-payload-plan.v1",
        "phase": phase_name,
        "dataset": dataset,
        "sample_count": samples,
        "frame_count": int(frame_count),
        "payload_bytes": int(payload_bytes),
        "payload_format": transport_mode,
        "batch_records": batch_records,
        "nfeat": nfeat,
        "nfeat_source": nfeat_source,
        "dataset_split_index": split_index,
        "bytes_per_record": bytes_per_record,
        "wire_layout": layout,
        "status": "planned",
        "reason": "derived from workload sample caps and firmware transport ABI",
    }

def run_mcu_transport_serial_open_checks(
    mcu_transport: dict[str, Any],
    devices: dict[str, dict[str, Any]],
    serial_preflight: dict[str, Any],
) -> dict[str, Any]:
    """Run sidecar byte-transport serial probes after dashboard serial preflight."""
    result: dict[str, Any] = {
        "schema": "esp32-paper-sidecar-serial-open-checks.v1",
        "backend": mcu_transport.get("backend"),
        "status": "not_applicable",
        "policy": "run after dashboard serial preflight reports no conflicting owner; probe opens the same runner serial port and baud through serial-port-lock.v1",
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
        result["skipped_count"] = len(devices)
        return result
    preflight = mcu_transport.get("preflight")
    if not isinstance(preflight, dict) or preflight.get("status") == "unparseable":
        result.update({"status": "skipped", "errors": ["sidecar_preflight_not_parseable"]})
        result["skipped_count"] = len(devices)
        return result
    lock_root = DATA_DIR / "serial_locks"
    for name, cfg in devices.items():
        serial_state = serial_preflight.get(name) if isinstance(serial_preflight, dict) else None
        port = str(cfg.get("serial_port") or "")
        baud = int(cfg.get("runner_baud") or cfg.get("baud") or 0)
        if not isinstance(serial_state, dict) or serial_state.get("status") != "ok":
            check = {
                "schema": "esp32-paper-sidecar-serial-open-check.v1",
                "status": "skipped",
                "device": name,
                "serial_port": port,
                "runner_baud": baud,
                "errors": ["dashboard_serial_preflight_not_ok"],
            }
            result["skipped_count"] += 1
        else:
            cmd = [
                str(binary),
                "--serial-open-check",
                "--port",
                port,
                "--baud",
                str(baud),
                "--lock-root",
                str(lock_root),
            ]
            command = command_result(cmd, timeout_s=5.0)
            summary = mcu_transport_serial_open_summary(
                command_combined_output(command),
                returncode=command.get("returncode"),
            )
            check = {
                **summary,
                "device": name,
                "serial_port": port,
                "runner_baud": baud,
                "command": cmd,
                "raw": command_combined_output(command),
            }
            if check["status"] == "ok":
                result["ok_count"] += 1
            else:
                result["failed_count"] += 1
                result["errors"].extend(f"{name}:{error}" for error in check.get("errors", []))
        result["checks"][name] = check
    if result["failed_count"]:
        result["status"] = "failed"
    elif result["ok_count"] == len(devices) and devices:
        result["status"] = "ok"
    elif result["skipped_count"]:
        result["status"] = "skipped"
    else:
        result["status"] = "missing"
    return result

def run_mcu_transport_ready_checks(
    mcu_transport: dict[str, Any],
    devices: dict[str, dict[str, Any]],
    serial_preflight: dict[str, Any],
) -> dict[str, Any]:
    """Run sidecar protocol READY probes on the same runner serial ports."""
    result: dict[str, Any] = {
        "schema": "esp32-paper-sidecar-ready-checks.v1",
        "backend": mcu_transport.get("backend"),
        "status": "not_applicable",
        "policy": "after serial-open checks, require the sidecar to observe a firmware READY frame at the configured runner baud before certifying Rust hardware delegation",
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
        result["skipped_count"] = len(devices)
        return result
    preflight = mcu_transport.get("preflight")
    if not isinstance(preflight, dict) or preflight.get("status") == "unparseable":
        result.update({"status": "skipped", "errors": ["sidecar_preflight_not_parseable"]})
        result["skipped_count"] = len(devices)
        return result
    lock_root = DATA_DIR / "serial_locks"
    for name, cfg in devices.items():
        serial_state = serial_preflight.get(name) if isinstance(serial_preflight, dict) else None
        port = str(cfg.get("serial_port") or "")
        baud = int(cfg.get("runner_baud") or cfg.get("baud") or 0)
        timeout_ms = int(cfg.get("ready_check_timeout_ms") or 1000)
        if not isinstance(serial_state, dict) or serial_state.get("status") != "ok":
            check = {
                "schema": "esp32-paper-sidecar-ready-check.v1",
                "status": "skipped",
                "device": name,
                "serial_port": port,
                "runner_baud": baud,
                "timeout_ms": timeout_ms,
                "errors": ["dashboard_serial_preflight_not_ok"],
            }
            result["skipped_count"] += 1
        else:
            cmd = [
                str(binary),
                "--ready-check",
                "--port",
                port,
                "--baud",
                str(baud),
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
            check = {
                **summary,
                "device": name,
                "serial_port": port,
                "runner_baud": baud,
                "timeout_ms": timeout_ms,
                "command": cmd,
                "raw": command_combined_output(command),
            }
            if "unsupported command --ready-check" in str(check.get("raw") or ""):
                check["status"] = "skipped"
                check.setdefault("errors", []).append("sidecar_ready_check_not_supported")
                result["skipped_count"] += 1
                result["errors"].append(f"{name}:sidecar_ready_check_not_supported")
            elif check["status"] == "ok":
                result["ok_count"] += 1
            else:
                result["failed_count"] += 1
                result["errors"].extend(f"{name}:{error}" for error in check.get("errors", []))
        result["checks"][name] = check
    if result["failed_count"]:
        result["status"] = "failed"
    elif result["ok_count"] == len(devices) and devices:
        result["status"] = "ok"
    elif result["skipped_count"]:
        result["status"] = "skipped"
    else:
        result["status"] = "missing"
    return result

def sidecar_serial_ownership_evidence(
    backend: str,
    status: str,
    preflight: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if backend != "rust":
        return {
            "schema": "esp32-paper-sidecar-serial-ownership.v1",
            "status": "not_applicable",
            "backend": backend,
            "lock_contract": None,
            "preflight_acquires_serial": False,
            "run_phase_requires_lease": False,
            "contention_reporting": "dashboard_serial_owner_only",
            "certification_blockers": [],
        }
    phase_enabled = bool(preflight and preflight.get("phase_delegation_enabled") is True)
    blockers = []
    if not phase_enabled:
        blockers.append("phase_delegation_disabled")
    blockers.append("dashboard_phase_delegation_not_enabled")
    blockers.append("serial_open_check_required_before_certification")
    return {
        "schema": "esp32-paper-sidecar-serial-ownership.v1",
        "status": "ready_pending_dashboard_gate" if status == "ready-for-delegation" else "not_delegating",
        "backend": "rust",
        "lock_contract": "serial-port-lock.v1",
        "preflight_acquires_serial": False,
        "run_phase_requires_lease": True,
        "serial_open_check_event": "serial_open",
        "serial_open_check_lock_field": "serial_lock",
        "contention_reporting": "serial_lock_owner_detail_lease_id_pid",
        "certification_blockers": blockers,
    }

def mcu_transport_record(workload: ESP32PaperWorkload) -> dict[str, Any]:
    record: dict[str, Any] = {
        "backend": workload.mcu_transport,
        "env_var": MCU_TRANSPORT_ENV,
        "binary_name": MCU_TRANSPORT_BINARY_NAME,
        "status": "python-default" if workload.mcu_transport == "python" else "unresolved",
    }
    if workload.mcu_transport == "python":
        record["sidecar_serial_ownership"] = sidecar_serial_ownership_evidence("python", record["status"])
        return record

    binary = resolve_mcu_transport_binary()
    if binary is None:
        record["searched"] = [str(p) for p in mcu_transport_candidates()]
        record["status"] = "missing"
        record["sidecar_serial_ownership"] = sidecar_serial_ownership_evidence("rust", record["status"])
        return record

    preflight_result = command_result([str(binary), "--preflight"])
    preflight_output = command_combined_output(preflight_result)
    preflight = mcu_transport_preflight_summary(
        preflight_output,
        returncode=preflight_result.get("returncode"),
    )
    delegation_enabled = preflight.get("phase_delegation_enabled") is True
    record.update(
        {
            "status": (
                "ready-for-delegation"
                if delegation_enabled
                else "preflight-invalid"
                if preflight.get("status") == "unparseable"
                else "binary-ready-runner-delegation-missing"
            ),
            "binary": str(binary),
            "sha256": sha256_file(binary),
            "version": command_output([str(binary), "--version"]),
            "preflight_returncode": preflight_result.get("returncode"),
            "preflight_raw": preflight_output,
            "preflight": preflight,
            "runner_phase_delegation": "enabled" if delegation_enabled else "not_enabled",
        }
    )
    record["sidecar_serial_ownership"] = sidecar_serial_ownership_evidence(
        "rust",
        str(record["status"]),
        preflight,
    )
    return record

def numbers(values: list[Any]) -> list[float]:
    return [float(v) for v in values if isinstance(v, (int, float))]

def t95_critical(df: int) -> float:
    if df <= 0:
        return 0.0
    if df in T95_CRITICAL_BY_DF:
        return T95_CRITICAL_BY_DF[df]
    if df <= 40:
        return 2.021075390306273
    if df <= 60:
        return 2.000297821058261
    if df <= 120:
        return 1.979930405052777
    return 1.959963984540054

def percentile_sorted(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return values[0]
    pos = (len(values) - 1) * (pct / 100.0)
    lo = int(pos)
    hi = min(lo + 1, len(values) - 1)
    frac = pos - lo
    return values[lo] + (values[hi] - values[lo]) * frac

def bootstrap_mean_ci(values: list[float], *, confidence_level: float = 0.95) -> dict[str, Any]:
    clean = numbers(values)
    n = len(clean)
    if n <= 1:
        return {
            "ready": False,
            "method": "unavailable",
            "confidence_level": confidence_level,
            "iterations": 0,
            "low": None,
            "high": None,
        }

    # Deterministic bootstrap: enough resamples for stable metadata, bounded for fast reports.
    iterations = max(200, min(2000, n * n * 200))
    state = (0x9E3779B97F4A7C15 ^ (n << 8)) & 0xFFFFFFFFFFFFFFFF
    means: list[float] = []
    for _ in range(iterations):
        total = 0.0
        for _j in range(n):
            state = (state * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
            total += clean[(state >> 32) % n]
        means.append(total / n)
    means.sort()
    alpha = 1.0 - confidence_level
    return {
        "ready": True,
        "method": "deterministic_percentile_bootstrap",
        "confidence_level": confidence_level,
        "iterations": iterations,
        "low": percentile_sorted(means, (alpha / 2.0) * 100.0),
        "high": percentile_sorted(means, (1.0 - alpha / 2.0) * 100.0),
    }

def stats(values: list[float]) -> dict[str, Any]:
    if not values:
        return {
            "n": 0,
            "mean": None,
            "std": None,
            "min": None,
            "max": None,
            "median": None,
            "ci95": None,
            "confidence_level": 0.95,
            "ci95_method": "unavailable",
            "degrees_of_freedom": None,
            "ci95_normal_approx": None,
            "paired_ci_ready": False,
            "bootstrap_ci_ready": False,
            "bootstrap_ci95": None,
            "bootstrap_ci95_method": "unavailable",
            "bootstrap_iterations": 0,
            "effect_size_ready": False,
        }
    std = statistics.stdev(values) if len(values) > 1 else 0.0
    df = len(values) - 1
    standard_error = std / (len(values) ** 0.5) if len(values) > 1 else 0.0
    ci95_normal = 1.959963984540054 * standard_error if len(values) > 1 else 0.0
    ci95 = t95_critical(df) * standard_error if len(values) > 1 else 0.0
    bootstrap = bootstrap_mean_ci(values)
    return {
        "n": len(values),
        "mean": statistics.mean(values),
        "std": std,
        "min": min(values),
        "max": max(values),
        "median": statistics.median(values),
        "ci95": ci95,
        "confidence_level": 0.95,
        "ci95_method": "student_t" if len(values) > 1 else "single_observation_zero_width",
        "degrees_of_freedom": df if len(values) > 1 else 0,
        "ci95_normal_approx": ci95_normal,
        "standard_error": standard_error,
        "paired_ci_ready": False,
        "bootstrap_ci_ready": bool(bootstrap["ready"]),
        "bootstrap_ci95": {
            "low": bootstrap["low"],
            "high": bootstrap["high"],
        } if bootstrap["ready"] else None,
        "bootstrap_ci95_method": bootstrap["method"],
        "bootstrap_iterations": bootstrap["iterations"],
        "effect_size_ready": False,
    }

def first_number(*values: Any) -> float | None:
    for value in values:
        if isinstance(value, (int, float)):
            return float(value)
    return None

def summary_or_proto_stats(
    summaries: list[dict[str, Any]],
    proto: dict[str, Any],
    summary_keys: tuple[str, ...],
    proto_keys: tuple[str, ...] = (),
) -> dict[str, float | None]:
    values: list[float] = []
    for summary in summaries:
        value = first_number(*(summary.get(key) for key in summary_keys))
        if value is not None:
            values.append(value)
    if values:
        return stats(values)
    value = first_number(*(proto.get(key) for key in proto_keys))
    return stats([value]) if value is not None else stats([])

def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    vals = sorted(values)
    if len(vals) == 1:
        return vals[0]
    pos = (len(vals) - 1) * pct / 100.0
    lower = int(pos)
    upper = min(lower + 1, len(vals) - 1)
    frac = pos - lower
    return vals[lower] * (1.0 - frac) + vals[upper] * frac

def stat_n(node: Any) -> int:
    if isinstance(node, dict) and isinstance(node.get("n"), int):
        return int(node["n"])
    return 0

def stats_populated(node: Any) -> bool:
    return isinstance(node, dict) and node.get("n", 0) > 0 and node.get("mean") is not None

def transport_protocol_overhead_bytes() -> int:
    """Return the per-frame wire overhead from the canonical transport ABI."""
    try:
        contract = transport_abi_manifest().get("optimization_contract", {})
    except Exception:
        contract = {}
    overhead = contract.get("checksummed_frame_overhead_bytes") if isinstance(contract, dict) else None
    return int(overhead) if isinstance(overhead, int) and overhead > 0 else 12

def transport_frame_overhead_bytes(*, checked: bool) -> int:
    """Return checked/unchecked per-frame overhead from the transport ABI."""
    try:
        contract = transport_abi_manifest().get("optimization_contract", {})
    except Exception:
        contract = {}
    key = "checksummed_frame_overhead_bytes" if checked else "unchecked_frame_overhead_bytes"
    overhead = contract.get(key) if isinstance(contract, dict) else None
    if isinstance(overhead, int) and overhead > 0:
        return overhead
    return transport_protocol_overhead_bytes() if checked else 10

def transport_runtime_bound_value(name: str) -> int | float | None:
    """Return a numeric runtime bound from the canonical transport ABI."""
    try:
        bounds = transport_abi_manifest().get("runtime_bounds", {})
    except Exception:
        bounds = {}
    record = bounds.get(name) if isinstance(bounds, dict) else None
    value = record.get("value") if isinstance(record, dict) else None
    return value if isinstance(value, (int, float)) else None

def transport_payload_efficiency(
    wire_bytes: float | int | None,
    frame_count: float | int | None,
    overhead_bytes: int | None = None,
) -> dict[str, float | int | None]:
    """Compute useful-payload efficiency from observed wire bytes and frames."""
    if not isinstance(wire_bytes, (int, float)) or wire_bytes <= 0:
        return {}
    if not isinstance(frame_count, (int, float)) or frame_count <= 0:
        return {}
    overhead = overhead_bytes if isinstance(overhead_bytes, int) and overhead_bytes > 0 else transport_protocol_overhead_bytes()
    overhead_total = float(frame_count) * float(overhead)
    payload_bytes = max(0.0, float(wire_bytes) - overhead_total)
    efficiency = payload_bytes / float(wire_bytes) if wire_bytes else None
    return {
        "protocol_overhead_bytes_per_frame": overhead,
        "protocol_overhead_bytes": overhead_total,
        "protocol_payload_bytes": payload_bytes,
        "protocol_payload_efficiency": efficiency,
    }

def transport_theoretical_limit_evidence() -> dict[str, str]:
    """Return formulas and assumptions for serial gap-to-limit evidence."""
    throughput = (
        transport_abi_manifest()
        .get("optimization_contract", {})
        .get("throughput_formula", {})
    )
    return {
        "theoretical_limit_assumption": "configured UART baud is the 8N1 line-rate limit; USB, driver, scheduler, framing, and ACK stalls are measured as gap",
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

def serial_adapter_tuning_args(config: dict[str, Any]) -> list[str]:
    return [
        "--serial-read-timeout-ms",
        str(config["read_timeout_ms"]),
        "--serial-write-timeout-ms",
        str(config["write_timeout_ms"]),
        "--serial-rx-buffer-size",
        str(config["rx_buffer_size_bytes"]),
        "--serial-tx-buffer-size",
        str(config["tx_buffer_size_bytes"]),
        "--serial-drain-policy",
        str(config["drain_policy"]),
    ]

def serial_adapter_id(device: str, cfg: dict[str, Any]) -> str:
    return str(cfg.get("serial_adapter_id") or cfg.get("usb_adapter_id") or f"{device}:{cfg.get('serial_port')}")

def selected_serial_adapter_tuning(device_report: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(device_report, dict):
        return None
    benchmark = device_report.get("serial_adapter_benchmark")
    if not isinstance(benchmark, dict) or benchmark.get("status") != "ok":
        return None
    selected = benchmark.get("selected_config") if isinstance(benchmark.get("selected_config"), dict) else {}
    required = tuple(SERIAL_ADAPTER_BENCHMARK_SWEEP[0].keys())
    if any(selected.get(key) in (None, "") for key in required):
        return None
    selected_config = {key: selected.get(key) for key in required}
    return {
        "schema": "esp32-paper-serial-adapter-selected-config-reuse.v1",
        "status": "ok",
        "source": "serial_adapter_benchmark.selected_config",
        "benchmark_sha256": benchmark.get("sweep_sha256"),
        "artifact": benchmark.get("artifact"),
        "selected_config": selected_config,
        "args": serial_adapter_tuning_args(selected_config),
    }

def raw_onchip_metric_blockers(metric: dict[str, Any]) -> list[str]:
    transport = metric.get("transport") if isinstance(metric.get("transport"), dict) else {}
    blockers: list[str] = []
    if transport.get("firmware_stats_present") is not True:
        blockers.append("firmware_protocol_stats")
    if not str(transport.get("protocol_stats_source") or "").startswith("firmware_"):
        blockers.append("protocol_stats_source")
    if transport.get("firmware_input_real") is not True:
        blockers.append("firmware_input_real")
    if transport.get("firmware_preproc") not in {"standardize", "twine"}:
        blockers.append("firmware_preproc")
    if not isinstance(transport.get("firmware_config_count"), (int, float)) or transport.get("firmware_config_count") <= 0:
        blockers.append("firmware_config_count")
    return sorted(set(blockers))

def transport_copy_budget_evidence() -> dict[str, Any]:
    """Return ABI-derived zero-copy and bounded-copy budget evidence."""
    try:
        contract = transport_abi_manifest().get("optimization_contract", {})
    except Exception:
        contract = {}
    if not isinstance(contract, dict):
        contract = {}
    bounded_paths = contract.get("bounded_copy_paths") if isinstance(contract.get("bounded_copy_paths"), list) else []
    bounded_copy_max = [
        item.get("max_payload_bytes")
        for item in bounded_paths
        if isinstance(item, dict) and isinstance(item.get("max_payload_bytes"), (int, float))
    ]
    zero_copy_paths = contract.get("zero_copy_hot_path") if isinstance(contract.get("zero_copy_hot_path"), list) else []
    return {
        "copy_budget_source": "transport_abi.optimization_contract",
        "zero_copy_hot_path_count": len(zero_copy_paths),
        "zero_copy_hot_path": list(zero_copy_paths),
        "bounded_copy_path_count": len(bounded_paths),
        "bounded_copy_max_payload_bytes": max(bounded_copy_max) if bounded_copy_max else None,
        "max_tx_writes_per_frame": contract.get("max_tx_writes_per_frame"),
        "coalesced_payload_max_bytes": contract.get("coalesced_payload_max_bytes"),
        "coalesced_threshold_reason": contract.get("coalesced_threshold_reason"),
    }

def resource_efficiency_contract_evidence() -> dict[str, str]:
    """Return formulas and assumptions for RAM/flash resource evidence."""
    return {
        "runtime_memory_contract_source": "firmware memory/perf telemetry plus artifact metadata",
        "required_memory_fields_reason": "model, heap, allocation, fragmentation, peak allocation, stack high-water, and no-heap-after-init evidence are all required to certify runtime memory rather than model size alone",
        "no_heap_after_init_source": "MEMPROF v2 malloc_calls_during_training/testing phase counters",
        "no_heap_after_init_formula": "malloc_calls_during_training == 0 and malloc_calls_during_testing == 0",
        "firmware_flash_budget_source": "platformio_env_capabilities.maximum_size",
        "firmware_flash_utilization_formula": "firmware_size_bytes / firmware_flash_budget_bytes",
        "firmware_flash_spare_bytes_formula": "firmware_flash_budget_bytes - firmware_size_bytes",
        "heap_pressure_formula": "peak_allocated_bytes / (peak_allocated_bytes + free_heap_bytes)",
        "max_alloc_to_free_heap_formula": "max_alloc_bytes / free_heap_bytes",
        "stack_reserve_source": "ESP-IDF task stack high-water telemetry",
    }

def project_record() -> dict[str, Any]:
    manifest = load_json(MANIFEST)
    for item in manifest.get("projects", []):
        if item.get("name") == "esp32_paper":
            return item
    raise RuntimeError("esp32_paper not found in projects/manifest.json")

def select_devices(project: dict[str, Any], device: Optional[str]) -> dict[str, dict[str, Any]]:
    devices = project.get("supported_devices", {})
    selector = str(device or "").strip()
    if selector and selector.lower() not in ALL_DEVICE_SELECTORS:
        if selector not in devices:
            raise RuntimeError(f"Unknown esp32_paper device: {selector}")
        return {selector: dict(devices[selector])}
    return {name: dict(cfg) for name, cfg in devices.items()}

def normalized_model_name(model: Any) -> str:
    return str(model or "").strip().upper().replace(" ", "_")

def requested_firmware_models(workload: ESP32PaperWorkload) -> set[str]:
    models: set[str] = set()
    if workload.smoke:
        models.add("TM_BO")
    if workload.study:
        models.update(normalized_model_name(model) for model in workload.models)
    return {model for model in models if model}

def firmware_profile_for_workload(workload: ESP32PaperWorkload) -> str:
    models = requested_firmware_models(workload)
    unsupported = sorted(model for model in models if model not in RUNTIME_MODEL_ALIASES)
    if unsupported:
        raise RuntimeError(
            "unsupported study model(s) for the lean ESP-IDF firmware contract: "
            + ",".join(unsupported)
        )
    return "tm_lean"

def strip_c_like_comments(source: str) -> str:
    """Remove C/C++ comments before lightweight source contract scans."""
    source = re.sub(r"/\*.*?\*/", "", source, flags=re.DOTALL)
    return re.sub(r"//.*", "", source)

def source_contract_violations(source: str, forbidden: dict[str, str]) -> list[str]:
    stripped = strip_c_like_comments(source)
    return [name for name, pattern in forbidden.items() if re.search(pattern, stripped)]

def public_firmware_header_dependency_contract(project_dir: Path = PROJECT) -> dict[str, Any]:
    """Ensure public firmware headers depend only on public project headers."""
    include_dir = project_dir / "include"
    records: list[dict[str, Any]] = []
    errors: list[str] = []
    if not include_dir.exists():
        return {
            "status": "failed",
            "checked_files": records,
            "errors": ["include directory is missing"],
        }

    project_prefixes = ("core/", "data/", "models/", "config/", "debug/", "simd/")
    include_pattern = re.compile(r"^\s*#\s*include\s*[<\"]([^>\"]+)[>\"]", re.MULTILINE)
    for path in sorted(include_dir.rglob("*.h")):
        rel_path = path.relative_to(project_dir).as_posix()
        source = strip_c_like_comments(path.read_text(encoding="utf-8"))
        private_includes: list[str] = []
        unresolved_public_includes: list[str] = []
        for include in include_pattern.findall(source):
            if include.startswith("../") or "/src/" in include or include.startswith("src/"):
                private_includes.append(include)
                continue
            if include.startswith(project_prefixes) and not (include_dir / include).exists():
                unresolved_public_includes.append(include)
        records.append(
            {
                "path": rel_path,
                "private_includes": private_includes,
                "unresolved_public_includes": unresolved_public_includes,
            }
        )
        for include in private_includes:
            errors.append(f"{rel_path} includes private implementation header {include}")
        for include in unresolved_public_includes:
            errors.append(f"{rel_path} includes non-public project header {include}")

    return {
        "status": "ok" if not errors else "failed",
        "policy": "public firmware headers may include platform/system headers and project headers that resolve under include/",
        "checked_files": records,
        "errors": errors,
    }

def zero_overhead_firmware_contract(project_dir: Path = PROJECT) -> dict[str, Any]:
    """Fast source contract for ABI-driven firmware hot paths."""
    records: list[dict[str, Any]] = []
    errors: list[str] = []
    public_header_contract = public_firmware_header_dependency_contract(project_dir)
    errors.extend(public_header_contract["errors"])

    for rel_path in ZERO_OVERHEAD_ABI_FILES:
        path = project_dir / rel_path
        exists = path.exists()
        source = path.read_text(encoding="utf-8") if exists else ""
        violations = source_contract_violations(source, ZERO_OVERHEAD_ABI_FORBIDDEN_PATTERNS)
        record = {
            "path": rel_path,
            "category": "public_abi",
            "exists": exists,
            "forbidden_patterns": violations,
        }
        if rel_path.endswith("command_dispatcher.h"):
            stripped = strip_c_like_comments(source)
            function_pointer_table = (
                "using CommandFn = CommandResult (*)" in stripped
                and "void* context" in stripped
                and "RejectFn reject" in stripped
            )
            record["function_pointer_table"] = function_pointer_table
            if not function_pointer_table:
                violations.append("missing_function_pointer_command_table")
        records.append(record)
        if not exists:
            errors.append(f"{rel_path} is missing")
        for violation in violations:
            errors.append(f"{rel_path} violates zero-overhead ABI contract: {violation}")

    for rel_path in ZERO_OVERHEAD_HOT_PATH_FILES:
        path = project_dir / rel_path
        exists = path.exists()
        source = path.read_text(encoding="utf-8") if exists else ""
        violations = source_contract_violations(source, ZERO_OVERHEAD_ABI_FORBIDDEN_PATTERNS)
        records.append(
            {
                "path": rel_path,
                "category": "hot_path",
                "exists": exists,
                "forbidden_patterns": violations,
            }
        )
        if not exists:
            errors.append(f"{rel_path} is missing")
        for violation in violations:
            errors.append(f"{rel_path} violates hot-path allocation/dispatch contract: {violation}")

    return {
        "status": "ok" if not errors else "failed",
        "policy": "no dynamic allocation, owning STL containers, std::function, or virtual dispatch in public ABI and command/transport hot paths",
        "allowed_lifecycle_allocation": "model construction may use explicit placement-new in model_runtime_registry only; runtime memory telemetry must prove allocation counters during train/test",
        "public_header_dependencies": public_header_contract,
        "checked_files": records,
        "errors": errors,
    }

def firmware_module_boundaries_contract(project_dir: Path = PROJECT) -> dict[str, Any]:
    """Source-shape guardrail for small, ABI-bounded firmware modules."""
    groups: dict[str, tuple[int, tuple[str, ...]]] = {
        "platform": (
            320,
            (
                "include/core/platform.h",
                "include/core/platform_cxx.h",
                "src/core/platform_espidf.cpp",
                "src/core/platform_espidf_uart.cpp",
                "src/core/platform_espidf_sync.cpp",
                "src/core/platform_espidf_task.cpp",
                "src/core/platform_espidf_time.cpp",
                "src/core/platform_espidf_heap.cpp",
                "src/core/platform_espidf_log.cpp",
            ),
        ),
        "protocol": (
            460,
            (
                "include/core/protocol/abi.h",
                "include/core/protocol/wire.h",
                "include/core/protocol/payloads.h",
                "src/core/protocol_tx.cpp",
                "src/core/protocol_utils.cpp",
            ),
        ),
        "runtime": (
            600,
            (
                "include/core/experiment/model_api.h",
                "include/core/experiment/runtime_types.h",
                "src/core/experiment/model_runtime_models.cpp",
                "src/core/experiment/model_runtime_lifecycle.cpp",
                "src/core/experiment/model_runtime_registry.cpp",
                "src/core/experiment/model_runtime_sample_api.cpp",
                "src/core/experiment/record_batch_ingress.cpp",
                "src/core/experiment/record_payload_ingress.cpp",
                "src/core/experiment/sample_processor.cpp",
                "src/core/experiment/transport_runtime.cpp",
                "src/core/experiment/transport_session.cpp",
            ),
        ),
        "parser": (
            320,
            (
                "include/data/parser.h",
                "src/data/parser.c",
                "src/data/parser_layout.c",
                "src/data/parser_internal.h",
                "src/core/experiment/record_decoder.cpp",
            ),
        ),
        "metrics": (
            220,
            (
                "src/core/metrics/analysis_metric_catalog.cpp",
                "src/core/metrics/analysis_metric_counter.cpp",
                "src/core/metrics/analysis_protocol_payload.cpp",
                "src/core/metrics/analysis_memory_payload.cpp",
                "src/core/metrics/analysis_perf_payload.cpp",
                "src/core/metrics/analysis_power_perf.cpp",
                "src/core/metrics/analysis_snapshots.cpp",
                "src/core/metrics/analysis_schema.cpp",
            ),
        ),
        "app_orchestration": (
            220,
            (
                "src/core/firmware_app.cpp",
                "src/core/firmware_boot.cpp",
                "src/core/firmware_runtime.cpp",
                "src/core/main.cpp",
            ),
        ),
    }
    errors: list[str] = []
    records: list[dict[str, Any]] = []
    for group, (max_lines, paths) in groups.items():
        group_records: list[dict[str, Any]] = []
        for rel_path in paths:
            path = project_dir / rel_path
            exists = path.exists()
            line_count = len(path.read_text(encoding="utf-8").splitlines()) if exists else 0
            ok = exists and line_count <= max_lines
            group_records.append(
                {
                    "path": rel_path,
                    "exists": exists,
                    "line_count": line_count,
                    "max_lines": max_lines,
                    "status": "ok" if ok else "failed",
                }
            )
            if not exists:
                errors.append(f"{rel_path} is missing from {group} module boundary contract")
            elif line_count > max_lines:
                errors.append(
                    f"{rel_path} has {line_count} lines, exceeds {group} module boundary budget {max_lines}"
                )
        records.append(
            {
                "group": group,
                "max_lines": max_lines,
                "file_count": len(group_records),
                "ok_file_count": sum(1 for item in group_records if item["status"] == "ok"),
                "files": group_records,
            }
        )
    return {
        "schema": "esp32-paper-firmware-module-boundaries.v1",
        "status": "ok" if not errors else "failed",
        "policy": "firmware files stay split by platform/protocol/runtime/parser/metrics/app orchestration; checked modules must remain small enough to audit and port without adding runtime overhead",
        "group_count": len(records),
        "file_count": sum(int(group["file_count"]) for group in records),
        "groups": records,
        "errors": errors,
    }
