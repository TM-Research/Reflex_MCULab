"""Auto-split layer 1 of project_workloads (topological)."""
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

from .base import *  # noqa: F401,F403
from .base import _execution_cell, _ledger_cell, _pw, _FLASH_BUDGET_CACHE, _PLATFORMIO_CAPABILITY_CACHE  # noqa: F401

def model_runtime_contract(project_dir: Path = PROJECT) -> dict[str, Any]:
    """Fast source contract for generic zero-overhead model runtime ABI."""
    api_path = project_dir / "include" / "core" / "experiment" / "model_api.h"
    sample_path = project_dir / "include" / "core" / "experiment" / "sample_processor.h"
    runtime_types_path = project_dir / "include" / "core" / "experiment" / "runtime_types.h"
    internal_path = project_dir / "src" / "core" / "experiment" / "model_runtime_internal.h"
    registry_path = project_dir / "src" / "core" / "experiment" / "model_runtime_models.cpp"
    registry_header_path = project_dir / "src" / "core" / "experiment" / "model_runtime_registry.h"
    registry_source_path = project_dir / "src" / "core" / "experiment" / "model_runtime_registry.cpp"
    sparse_header_path = project_dir / "include" / "models" / "tm_sparse.h"
    bo_header_path = project_dir / "include" / "models" / "tm_bo.h"
    tm_alloc_path = project_dir / "include" / "models" / "tm_alloc.h"
    tm_alloc_impl_path = project_dir / "src" / "models" / "tm_alloc.cpp"
    bounds_header_path = project_dir / "include" / "debug" / "bounds_monitor.h"
    bounds_source_path = project_dir / "src" / "debug" / "bounds_monitor.cpp"
    sparse_wrapper_path = project_dir / "src" / "models" / "tm_sparse_model.cpp"
    bo_wrapper_path = project_dir / "src" / "models" / "tm_bo_model.cpp"
    vanilla_wrapper_path = project_dir / "src" / "models" / "tm_vanilla_model.cpp"
    sparse_core_path = project_dir / "src" / "models" / "tm_sparse.cpp"
    bo_core_path = project_dir / "src" / "models" / "tm_bo.cpp"
    vanilla_core_path = project_dir / "src" / "models" / "tm_vanilla.cpp"
    cmake_path = project_dir / "src" / "CMakeLists.txt"
    lifecycle_path = project_dir / "src" / "core" / "experiment" / "model_runtime_lifecycle.cpp"
    record_payload_ingress_path = (
        project_dir / "src" / "core" / "experiment" / "record_payload_ingress.cpp"
    )
    record_payload_ingress_header_path = (
        project_dir / "include" / "core" / "experiment" / "record_payload_ingress.h"
    )
    record_batch_ingress_path = (
        project_dir / "src" / "core" / "experiment" / "record_batch_ingress.cpp"
    )
    sample_view_path = project_dir / "src" / "core" / "experiment" / "sample_view.cpp"
    record_queue_path = project_dir / "src" / "core" / "experiment" / "record_queue.cpp"
    ack_window_header_path = project_dir / "include" / "core" / "experiment" / "ack_window.h"
    ack_window_source_path = project_dir / "src" / "core" / "experiment" / "ack_window.cpp"
    record_flow_path = project_dir / "src" / "core" / "experiment" / "record_flow.cpp"
    protocol_abi_path = project_dir / "include" / "core" / "protocol" / "abi.h"
    parser_header_path = project_dir / "include" / "data" / "parser.h"
    parser_source_path = project_dir / "src" / "data" / "parser.c"
    parser_layout_source_path = project_dir / "src" / "data" / "parser_layout.c"
    record_decoder_path = project_dir / "src" / "core" / "experiment" / "record_decoder.cpp"
    runner_path = project_dir / "test_serial.py"
    errors: list[str] = []
    api_source = api_path.read_text(encoding="utf-8") if api_path.exists() else ""
    sample_source = sample_path.read_text(encoding="utf-8") if sample_path.exists() else ""
    runtime_types_source = (
        runtime_types_path.read_text(encoding="utf-8") if runtime_types_path.exists() else ""
    )
    internal_source = internal_path.read_text(encoding="utf-8") if internal_path.exists() else ""
    registry_source = registry_path.read_text(encoding="utf-8") if registry_path.exists() else ""
    registry_header_source = (
        registry_header_path.read_text(encoding="utf-8") if registry_header_path.exists() else ""
    )
    registry_state_source = (
        registry_source_path.read_text(encoding="utf-8") if registry_source_path.exists() else ""
    )
    sparse_header_source = sparse_header_path.read_text(encoding="utf-8") if sparse_header_path.exists() else ""
    bo_header_source = bo_header_path.read_text(encoding="utf-8") if bo_header_path.exists() else ""
    tm_alloc_source = tm_alloc_path.read_text(encoding="utf-8") if tm_alloc_path.exists() else ""
    tm_alloc_impl_source = (
        tm_alloc_impl_path.read_text(encoding="utf-8") if tm_alloc_impl_path.exists() else ""
    )
    bounds_header_source = bounds_header_path.read_text(encoding="utf-8") if bounds_header_path.exists() else ""
    bounds_source = bounds_source_path.read_text(encoding="utf-8") if bounds_source_path.exists() else ""
    sparse_wrapper_source = sparse_wrapper_path.read_text(encoding="utf-8") if sparse_wrapper_path.exists() else ""
    bo_wrapper_source = bo_wrapper_path.read_text(encoding="utf-8") if bo_wrapper_path.exists() else ""
    vanilla_wrapper_source = vanilla_wrapper_path.read_text(encoding="utf-8") if vanilla_wrapper_path.exists() else ""
    sparse_core_source = sparse_core_path.read_text(encoding="utf-8") if sparse_core_path.exists() else ""
    bo_core_source = bo_core_path.read_text(encoding="utf-8") if bo_core_path.exists() else ""
    vanilla_core_source = (
        vanilla_core_path.read_text(encoding="utf-8") if vanilla_core_path.exists() else ""
    )
    cmake_source = cmake_path.read_text(encoding="utf-8") if cmake_path.exists() else ""
    lifecycle_source = lifecycle_path.read_text(encoding="utf-8") if lifecycle_path.exists() else ""
    record_payload_ingress_source = (
        record_payload_ingress_path.read_text(encoding="utf-8")
        if record_payload_ingress_path.exists()
        else ""
    )
    record_payload_ingress_header_source = (
        record_payload_ingress_header_path.read_text(encoding="utf-8")
        if record_payload_ingress_header_path.exists()
        else ""
    )
    record_batch_ingress_source = (
        record_batch_ingress_path.read_text(encoding="utf-8")
        if record_batch_ingress_path.exists()
        else ""
    )
    sample_view_source = sample_view_path.read_text(encoding="utf-8") if sample_view_path.exists() else ""
    record_queue_source = record_queue_path.read_text(encoding="utf-8") if record_queue_path.exists() else ""
    ack_window_header_source = (
        ack_window_header_path.read_text(encoding="utf-8") if ack_window_header_path.exists() else ""
    )
    ack_window_source = (
        ack_window_source_path.read_text(encoding="utf-8") if ack_window_source_path.exists() else ""
    )
    record_flow_source = record_flow_path.read_text(encoding="utf-8") if record_flow_path.exists() else ""
    protocol_abi_source = (
        protocol_abi_path.read_text(encoding="utf-8") if protocol_abi_path.exists() else ""
    )
    parser_header_source = (
        parser_header_path.read_text(encoding="utf-8") if parser_header_path.exists() else ""
    )
    parser_source = parser_source_path.read_text(encoding="utf-8") if parser_source_path.exists() else ""
    parser_layout_source = (
        parser_layout_source_path.read_text(encoding="utf-8")
        if parser_layout_source_path.exists()
        else ""
    )
    record_decoder_source = (
        record_decoder_path.read_text(encoding="utf-8") if record_decoder_path.exists() else ""
    )
    runner_source = runner_path.read_text(encoding="utf-8") if runner_path.exists() else ""
    stripped_api = strip_c_like_comments(api_source)
    stripped_runtime_types = strip_c_like_comments(runtime_types_source)
    stripped_internal = strip_c_like_comments(internal_source)
    stripped_registry = strip_c_like_comments(registry_source)
    stripped_registry_header = strip_c_like_comments(registry_header_source)
    stripped_registry_state = strip_c_like_comments(registry_state_source)
    forbidden = source_contract_violations(api_source, ZERO_OVERHEAD_ABI_FORBIDDEN_PATTERNS)
    model_type_match = re.search(
        r"typedef\s+enum\s+prm_model_type\s*\{(?P<body>.*?)\}\s*prm_model_type_t\s*;",
        stripped_api,
        flags=re.DOTALL,
    )
    model_type_body = model_type_match.group("body") if model_type_match else ""
    model_ids = {
        name: int(raw)
        for name, raw in re.findall(r"\bPRM_MODEL_([A-Z_]+)\s*=\s*(\d+)u?", model_type_body)
    }
    ops_names = [
        name
        for _, name in re.findall(
            r"RuntimeModelType::([A-Z_]+)\s*,\s*\"([A-Z_]+)\"",
            stripped_registry,
        )
    ]
    unique_ops_names = sorted(set(ops_names), key=ops_names.index)
    pointer_view = all(
        needle in stripped_api
        for needle in (
            "struct ModelInputView",
            "struct RawF32View",
            "struct BinaryPackedView",
            "const void* data",
            "uint32_t nfeat",
            "uint32_t data_bytes",
        )
    )
    function_table = all(
        needle in stripped_api
        for needle in (
            "ModelMemoryPlan (*memory_plan)(int32_t nfeat)",
            "ModelInputSchema (*input_schema)()",
            "bool (*configure)(const ModelConfigView& config)",
            "bool (*construct)",
            "ModelTrainResult (*train)(const ModelInputView& input, int32_t label)",
            "int32_t (*predict)(const ModelInputView& input)",
        )
    )
    c_model_abi = all(
        needle in api_source
        for needle in (
            'extern "C"',
            "typedef enum prm_model_type",
            "typedef struct prm_model_input_view",
            "typedef struct prm_model_input_schema",
            "typedef struct prm_model_train_result",
            "typedef struct prm_model_memory_plan",
            "typedef enum prm_model_config_extension_kind",
            "typedef struct prm_model_config",
            "typedef struct prm_model_runtime_status",
            "bool prm_model_select(uint8_t model_id)",
            "bool prm_model_configure(prm_model_config_t config)",
            "prm_model_input_schema_t prm_model_input_schema_for(uint8_t model_id)",
            "prm_model_train_result_t prm_model_train(prm_model_input_view_t input, int32_t label)",
            "int32_t prm_model_predict(prm_model_input_view_t input)",
            "prm_model_runtime_status_t prm_model_status(void)",
        )
    ) and all(
        needle in registry_source
        for needle in (
            'extern "C"',
            "bool prm_model_select(uint8_t model_id)",
            "bool prm_model_configure(prm_model_config_t config)",
            "prm_model_input_schema_t prm_model_input_schema_for(uint8_t model_id)",
            "prm_model_train_result_t prm_model_train(prm_model_input_view_t input, int32_t label)",
            "int32_t prm_model_predict(prm_model_input_view_t input)",
            "prm_model_runtime_status_t prm_model_status(void)",
        )
    )
    memory_plan_contract = all(
        needle in stripped_api
        for needle in (
            "struct ModelMemoryPlan",
            "uint32_t fast_bytes",
            "uint32_t slab_bytes",
            "uint32_t total_bytes",
        )
    ) and all(
        needle in stripped_registry
        for needle in ("sparse_memory_plan", "vanilla_memory_plan", "bo_memory_plan")
    )
    runtime_global_needles = (
        "g_selected_model",
        "g_selected_model_ops",
        "g_model_init_failed",
        "g_model_feature_count",
        "g_model_memory_bytes",
        "g_model_memory_plan",
        "g_model_storage",
        "g_active_model_slot",
        "g_cfg_tm_sparse",
        "g_cfg_tm_vanilla",
        "g_cfg_tm_bo",
    )
    runtime_state_sources = (
        stripped_internal,
        stripped_registry,
        stripped_registry_header,
        stripped_registry_state,
        lifecycle_source,
    )
    runtime_global_violations = [
        needle
        for needle in runtime_global_needles
        if any(needle in source for source in runtime_state_sources)
    ]
    explicit_runtime_context = (
        "struct ModelRuntimeContext" in stripped_internal
        and "ModelRuntimeContext& model_runtime_context()" in stripped_internal
        and "static ModelRuntimeContext ctx{}" in lifecycle_source
        and "struct ModelRegistryContext" in stripped_registry_header
        and "ModelRegistryContext& model_registry_context()" in stripped_registry_header
        and "static ModelRegistryContext ctx{}" in stripped_registry_state
        and not runtime_global_violations
    )
    packed_word_preallocation = (
        "bool tm_sparse_prepare_words(TMSparse* tm);" in sparse_header_source
        and "bool tm_bo_prepare_words(TM_BO* tm);" in bo_header_source
        and "tm_sparse_prepare_words(&core_->impl)" in sparse_wrapper_source
        and "tm_bo_prepare_words(&core_->impl)" in bo_wrapper_source
    )
    wrapper_sources = (sparse_wrapper_source, bo_wrapper_source, vanilla_wrapper_source)
    heap_wrapper_forbidden = (
        "new (std::nothrow)",
        "delete core_",
        "BOUNDS_RECORD_MALLOC(sizeof(",
    )
    heap_wrapper_violations = sorted(
        {
            needle
            for needle in heap_wrapper_forbidden
            if any(needle in source for source in wrapper_sources)
        }
    )
    inline_model_wrappers = all(
        "core_storage_" in source
        and "kCoreStorageBytes" in source
        and "new (core_storage_)" in source
        for source in wrapper_sources
    ) and not heap_wrapper_violations
    tm_arena_allocation_violations: list[str] = []
    for needle in ("utils_malloc", "utils_realloc", "malloc(", "calloc(", "realloc("):
        for rel_path, source in (
            ("src/models/tm_sparse.cpp", sparse_core_source),
            ("src/models/tm_bo.cpp", bo_core_source),
            ("src/models/tm_vanilla.cpp", vanilla_core_source),
        ):
            if needle in source:
                tm_arena_allocation_violations.append(f"{rel_path}:{needle}")
    arena_backed_tm_allocation = (
        all(
            needle in tm_alloc_source
            for needle in (
                "struct TmModelArena",
                "tm_arena_bind",
                "tm_arena_alloc",
                "tm_arena_owns_active",
            )
        )
        and all(
            needle in tm_alloc_impl_source
            for needle in (
                "TmModelArena* g_active_arena",
                "arena_region_alloc",
                "align_up",
                "prm::platform::alloc",
                "prm::platform::free_mem",
            )
        )
        and "models/tm_alloc.cpp" in cmake_source
        and all("arena_.init(plan.fast_bytes, plan.slab_bytes)" in source for source in wrapper_sources)
        and all("tm_arena_bind(&arena_)" in source for source in wrapper_sources)
        and all("arena_.release()" in source for source in wrapper_sources)
        and "bool tm_sparse_reserve(TMSparse* tm, int clauses);" in sparse_header_source
        and "bool tm_bo_reserve(TM_BO* tm, int clauses);" in bo_header_source
        and "tm_sparse_reserve(&core_->impl" in sparse_wrapper_source
        and "tm_bo_reserve(&core_->impl" in bo_wrapper_source
        and "tm_sparse_reserve(TMSparse* tm, int clauses)" in sparse_core_source
        and "tm_bo_reserve(TM_BO* tm, int clauses)" in bo_core_source
        and "tm_malloc_fast" in vanilla_core_source
        and "utils_malloc" not in vanilla_core_source
        and not tm_arena_allocation_violations
    )
    static_arena_admission = (
        "arena_plan_admitted" in lifecycle_source
        and "ctx.memory_plan = plan" in lifecycle_source
        and "ctx.memory_bytes = plan.total_bytes" in lifecycle_source
        and "ctx.measured_memory_delta_bytes" in lifecycle_source
        and "bounds_record_memory_breakdown(plan.fast_bytes, plan.slab_bytes, 0)" in lifecycle_source
        and "bounds_record_model_size(ctx.memory_bytes, 0)" in lifecycle_source
        and "measured_delta=%u" in lifecycle_source
        and "ctx.memory_bytes = static_cast<uint32_t>(psram_used + heap_used)" not in lifecycle_source
    )
    borrowed_record_payload_contract = (
        all(
            needle in stripped_runtime_types
            for needle in (
                "enum class RecordPayloadOwner",
                "struct RecordPayloadRef",
                "RecordPayloadRef payload",
                "record_entry_bind_slot_payload",
                "record_entry_clear_payload",
                "BorrowedTransportScratch",
                "SlotOwned",
            )
        )
        and "RecordPayloadRef payload" in record_payload_ingress_header_source
        and "RecordPayloadRef{" in record_payload_ingress_source
        and "RecordPayloadOwner::BorrowedTransportScratch" in record_payload_ingress_source
        and "payload.payload.owner != RecordPayloadOwner::SlotOwned" in record_payload_ingress_source
        and "memcpy(slot->data" not in record_payload_ingress_source
        and "ctx.scratch_packed, static_cast<size_t>" not in record_payload_ingress_source
        and "record_entry_bind_slot_payload(*slot" in record_payload_ingress_source
        and "record_entry_bind_slot_payload(*slot" in record_batch_ingress_source
        and "entry.payload.owner != RecordPayloadOwner::SlotOwned" in sample_view_source
        and "entry.payload.data" in sample_view_source
        and "record_entry_clear_payload(*slot)" in record_queue_source
    )
    checksumed_batch_fast_path = (
        "finish_batch_checksum" in record_batch_ingress_source
        and "ctx.frame_io.read_payload_chunk(batch_header, sizeof(batch_header), with_checksum" in record_batch_ingress_source
        and "ctx.frame_io.read_payload_chunk(&inline_label, 1, with_checksum" in record_batch_ingress_source
        and "ctx.frame_io.read_payload_chunk(&slot->label, 1, with_checksum" in record_batch_ingress_source
        and "ctx.frame_io.discard_payload(body_len, with_checksum, checksum)" in record_batch_ingress_source
        and "PayloadReadStatus::ChecksumMismatch" in record_batch_ingress_source
        and "ERR_CHECKSUM" in record_batch_ingress_source
        and "record_flow_process_inline_sample(ctx, sample, ingested, false)" in record_batch_ingress_source
        and "if (with_checksum)" not in record_batch_ingress_source.split("const uint16_t plen = h.len;", 1)[1].split("if (plen < sizeof(BatchHeader)", 1)[0]
        and "ERR_BAD_FRAME" not in record_batch_ingress_source.split("const uint16_t plen = h.len;", 1)[1].split("if (plen < sizeof(BatchHeader)", 1)[0]
    )
    adaptive_ack_window_contract = (
        all(
            needle in stripped_runtime_types
            for needle in (
                "PRM_ACK_BYTE_BUDGET",
                "PRM_ACK_LATENCY_BUDGET_MS",
                "unacked_wire_bytes",
                "first_unacked_ms",
                "byte_budget",
                "latency_budget_ms",
            )
        )
        and "uint32_t payload_bytes" in ack_window_header_source
        and "accepted_wire_bytes" in ack_window_source
        and "FRAME_HEADER_SIZE" in ack_window_source
        and "ack_due_by_budget" in ack_window_source
        and "window.unacked_wire_bytes >= window.byte_budget" in ack_window_source
        and "window.latency_budget_ms" in ack_window_source
        and "prm::platform::time_ms()" in ack_window_source
        and "reset_ack_budget(window)" in ack_window_source
        and "sample.data_len" in record_flow_source
        and "slot->payload.data_bytes" in record_payload_ingress_source
        and "record_data_bytes" in record_batch_ingress_source
    )
    generic_model_config_extension_contract = (
        all(
            needle in stripped_api
            for needle in (
                "enum class ModelConfigExtensionKind",
                "struct ModelConfigExtension",
                "struct ModelConfigView",
                "struct ModelInputSchema",
                "PRM_MODEL_CONFIG_EXTENSION_TM_RUNTIME_V1",
                "extension_kind",
                "extension_bytes",
                "const void* extension_data",
                "ModelInputSchema (*input_schema)()",
                "bool (*configure)(const ModelConfigView& config)",
            )
        )
        and all(
            needle in stripped_registry
            for needle in (
                "to_cpp_config",
                "to_c_input_schema",
                "tm_input_schema",
                "tm_configure_from_extension",
                "ops->configure",
                "ops->input_schema",
                "prm_model_input_schema_for",
            )
        )
    )
    raw_batch_zero_copy_contract = (
        "FRAME_TYPE_RECORD_RAW_BATCH" in protocol_abi_source
        and "parser_raw_f32_batch_layout_t" in parser_header_source
        and "parser_parse_raw_f32_batch_layout" in parser_header_source
        and "parser_parse_raw_f32_batch_layout(" in parser_layout_source
        and "parser_raw_f32_bytes_for_features_checked" in parser_layout_source
        and "type == FRAME_TYPE_RECORD_RAW_BATCH" in record_decoder_source
        and "type == FRAME_TYPE_RECORD_RAW_BATCH" in record_batch_ingress_source
        and "parser_parse_raw_f32_batch_layout" in record_batch_ingress_source
        and "SampleKind::RawF32Le" in record_batch_ingress_source
        and "ctx.use_inline_fast_path(raw_batch)" in record_batch_ingress_source
        and "slot->input_real = raw_batch ? 1u : 0u" in record_batch_ingress_source
        and "record_data_bytes" in record_batch_ingress_source
        and "FRAME_TYPE_RECORD_RAW_BATCH" in runner_source
        and "prepare_labeled_raw_f32_rows" in runner_source
        and "append_raw_batch_frame_from_labeled_rows" in runner_source
        and "can_use_raw_batch" in runner_source
    )
    phase_allocation_evidence = all(
        needle in bounds_header_source
        for needle in (
            "BOUNDS_ALLOC_PHASE_MODEL_INIT",
            "BOUNDS_ALLOC_PHASE_TRAIN",
            "BOUNDS_ALLOC_PHASE_TEST",
            "bounds_set_allocation_phase",
        )
    ) and all(
        needle in bounds_source
        for needle in (
            "g_bounds_allocation_phase",
            "malloc_calls_during_init++",
            "malloc_calls_during_training++",
            "malloc_calls_during_testing++",
        )
    ) and all(
        needle in tm_alloc_source
        for needle in ("BOUNDS_RECORD_MALLOC", "BOUNDS_RECORD_FREE")
    ) and all(
        needle in stripped_registry
        for needle in (
            "AllocationPhaseGuard allocation_phase(BOUNDS_ALLOC_PHASE_TRAIN)",
            "AllocationPhaseGuard allocation_phase(BOUNDS_ALLOC_PHASE_TEST)",
        )
    ) and all(
        needle in lifecycle_source
        for needle in (
            "bounds_set_allocation_phase(BOUNDS_ALLOC_PHASE_MODEL_INIT)",
            "bounds_set_allocation_phase(previous_phase)",
        )
    ) and all(
        "scratch_.init(input_dim)" in source and "new (core_storage_)" in source
        for source in wrapper_sources
    )
    hot_path_records: list[dict[str, Any]] = []
    hot_path_violations: list[str] = []
    for rel_path in MODEL_RUNTIME_NO_HEAP_HOT_PATH_FILES:
        path = project_dir / rel_path
        exists = path.exists()
        source = path.read_text(encoding="utf-8") if exists else ""
        violations = source_contract_violations(
            source, MODEL_RUNTIME_HOT_PATH_ALLOCATION_FORBIDDEN_PATTERNS
        )
        hot_path_records.append(
            {
                "path": rel_path,
                "exists": exists,
                "forbidden_patterns": violations,
            }
        )
        if not exists:
            hot_path_violations.append(f"{rel_path}:missing")
        for violation in violations:
            hot_path_violations.append(f"{rel_path}:{violation}")
    hot_path_no_heap_contract = phase_allocation_evidence and not hot_path_violations
    packed_feature_paths = all(
        needle in stripped_registry
        for needle in (
            "train_features_t",
            "predict_features_t",
            "train_packed_t",
            "predict_packed_t",
            "train_any_t",
            "predict_any_t",
        )
    ) and all(
        needle in sample_source
        for needle in ("train_packed", "train_features", "load_raw_features")
    )
    accepts_packed_count = len(
        re.findall(
            r"\{\s*RuntimeModelType::[A-Z_]+\s*,\s*\"[A-Z_]+\"\s*,\s*true\s*,",
            stripped_registry,
            flags=re.DOTALL,
        )
    )
    if not api_path.exists():
        errors.append("include/core/experiment/model_api.h is missing")
    if not sample_path.exists():
        errors.append("include/core/experiment/sample_processor.h is missing")
    if not runtime_types_path.exists():
        errors.append("include/core/experiment/runtime_types.h is missing")
    if not internal_path.exists():
        errors.append("src/core/experiment/model_runtime_internal.h is missing")
    if not registry_path.exists():
        errors.append("src/core/experiment/model_runtime_models.cpp is missing")
    if not registry_header_path.exists():
        errors.append("src/core/experiment/model_runtime_registry.h is missing")
    if not registry_source_path.exists():
        errors.append("src/core/experiment/model_runtime_registry.cpp is missing")
    for path in (
        sparse_header_path,
        bo_header_path,
        tm_alloc_path,
        bounds_header_path,
        bounds_source_path,
        sparse_wrapper_path,
        bo_wrapper_path,
        vanilla_wrapper_path,
        sparse_core_path,
        bo_core_path,
        vanilla_core_path,
        tm_alloc_impl_path,
        cmake_path,
        lifecycle_path,
        record_payload_ingress_path,
        record_payload_ingress_header_path,
        record_batch_ingress_path,
        sample_view_path,
        record_queue_path,
        ack_window_header_path,
        ack_window_source_path,
        record_flow_path,
        protocol_abi_path,
        parser_header_path,
        parser_source_path,
        parser_layout_source_path,
        record_decoder_path,
        runner_path,
    ):
        if not path.exists():
            errors.append(f"{path.relative_to(project_dir).as_posix()} is missing")
    if forbidden:
        errors.append("model_api.h violates zero-overhead model ABI contract: " + ",".join(forbidden))
    if not pointer_view:
        errors.append("model API must expose pointer-and-length ModelInputView")
    if not function_table:
        errors.append("model API must expose function-pointer ModelRuntimeOps table")
    if not c_model_abi:
        errors.append("model API must expose C ABI for select/config/train/predict/status")
    if not memory_plan_contract:
        errors.append("model API must expose deterministic per-model memory-plan contract")
    if not explicit_runtime_context:
        errors.append("model runtime mutable state must be held in explicit context objects")
    if not packed_word_preallocation:
        errors.append("packed TM model paths must preallocate xwords during construction")
    if not inline_model_wrappers:
        errors.append("model wrappers must use inline core storage instead of heap-backed wrappers")
    if not arena_backed_tm_allocation:
        errors.append("TM model buffers must use deterministic arena-backed allocation")
    if not static_arena_admission:
        errors.append("model admission must use exact arena memory plans instead of heap deltas")
    if not borrowed_record_payload_contract:
        errors.append("queued record payloads must use explicit borrowed/slot-owned descriptors")
    if not checksumed_batch_fast_path:
        errors.append("checksumed record batches must remain compatible with the fast path")
    if not adaptive_ack_window_contract:
        errors.append("ACK/window policy must be byte-budget and latency adaptive")
    if not generic_model_config_extension_contract:
        errors.append("model ABI must expose generic input schemas and opaque config extension blocks")
    if not raw_batch_zero_copy_contract:
        errors.append("raw on-device runs must support deterministic checksumed raw-f32 batch frames")
    if not phase_allocation_evidence:
        errors.append("model runtime must expose phase-specific init/train/test allocation counters")
    if not hot_path_no_heap_contract:
        errors.append("model runtime train/test/sample hot paths must be allocation-free after init")
    if not packed_feature_paths:
        errors.append("model runtime must expose packed and feature dispatch paths")
    missing_ops = sorted(set(model_ids) - set(unique_ops_names))
    if missing_ops:
        errors.append("model IDs missing runtime ops entries: " + ",".join(missing_ops))
    return {
        "status": "ok" if not errors else "failed",
        "source": "model_api.h+sample_processor.h+model_runtime_models.cpp",
        "model_count": len(unique_ops_names),
        "model_ids": model_ids,
        "ops_table_model_names": unique_ops_names,
        "pointer_length_input_view": pointer_view,
        "function_pointer_ops_table": function_table,
        "c_model_abi": c_model_abi,
        "memory_plan_contract": memory_plan_contract,
        "explicit_runtime_context": explicit_runtime_context,
        "runtime_global_violations": runtime_global_violations,
        "inline_model_wrappers": inline_model_wrappers,
        "heap_wrapper_violations": heap_wrapper_violations,
        "arena_backed_tm_allocation": arena_backed_tm_allocation,
        "tm_arena_allocation_violations": tm_arena_allocation_violations,
        "static_arena_admission": static_arena_admission,
        "borrowed_record_payload_contract": borrowed_record_payload_contract,
        "checksumed_batch_fast_path": checksumed_batch_fast_path,
        "adaptive_ack_window_contract": adaptive_ack_window_contract,
        "generic_model_config_extension_contract": generic_model_config_extension_contract,
        "raw_batch_zero_copy_contract": raw_batch_zero_copy_contract,
        "packed_word_preallocation": packed_word_preallocation,
        "phase_allocation_evidence": phase_allocation_evidence,
        "hot_path_no_heap_contract": hot_path_no_heap_contract,
        "hot_path_no_heap_policy": "train/test/sample ingress files must not call heap APIs, owning new/delete, or allocating STL containers; MEMPROF v2 must prove zero train/test allocations at runtime",
        "hot_path_no_heap_checked_files": hot_path_records,
        "hot_path_allocation_violations": hot_path_violations,
        "packed_and_feature_paths": packed_feature_paths,
        "accepts_packed_bits_count": accepts_packed_count,
        "forbidden_public_abi_patterns": forbidden,
        "errors": errors,
    }

def first_present(cfg: dict[str, Any], keys: list[str]) -> Any:
    for key in keys:
        value = cfg.get(key)
        if value:
            return value
    return None

def framework_abi_for_env(env: Any) -> str | None:
    env_text = str(env or "").lower()
    if env_text.startswith("prm_esp32_") and env_text.endswith("_fast_tm_lean"):
        return FIRMWARE_ABI_ESPIDF_MINIMAL
    if "espidf" in env_text or "esp_idf" in env_text or "idf_minimal" in env_text:
        return FIRMWARE_ABI_ESPIDF_MINIMAL
    if "arduino" in env_text:
        return FIRMWARE_ABI_LEGACY_ARDUINO
    return None

def selected_firmware_env(cfg: dict[str, Any], profile: str) -> tuple[str | None, str]:
    if profile == "tm_lean":
        env = first_present(
            cfg,
            [
                "espidf_minimal_optimized_pio_env",
                "espidf_minimal_pio_env",
                "espidf_optimized_pio_env",
                "optimized_espidf_pio_env",
                "optimized_pio_env_espidf",
                "benchmark_pio_env",
                "optimized_pio_env",
            ],
        )
        if env:
            return str(env), "optimized"
    env = first_present(
        cfg,
        [
            "espidf_minimal_pio_env",
            "espidf_pio_env",
            "pio_env_espidf",
            "pio_env",
        ],
    )
    return (str(env), "base") if env else (None, "missing")

def firmware_framework_abi(cfg: dict[str, Any]) -> str:
    explicit = cfg.get("firmware_framework_abi") or cfg.get("framework_abi") or cfg.get("firmware_abi")
    if explicit:
        return str(explicit)
    return framework_abi_for_env(cfg.get("pio_env")) or FIRMWARE_ABI_LEGACY_ARDUINO

def parse_sdkconfig_flags(path: Path) -> dict[str, str | None]:
    flags: dict[str, str | None] = {}
    if not path.exists():
        return flags
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line.startswith("# ") and line.endswith(" is not set"):
            flags[line.split(" ", 2)[1]] = None
        elif "=" in line and not line.startswith("#"):
            key, value = line.split("=", 1)
            flags[key.strip()] = value.strip()
    return flags

def sdkconfig_env_to_target(env_name: str) -> str:
    match = re.search(r"prm_(esp32_[a-z0-9]+)_", env_name)
    return match.group(1).replace("_", "") if match else env_name

def verify_lean_sdkconfig_contract(project_dir: Path = PROJECT) -> dict[str, Any]:
    """Verify generated configs keep radios, TLS, console, and coredump disabled."""
    files: list[dict[str, Any]] = []
    errors: list[str] = []
    required_files = [project_dir / "sdkconfig.defaults"]
    required_files.extend(project_dir / f"sdkconfig.{env}" for env in sorted(REQUIRED_ESPIDF_ENVS))
    required_files.extend(project_dir / f"sdkconfig.defaults.{sdkconfig_env_to_target(env)}" for env in sorted(REQUIRED_ESPIDF_ENVS))

    seen_paths: set[Path] = set()
    for path in required_files:
        if path in seen_paths:
            continue
        seen_paths.add(path)
        exists = path.exists()
        flags = parse_sdkconfig_flags(path)
        enabled_forbidden: list[str] = []
        missing_disabled: list[str] = []
        missing_required: list[str] = []
        wrong_required: dict[str, str | None] = {}
        if not exists:
            errors.append(f"{rel(path)} is missing")
        else:
            for name in sorted(LEAN_SDKCONFIG_DISABLED_FLAGS):
                sentinel = "__missing__"
                value = flags.get(name, sentinel)
                if value == sentinel:
                    missing_disabled.append(name)
                elif value not in (None, "n", "false", "0"):
                    enabled_forbidden.append(name)
            for name, expected in sorted(LEAN_SDKCONFIG_REQUIRED_FLAGS.items()):
                sentinel = "__missing__"
                value = flags.get(name, sentinel)
                if value == sentinel:
                    missing_required.append(name)
                elif value != expected:
                    wrong_required[name] = value
            for name in enabled_forbidden:
                errors.append(f"{rel(path)} enables forbidden lean flag {name}")
            for name in missing_required:
                errors.append(f"{rel(path)} missing required lean flag {name}")
            for name, value in wrong_required.items():
                errors.append(f"{rel(path)} has {name}={value}, expected {LEAN_SDKCONFIG_REQUIRED_FLAGS[name]}")
        files.append(
            {
                "path": rel(path),
                "exists": exists,
                "sha256": sha256_file(path) if exists else None,
                "disabled_flag_count": len(LEAN_SDKCONFIG_DISABLED_FLAGS),
                "required_flag_count": len(LEAN_SDKCONFIG_REQUIRED_FLAGS),
                "enabled_forbidden_flags": enabled_forbidden,
                "missing_disabled_flags": missing_disabled,
                "missing_required_flags": missing_required,
                "wrong_required_flags": wrong_required,
                "status": "ok" if exists and not enabled_forbidden and not missing_required and not wrong_required else "failed",
            }
        )
    return {
        "schema": "esp32-paper-lean-sdkconfig-contract.v1",
        "status": "ok" if not errors else "failed",
        "required_envs": sorted(REQUIRED_ESPIDF_ENVS),
        "file_count": len(files),
        "ok_file_count": sum(1 for item in files if item["status"] == "ok"),
        "disabled_flags": sorted(LEAN_SDKCONFIG_DISABLED_FLAGS),
        "required_flags": dict(sorted(LEAN_SDKCONFIG_REQUIRED_FLAGS.items())),
        "files": files,
        "errors": errors,
    }

def direct_idf_build_info_contract(project_dir: Path = PROJECT) -> dict[str, Any]:
    """Verify direct idf.py can satisfy the strict src + __pio_env component list."""
    top_cmake = project_dir / "CMakeLists.txt"
    shim_script = project_dir / "scripts" / "prm_direct_idf_shim.py"
    source = top_cmake.read_text(encoding="utf-8") if top_cmake.exists() else ""
    script_source = shim_script.read_text(encoding="utf-8") if shim_script.exists() else ""
    errors: list[str] = []
    if "set(COMPONENTS src __pio_env)" not in source:
        errors.append("top-level CMakeLists.txt must keep set(COMPONENTS src __pio_env)")
    if "EXTRA_COMPONENT_DIRS" in source:
        errors.append("top-level CMakeLists.txt must not relax component discovery with EXTRA_COMPONENT_DIRS")
    if not shim_script.exists():
        errors.append("scripts/prm_direct_idf_shim.py is missing")
    else:
        for needle in (
            'SHIM_COMPONENT = "__pio_env"',
            "idf_component_register()",
            "-DIDF_EXTRA_COMPONENT_DIRS=",
            "-DPRM_TM_ONLY=ON",
        ):
            if needle not in script_source:
                errors.append(f"scripts/prm_direct_idf_shim.py must contain {needle}")
    command = [
        "python3",
        rel(shim_script),
        "--shim-root",
        ".direct-idf-shim",
    ]
    return {
        "schema": "esp32-paper-direct-idf-build-info-contract.v1",
        "status": "ok" if not errors else "failed",
        "strict_components": ["src", "__pio_env"],
        "shim_component": "__pio_env",
        "shim_strategy": "external_empty_build_info_component",
        "relaxes_project_components": False,
        "top_cmake": rel(top_cmake),
        "top_cmake_sha256": sha256_file(top_cmake),
        "shim_script": rel(shim_script),
        "shim_script_sha256": sha256_file(shim_script),
        "generate_command": " ".join(command),
        "idf_command_template": "idf.py -DIDF_EXTRA_COMPONENT_DIRS=<shim-root> -DPRM_TM_ONLY=ON build",
        "errors": errors,
    }

def verify_espidf_only_firmware_contract(project_dir: Path = PROJECT) -> dict[str, Any]:
    """Fast guardrail for the minimal ESP-IDF-only firmware architecture."""
    platformio_path = project_dir / "platformio.ini"
    errors: list[str] = []
    if not platformio_path.exists():
        return {
            "status": "failed",
            "platformio": str(platformio_path),
            "errors": ["platformio.ini is missing"],
        }
    text = platformio_path.read_text(encoding="utf-8")
    envs = re.findall(r"^\[env:([^\]]+)\]", text, flags=re.MULTILINE)
    default_match = re.search(r"^\s*default_envs\s*=\s*(?P<body>.*?)(?=^\S|\Z)", text, flags=re.MULTILINE | re.DOTALL)
    default_envs: list[str] = []
    if default_match:
        default_envs = [
            line.strip()
            for line in default_match.group("body").splitlines()
            if line.strip() and not line.strip().startswith(";")
        ]
    framework_values = [
        match.group(1).strip().lower()
        for match in re.finditer(r"^\s*framework\s*=\s*([^\n;]+)", text, flags=re.MULTILINE)
    ]
    if set(envs) != REQUIRED_ESPIDF_ENVS:
        errors.append(
            "platformio envs must be exactly "
            + ",".join(sorted(REQUIRED_ESPIDF_ENVS))
        )
    if set(default_envs) != REQUIRED_ESPIDF_ENVS:
        errors.append(
            "platformio default_envs must be exactly "
            + ",".join(sorted(REQUIRED_ESPIDF_ENVS))
        )
    if not framework_values or any(value != "espidf" for value in framework_values):
        errors.append("all PlatformIO framework declarations must be espidf")
    lowered = text.lower()
    if "framework = arduino" in lowered or "arduinoespressif" in lowered:
        errors.append("Arduino framework references are forbidden in active platformio.ini")

    blockers = [
        project_dir / "src" / "core" / "main.cpp",
        project_dir / "src" / "core" / "experiment" / "model_runtime_internal.h",
    ]
    blocker_records = []
    for path in blockers:
        exists = path.exists()
        source = path.read_text(encoding="utf-8") if exists else ""
        has_blocker = "#if defined(ARDUINO)" in source and "#error" in source and "ESP-IDF-only" in source
        blocker_records.append({"path": rel(path), "exists": exists, "arduino_blocker": has_blocker})
        if not has_blocker:
            errors.append(f"{rel(path)} must keep a compile-time ARDUINO blocker")

    zero_overhead_contract = zero_overhead_firmware_contract(project_dir)
    errors.extend(zero_overhead_contract["errors"])
    model_contract = model_runtime_contract(project_dir)
    errors.extend(model_contract["errors"])
    module_boundaries = firmware_module_boundaries_contract(project_dir)
    errors.extend(module_boundaries["errors"])
    lean_sdkconfig = verify_lean_sdkconfig_contract(project_dir)
    errors.extend(lean_sdkconfig["errors"])
    direct_idf = direct_idf_build_info_contract(project_dir)
    errors.extend(direct_idf["errors"])
    transport_abi = transport_abi_schema_record()
    contract_hashes = {
        "platformio_ini_sha256": sha256_file(platformio_path),
        "zero_overhead_abi_sha256": stable_json_sha256(zero_overhead_contract),
        "model_runtime_contract_sha256": stable_json_sha256(model_contract),
        "module_boundaries_sha256": stable_json_sha256(module_boundaries),
        "lean_sdkconfig_sha256": stable_json_sha256(lean_sdkconfig),
        "direct_idf_build_info_sha256": stable_json_sha256(direct_idf),
        "transport_abi_schema_sha256": transport_abi.get("schema_sha256"),
        "transport_abi_manifest_sha256": transport_abi.get("manifest_sha256"),
        "firmware_contract_payload_sha256": stable_json_sha256(
            {
                "platformio_ini_sha256": sha256_file(platformio_path),
                "zero_overhead_abi": zero_overhead_contract,
                "model_runtime_contract": model_contract,
                "module_boundaries": module_boundaries,
                "lean_sdkconfig": lean_sdkconfig,
                "direct_idf_build_info": direct_idf,
                "required_envs": sorted(REQUIRED_ESPIDF_ENVS),
                "envs": sorted(envs),
                "default_envs": sorted(default_envs),
                "framework_values": framework_values,
            }
        ),
    }

    status = "ok" if not errors else "failed"
    return {
        "status": status,
        "schema": "esp32-paper-firmware-contract.v1",
        "framework": "espidf" if status == "ok" else None,
        "required_envs": sorted(REQUIRED_ESPIDF_ENVS),
        "envs": sorted(envs),
        "default_envs": sorted(default_envs),
        "framework_values": framework_values,
        "compile_time_blockers": blocker_records,
        "zero_overhead_abi": zero_overhead_contract,
        "model_runtime_contract": model_contract,
        "module_boundaries": module_boundaries,
        "lean_sdkconfig": lean_sdkconfig,
        "direct_idf_build_info": direct_idf,
        "contract_hashes": contract_hashes,
        "errors": errors,
    }

def platformio_flash_budgets(project_dir: Path = PROJECT) -> dict[str, int]:
    """Return board_upload.maximum_size per active PlatformIO env."""
    global _FLASH_BUDGET_CACHE
    if project_dir == _pw.PROJECT and _FLASH_BUDGET_CACHE is not None:
        return dict(_FLASH_BUDGET_CACHE)
    platformio_path = project_dir / "platformio.ini"
    if not platformio_path.exists():
        return {}
    budgets: dict[str, int] = {}
    current_env: str | None = None
    for raw_line in platformio_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        env_match = re.match(r"\[env:([^\]]+)\]", line)
        if env_match:
            current_env = env_match.group(1)
            continue
        if current_env and line.startswith("board_upload.maximum_size"):
            _, value = line.split("=", 1)
            try:
                budgets[current_env] = int(value.strip())
            except ValueError:
                continue
    if project_dir == _pw.PROJECT:
        _FLASH_BUDGET_CACHE = dict(budgets)
    return budgets

def _parse_platformio_integer(value: str) -> int | None:
    text = value.strip().rstrip("Ll")
    try:
        return int(text)
    except ValueError:
        return None

def platformio_env_capabilities(project_dir: Path = PROJECT) -> dict[str, dict[str, Any]]:
    """Return static build-profile capabilities per active PlatformIO env."""
    global _PLATFORMIO_CAPABILITY_CACHE
    if project_dir == _pw.PROJECT and _PLATFORMIO_CAPABILITY_CACHE is not None:
        return {name: dict(values) for name, values in _PLATFORMIO_CAPABILITY_CACHE.items()}
    platformio_path = project_dir / "platformio.ini"
    if not platformio_path.exists():
        return {}
    caps: dict[str, dict[str, Any]] = {}
    current_env: str | None = None
    for raw_line in platformio_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        env_match = re.match(r"\[env:([^\]]+)\]", line)
        if env_match:
            current_env = env_match.group(1)
            caps.setdefault(current_env, {})
            continue
        if not current_env or "=" not in line or line.startswith(";"):
            continue
        key, raw_value = [part.strip() for part in line.split("=", 1)]
        value = raw_value.split(";", 1)[0].strip()
        if key == "board_build.mcu":
            caps[current_env]["mcu"] = value
        elif key == "board_build.f_cpu":
            hz = _parse_platformio_integer(value)
            if hz:
                caps[current_env]["configured_cpu_frequency_hz"] = hz
                caps[current_env]["configured_cpu_frequency_mhz"] = hz / 1_000_000.0
        elif key == "board_build.psram_type":
            caps[current_env]["configured_psram_mode"] = value
        elif key == "board_upload.maximum_size":
            size = _parse_platformio_integer(value)
            if size:
                caps[current_env]["flash_budget_bytes"] = size
    if project_dir == _pw.PROJECT:
        _PLATFORMIO_CAPABILITY_CACHE = {name: dict(values) for name, values in caps.items()}
    return caps

def apply_firmware_profile(devices: dict[str, dict[str, Any]], workload: ESP32PaperWorkload) -> dict[str, dict[str, Any]]:
    profile = firmware_profile_for_workload(workload)
    out: dict[str, dict[str, Any]] = {}
    for name, cfg in devices.items():
        selected = dict(cfg)
        selected["base_pio_env"] = selected.get("pio_env")
        selected["firmware_profile"] = profile
        env, env_source = selected_firmware_env(selected, profile)
        if env:
            selected["pio_env"] = env
        selected["firmware_env_source"] = env_source
        selected["firmware_framework_abi"] = firmware_framework_abi(selected)
        selected["firmware_framework"] = (
            "espidf" if selected["firmware_framework_abi"] == FIRMWARE_ABI_ESPIDF_MINIMAL else "arduino"
        )
        out[name] = selected
    return out

def check_device_mapping(project: dict[str, Any], devices: dict[str, dict[str, Any]]) -> dict[str, Any]:
    rig = {item["id"]: item for item in load_json(_pw.DEVICES_FILE)["devices"]}
    out: dict[str, Any] = {}
    manifest_ports: dict[str, list[str]] = {}
    dashboard_ports: dict[str, list[str]] = {}
    for name, cfg in devices.items():
        manifest_ports.setdefault(str(cfg.get("serial_port")), []).append(name)
        rig_cfg = rig.get(cfg["dashboard_device_id"])
        if rig_cfg and rig_cfg.get("serial_port"):
            dashboard_ports.setdefault(str(rig_cfg.get("serial_port")), []).append(cfg["dashboard_device_id"])
    manifest_dupes = {port: names for port, names in manifest_ports.items() if port and len(names) > 1}
    dashboard_dupes = {port: names for port, names in dashboard_ports.items() if port and len(names) > 1}
    if manifest_dupes:
        raise RuntimeError(f"Duplicate manifest serial ports: {manifest_dupes}")
    if dashboard_dupes:
        raise RuntimeError(f"Duplicate dashboard serial ports: {dashboard_dupes}")
    for name, cfg in devices.items():
        rig_cfg = rig.get(cfg["dashboard_device_id"])
        same = bool(rig_cfg) and all(
            [
                rig_cfg.get("chip") == cfg.get("chip"),
                rig_cfg.get("serial_port") == cfg.get("serial_port"),
                rig_cfg.get("baud") == cfg.get("console_baud"),
                rig_cfg.get("runner_baud") == cfg.get("runner_baud"),
                rig_cfg.get("flash_baud") == cfg.get("flash_baud"),
            ]
        )
        serial_port_present = Path(cfg["serial_port"]).exists()
        out[name] = {
            "status": "ok" if same else "mismatch",
            "manifest": cfg,
            "dashboard": rig_cfg,
            "serial_port_present": serial_port_present,
        }
        if not same:
            raise RuntimeError(f"Manifest/dashboard mapping mismatch for {name}")
        if not serial_port_present:
            raise RuntimeError(f"Serial port for {name} is not present: {cfg['serial_port']}")
    return out

def check_serial_preflight(device_manager, devices: dict[str, dict[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name, cfg in devices.items():
        status = device_manager.status(cfg["dashboard_device_id"])
        owner = status.get("serial_owner")
        busy = bool(owner and owner.get("owner") != "console")
        flashing = bool(status.get("flashing"))
        out[name] = {
            "status": "busy" if busy or flashing else "ok",
            "dashboard_device_id": cfg["dashboard_device_id"],
            "serial_port": cfg.get("serial_port"),
            "serial_owner": owner,
            "console_open": bool(status.get("console_open")),
            "flashing": flashing,
        }
        if busy:
            detail = f": {owner.get('detail')}" if owner and owner.get("detail") else ""
            raise RuntimeError(f"Serial for {name} is busy before workload start: {owner.get('owner')}{detail}")
        if flashing:
            raise RuntimeError(f"{name} is already flashing before workload start")
    return out

def serial_availability_snapshot(devices: dict[str, dict[str, Any]]) -> dict[str, Any]:
    ports = _pw.list_serial_ports()
    available = [str(p.get("device")) for p in ports if p.get("device")]
    expected = [str(cfg.get("serial_port")) for cfg in devices.values() if cfg.get("serial_port")]
    expected_set = set(expected)
    available_set = set(available)
    missing = sorted(expected_set - available_set)
    ch9344_available = sorted(port for port in available if "ttyCH9344USB" in port)
    ch9344_expected = sorted(port for port in expected if "ttyCH9344USB" in port)
    ch9344_extra = sorted(set(ch9344_available) - set(ch9344_expected))
    return {
        "status": "ok" if not missing else "missing",
        "expected_ports": expected,
        "available_ports": available,
        "missing_expected_ports": missing,
        "ch9344_expected_ports": ch9344_expected,
        "ch9344_available_ports": ch9344_available,
        "ch9344_extra_ports": ch9344_extra,
        "port_details": ports,
    }

def staged_name(project: dict[str, Any], device: str, env: str, source: str) -> str:
    stem = source.replace(".bin", "")
    return f"esp32_paper-{project['revision'][:7]}-{device}-{env}-{stem}.bin"

def required_flash_address(cfg: dict[str, Any], key: str) -> str:
    value = cfg.get(key)
    if not value:
        raise RuntimeError(f"Missing required flash layout field: {key}")
    return str(value)

def flash_layout(cfg: dict[str, Any]) -> list[tuple[str, str]]:
    layout = [
        (required_flash_address(cfg, "bootloader_flash_address"), "bootloader.bin"),
        (cfg.get("partition_table_flash_address", "0x8000"), "partitions.bin"),
    ]
    if firmware_framework_abi(cfg) != FIRMWARE_ABI_ESPIDF_MINIMAL:
        layout.append((cfg.get("boot_app0_flash_address", "0xe000"), "boot_app0.bin"))
    layout.append((cfg.get("dashboard_flash_address", "0x10000"), "firmware.bin"))
    return layout

def flash_source_path(build_dir: Path, source: str, cfg: dict[str, Any]) -> Path:
    if source == "boot_app0.bin":
        return Path(cfg.get("boot_app0_path") or ARDUINO_BOOT_APP0)
    return build_dir / source

def build_cache_fingerprint(
    project: dict[str, Any],
    device: str,
    cfg: dict[str, Any],
    source_fingerprint: dict[str, Any] | None = None,
) -> dict[str, Any]:
    source_fingerprint = source_fingerprint or firmware_source_fingerprint(_pw.PROJECT)
    source_summary = firmware_source_summary(source_fingerprint)
    firmware_contract = _pw.verify_espidf_only_firmware_contract(_pw.PROJECT)
    firmware_contract_hashes = (
        firmware_contract.get("contract_hashes")
        if isinstance(firmware_contract.get("contract_hashes"), dict)
        else {}
    )
    firmware_contract_payload_sha256 = (
        firmware_contract_hashes.get("firmware_contract_payload_sha256")
        or stable_json_sha256(firmware_contract)
    )
    transport_abi = transport_abi_schema_record()
    device_profiles = device_profiles_schema_record()
    metric_catalog = metric_catalog_schema_record()
    requirement_trace = requirement_trace_schema_record()
    firmware_contract_schema = firmware_contract_schema_record()
    compatibility_inputs = {
        "firmware_contract_schema_sha256": firmware_contract_schema.get("sha256"),
        "firmware_contract_payload_sha256": firmware_contract_payload_sha256,
        "firmware_contract_status": firmware_contract.get("status"),
        "transport_abi_schema_sha256": transport_abi.get("schema_sha256"),
        "transport_abi_manifest_sha256": transport_abi.get("manifest_sha256"),
        "device_profiles_schema_sha256": device_profiles.get("schema_sha256"),
        "device_profiles_manifest_sha256": device_profiles.get("manifest_sha256"),
        "metric_catalog_schema_sha256": metric_catalog.get("schema_sha256"),
        "metric_catalog_manifest_sha256": metric_catalog.get("manifest_sha256"),
        "requirement_trace_schema_sha256": requirement_trace.get("schema_sha256"),
        "requirement_trace_manifest_sha256": requirement_trace.get("manifest_sha256"),
        "firmware_framework_abi": cfg.get("firmware_framework_abi"),
        "firmware_profile": cfg.get("firmware_profile"),
        "pio_env": cfg.get("pio_env"),
    }
    compatibility_sha256 = stable_json_sha256(compatibility_inputs)
    inputs = {
        "project_revision": project.get("revision"),
        "project_git_sha": git_read(_pw.PROJECT, ["rev-parse", "HEAD"]),
        "repo_git_sha": git_read(PROJECT_ROOT, ["rev-parse", "HEAD"]),
        "firmware_source_sha256": source_summary["sha256"],
        "firmware_source_file_count": source_summary["file_count"],
        "compatibility_sha256": compatibility_sha256,
        "device": device,
        "pio_env": cfg.get("pio_env"),
        "firmware_profile": cfg.get("firmware_profile"),
        "firmware_framework_abi": cfg.get("firmware_framework_abi"),
        "patches": project.get("patches", []),
    }
    return {
        "algorithm": "esp32-paper-build-cache-v1",
        "input_sha256": stable_json_sha256(inputs),
        "inputs": inputs,
        "firmware_source": source_summary,
        "compatibility": {
            "schema": "esp32-paper-build-cache-compatibility.v1",
            "sha256": compatibility_sha256,
            "inputs": compatibility_inputs,
        },
    }

def cached_firmware_artifacts(project: dict[str, Any], device: str, cfg: dict[str, Any]) -> list[dict[str, Any]]:
    build_dir = _pw.PROJECT / ".pio" / "build" / cfg["pio_env"]
    artifacts: list[dict[str, Any]] = []
    for address, source in flash_layout(cfg):
        src = flash_source_path(build_dir, source, cfg)
        dest = _pw.FIRMWARE_DIR / staged_name(project, device, cfg["pio_env"], source)
        record = artifact_record(src if src.exists() else dest)
        artifacts.append({"address": address, "source": source, "record": record})
    return artifacts

def build_evidence_path(cfg: dict[str, Any]) -> Path:
    return _pw.PROJECT / ".pio" / "build" / cfg["pio_env"] / BUILD_EVIDENCE_FILE

def load_build_evidence(cfg: dict[str, Any]) -> dict[str, Any] | None:
    path = build_evidence_path(cfg)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None

def artifact_freshness_status(
    decision_input_sha256: str,
    artifacts: list[dict[str, Any]],
    evidence: dict[str, Any] | None,
) -> dict[str, Any]:
    if not evidence:
        return {
            "status": "unproven",
            "reason": "missing_build_evidence",
            "source_matched": None,
            "artifact_hashes_matched": None,
        }
    source_matched = evidence.get("input_sha256") == decision_input_sha256
    recorded_artifacts = {
        (item.get("address"), item.get("source")): item
        for item in evidence.get("artifacts", [])
        if isinstance(item, dict)
    }
    artifact_matches: list[bool] = []
    for artifact in artifacts:
        key = (artifact.get("address"), artifact.get("source"))
        recorded = recorded_artifacts.get(key)
        current = artifact.get("record") if isinstance(artifact.get("record"), dict) else {}
        artifact_matches.append(
            bool(recorded)
            and recorded.get("sha256") == current.get("sha256")
            and recorded.get("size_bytes") == current.get("size_bytes")
        )
    artifacts_matched = bool(artifact_matches) and all(artifact_matches)
    if source_matched and artifacts_matched:
        status = "source_matched"
        reason = "build_evidence_matches_source_and_artifacts"
    elif not source_matched:
        status = "stale_source"
        reason = "build_evidence_input_sha256_mismatch"
    else:
        status = "stale_artifact"
        reason = "build_evidence_artifact_hash_mismatch"
    return {
        "status": status,
        "reason": reason,
        "source_matched": source_matched,
        "artifact_hashes_matched": artifacts_matched,
        "evidence_path": evidence.get("path"),
    }

def write_build_evidence(
    project: dict[str, Any],
    device: str,
    cfg: dict[str, Any],
    source_fingerprint: dict[str, Any],
    build_record: dict[str, Any],
) -> dict[str, Any]:
    fingerprint = build_cache_fingerprint(project, device, cfg, source_fingerprint)
    artifacts = cached_firmware_artifacts(project, device, cfg)
    path = build_evidence_path(cfg)
    evidence = {
        "schema": "esp32-paper-build-evidence.v1",
        "path": rel(path),
        "created_at": now_iso(),
        "device": device,
        "pio_env": cfg.get("pio_env"),
        "input_sha256": fingerprint["input_sha256"],
        "firmware_source": fingerprint["firmware_source"],
        "artifacts": [
            {
                "address": item.get("address"),
                "source": item.get("source"),
                **(item.get("record") if isinstance(item.get("record"), dict) else {}),
            }
            for item in artifacts
        ],
        "build": {
            "status": build_record.get("status"),
            "returncode": build_record.get("returncode"),
            "duration_s": build_record.get("duration_s"),
            "command": build_record.get("command"),
        },
    }
    path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    return evidence

def build_cache_decision(
    project: dict[str, Any],
    device: str,
    cfg: dict[str, Any],
    *,
    no_build: bool,
    source_fingerprint: dict[str, Any] | None = None,
) -> dict[str, Any]:
    fingerprint = build_cache_fingerprint(project, device, cfg, source_fingerprint)
    artifacts = cached_firmware_artifacts(project, device, cfg)
    complete = all(item["record"].get("exists") and item["record"].get("sha256") for item in artifacts)
    evidence = load_build_evidence(cfg)
    freshness = artifact_freshness_status(fingerprint["input_sha256"], artifacts, evidence)
    flash_ready = bool(complete and freshness["status"] == "source_matched")
    reuse_ready = bool(flash_ready)
    return {
        **fingerprint,
        "status": "reused" if reuse_ready else "build_required",
        "reason": (
            "source_matched_artifacts_reused"
            if reuse_ready and not no_build
            else "no_build_with_source_matched_artifacts"
            if reuse_ready and no_build
            else "build_required_for_current_source_proof"
            if complete
            else "build_requested_or_missing_artifacts"
        ),
        "artifact_freshness": freshness,
        "artifact_freshness_status": freshness["status"],
        "artifact_count": len(artifacts),
        "complete_artifacts": complete,
        "flash_ready": flash_ready,
        "no_build_requested": no_build,
        "build_skipped": reuse_ready,
        "build_skip_reason": (
            "source_matched_build_cache_hit"
            if reuse_ready and not no_build
            else "source_matched_artifacts_reused"
            if reuse_ready
            else "build_required_to_refresh_artifact_evidence"
        ),
        "reuse_policy": "reuse requires complete artifacts plus source-matched prm_build_evidence input_sha256 and artifact hashes",
        "artifacts": artifacts,
    }

def build_cache_decision_summary(decision: dict[str, Any]) -> dict[str, Any]:
    return {
        "algorithm": decision["algorithm"],
        "cache_key_formula": "sha256(stable_json(build_cache_inputs))",
        "status": decision["status"],
        "input_sha256": decision["input_sha256"],
        "complete_artifacts": decision["complete_artifacts"],
        "flash_ready": decision["flash_ready"],
        "no_build_requested": decision["no_build_requested"],
        "build_skipped": decision["build_skipped"],
        "build_skip_reason": decision["build_skip_reason"],
        "reuse_policy": decision["reuse_policy"],
        "artifact_count": decision["artifact_count"],
        "artifact_freshness_status": decision["artifact_freshness_status"],
        "compatibility_sha256": decision["compatibility"]["sha256"],
        "firmware_contract_schema_sha256": decision["compatibility"]["inputs"]["firmware_contract_schema_sha256"],
        "firmware_contract_payload_sha256": decision["compatibility"]["inputs"]["firmware_contract_payload_sha256"],
        "transport_abi_schema_sha256": decision["compatibility"]["inputs"]["transport_abi_schema_sha256"],
        "transport_abi_manifest_sha256": decision["compatibility"]["inputs"]["transport_abi_manifest_sha256"],
        "device_profiles_schema_sha256": decision["compatibility"]["inputs"]["device_profiles_schema_sha256"],
        "device_profiles_manifest_sha256": decision["compatibility"]["inputs"]["device_profiles_manifest_sha256"],
        "metric_catalog_schema_sha256": decision["compatibility"]["inputs"]["metric_catalog_schema_sha256"],
        "metric_catalog_manifest_sha256": decision["compatibility"]["inputs"]["metric_catalog_manifest_sha256"],
        "requirement_trace_schema_sha256": decision["compatibility"]["inputs"]["requirement_trace_schema_sha256"],
        "requirement_trace_manifest_sha256": decision["compatibility"]["inputs"]["requirement_trace_manifest_sha256"],
        "firmware_source_sha256": decision["firmware_source"]["sha256"],
        "firmware_source_file_count": decision["firmware_source"]["file_count"],
    }

def verification_cache_status(devices_cache: dict[str, Any]) -> str:
    summaries = [item for item in devices_cache.values() if isinstance(item, dict)]
    if not summaries:
        return "missing"
    return "reused" if all(item.get("status") == "reused" for item in summaries) else "build_required"

def update_build_cache_report(
    report: dict[str, Any],
    project: dict[str, Any],
    device: str,
    cfg: dict[str, Any],
    *,
    no_build: bool,
    source_fingerprint: dict[str, Any],
) -> dict[str, Any]:
    decision = build_cache_decision(
        project,
        device,
        cfg,
        no_build=no_build,
        source_fingerprint=source_fingerprint,
    )
    report.setdefault("firmware_source", source_fingerprint)
    device_report = report.setdefault("devices", {}).setdefault(device, {})
    device_report["build_cache"] = decision
    verification_cache = report.setdefault(
        "verification_cache",
        {
            "schema": VERIFICATION_CACHE_SCHEMA_ID,
            "schema_record": verification_cache_schema_record(),
            "status": "missing",
            "devices": {},
        },
    )
    verification_cache.setdefault("schema_record", verification_cache_schema_record())
    devices_cache = verification_cache.setdefault("devices", {})
    devices_cache[device] = build_cache_decision_summary(decision)
    verification_cache["status"] = verification_cache_status(devices_cache)
    return decision

def stage_images(project: dict[str, Any], device: str, cfg: dict[str, Any], dry_run: bool) -> dict[str, Any]:
    _pw.FIRMWARE_DIR.mkdir(exist_ok=True)
    build_dir = _pw.PROJECT / ".pio" / "build" / cfg["pio_env"]
    staged: list[dict[str, str]] = []
    artifacts: list[dict[str, Any]] = []
    for address, source in flash_layout(cfg):
        src = flash_source_path(build_dir, source, cfg)
        dest_name = staged_name(project, device, cfg["pio_env"], source)
        dest = _pw.FIRMWARE_DIR / dest_name
        if not dry_run:
            if src.exists():
                shutil.copy2(src, dest)
            elif not dest.exists():
                raise RuntimeError(f"Missing {device} image: {src} and no staged fallback: {dest}")
        staged.append({"address": address, "file": dest_name})
        artifacts.append({"address": address, "source": artifact_record(src), "staged": artifact_record(dest)})
    return {"images": staged, "artifacts": artifacts}

def staged_images_from_cache(project: dict[str, Any], device: str, cfg: dict[str, Any]) -> dict[str, Any]:
    build_dir = _pw.PROJECT / ".pio" / "build" / cfg["pio_env"]
    images: list[dict[str, str]] = []
    artifacts: list[dict[str, Any]] = []
    for address, source in flash_layout(cfg):
        src = flash_source_path(build_dir, source, cfg)
        dest_name = staged_name(project, device, cfg["pio_env"], source)
        dest = _pw.FIRMWARE_DIR / dest_name
        images.append({"address": address, "file": dest_name})
        artifacts.append({"address": address, "source": artifact_record(src), "staged": artifact_record(dest)})
    return {"images": images, "artifacts": artifacts}

def staged_cache_ready(project: dict[str, Any], device: str, cfg: dict[str, Any], build_decision: dict[str, Any]) -> bool:
    if not build_decision.get("flash_ready"):
        return False
    staged = staged_images_from_cache(project, device, cfg)
    for item in staged["artifacts"]:
        source = item.get("source") if isinstance(item.get("source"), dict) else {}
        staged_record = item.get("staged") if isinstance(item.get("staged"), dict) else {}
        if not staged_record.get("exists") or not staged_record.get("sha256"):
            return False
        if source.get("exists") and source.get("sha256") != staged_record.get("sha256"):
            return False
    return True

def safe_tag_part(value: Any) -> str:
    text = str(value or "")
    return re.sub(r"[^A-Za-z0-9_]+", "_", text).strip("_").lower() or "run"

def phase_tag_prefix(run_dir: Path, cfg: dict[str, Any], dataset: str | None, transport: str | None, *, smoke: bool) -> str:
    parts = [
        "prm",
        safe_tag_part(run_dir.name),
        safe_tag_part(cfg["dashboard_device_id"]),
    ]
    if smoke:
        parts.append("smoke")
    else:
        parts.extend([safe_tag_part(dataset), safe_tag_part(transport)])
    return "_".join(parts) + "_"

def result_files_for_tag(tag_prefix: str) -> list[Path]:
    if not tag_prefix or not _pw.RESULTS_DIR.exists():
        return []
    return sorted(_pw.RESULTS_DIR.glob(f"experiment_{tag_prefix}*.json"))

def result_bundle_record_fields(bundle: dict[str, Any]) -> dict[str, Any]:
    return {
        "result_discovery": bundle.get("discovery"),
        "result_files": bundle.get("result_files", []),
        "metrics": bundle.get("metrics", []),
        "certifying_result_attribution": bundle.get("certifying_result_attribution"),
        **({"result_attribution_warning": bundle.get("warning")} if bundle.get("warning") else {}),
    }

def result_delta(before: set[str], dry_run: bool) -> list[dict[str, Any]]:
    return _pw.result_metrics_for_phase(before, dry_run, "")["metrics"]

def is_platformio_build_command(cmd: list[str]) -> bool:
    if len(cmd) < 2:
        return False
    executable = Path(str(cmd[0])).name
    return executable in {"platformio", "pio"} and cmd[1] == "run" and "-d" in cmd and str(_pw.PROJECT) in {str(item) for item in cmd}

@contextmanager
def platformio_build_lock(enabled: bool):
    if not enabled:
        yield None
        return
    PIO_BUILD_LOCK.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    with PIO_BUILD_LOCK.open("w", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        yield {
            "path": rel(PIO_BUILD_LOCK),
            "wait_s": round(time.monotonic() - started, 3),
        }

def run_command(
    cmd: list[str],
    *,
    cwd: Path,
    dry_run: bool,
    log_path: Path,
    stop_event: threading.Event,
    on_phase: Optional[PhaseCallback] = None,
    on_output: Optional[OutputCallback] = None,
    base_phase: str = "workload",
) -> dict[str, Any]:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    record: dict[str, Any] = {
        "command": cmd,
        "cwd": rel(cwd),
        "started_at": now_iso(),
        "dry_run": dry_run,
        "log_file": rel(log_path),
    }
    if dry_run:
        record.update({"finished_at": now_iso(), "duration_s": 0.0, "returncode": 0, "status": "dry_run"})
        return record

    t0 = time.monotonic()
    last_subphase = ""
    current_model = ""
    with platformio_build_lock(is_platformio_build_command(cmd)) as lock_record, log_path.open("w", encoding="utf-8") as log_fh:
        if lock_record is not None:
            record["build_lock"] = lock_record
            log_fh.write(f"[build-lock] acquired {lock_record['path']} after {lock_record['wait_s']}s\n")
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            bufsize=1,
            start_new_session=True,
        )
        assert proc.stdout is not None
        for line in proc.stdout:
            log_fh.write(line)
            log_fh.flush()
            if on_output is not None:
                on_output(base_phase, line)
            clean_line = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", line)
            low = clean_line.lower()
            model_match = (
                re.search(r"\bMODEL:\s*([A-Za-z0-9_+-]+)", line)
                or re.search(r"\bRuntime model:\s*([A-Za-z0-9_+-]+)", line, re.IGNORECASE)
                or re.search(r"(?:^|\s)--model\s+([A-Za-z0-9_+-]+)", line)
            )
            if model_match:
                current_model = model_match.group(1).lower()
                last_subphase = ""
            subphase = ""
            if re.search(r"\bepoch\s+\d+\s*/\s*\d+\s+train\b", low):
                subphase = "train"
            elif re.search(r"\bepoch\s+\d+\s*/\s*\d+\s+(test|infer)\b", low):
                subphase = "infer"
            elif "requesting comprehensive analysis" in low or "memory & profiling" in low:
                subphase = "analysis"
            elif "performing software reset" in low or "device reset to ready" in low:
                subphase = "reset"
            elif "saving experiment results" in low or "all results saved successfully" in low:
                subphase = "save"
            elif "ready received" in low:
                subphase = "ready"
            if subphase and subphase != last_subphase and on_phase is not None:
                last_subphase = subphase
                phase_label = f"{base_phase}:{current_model}" if current_model else base_phase
                on_phase(phase_label, subphase)
            if stop_event.is_set():
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except Exception:
                    proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except Exception:
                        proc.kill()
                break
        rc = proc.wait()
        proc.stdout.close()
    status = "stopped" if stop_event.is_set() else ("ok" if rc == 0 else "failed")
    record.update(
        {
            "finished_at": now_iso(),
            "duration_s": round(time.monotonic() - t0, 3),
            "returncode": rc,
            "status": status,
        }
    )
    if rc != 0 and not stop_event.is_set():
        raise WorkloadError(record)
    return record

def build_serial_adapter_benchmark_command(
    workload: ESP32PaperWorkload,
    cfg: dict[str, Any],
    tag_prefix: str,
    point: dict[str, Any],
    mcu_transport: Optional[dict[str, Any]] = None,
) -> list[str]:
    cmd = [
        PYTHON,
        "run_all_models.py",
        "-p",
        str(cfg["serial_port"]),
        "-b",
        str(cfg["runner_baud"]),
        "--upload-port",
        str(cfg["serial_port"]),
        "--models",
        "TM_BO",
        "--transport",
        "bitpack",
        "--board-profile",
        cfg["run_all_profile"],
        "--dataset",
        "UKMNCT_IIoT_FDIA",
        "--runs",
        "1",
        "--run-index-start",
        "1",
        "--epochs",
        "1",
        "--train-samples",
        "64",
        "--test-samples",
        "32",
        "--safe-data-checksum",
        "--firmware-abi",
        firmware_framework_abi(cfg),
    ]
    if workload.mcu_transport != "python":
        cmd += ["--mcu-transport", workload.mcu_transport]
        if mcu_transport and mcu_transport.get("binary"):
            cmd += ["--mcu-transport-bin", str(mcu_transport["binary"])]
    cmd += ["--skip-flash", "--no-hw-reset", "--no-qa-log", "--tag-prefix", tag_prefix]
    cmd += ["--", "--shuffle-seed", str(workload.seed), *serial_adapter_tuning_args(point)]
    return cmd

def estimate_units(workload: ESP32PaperWorkload, selected_count: int) -> int:
    per_device = 1  # mapping check/stage
    per_device += 1 if workload.build else 0
    per_device += 1 if workload.flash else 0
    per_device += 1 if workload.smoke or workload.study or workload.serial_adapter_benchmark else 0
    per_device += 1 if workload.serial_adapter_benchmark else 0
    per_device += 1 if workload.smoke else 0
    transport_count = 1 if workload.data_pipeline == "onchip_online_preproc" else len(workload.transports)
    per_device += len(workload.datasets) * transport_count if workload.study else 0
    per_device += len(workload.fault_drills)
    return max(1, selected_count * per_device)

def effective_transports(workload: ESP32PaperWorkload) -> list[str]:
    return ["raw"] if workload.data_pipeline == "onchip_online_preproc" else list(workload.transports)

def effective_online_preproc(workload: ESP32PaperWorkload) -> str:
    if workload.data_pipeline != "onchip_online_preproc":
        return "none"
    return workload.online_preproc if workload.online_preproc != "none" else "standardize"

def certified_workload_io_limits(cfg: dict[str, Any], transport: str) -> dict[str, Any]:
    transport_mode = "raw" if transport == "raw" else "bitpack"
    profile = str(cfg.get("run_all_profile") or "")
    profile_limits = CERTIFIED_WORKLOAD_IO_FALLBACKS.get(profile, {})
    fallback = profile_limits.get(transport_mode, {})
    fallback_window = int(fallback.get("window") or 0)
    fallback_batch_records = int(fallback.get("batch_records") or 0)
    if transport_mode == "raw":
        window = int(cfg.get("raw_runner_window") or cfg.get("runner_window") or fallback.get("window") or 16)
        batch_records = int(
            cfg.get("raw_runner_batch_records")
            or cfg.get("runner_batch_records")
            or fallback.get("batch_records")
            or window
        )
    else:
        window = int(cfg.get("runner_window") or fallback.get("window") or 16)
        batch_records = int(cfg.get("runner_batch_records") or fallback.get("batch_records") or window)
    if fallback_window > 0:
        window = min(window, fallback_window)
    if fallback_batch_records > 0:
        batch_records = min(batch_records, fallback_batch_records)
    return {
        "schema": "esp32-paper-certified-workload-io-limits.v1",
        "profile": profile,
        "transport": transport_mode,
        "window": max(1, window),
        "batch_records": max(1, batch_records),
        "source": "projects/manifest.json device profile capped by CERTIFIED_WORKLOAD_IO_FALLBACKS",
        "policy": "dashboard workload commands always pass the certified per-device transport window and batch size; fallback values are hard caps when manifest runner fields are more aggressive for other backends",
    }

def stream_encoding_from_config(cfg: dict[str, Any], fallback_transport: Any) -> str:
    if cfg.get("input_real") is True:
        return "raw_float"
    if cfg.get("csv_bitpack") is True:
        return "bitpack"
    if fallback_transport == "raw":
        return "raw_float"
    if fallback_transport == "bitpack":
        return "bitpack"
    return str(fallback_transport or "unknown")

def firmware_preprocess_context(metric: dict[str, Any]) -> dict[str, Any]:
    proto = metric.get("transport", {}) if isinstance(metric.get("transport"), dict) else {}
    fw_preproc = proto.get("firmware_preproc")
    fw_preproc_id = proto.get("firmware_preproc_id")
    if fw_preproc is None and isinstance(fw_preproc_id, (int, float)):
        fw_preproc = PREPROC_BY_ID.get(int(fw_preproc_id), f"unknown_{int(fw_preproc_id)}")
    config_count = proto.get("firmware_config_count")
    return {
        "attested": isinstance(config_count, (int, float)) and config_count > 0,
        "config_count": config_count,
        "input_real": proto.get("firmware_input_real"),
        "mode": fw_preproc,
        "preproc_id": fw_preproc_id,
        "param0": proto.get("firmware_preproc_param0"),
        "model_id": proto.get("firmware_model_id"),
        "model": proto.get("firmware_model"),
        "stats_version": proto.get("stats_version"),
    }

def raw_onchip_attestation_context(pipeline: dict[str, Any]) -> dict[str, Any]:
    blockers: list[str] = []
    firmware = (
        pipeline.get("device_preprocess", {}).get("firmware", {})
        if isinstance(pipeline.get("device_preprocess"), dict)
        else {}
    )
    host_preprocess = pipeline.get("host_preprocess", {})
    device_preprocess = pipeline.get("device_preprocess", {})
    raw_requested = pipeline.get("data_pipeline") == "onchip_online_preproc"
    raw_stream = pipeline.get("stream_encoding") == "raw_float"
    wire_frame_type = pipeline.get("wire_frame_type")
    wire_payload_layout = pipeline.get("wire_payload_layout")
    device_mode = device_preprocess.get("mode") if isinstance(device_preprocess, dict) else None
    firmware_mode = firmware.get("mode") if isinstance(firmware, dict) else None

    if not raw_requested:
        blockers.append("data_pipeline")
    if not raw_stream:
        blockers.append("stream_encoding")
    if wire_frame_type not in {"sample_raw", "record_raw_batch"}:
        blockers.append("raw_wire_frame_type")
    if wire_payload_layout not in {"raw_f32_le_record", "raw_f32_le_batch"}:
        blockers.append("raw_wire_payload_layout")
    if not isinstance(host_preprocess, dict) or host_preprocess.get("standardize") is not False:
        blockers.append("host_standardize")
    if device_mode not in {"standardize", "twine"}:
        blockers.append("device_preprocess_mode")
    if not isinstance(firmware, dict) or firmware.get("attested") is not True:
        blockers.append("firmware_config_attestation")
    if not isinstance(firmware, dict) or firmware.get("input_real") is not True:
        blockers.append("firmware_input_real")
    if firmware_mode != device_mode:
        blockers.append("firmware_preproc_mode")

    return {
        "status": "ok" if not blockers else "partial",
        "blocking_reasons": sorted(set(blockers)),
        "schema": "esp32-paper-raw-onchip-attestation.v1",
        "raw_float_stream": raw_stream,
        "raw_wire_frame_type": wire_frame_type,
        "raw_wire_payload_layout": wire_payload_layout,
        "raw_wire_dtype": (
            "float32_le"
            if wire_payload_layout in {"raw_f32_le_record", "raw_f32_le_batch"}
            else None
        ),
        "host_standardize": host_preprocess.get("standardize") if isinstance(host_preprocess, dict) else None,
        "device_preprocess_mode": device_mode,
        "firmware_preprocess_mode": firmware_mode,
        "firmware_input_real": firmware.get("input_real") if isinstance(firmware, dict) else None,
        "firmware_config_count": firmware.get("config_count") if isinstance(firmware, dict) else None,
        "firmware_stats_version": firmware.get("stats_version") if isinstance(firmware, dict) else None,
    }

def row_label_contract_context(pipeline: dict[str, Any], metric: dict[str, Any]) -> dict[str, Any]:
    """Current certifying firmware/model contract is binary-label only."""
    transport = metric.get("transport") if isinstance(metric.get("transport"), dict) else {}
    config = metric.get("configuration") if isinstance(metric.get("configuration"), dict) else {}
    class_distribution = (
        metric.get("provenance", {}).get("class_distribution")
        if isinstance(metric.get("provenance"), dict)
        else None
    )
    observed_labels = sorted(str(key) for key in class_distribution) if isinstance(class_distribution, dict) else []
    multiclass_requested = bool(
        config.get("multiclass")
        or transport.get("firmware_multiclass")
        or pipeline.get("wire_frame_type") == "record_mc"
    )
    label_set_binary = all(label in {"0", "1"} for label in observed_labels) if observed_labels else None
    blockers: list[str] = []
    if multiclass_requested:
        blockers.append("multiclass_requested")
    if label_set_binary is False:
        blockers.append("non_binary_class_distribution")
    return {
        "schema": "esp32-paper-label-contract.v1",
        "status": "ok" if not blockers else "partial",
        "mode": "binary",
        "allowed_labels": [0, 1],
        "observed_labels": observed_labels,
        "observed_label_set_binary": label_set_binary,
        "multiclass_certifying": False,
        "multiclass_frame_type": "record_mc",
        "binary_frame_types": ["record", "record_batch", "sample_raw", "record_raw_batch"],
        "parser_abi": "PARSER_LABEL_MODE_BINARY",
        "protocol_flag": "CFG_MULTICLASS",
        "runtime_policy": "reject_non_binary_labels_without_masking",
        "blocking_reasons": sorted(set(blockers)),
    }

def row_pipeline_context(report: dict[str, Any], metric: dict[str, Any], transport: Any) -> dict[str, Any]:
    request = report.get("request", {}) if isinstance(report.get("request"), dict) else {}
    cfg = metric.get("configuration", {}) if isinstance(metric.get("configuration"), dict) else {}
    data_pipeline = request.get("data_pipeline") or "host_preprocessed"
    stream_encoding = stream_encoding_from_config(cfg, transport)
    online_preproc = cfg.get("online_preproc") or request.get("online_preproc") or "none"
    host_standardize = cfg.get("host_standardize")
    if host_standardize is None:
        host_standardize = data_pipeline == "host_preprocessed" and stream_encoding == "raw_float"
    raw_onchip = data_pipeline == "onchip_online_preproc" and stream_encoding == "raw_float"
    twine_bits = None
    if online_preproc == "twine":
        twine_bits = cfg.get("twine_bits") or request.get("twine_bits")
    thermometer_bits = None
    if online_preproc == "thermometer":
        thermometer_bits = cfg.get("thermometer_bits") or request.get("thermometer_bits")
    context = {
        "data_pipeline": data_pipeline,
        "stream_encoding": stream_encoding,
        "wire_frame_type": "record_raw_batch" if stream_encoding == "raw_float" else "record_batch",
        "wire_payload_layout": "raw_f32_le_batch" if stream_encoding == "raw_float" else "packed_bits_msb",
        "sample_source": "host_streamed_raw_rows" if raw_onchip else "host_streamed_rows",
        "dataset_residency": "host_streamed_rows",
        "host_preprocess": {
            "standardize": bool(host_standardize),
            "binarize": "gt_zero" if stream_encoding == "bitpack" else None,
        },
        "device_preprocess": {
            "mode": online_preproc,
            "twine_bits": twine_bits,
            "thermometer_bits": thermometer_bits,
            "firmware": firmware_preprocess_context(metric),
        },
        "certification_mode": (
            "raw_onchip_preproc"
            if raw_onchip
            else "host_preprocessed_stream"
        ),
    }
    context["onchip_attestation"] = raw_onchip_attestation_context(context)
    return context

def isolate_device_power(
    device_manager,
    devices: dict[str, dict[str, Any]],
    active_device: str,
    *,
    dry_run: bool,
    on_output: Optional[OutputCallback] = None,
) -> None:
    """Keep bench power measurements scoped to one active ESP32 board."""
    if dry_run:
        return
    active_dashboard_id = devices[active_device]["dashboard_device_id"]
    for device, cfg in devices.items():
        dashboard_id = cfg["dashboard_device_id"]
        if dashboard_id == active_dashboard_id:
            continue
        try:
            status = device_manager.status(dashboard_id)
            if status.get("powered") or status.get("boot_high"):
                device_manager.power(dashboard_id, False)
                if on_output is not None:
                    on_output(f"{active_device}:power", f"[isolated power: {device} off]\n")
        except Exception as exc:
            if on_output is not None:
                on_output(f"{active_device}:power", f"[warning: could not power off {device}: {exc}]\n")

def power_down_device(device_manager, cfg: dict[str, Any], *, dry_run: bool) -> None:
    if dry_run:
        return
    try:
        device_manager.power(cfg["dashboard_device_id"], False)
    except Exception:
        pass

def acquire_workload_serial(
    device_manager,
    cfg: dict[str, Any],
    detail: str,
    *,
    dry_run: bool,
    on_output: Optional[OutputCallback] = None,
) -> Optional[str]:
    if dry_run:
        return None
    device_id = cfg["dashboard_device_id"]
    status = device_manager.status(device_id)
    if status.get("console_open"):
        if on_output is not None:
            on_output(detail, "[closed dashboard UART console for workload]\n")
    lease_id = device_manager.acquire_serial_owner(
        device_id,
        "workload",
        detail,
        preempt_console=True,
    )
    if on_output is not None:
        on_output(detail, f"[serial owner: workload ({cfg['serial_port']})]\n")
    return lease_id

def release_workload_serial(
    device_manager,
    cfg: dict[str, Any],
    detail: str,
    *,
    acquired: Optional[str],
    on_output: Optional[OutputCallback] = None,
) -> None:
    if not acquired:
        return
    try:
        device_manager.release_serial_owner(cfg["dashboard_device_id"], "workload", acquired)
        if on_output is not None:
            on_output(detail, "[serial owner released]\n")
    except Exception as exc:
        if on_output is not None:
            on_output(detail, f"[warning: could not release serial owner: {exc}]\n")

def sidecar_delegation_serial_lease_probe(
    device_manager,
    cfg: dict[str, Any],
    *,
    device: str,
    phase_name: str,
    dry_run: bool,
) -> dict[str, Any]:
    detail = f"{device}:rust:{phase_name}:sidecar"
    device_id = cfg["dashboard_device_id"]
    before = None if dry_run else device_manager.status(device_id).get("serial_owner")
    evidence: dict[str, Any] = {
        "schema": "esp32-paper-sidecar-delegation-serial-lease.v1",
        "status": "dry_run" if dry_run else "pending",
        "device": device,
        "phase": phase_name,
        "dashboard_device_id": device_id,
        "serial_port": cfg.get("serial_port"),
        "owner": "workload",
        "detail": detail,
        "preempt_console": True,
        "before": before,
        "lease_id": None,
        "request_fields": {
            "lease_owner": "workload",
            "lease_detail": detail,
            "serial_port": cfg.get("serial_port"),
            "baud": cfg.get("runner_baud") or cfg.get("baud"),
        },
        "cleanup_policy": "release in finally on success, error, cancellation, timeout, or sidecar subprocess failure",
        "released": bool(dry_run),
        "release_error": None,
        "after": None,
        "errors": [],
    }
    if dry_run:
        return evidence
    try:
        lease_id = device_manager.acquire_serial_owner(
            device_id,
            "workload",
            detail,
            preempt_console=True,
        )
        evidence["lease_id"] = lease_id
        evidence["status"] = "acquired"
        evidence["request_fields"]["lease_id"] = lease_id
        return evidence
    except Exception as exc:
        evidence["status"] = "failed"
        evidence["errors"].append(str(exc))
        return evidence

def release_sidecar_delegation_serial_lease(
    device_manager,
    cfg: dict[str, Any],
    evidence: dict[str, Any],
) -> dict[str, Any]:
    lease_id = evidence.get("lease_id")
    if not lease_id:
        evidence["released"] = bool(evidence.get("released"))
        return evidence
    try:
        device_manager.release_serial_owner(cfg["dashboard_device_id"], "workload", str(lease_id))
        evidence["released"] = True
        evidence["status"] = "released"
    except Exception as exc:
        evidence["released"] = False
        evidence["release_error"] = str(exc)
        evidence.setdefault("errors", []).append(f"release_failed:{exc}")
        evidence["status"] = "release_failed"
    try:
        evidence["after"] = device_manager.status(cfg["dashboard_device_id"]).get("serial_owner")
    except Exception as exc:
        evidence.setdefault("errors", []).append(f"after_status_failed:{exc}")
    return evidence

def phase_samples(metric: dict[str, Any], phase: str) -> int | None:
    cfg = metric.get("configuration", {}) if isinstance(metric.get("configuration"), dict) else {}
    runs = metric.get("runs", {}) if isinstance(metric.get("runs"), dict) else {}
    successful = runs.get("successful")
    requested_runs = cfg.get("runs")
    run_count = int(successful or requested_runs or 1)
    key = "train_samples" if phase == "train" else "test_samples"
    samples = cfg.get(key)
    if isinstance(samples, int) and samples > 0:
        return samples * max(1, run_count)
    return None

def nonnegative_metric(value: Any) -> Any:
    if isinstance(value, (int, float)) and value < 0:
        return 0.0
    return value

def sanitize_power_phase(item: dict[str, Any]) -> dict[str, Any]:
    out = dict(item)
    blockers: list[str] = []
    for key in ("current_uA_mean", "power_mW_mean", "energy_mJ", "charge_uC"):
        value = out.get(key)
        if isinstance(value, (int, float)) and value < 0:
            blockers.append(f"negative_{key}")
        out[key] = nonnegative_metric(value)
    if blockers:
        out["power_quality_status"] = "invalid"
        out["power_quality_blockers"] = blockers
    else:
        out.setdefault("power_quality_status", "ok")
        out.setdefault("power_quality_blockers", [])
    return out

def compact_power_phase(item: dict[str, Any], samples: int | None = None) -> dict[str, Any]:
    item = sanitize_power_phase(item)
    out = {
        "label": item.get("label"),
        "phase": item.get("phase"),
        "rows": item.get("rows"),
        "duration_s": item.get("duration_s"),
        "current_uA_mean": item.get("current_uA_mean"),
        "current_uA_std": item.get("current_uA_std"),
        "current_uA_min": item.get("current_uA_min"),
        "current_uA_max": item.get("current_uA_max"),
        "voltage_mV_mean": item.get("voltage_mV_mean"),
        "voltage_mV_std": item.get("voltage_mV_std"),
        "power_mW_mean": item.get("power_mW_mean"),
        "power_mW_std": item.get("power_mW_std"),
        "energy_mJ": item.get("energy_mJ"),
        "charge_uC": item.get("charge_uC"),
        "power_quality_status": item.get("power_quality_status"),
        "power_quality_blockers": item.get("power_quality_blockers") or [],
    }
    if samples and item.get("energy_mJ") is not None:
        out["samples"] = samples
        out["energy_uj_per_sample"] = float(item["energy_mJ"]) * 1000.0 / samples
    return out

def device_environment(cfg: dict[str, Any]) -> dict[str, Any]:
    chip = str(cfg.get("chip") or "").lower()
    pio_env = str(cfg.get("pio_env") or cfg.get("base_pio_env") or "")
    caps = platformio_env_capabilities().get(pio_env, {})
    configured_cpu_mhz = caps.get("configured_cpu_frequency_mhz")
    configured_psram = caps.get("configured_psram_mode")
    return {
        "rail_voltage_mV": None,
        "cpu_frequency_mhz": configured_cpu_mhz or CPU_MHZ_BY_CHIP.get(chip),
        "configured_cpu_frequency_mhz": configured_cpu_mhz,
        "cpu_frequency_gap_mhz": None,
        "temperature_c": None,
        "psram_mode": configured_psram or PSRAM_MODE_BY_CHIP.get(chip, "none"),
        "configured_psram_mode": configured_psram,
        "context_source": "device_profile",
        "temperature_source": None,
    }

def merged_environment(raw: Any, cfg: dict[str, Any]) -> dict[str, Any]:
    env = device_environment(cfg)
    if isinstance(raw, dict):
        for key, value in raw.items():
            if value is not None:
                env[key] = value
    if env.get("cpu_frequency_mhz") is None:
        env["clock_source"] = None
    else:
        env.setdefault("clock_source", "device_profile")
    configured_cpu = env.get("configured_cpu_frequency_mhz")
    measured_cpu = env.get("cpu_frequency_mhz")
    if isinstance(configured_cpu, (int, float)) and isinstance(measured_cpu, (int, float)):
        env["cpu_frequency_gap_mhz"] = float(measured_cpu) - float(configured_cpu)
    if env.get("psram_mode") is not None:
        env.setdefault("psram_source", "device_profile")
    return env

def zero_or_missing(value: Any) -> bool:
    return value in (None, 0, 0.0)

def zero_value(value: Any) -> bool:
    return value in (0, 0.0)

def add_bench_environment(row: dict[str, Any], bench: dict[str, Any]) -> None:
    env = row.setdefault("environment", {})
    if not isinstance(env, dict):
        env = {}
        row["environment"] = env
    phases = bench.get("phases", {}) if isinstance(bench.get("phases"), dict) else {}
    voltages = numbers([phase.get("voltage_mV_mean") for phase in phases.values() if isinstance(phase, dict)])
    if voltages and env.get("rail_voltage_mV") is None:
        env["rail_voltage_mV"] = statistics.mean(voltages)
        env["rail_voltage_source"] = "ppk2_phase_mean"

def power_label_key(
    item: dict[str, Any],
    kind: str,
    data_pipeline: Any,
    dataset: Any,
    transport: Any,
    model: Any = None,
) -> tuple[str | None, str | None, str | None, str | None, str | None, str]:
    return (
        item.get("device"),
        data_pipeline if isinstance(data_pipeline, str) else None,
        dataset if isinstance(dataset, str) else None,
        transport if isinstance(transport, str) else None,
        model if isinstance(model, str) and model else None,
        kind,
    )

def metric_coverage_status(rows: list[dict[str, Any]], key: str) -> str:
    if not rows:
        return "missing"
    return "ok" if all(stats_populated(row.get(key)) for row in rows) else "partial"
