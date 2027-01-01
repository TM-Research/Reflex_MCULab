"""FastAPI application: REST + WebSocket API and static frontend hosting."""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import logging
import queue
import threading
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path

from fastapi import FastAPI, File, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .config import DATA_DIR, FIRMWARE_DIR, FRONTEND_DIR, PROJECT_ROOT, settings
from .hub import Hub
from .state import hub, push_snapshot
from .routers import ppk2 as ppk2_router, relays as relays_router
from .models import (
    DeviceConsoleOpenRequest,
    DeviceBootRequest,
    DevicePortRequest,
    DevicePowerRequest,
    DeviceUpdateRequest,
    DeviceWriteRequest,
    ExperimentDefinition,
    ExperimentJobResumeSubmit,
    ExperimentJobSubmit,
    FlashRequest,
    PPK2ConfigRequest,
    PPK2DUTRequest,
    RelayBulkRequest,
    RelayRenameRequest,
    RelaySetRequest,
    SerialLockReleaseRequest,
)
from .report_schemas import (
    DEVICE_PROFILES_SCHEMA_ID,
    EXECUTION_LEDGER_SCHEMA_ID,
    FIRMWARE_CONTRACT_SCHEMA_ID,
    METRIC_CATALOG_SCHEMA_ID,
    PIPELINE_COMPARISON_INDEX_SCHEMA_ID,
    PIPELINE_COMPARISON_SCHEMA_ID,
    PUBLICATION_WORKLOAD_REPORT_SCHEMA_ID,
    REQUIREMENT_TRACE_SCHEMA_ID,
    TRANSPORT_ABI_SCHEMA_ID,
    VERIFICATION_CACHE_SCHEMA_ID,
    WORKLOAD_REPORT_SCHEMA_ID,
    device_profiles_manifest,
    device_profiles_schema,
    device_profiles_schema_record,
    execution_ledger_schema,
    execution_ledger_schema_record,
    experiment_job_schema,
    experiment_job_schema_record,
    firmware_contract_schema,
    firmware_contract_schema_record,
    metric_catalog_manifest,
    metric_catalog_schema,
    metric_catalog_schema_record,
    pipeline_comparison_index_schema,
    pipeline_comparison_index_schema_record,
    pipeline_comparison_schema,
    pipeline_comparison_schema_record,
    publication_workload_report_schema,
    publication_workload_report_schema_record,
    requirement_trace_manifest,
    requirement_trace_schema,
    requirement_trace_schema_record,
    recovery_contract_schema,
    recovery_contract_schema_record,
    transport_abi_json_schema,
    transport_abi_manifest,
    transport_abi_schema_record,
    validate_device_profiles,
    validate_firmware_contract,
    validate_metric_catalog,
    validate_pipeline_comparison_index,
    validate_pipeline_comparison_report,
    validate_requirement_trace,
    validate_transport_abi_manifest,
    verification_cache_schema,
    verification_cache_schema_record,
    workload_report_schema,
    workload_report_schema_record,
)
from .project_workloads import verify_espidf_only_firmware_contract
from .serialhub import list_serial_ports

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)-10s %(message)s",
)
log = logging.getLogger("main")



def experiment_requires_ppk2(definition: ExperimentDefinition) -> bool:
    workload = definition.workload
    if workload is None:
        return True
    if workload.dry_run:
        return False
    workload_touches_hardware = workload.flash or workload.smoke or workload.study
    if workload_touches_hardware:
        return True
    if workload.build:
        return False
    return bool(definition.steps or definition.monitor_device or definition.dut_power)


def paired_host_raw_definitions(definition: ExperimentDefinition) -> list[tuple[str, ExperimentDefinition]]:
    workload = definition.workload
    if (
        workload is None
        or workload.suite not in {"paired_host_raw", "publication_matrix"}
        or workload.suite_role is not None
    ):
        return []
    base = definition.model_dump(mode="python")
    suite_id = workload.suite_id or hashlib.sha256(definition.model_dump_json().encode("utf-8")).hexdigest()[:16]

    def child(role: str, pipeline: str, transports: list[str], online_preproc: str) -> ExperimentDefinition:
        data = copy.deepcopy(base)
        data["name"] = f"{definition.name} [{role}]"
        child_workload = data["workload"]
        child_workload["suite"] = workload.suite
        child_workload["suite_id"] = suite_id
        child_workload["suite_role"] = role
        child_workload["data_pipeline"] = pipeline
        child_workload["transports"] = transports
        child_workload["online_preproc"] = online_preproc
        return ExperimentDefinition.model_validate(data)

    return [
        ("host", child("host_preprocessed", "host_preprocessed", list(workload.transports), "none")),
        ("raw", child("raw_onchip", "onchip_online_preproc", ["raw"], workload.online_preproc or "standardize")),
    ]


def _write_latest_pipeline_comparison_artifact(payload: dict) -> dict:
    path = hub.jobs.root / "latest_pipeline_comparisons.json"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    tmp.replace(path)
    data = path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    immutable_path = hub.jobs.root / f"pipeline_comparisons.{digest}.json"
    if not immutable_path.exists():
        immutable_tmp = immutable_path.with_suffix(".tmp")
        immutable_tmp.write_bytes(data)
        immutable_tmp.replace(immutable_path)
    index_path = hub.jobs.root / "pipeline_comparisons.index.json"
    try:
        index = json.loads(index_path.read_text(encoding="utf-8")) if index_path.exists() else {}
    except (OSError, json.JSONDecodeError):
        index = {}
    entries = index.get("entries") if isinstance(index.get("entries"), list) else []
    entry = {
        "sha256": digest,
        "immutable_file": immutable_path.name,
        "latest_file": path.name,
        "size_bytes": len(data),
        "generated_at": payload.get("generated_at"),
        "status": payload.get("status"),
        "comparison_count": payload.get("comparison_count"),
        "source_reports": [
            {
                "job_id": report.get("job_id"),
                "file": report.get("workload_report_file"),
                "sha256": report.get("workload_report_sha256"),
            }
            for report in payload.get("reports", [])
            if isinstance(report, dict)
        ],
    }
    entries = [item for item in entries if isinstance(item, dict) and item.get("sha256") != digest]
    entries.append(entry)
    index = {
        "schema_id": "esp32-paper-pipeline-comparison-artifact-index.v1",
        "schema_version": 1,
        "schema": pipeline_comparison_index_schema_record(),
        "updated_at": datetime.now(UTC).isoformat(),
        "latest_sha256": digest,
        "entries": entries,
    }
    index_errors = validate_pipeline_comparison_index(index)
    if index_errors:
        raise HTTPException(500, {"message": "Pipeline comparison index validation failed", "errors": index_errors})
    index_tmp = index_path.with_suffix(".tmp")
    index_tmp.write_text(json.dumps(index, indent=2), encoding="utf-8")
    index_tmp.replace(index_path)
    index_data = index_path.read_bytes()
    return {
        "file": path.name,
        "immutable_file": immutable_path.name,
        "index_file": index_path.name,
        "size_bytes": len(data),
        "sha256": digest,
        "index_size_bytes": len(index_data),
        "index_sha256": hashlib.sha256(index_data).hexdigest(),
        "updated_at": datetime.now(UTC).isoformat(),
        "content": "schema-valid payload without artifact metadata",
    }


def _workload_report_artifact_ref(record: dict) -> dict:
    result = record.get("result") if isinstance(record.get("result"), dict) else {}
    partial = result.get("partial_workload_report") if isinstance(result.get("partial_workload_report"), dict) else {}
    filename = partial.get("file")
    if not isinstance(filename, str):
        return {}
    safe_name = "".join(c for c in filename if c.isalnum() or c in "-_.")
    if safe_name != filename:
        return {}
    path = (hub.jobs.root / filename).resolve()
    try:
        if not str(path).startswith(str(hub.jobs.root.resolve())) or not path.exists() or not path.is_file():
            return {}
        data = path.read_bytes()
    except OSError:
        return {}
    return {
        "workload_report_file": filename,
        "workload_report_sha256": hashlib.sha256(data).hexdigest(),
        "workload_report_size_bytes": len(data),
    }


def _job_timestamp_value(record: dict) -> str:
    for key in ("finished_at", "updated_at", "created_at", "started_at"):
        value = record.get(key)
        if isinstance(value, str) and value:
            return value
    return ""


def _pipeline_row_is_newer(candidate: dict, current: dict | None) -> bool:
    if current is None:
        return True
    candidate_key = (
        str(candidate.get("source_job_timestamp") or ""),
        str(candidate.get("source_job_id") or ""),
    )
    current_key = (
        str(current.get("source_job_timestamp") or ""),
        str(current.get("source_job_id") or ""),
    )
    return candidate_key > current_key


async def bounded_ppk2_autoconnect() -> None:
    if not settings.ppk2_autoconnect:
        return
    timeout_s = max(0.001, float(getattr(settings, "ppk2_autoconnect_timeout_s", 5.0) or 5.0))
    result: queue.Queue[BaseException | None] = queue.Queue(maxsize=1)

    def connect() -> None:
        try:
            hub.ppk.connect()
        except BaseException as exc:
            result.put(exc)
        else:
            result.put(None)

    thread = threading.Thread(target=connect, name="ppk2-autoconnect", daemon=True)
    thread.start()
    thread.join(timeout_s)
    if thread.is_alive():
        log.warning("PPK2 autoconnect timed out after %.1fs; use /api/ppk2/connect to retry", timeout_s)
        return
    try:
        exc = result.get_nowait()
    except queue.Empty:
        exc = None
    if exc is not None:
        log.warning("PPK2 autoconnect failed: %s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    hub.attach_loop(asyncio.get_running_loop())
    if settings.simulate:
        for meter in (hub.ppk, hub.second):
            meter.connect()
            meter.set_dut_power(True)
            meter.start_measuring()
    else:
        await bounded_ppk2_autoconnect()
    log.info("Dashboard ready on http://%s:%d", settings.host, settings.port)
    try:
        yield
    finally:
        await hub.shutdown()


app = FastAPI(title="Power Relay + PPK2 Dashboard", version="1.0.0", lifespan=lifespan)
app.include_router(relays_router.router)
app.include_router(ppk2_router.router)


# === Experiments ==========================================================
@app.post("/api/experiments/run")
async def experiment_run(definition: ExperimentDefinition):
    submit = ExperimentJobSubmit(definition=definition)
    return await experiment_job_submit(submit)


@app.get("/api/experiments/schemas")
async def experiment_schemas():
    transport_validation_errors = validate_transport_abi_manifest()
    device_profile_validation_errors = validate_device_profiles()
    metric_catalog_validation_errors = validate_metric_catalog()
    requirement_trace_validation_errors = validate_requirement_trace()
    firmware_contract = verify_espidf_only_firmware_contract()
    firmware_contract_validation_errors = validate_firmware_contract(firmware_contract)
    return {
        "contract_taxonomy": {
            "schema_id": "experiment-schema-contract-taxonomy.v1",
            "submission_contracts": [
                {
                    "id": "experiment.v1",
                    "purpose": "accepted POST /api/experiments/jobs envelope and nested ExperimentDefinition payload",
                    "api": "POST /api/experiments/jobs",
                    "persists_as": "experiment-job.v1.definition",
                },
                {
                    "id": "experiment-resume-request.v1",
                    "purpose": "accepted POST /api/experiments/jobs/{job_id}/resume payload",
                    "api": "POST /api/experiments/jobs/{job_id}/resume",
                    "persists_as": "experiment-job.v1.definition plus recovery source metadata",
                },
            ],
            "persisted_contracts": [
                {
                    "id": "experiment-job.v1",
                    "purpose": "durable job envelope stored under data/jobs/<job_id>.json",
                    "writer": "JobStore.create_experiment/create_resume_experiment/update",
                },
                {
                    "id": WORKLOAD_REPORT_SCHEMA_ID,
                    "purpose": "durable ESP32_Paper workload report artifact",
                    "writer": "JobStore.write_workload_report",
                },
                {
                    "id": EXECUTION_LEDGER_SCHEMA_ID,
                    "purpose": "resumable per-cell execution ledger stored beside workload artifacts",
                    "writer": "backend.app.project_workloads.persist_execution_ledger",
                },
            ],
            "recovery_contracts": [
                {
                    "id": "experiment-recovery-contract.v1",
                    "purpose": "crash-recovery projection embedded in recovered job summaries",
                    "source": "JobStore._recovery_contract",
                },
                {
                    "id": "experiment-resume-request.v1",
                    "purpose": "resume API payload generated from a valid recovery contract",
                    "source": "recovery_contract.resume_payload",
                },
            ],
            "publication_contracts": [
                {
                    "id": PUBLICATION_WORKLOAD_REPORT_SCHEMA_ID,
                    "purpose": "strict publication-mode validation overlay for workload reports",
                    "source": "validate_publication_workload_report",
                }
            ],
        },
        "schemas": [
            {
                "id": "experiment.v1",
                "version": 1,
                "title": "Experiment job",
                "json_schema": ExperimentDefinition.model_json_schema(),
                "defaults": ExperimentDefinition().model_dump(mode="json"),
            },
            {
                "id": "experiment-resume-request.v1",
                "version": 1,
                "title": "Experiment resume request",
                "json_schema": ExperimentJobResumeSubmit.model_json_schema(),
                "api": "POST /api/experiments/jobs/{job_id}/resume",
            },
            {
                "id": "experiment-job.v1",
                "version": 1,
                "title": "Persisted experiment job envelope",
                "schema": experiment_job_schema_record(),
                "json_schema": experiment_job_schema(),
            },
            {
                "id": "experiment-recovery-contract.v1",
                "version": 1,
                "title": "Experiment recovery contract",
                "schema": recovery_contract_schema_record(),
                "json_schema": recovery_contract_schema(),
            },
            {
                "id": WORKLOAD_REPORT_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper workload report",
                "schema": workload_report_schema_record(),
                "json_schema": workload_report_schema(),
            },
            {
                "id": PUBLICATION_WORKLOAD_REPORT_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper strict publication workload report",
                "schema": publication_workload_report_schema_record(),
                "json_schema": publication_workload_report_schema(),
            },
            {
                "id": PIPELINE_COMPARISON_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper cross-job host/raw pipeline comparisons",
                "schema": pipeline_comparison_schema_record(),
                "json_schema": pipeline_comparison_schema(),
            },
            {
                "id": PIPELINE_COMPARISON_INDEX_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper pipeline comparison artifact index",
                "schema": pipeline_comparison_index_schema_record(),
                "json_schema": pipeline_comparison_index_schema(),
            },
            {
                "id": TRANSPORT_ABI_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper transport ABI",
                "schema": transport_abi_schema_record(),
                "manifest": transport_abi_manifest(),
                "json_schema": transport_abi_json_schema(),
                "validation": {
                    "status": "ok" if not transport_validation_errors else "failed",
                    "errors": transport_validation_errors,
                },
            },
            {
                "id": VERIFICATION_CACHE_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper verification cache evidence",
                "schema": verification_cache_schema_record(),
                "json_schema": verification_cache_schema(),
            },
            {
                "id": EXECUTION_LEDGER_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper execution ledger",
                "schema": execution_ledger_schema_record(),
                "json_schema": execution_ledger_schema(),
            },
            {
                "id": FIRMWARE_CONTRACT_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper firmware contract",
                "schema": firmware_contract_schema_record(),
                "json_schema": firmware_contract_schema(),
                "current_contract": firmware_contract,
                "validation": {
                    "status": "ok" if not firmware_contract_validation_errors else "failed",
                    "errors": firmware_contract_validation_errors,
                },
            },
            {
                "id": DEVICE_PROFILES_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper five-device profiles",
                "schema": device_profiles_schema_record(),
                "manifest": device_profiles_manifest(),
                "json_schema": device_profiles_schema(),
                "validation": {
                    "status": "ok" if not device_profile_validation_errors else "failed",
                    "errors": device_profile_validation_errors,
                },
            },
            {
                "id": METRIC_CATALOG_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper metric catalog",
                "schema": metric_catalog_schema_record(),
                "manifest": metric_catalog_manifest(),
                "json_schema": metric_catalog_schema(),
                "validation": {
                    "status": "ok" if not metric_catalog_validation_errors else "failed",
                    "errors": metric_catalog_validation_errors,
                },
            },
            {
                "id": REQUIREMENT_TRACE_SCHEMA_ID,
                "version": 1,
                "title": "ESP32_Paper requirement trace",
                "schema": requirement_trace_schema_record(),
                "manifest": requirement_trace_manifest(),
                "json_schema": requirement_trace_schema(),
                "validation": {
                    "status": "ok" if not requirement_trace_validation_errors else "failed",
                    "errors": requirement_trace_validation_errors,
                },
            },
        ]
    }


@app.post("/api/experiments/jobs")
async def experiment_job_submit(submit: ExperimentJobSubmit):
    paired_children = paired_host_raw_definitions(submit.definition)
    if paired_children:
        if any(experiment_requires_ppk2(child) for _role, child in paired_children) and not hub.ppk.connected:
            raise HTTPException(400, "Connect the PPK2 before running an experiment")
        children = []
        for role, child_definition in paired_children:
            child_client_request_id = (
                f"{submit.client_request_id}:{role}" if submit.client_request_id else None
            )
            try:
                record = hub.jobs.create_experiment(
                    child_definition,
                    source=f"api:{submit.schema_id}:{submit.definition.workload.suite}:{role}",
                    client_request_id=child_client_request_id,
                )
            except ValueError as exc:
                raise HTTPException(409, str(exc)) from exc
            if record.get("idempotent_replay"):
                status = {"state": "running" if record.get("status") in {"submitted", "starting", "running"} else "idle"}
            elif hub.experiment.running:
                status = {
                    "state": "queued",
                    "message": "paired suite sibling is submitted; start it after the active child finishes",
                }
                hub.jobs.update(
                    record["job_id"],
                    status="submitted",
                    message=f"Queued as {submit.definition.workload.suite} sibling; start after active child finishes",
                )
            else:
                try:
                    status = hub.experiment.start(child_definition, job_id=record["job_id"])
                except Exception as exc:
                    hub.jobs.update(record["job_id"], status="rejected", message=str(exc))
                    raise HTTPException(400, str(exc))
            children.append(
                {
                    "role": role,
                    "job_id": record["job_id"],
                    "status": status,
                    "idempotent_replay": bool(record.get("idempotent_replay")),
                    "data_pipeline": child_definition.workload.data_pipeline if child_definition.workload else None,
                    "suite_id": child_definition.workload.suite_id if child_definition.workload else None,
                    "status_url": f"/api/experiments/jobs/{record['job_id']}",
                    "logs_url": f"/api/experiments/jobs/{record['job_id']}/logs/workload",
                    "result_url": f"/api/experiments/jobs/{record['job_id']}",
                }
            )
        await push_snapshot()
        return {
            "suite": submit.definition.workload.suite,
            "suite_id": children[0].get("suite_id") if children else None,
            "job_count": len(children),
            "jobs": children,
            "status": {"state": "running" if any(item["status"].get("state") == "running" for item in children) else "idle"},
            "comparison_url": "/api/experiments/pipeline-comparisons",
        }

    if experiment_requires_ppk2(submit.definition) and not hub.ppk.connected:
        raise HTTPException(400, "Connect the PPK2 before running an experiment")
    try:
        record = hub.jobs.create_experiment(
            submit.definition,
            source=f"api:{submit.schema_id}",
            client_request_id=submit.client_request_id,
        )
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    if record.get("idempotent_replay"):
        return {
            "job_id": record["job_id"],
            "status": {"state": "running" if record.get("status") in {"submitted", "starting", "running"} else "idle"},
            "idempotent_replay": True,
            "status_url": f"/api/experiments/jobs/{record['job_id']}",
            "logs_url": f"/api/experiments/jobs/{record['job_id']}/logs/workload",
            "result_url": f"/api/experiments/jobs/{record['job_id']}",
        }
    try:
        status = hub.experiment.start(submit.definition, job_id=record["job_id"])
    except Exception as exc:
        hub.jobs.update(record["job_id"], status="rejected", message=str(exc))
        raise HTTPException(400, str(exc))
    await push_snapshot()
    return {
        "job_id": record["job_id"],
        "status": status,
        "status_url": f"/api/experiments/jobs/{record['job_id']}",
        "logs_url": f"/api/experiments/jobs/{record['job_id']}/logs/workload",
        "result_url": f"/api/experiments/jobs/{record['job_id']}",
    }


@app.post("/api/experiments/jobs/{job_id}/resume")
async def experiment_job_resume(job_id: str, submit: ExperimentJobResumeSubmit | None = None):
    if not hub.ppk.connected:
        raise HTTPException(400, "Connect the PPK2 before resuming an experiment")
    try:
        record = hub.jobs.create_resume_experiment(
            job_id,
            client_request_id=submit.client_request_id if submit else None,
        )
    except KeyError:
        raise HTTPException(404, "Job not found")
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    if record.get("idempotent_replay"):
        return {
            "job_id": record["job_id"],
            "source_job_id": job_id,
            "status": {"state": "running" if record.get("status") in {"submitted", "starting", "running"} else "idle"},
            "idempotent_replay": True,
            "status_url": f"/api/experiments/jobs/{record['job_id']}",
            "logs_url": f"/api/experiments/jobs/{record['job_id']}/logs/workload",
            "result_url": f"/api/experiments/jobs/{record['job_id']}",
        }
    definition = ExperimentDefinition.model_validate(record["definition"])
    try:
        status = hub.experiment.start(definition, job_id=record["job_id"])
    except Exception as exc:
        hub.jobs.update(record["job_id"], status="rejected", message=str(exc))
        raise HTTPException(400, str(exc))
    await push_snapshot()
    return {
        "job_id": record["job_id"],
        "source_job_id": job_id,
        "status": status,
        "resume_request": record.get("resume_request"),
        "status_url": f"/api/experiments/jobs/{record['job_id']}",
        "logs_url": f"/api/experiments/jobs/{record['job_id']}/logs/workload",
        "result_url": f"/api/experiments/jobs/{record['job_id']}",
    }


@app.post("/api/experiments/stop")
async def experiment_stop():
    status = await asyncio.to_thread(hub.experiment.stop)
    await push_snapshot()
    return status


@app.get("/api/experiments/jobs")
async def experiment_jobs():
    return hub.jobs.list(limit=100)


@app.get("/api/experiments/pipeline-comparisons")
async def experiment_pipeline_comparisons():
    rows = []
    file_to_job: dict[str, str] = {}
    latest_rows: dict[tuple, dict] = {}
    latest_mcu_rows: dict[tuple, dict] = {}
    reports = []
    try:
        from .project_workloads import (
            build_mcu_transport_comparison_diagnostics,
            build_mcu_transport_comparisons,
            build_pipeline_comparison_diagnostics,
            build_pipeline_comparisons,
            mcu_transport_compare_key,
            pipeline_compare_key,
        )
    except Exception as exc:
        raise HTTPException(500, f"Pipeline comparison unavailable: {exc}")

    for record in hub.jobs.list(limit=250):
        if record.get("status") not in {"finished", "ok"}:
            continue
        hydrated = hydrate_job_record(record)
        report = hydrated.get("workload_report")
        if not isinstance(report, dict):
            continue
        summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
        if summary.get("status") != "ok" or summary.get("publication_ready") != "ok":
            continue
        report_rows = summary.get("metrics") if isinstance(summary.get("metrics"), list) else []
        if not report_rows:
            continue
        source_timestamp = _job_timestamp_value(hydrated) or _job_timestamp_value(record)
        reports.append(
            {
                "job_id": hydrated.get("job_id"),
                "name": (hydrated.get("definition") or {}).get("name")
                if isinstance(hydrated.get("definition"), dict)
                else hydrated.get("job_id"),
                "data_pipeline": (report.get("request") or {}).get("data_pipeline")
                if isinstance(report.get("request"), dict)
                else None,
                "status": summary.get("status"),
                "publication_ready": summary.get("publication_ready"),
                "rows": len(report_rows),
                "selection_timestamp": source_timestamp,
                **_workload_report_artifact_ref(hydrated),
            }
        )
        for row in report_rows:
            if not isinstance(row, dict):
                continue
            row_copy = dict(row)
            row_copy["source_job_id"] = hydrated.get("job_id")
            row_copy["source_job_name"] = reports[-1]["name"]
            row_copy["source_job_timestamp"] = source_timestamp
            if row_copy.get("file"):
                file_to_job[str(row_copy["file"])] = str(hydrated.get("job_id"))
            backend = row_copy.get("mcu_transport_backend") or (
                row_copy.get("configuration", {}).get("mcu_transport")
                if isinstance(row_copy.get("configuration"), dict)
                else None
            ) or "python"
            row_copy["mcu_transport_backend"] = backend
            latest_mcu_key = (*mcu_transport_compare_key(row_copy), str(backend))
            if _pipeline_row_is_newer(row_copy, latest_mcu_rows.get(latest_mcu_key)):
                latest_mcu_rows[latest_mcu_key] = row_copy
            mode = row_copy.get("certification_mode")
            if mode not in {"host_preprocessed_stream", "raw_onchip_preproc"}:
                continue
            latest_key = (*pipeline_compare_key(row_copy), mode)
            if _pipeline_row_is_newer(row_copy, latest_rows.get(latest_key)):
                latest_rows[latest_key] = row_copy

    rows = list(latest_rows.values())
    mcu_rows = list(latest_mcu_rows.values())
    comparisons = build_pipeline_comparisons(rows)
    diagnostics = build_pipeline_comparison_diagnostics(rows)
    mcu_comparisons = build_mcu_transport_comparisons(mcu_rows)
    mcu_diagnostics = build_mcu_transport_comparison_diagnostics(mcu_rows)
    for item in comparisons:
        host_file = item.get("host_file")
        raw_file = item.get("raw_file")
        if host_file is not None:
            item["host_job_id"] = file_to_job.get(str(host_file))
        if raw_file is not None:
            item["raw_job_id"] = file_to_job.get(str(raw_file))
    for item in mcu_comparisons:
        python_file = item.get("python_file")
        rust_file = item.get("rust_file")
        if python_file is not None:
            item["python_job_id"] = file_to_job.get(str(python_file))
        if rust_file is not None:
            item["rust_job_id"] = file_to_job.get(str(rust_file))

    payload = {
        "schema_id": PIPELINE_COMPARISON_SCHEMA_ID,
        "schema_version": 1,
        "schema": pipeline_comparison_schema_record(),
        "device_profiles": device_profiles_schema_record(),
        "metric_catalog": metric_catalog_schema_record(),
        "requirement_trace": requirement_trace_schema_record(),
        "generated_at": datetime.now(UTC).isoformat(),
        "status": "ok" if comparisons else "missing",
        "comparison_count": len(comparisons),
        "selection_policy": {
            "source": "latest_publication_ready_jobs",
            "job_limit": 250,
            "dedupe": "latest_per_device_dataset_model_seed_samples_runs_lineage_mode",
        },
        "reports": reports,
        "comparisons": comparisons,
        "diagnostics": diagnostics,
        "mcu_transport_comparison_count": len(mcu_comparisons),
        "mcu_transport_comparisons": mcu_comparisons,
        "mcu_transport_diagnostics": mcu_diagnostics,
    }
    errors = validate_pipeline_comparison_report(payload)
    if errors:
        raise HTTPException(500, {"message": "Pipeline comparison schema validation failed", "errors": errors})
    payload["artifact"] = _write_latest_pipeline_comparison_artifact(payload)
    errors = validate_pipeline_comparison_report(payload)
    if errors:
        raise HTTPException(500, {"message": "Pipeline comparison artifact validation failed", "errors": errors})
    return payload


def hydrate_job_record(record: dict) -> dict:
    result = record.get("result") if isinstance(record.get("result"), dict) else {}
    partial = result.get("partial_workload_report") if isinstance(result.get("partial_workload_report"), dict) else {}
    report = None
    if partial.get("file"):
        path = (hub.jobs.root / str(partial["file"])).resolve()
        try:
            if str(path).startswith(str(hub.jobs.root.resolve())) and path.exists():
                report = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            report = None

    power_summary = []
    meta_file = result.get("meta_file")
    if meta_file:
        try:
            meta_path = _safe_data_path(str(meta_file))
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            if isinstance(meta.get("power_summary"), list):
                power_summary = meta["power_summary"]
            if report is None and isinstance(meta.get("workload_report"), dict):
                report = meta["workload_report"]
        except Exception:
            power_summary = []

    if isinstance(report, dict):
        try:
            from .project_workloads import normalize_workload_report

            record["workload_report"] = normalize_workload_report(report, power_summary)
        except Exception:
            record["workload_report"] = report
    return record


@app.get("/api/experiments/jobs/{job_id}")
async def experiment_job(job_id: str):
    try:
        record = hub.jobs.get(job_id)
    except KeyError:
        raise HTTPException(404, "Job not found")
    if hub.experiment.status().get("job_id") == job_id:
        record["live_status"] = hub.experiment.status()
    return hydrate_job_record(record)


@app.post("/api/experiments/jobs/{job_id}/stop")
async def experiment_job_stop(job_id: str):
    status = hub.experiment.status()
    if status.get("job_id") != job_id or status.get("state") != "running":
        raise HTTPException(400, "That job is not the active running experiment")
    hub.jobs.update(job_id, status="stopping", message="Stop requested")
    stopped = await asyncio.to_thread(hub.experiment.stop)
    await push_snapshot()
    return stopped


@app.get("/api/experiments/jobs/{job_id}/logs")
async def experiment_job_log_streams(job_id: str):
    try:
        return {"job_id": job_id, "streams": hub.jobs.list_log_streams(job_id)}
    except KeyError:
        raise HTTPException(404, "Job not found")


@app.get("/api/experiments/jobs/{job_id}/logs/{stream}/download")
async def experiment_job_log_download(job_id: str, stream: str):
    try:
        hub.jobs.get(job_id)
    except KeyError:
        raise HTTPException(404, "Job not found")
    path = hub.jobs.log_path(job_id, stream)
    if not path.exists() or not path.is_file():
        raise HTTPException(404, "Log stream not found")
    return FileResponse(path, filename=path.name, media_type="text/plain")


@app.get("/api/experiments/jobs/{job_id}/logs/{stream}")
async def experiment_job_log(job_id: str, stream: str, offset: int = 0, limit: int = 65_536):
    try:
        hub.jobs.get(job_id)
    except KeyError:
        raise HTTPException(404, "Job not found")
    return hub.jobs.read_log(job_id, stream, offset=offset, limit=limit)


def _safe_experiment_artifact_path(name: str) -> Path:
    if not isinstance(name, str) or not name:
        raise HTTPException(404, "Artifact not found")
    normalized = name.replace("\\", "/")
    candidate_rel = Path(normalized)
    if candidate_rel.is_absolute() or any(part in {"", ".", ".."} for part in candidate_rel.parts):
        raise HTTPException(404, "Artifact not found")
    if candidate_rel.suffix.lower() != ".json":
        raise HTTPException(404, "Artifact not found")
    allowed_roots = [
        hub.jobs.root.resolve(),
        DATA_DIR.resolve(),
        (PROJECT_ROOT / "projects" / "esp32_paper" / "results").resolve(),
    ]
    candidates = []
    if len(candidate_rel.parts) == 1:
        safe_name = "".join(c for c in normalized if c.isalnum() or c in "-_.")
        if safe_name != normalized:
            raise HTTPException(404, "Artifact not found")
        candidates.append((hub.jobs.root / safe_name).resolve())
    else:
        candidates.append((hub.jobs.root / candidate_rel).resolve())
        candidates.append((PROJECT_ROOT / candidate_rel).resolve())
        candidates.append((DATA_DIR / candidate_rel).resolve())
    for path in candidates:
        if any(path == root or str(path).startswith(str(root) + "/") for root in allowed_roots):
            if path.exists() and path.is_file():
                return path
    raise HTTPException(404, "Artifact not found")


def _safe_job_artifact_path(name: str) -> Path:
    return _safe_experiment_artifact_path(name)


@app.get("/api/experiments/artifacts/{name}/download")
async def experiment_artifact_download(name: str):
    p = _safe_experiment_artifact_path(name)
    return FileResponse(p, filename=p.name, media_type="application/json")


@app.get("/api/experiments/artifacts/download")
async def experiment_artifact_download_by_query(name: str):
    p = _safe_experiment_artifact_path(name)
    return FileResponse(p, filename=p.name, media_type="application/json")


@app.get("/api/experiments/status")
async def experiment_status():
    return hub.experiment.status()


# === Recordings / data ====================================================
def _safe_data_path(name: str) -> Path:
    p = (DATA_DIR / name).resolve()
    if not str(p).startswith(str(DATA_DIR.resolve())) or not p.exists():
        raise HTTPException(404, "File not found")
    return p


@app.get("/api/recordings")
async def list_recordings():
    items = []
    for meta in sorted(DATA_DIR.glob("*.json"), reverse=True):
        try:
            data = json.loads(meta.read_text())
        except Exception:
            continue
        csv_name = data.get("csv_file", "")
        csv_path = DATA_DIR / csv_name
        workload = data.get("workload") or {}
        workload_report = data.get("workload_report") or {}
        items.append(
            {
                "run_id": data.get("run_id", meta.stem),
                "name": data.get("name", meta.stem),
                "started_at": data.get("started_at", ""),
                "duration_s": data.get("duration_s", 0),
                "samples": data.get("samples", 0),
                "state": data.get("state", ""),
                "workload_project": workload.get("project"),
                "workload_status": workload_report.get("status"),
                "csv_file": csv_name,
                "meta_file": meta.name,
                "size_bytes": csv_path.stat().st_size if csv_path.exists() else 0,
            }
        )
    return items


@app.get("/api/recordings/{name}/meta")
async def recording_meta(name: str):
    p = _safe_data_path(name)
    data = json.loads(p.read_text())
    report = data.get("workload_report")
    if isinstance(report, dict):
        try:
            from .project_workloads import normalize_workload_report

            data["workload_report"] = normalize_workload_report(report, data.get("power_summary") or [])
        except Exception as exc:
            log.warning("Could not normalize workload report for %s: %s", name, exc)
    return JSONResponse(data)


@app.get("/api/recordings/{name}/download")
async def recording_download(name: str):
    p = _safe_data_path(name)
    return FileResponse(p, filename=p.name, media_type="text/csv")


@app.delete("/api/recordings/{run_id}")
async def recording_delete(run_id: str):
    removed = []
    for ext in (".csv", ".json"):
        for p in DATA_DIR.glob(f"{run_id}*{ext}"):
            if str(p.resolve()).startswith(str(DATA_DIR.resolve())):
                p.unlink(missing_ok=True)
                removed.append(p.name)
    if not removed:
        raise HTTPException(404, "Recording not found")
    return {"removed": removed}


# === Devices ==============================================================
@app.get("/api/devices")
async def list_devices():
    return hub.devices.status_all()


@app.get("/api/serial/ports")
async def serial_ports():
    return list_serial_ports()


@app.get("/api/serial/locks")
async def serial_locks():
    return hub.serial.serial_lock_report()


@app.post("/api/serial/locks/cleanup")
async def serial_locks_cleanup():
    return hub.serial.cleanup_stale_port_locks()


@app.post("/api/serial/locks/{lock_id}/release")
async def serial_lock_release(lock_id: str, req: SerialLockReleaseRequest):
    try:
        result = hub.serial.force_release_port_lock(lock_id, force_live=req.force_live, reason=req.reason)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    if result.get("status") == "missing":
        raise HTTPException(404, "Serial lock not found")
    if result.get("status") == "live_lock_not_released":
        raise HTTPException(409, "Serial lock belongs to a live process; set force_live to release it")
    return result


@app.post("/api/devices/automap")
async def devices_automap():
    if hub.experiment.running:
        raise HTTPException(400, "Stop the running experiment first")
    try:
        hub.devices.automap()
    except Exception as exc:
        raise HTTPException(400, str(exc))
    return {"started": True}


@app.post("/api/devices/detect-baud")
async def devices_detect_baud():
    if hub.experiment.running:
        raise HTTPException(400, "Stop the running experiment first")
    try:
        hub.devices.detect_baud()
    except Exception as exc:
        raise HTTPException(400, str(exc))
    return {"started": True}


@app.get("/api/devices/report")
async def devices_report():
    return hub.devices.last_report()


def _device_or_404(device_id: str):
    try:
        return hub.devices.status(device_id)
    except KeyError as exc:
        raise HTTPException(404, str(exc))


@app.post("/api/devices/{device_id}/power")
async def device_power(device_id: str, req: DevicePowerRequest):
    _device_or_404(device_id)
    try:
        return await asyncio.to_thread(hub.devices.power, device_id, req.on)
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.post("/api/devices/{device_id}/boot")
async def device_boot(device_id: str, req: DeviceBootRequest):
    _device_or_404(device_id)
    try:
        return await asyncio.to_thread(hub.devices.boot, device_id, req.high)
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.post("/api/devices/{device_id}/reset")
async def device_reset(device_id: str):
    _device_or_404(device_id)
    try:
        return await asyncio.to_thread(hub.devices.reset, device_id, False)
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.post("/api/devices/{device_id}/bootloader")
async def device_bootloader(device_id: str):
    _device_or_404(device_id)
    try:
        return await asyncio.to_thread(hub.devices.enter_bootloader, device_id)
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.post("/api/devices/{device_id}/console/open")
async def device_console_open(device_id: str, req: DeviceConsoleOpenRequest):
    _device_or_404(device_id)
    try:
        return await asyncio.to_thread(hub.devices.open_console, device_id, req.baud)
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.post("/api/devices/{device_id}/console/close")
async def device_console_close(device_id: str):
    _device_or_404(device_id)
    return await asyncio.to_thread(hub.devices.close_console, device_id)


@app.post("/api/devices/{device_id}/console/write")
async def device_console_write(device_id: str, req: DeviceWriteRequest):
    _device_or_404(device_id)
    try:
        hub.devices.write_console(device_id, req.data, req.newline)
    except Exception as exc:
        raise HTTPException(400, str(exc))
    return {"ok": True}


@app.get("/api/devices/{device_id}/console/recent")
async def device_console_recent(device_id: str):
    _device_or_404(device_id)
    return {"text": hub.serial.recent(device_id)}


@app.post("/api/devices/{device_id}/port")
async def device_port(device_id: str, req: DevicePortRequest):
    _device_or_404(device_id)
    try:
        return await asyncio.to_thread(hub.devices.assign_port, device_id, req.serial_port)
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.post("/api/devices/{device_id}/config")
async def device_config(device_id: str, req: DeviceUpdateRequest):
    _device_or_404(device_id)
    return hub.devices.update(
        device_id,
        name=req.name,
        baud=req.baud,
        runner_baud=req.runner_baud,
        flash_baud=req.flash_baud,
    )


@app.post("/api/devices/{device_id}/flash")
async def device_flash(device_id: str, req: FlashRequest):
    _device_or_404(device_id)
    images = []
    for img in req.images:
        path = (FIRMWARE_DIR / img.file).resolve()
        if not str(path).startswith(str(FIRMWARE_DIR.resolve())) or not path.exists():
            raise HTTPException(404, f"Firmware not found: {img.file}")
        images.append((img.address, str(path)))
    try:
        hub.devices.flash(device_id, images, req.baud)
    except Exception as exc:
        raise HTTPException(400, str(exc))
    return {"started": True}


# === Firmware files =======================================================
@app.get("/api/firmware")
async def firmware_list():
    out = []
    for p in sorted(FIRMWARE_DIR.glob("*")):
        if p.is_file():
            out.append({"file": p.name, "size_bytes": p.stat().st_size})
    return out


@app.post("/api/firmware")
async def firmware_upload(file: UploadFile = File(...)):
    name = Path(file.filename or "firmware.bin").name
    dest = (FIRMWARE_DIR / name).resolve()
    if not str(dest).startswith(str(FIRMWARE_DIR.resolve())):
        raise HTTPException(400, "Invalid filename")
    data = await file.read()
    dest.write_bytes(data)
    return {"file": name, "size_bytes": len(data)}


@app.delete("/api/firmware/{name}")
async def firmware_delete(name: str):
    dest = (FIRMWARE_DIR / Path(name).name).resolve()
    if not str(dest).startswith(str(FIRMWARE_DIR.resolve())) or not dest.exists():
        raise HTTPException(404, "Not found")
    dest.unlink()
    return {"removed": dest.name}


# === WebSocket ============================================================
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await hub.connect(ws)
    try:
        while True:
            # We don't expect client messages; this keeps the socket open
            # and detects disconnects.
            await ws.receive_text()
    except WebSocketDisconnect:
        hub.disconnect(ws)
    except Exception:
        hub.disconnect(ws)


# === Static frontend ======================================================
if FRONTEND_DIR.exists():
    app.mount("/", StaticFiles(directory=str(FRONTEND_DIR), html=True), name="frontend")
