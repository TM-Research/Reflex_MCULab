"""Pydantic request/response schemas shared across the API."""
from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator


# --- Relays ---------------------------------------------------------------
class RelaySetRequest(BaseModel):
    on: bool


class RelayBulkRequest(BaseModel):
    # channel -> on/off
    states: dict[int, bool]


class RelayRenameRequest(BaseModel):
    names: dict[int, str]


class RelayState(BaseModel):
    channel: int
    pin: int
    name: str
    on: bool


# --- PPK2 -----------------------------------------------------------------
PPK2Mode = Literal["ampere", "source"]


class PPK2ConfigRequest(BaseModel):
    mode: PPK2Mode = "source"
    # Source-meter output voltage in millivolts (800-5000).
    source_voltage_mv: int = Field(default=5000, ge=800, le=5000)


class PPK2DUTRequest(BaseModel):
    on: bool


class PPK2Status(BaseModel):
    connected: bool
    simulated: bool
    port: Optional[str] = None
    mode: PPK2Mode = "source"
    source_voltage_mv: int = 5000
    dut_power: bool = False
    measuring: bool = False
    sample_rate_hz: int = 100_000
    # Latest readings (when measuring).
    current_ua: Optional[float] = None
    voltage_mv: Optional[float] = None
    power_mw: Optional[float] = None


# --- Serial locks ---------------------------------------------------------
class SerialLockReleaseRequest(BaseModel):
    force_live: bool = False
    reason: str = Field(default="", max_length=240)


# --- Experiments ----------------------------------------------------------
SUPPORTED_ESP32_PAPER_MODELS = (
    "TM_BO",
    "TM_VANILLA",
    "TM_SPARSE",
    "BNN",
    "EFDT",
    "HOEFFDING",
    "HAT",
    "SGT",
)
ESP32_PAPER_FAULT_DRILLS = (
    "usb_disconnect",
    "power_cycle_ack_wait",
    "serial_busy_console",
    "bad_baud",
    "queue_overflow",
)
ESP32PaperFaultDrill = Literal[
    "usb_disconnect",
    "power_cycle_ack_wait",
    "serial_busy_console",
    "bad_baud",
    "queue_overflow",
]


class ExperimentStep(BaseModel):
    label: str = ""
    duration_s: float = Field(gt=0, le=86_400)
    # channel -> on/off. Channels omitted keep their previous state.
    relays: dict[int, bool] = Field(default_factory=dict)


class ESP32PaperWorkload(BaseModel):
    project: Literal["esp32_paper"] = "esp32_paper"
    schema_version: int = 1
    # None means all supported devices from projects/manifest.json.
    device: Optional[str] = None
    suite: Literal["single", "paired_host_raw", "publication_matrix"] = Field(
        default="single",
        description=(
            "Execution suite. paired_host_raw and publication_matrix expand into matched "
            "host-preprocessed and raw/on-chip jobs."
        ),
    )
    suite_id: Optional[str] = None
    suite_role: Optional[Literal["host_preprocessed", "raw_onchip"]] = None
    data_pipeline: Literal["host_preprocessed", "onchip_online_preproc"] = "host_preprocessed"
    online_preproc: Literal["none", "standardize", "twine", "thermometer"] = "none"
    twine_bits: int = Field(default=1, ge=1, le=8)
    thermometer_bits: int = Field(default=6, ge=1, le=8)
    build: bool = False
    flash: bool = False
    smoke: bool = True
    serial_adapter_benchmark: bool = Field(
        default=False,
        description="Run a fast RX/TX buffer, timeout, and drain-policy sweep before smoke/study.",
    )
    study: bool = False
    models: list[str] = Field(
        default_factory=lambda: list(SUPPORTED_ESP32_PAPER_MODELS)
    )
    datasets: list[str] = Field(default_factory=lambda: ["UKMNCT_IIoT_FDIA", "IoT_clean"])
    transports: list[str] = Field(default_factory=lambda: ["bitpack"])
    runs: int = Field(default=10, ge=1, le=100)
    run_index_start: int = Field(default=1, ge=1)
    epochs: Optional[int] = Field(default=None, ge=1)
    tree_epochs: int = Field(default=1, ge=1)
    nn_epochs: int = Field(default=20, ge=1)
    fairness: Literal["none", "online", "equal-budget", "both"] = "none"
    fair_epochs: int = Field(default=20, ge=1)
    train_samples: Optional[int] = Field(default=None, ge=1)
    test_samples: Optional[int] = Field(default=None, ge=1)
    seed: int = 42
    safe_checksum: bool = True
    mcu_transport: Literal["python", "rust"] = Field(
        default="python",
        description="Host-side MCU protocol engine. rust requires an esp32-streamer sidecar.",
    )
    fault_drills: list[ESP32PaperFaultDrill] = Field(
        default_factory=list,
        description="Hardware fault drills to plan/run after normal serial readiness checks.",
    )
    js_power: bool = False
    js_serial: Optional[str] = None
    js_poll_ms: float = Field(default=100.0, gt=0)
    dry_run: bool = False

    @field_validator("models")
    @classmethod
    def validate_supported_models(cls, value: list[str]) -> list[str]:
        allowed = set(SUPPORTED_ESP32_PAPER_MODELS)
        cleaned = []
        for model in value:
            normalized = str(model).strip().upper()
            if normalized:
                cleaned.append(normalized)
        if not cleaned:
            raise ValueError("models must include at least one supported ESP32 Paper model")
        unsupported = sorted({model for model in cleaned if model not in allowed})
        if unsupported:
            raise ValueError(
                "unsupported ESP32 Paper model(s): "
                + ", ".join(unsupported)
                + f"; supported models are {', '.join(SUPPORTED_ESP32_PAPER_MODELS)}"
            )
        return cleaned

    @field_validator("fault_drills")
    @classmethod
    def normalize_fault_drills(cls, value: list[ESP32PaperFaultDrill]) -> list[ESP32PaperFaultDrill]:
        seen: set[str] = set()
        out: list[ESP32PaperFaultDrill] = []
        for drill in value:
            if drill in seen:
                continue
            seen.add(drill)
            out.append(drill)
        return out


class ExperimentDefinition(BaseModel):
    name: str = "experiment"
    notes: str = ""
    log_rate_hz: int = Field(default=1000, ge=1, le=100_000)
    # PPK2 settings to apply at the start of the run.
    ppk2: Optional[PPK2ConfigRequest] = None
    # Power the DUT (source meter) / expect external power for the run.
    dut_power: bool = True
    # Turn all relays off when the experiment finishes.
    all_off_on_finish: bool = True
    # Optional board id whose UART is captured to <run>.uart.log during the run.
    monitor_device: Optional[str] = None
    steps: list[ExperimentStep] = Field(default_factory=list)
    # Optional project workload executed under the same recorder.
    workload: Optional[ESP32PaperWorkload] = None


class ExperimentJobSubmit(BaseModel):
    schema_id: Literal["experiment.v1"] = "experiment.v1"
    definition: ExperimentDefinition
    client_request_id: Optional[str] = None


class ExperimentJobResumeSubmit(BaseModel):
    schema_id: Literal["experiment-resume-request.v1"] = "experiment-resume-request.v1"
    client_request_id: Optional[str] = None


class ExperimentStatus(BaseModel):
    state: Literal["idle", "running", "finished", "stopped", "error"]
    name: Optional[str] = None
    run_id: Optional[str] = None
    current_step: int = 0
    total_steps: int = 0
    step_label: str = ""
    step_elapsed_s: float = 0.0
    step_duration_s: float = 0.0
    elapsed_s: float = 0.0
    samples_written: int = 0
    message: str = ""
    csv_file: Optional[str] = None
    meta_file: Optional[str] = None
    job_id: Optional[str] = None


# --- Devices --------------------------------------------------------------
class DevicePowerRequest(BaseModel):
    on: bool


class DeviceBootRequest(BaseModel):
    high: bool


class DeviceConsoleOpenRequest(BaseModel):
    baud: Optional[int] = None


class DeviceWriteRequest(BaseModel):
    data: str
    newline: bool = True


class DevicePortRequest(BaseModel):
    serial_port: Optional[str] = None


class DeviceUpdateRequest(BaseModel):
    name: Optional[str] = None
    baud: Optional[int] = None
    runner_baud: Optional[int] = None
    flash_baud: Optional[int] = None


class FlashImage(BaseModel):
    address: str = "0x0"
    file: str  # filename within the firmware directory


class FlashRequest(BaseModel):
    images: list[FlashImage]
    baud: Optional[int] = None


class RecordingInfo(BaseModel):
    run_id: str
    name: str
    started_at: str
    duration_s: float
    samples: int
    csv_file: str
    meta_file: str
    size_bytes: int
