import copy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from backend.app.experiment import ExperimentRunner, Recorder, _parse_phase_label
from backend.app.models import ESP32PaperWorkload, ExperimentDefinition
from backend.app.project_workloads import normalize_workload_report

from tests.fixtures import firmware_artifact, full_memory, metric, serial_transport


class FakePPK:
    rate = 1000
    measuring = False
    stop_count = 0
    consumer_set_count = 0

    def configure(self, mode, source_voltage_mv):
        self.mode = mode
        self.source_voltage_mv = source_voltage_mv

    def voltage_mv(self):
        return 5000.0

    def set_dut_power(self, on):
        self.dut_power = on

    def start_measuring(self):
        self.measuring = True

    def stop_measuring(self):
        self.measuring = False
        self.stop_count += 1

    def set_consumer(self, consumer):
        self.consumer = consumer
        self.consumer_set_count += 1


class FakeRelay:
    def states(self):
        return {}

    def all_off(self):
        self.all_off_called = True


class FakeRecorder:
    rows = 100
    voltage_mv = 5000.0

    def __init__(self, *args, **kwargs):
        self.annotations = []

    def set_annotation(self, step_index, step_label):
        self.annotations.append((step_index, step_label))

    def consume(self, samples):
        pass

    def finalize(self):
        self.finalized = True

    def phase_summaries(self):
        common = {
            "device": "esp32-c3",
            "stage": "study",
            "data_pipeline": "onchip_online_preproc",
            "dataset": "UKMNCT_IIoT_FDIA",
            "transport": "raw",
            "model": "tm_bo",
            "rows": 3,
            "duration_s": 1.0,
            "current_uA_mean": 1000.0,
            "current_uA_std": 10.0,
            "current_uA_min": 990.0,
            "current_uA_max": 1010.0,
            "voltage_mV_mean": 5000.0,
            "voltage_mV_std": 0.0,
            "power_mW_mean": 5.0,
            "power_mW_std": 0.1,
            "energy_mJ": 1.0,
            "charge_uC": 200.0,
        }
        return [
            {
                **common,
                "label": "esp32-c3:onchip_online_preproc:UKMNCT_IIoT_FDIA:raw:tm_bo [train]",
                "base_label": "esp32-c3:onchip_online_preproc:UKMNCT_IIoT_FDIA:raw:tm_bo",
                "phase": "train",
                "subphase": "train",
            },
            {
                **common,
                "label": "esp32-c3:onchip_online_preproc:UKMNCT_IIoT_FDIA:raw:tm_bo [infer]",
                "base_label": "esp32-c3:onchip_online_preproc:UKMNCT_IIoT_FDIA:raw:tm_bo",
                "phase": "infer",
                "subphase": "infer",
            },
        ]


class FakeJobStore:
    def __init__(self):
        self.persisted_reports = []
        self.updates = []
        self.heartbeats = []

    def write_workload_report(self, job_id, report):
        self.persisted_reports.append(copy.deepcopy(report))

    def get(self, job_id):
        return {"result": {}}

    def update(self, job_id, **fields):
        self.updates.append((job_id, fields))

    def heartbeat(self, job_id, **fields):
        self.heartbeats.append((job_id, fields))

    def append_log(self, job_id, stream, text):
        return {"offset": 0, "next_offset": len(text)}


def powered_workload_report():
    row = metric(dataset="UKMNCT_IIoT_FDIA", transport="raw", successful=1, model="tm_bo")
    row["transport"] = serial_transport("firmware_v6")
    row["memory"] = full_memory()
    return normalize_workload_report(
        {
            "status": "ok",
            "request": {
                "smoke": False,
                "study": True,
                "runs": 1,
                "datasets": ["UKMNCT_IIoT_FDIA"],
                "transports": ["raw"],
                "models": ["TM_BO"],
                "data_pipeline": "onchip_online_preproc",
                "train_samples": 32,
                "test_samples": 16,
            },
            "experiment_design": {
                "factors": {
                    "devices": ["esp32-c3"],
                    "datasets": ["UKMNCT_IIoT_FDIA"],
                    "transports": ["raw"],
                    "models": ["TM_BO"],
                    "runs": 1,
                }
            },
            "devices": {
                "esp32-c3": {
                    "config": {},
                    "artifacts": [firmware_artifact()],
                    "study_runs": [
                        {
                            "dataset": "UKMNCT_IIoT_FDIA",
                            "transport": "raw",
                            "runs": 1,
                            "metrics": [row],
                        }
                    ],
                }
            },
        }
    )


class ExperimentPowerPersistenceTests(unittest.TestCase):
    def test_workload_runtime_phase_parser_keeps_non_compute_phases_structured(self):
        for phase in ("ready", "train", "infer", "analysis", "reset", "save"):
            parsed = _parse_phase_label(
                f"esp32-c2:onchip_online_preproc:UKMNCT_IIoT_FDIA:raw:tm_bo [{phase}]"
            )
            self.assertEqual(parsed["phase"], phase)
            self.assertEqual(parsed["subphase"], phase)
            self.assertEqual(parsed["model"], "tm_bo")

    def test_recorder_keeps_integrated_power_evidence_non_negative(self):
        with tempfile.TemporaryDirectory() as tmp:
            recorder = Recorder(Path(tmp) / "power.csv", log_rate_hz=10, rate=10, relay_ctrl=FakeRelay())
            recorder.voltage_mv = 5000.0
            recorder.set_annotation(
                1,
                "esp32-c3:onchip_online_preproc:UKMNCT_IIoT_FDIA:raw:tm_bo [train]",
            )
            recorder.consume(0, [-2.0] * 10, 10)
            recorder.finalize()

        summary = recorder.phase_summaries()[0]
        self.assertEqual(summary["current_uA_mean"], -2.0)
        self.assertEqual(summary["power_mW_mean"], 0.0)
        self.assertEqual(summary["energy_mJ"], 0.0)
        self.assertEqual(summary["charge_uC"], 0.0)

    def test_final_workload_report_is_persisted_after_ppk2_power_attach(self):
        jobs = FakeJobStore()
        runner = ExperimentRunner(FakeRelay(), FakePPK(), devices=object(), job_store=jobs)
        definition = ExperimentDefinition(
            name="power-persistence",
            all_off_on_finish=False,
            workload=ESP32PaperWorkload(
                device="esp32-c3",
                data_pipeline="onchip_online_preproc",
                online_preproc="standardize",
                smoke=False,
                study=True,
                models=["TM_BO"],
                datasets=["UKMNCT_IIoT_FDIA"],
                transports=["raw"],
                runs=1,
                train_samples=32,
                test_samples=16,
            ),
        )

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            with (
                patch("backend.app.experiment.DATA_DIR", data_dir),
                patch("backend.app.experiment.Recorder", FakeRecorder),
                patch("backend.app.project_workloads.run_esp32_paper", return_value=powered_workload_report()),
            ):
                runner._run(definition, job_id="job_power")

        self.assertTrue(jobs.persisted_reports)
        final = jobs.persisted_reports[-1]
        self.assertEqual(final["summary"]["power_evidence"]["status"], "ok")
        row = final["summary"]["metrics"][0]
        self.assertEqual(row["bench_power"]["source"], "ppk2")
        self.assertEqual(set(row["bench_power"]["phases"]), {"train", "infer"})
        self.assertAlmostEqual(
            final["summary"]["evidence_matrix"]["cells"][0]["power"]["train_energy_uj_per_sample"],
            31.25,
        )
        self.assertTrue(any(fields["phase"] == "measuring" for _job_id, fields in jobs.heartbeats))
        self.assertTrue(any(fields["phase"] == "workload" for _job_id, fields in jobs.heartbeats))
        self.assertTrue(any(fields["phase"] == "cleanup" for _job_id, fields in jobs.heartbeats))
        finalizing_stages = {
            (fields.get("details") or {}).get("stage")
            for _job_id, fields in jobs.heartbeats
            if fields.get("phase") == "finalizing"
        }
        self.assertIn("phase_summaries", finalizing_stages)
        self.assertIn("attach_bench_power_summary", finalizing_stages)
        self.assertIn("write_workload_report", finalizing_stages)
        self.assertIn("write_metadata", finalizing_stages)
        self.assertIn("final_job_update", finalizing_stages)
        cleanup_stages = {
            (fields.get("details") or {}).get("stage")
            for _job_id, fields in jobs.heartbeats
            if fields.get("phase") == "cleanup"
        }
        self.assertIn("recorder_finalize", cleanup_stages)
        final_updates = [fields for _job_id, fields in jobs.updates if fields.get("status") == "finished"]
        self.assertEqual(final_updates[-1]["lifecycle"]["phase"], "complete")
        cleanup = final_updates[-1]["result"]["cleanup_evidence"]
        self.assertEqual(cleanup["schema_id"], "experiment-cleanup-evidence.v1")
        self.assertEqual(cleanup["status"], "ok")
        self.assertTrue(cleanup["safe_state"]["ppk_consumer_detached"])
        self.assertTrue(cleanup["safe_state"]["measurement_stopped_if_started"])
        self.assertTrue(cleanup["safe_state"]["recorder_finalized_if_created"])
        self.assertIn("all_off_on_finish_disabled", {action.get("reason") for action in cleanup["actions"]})

    def test_workload_phase_job_update_parses_structured_progress_subphase(self):
        jobs = FakeJobStore()
        runner = ExperimentRunner(FakeRelay(), FakePPK(), devices=object(), job_store=jobs)
        definition = ExperimentDefinition(
            name="phase-status-parse",
            all_off_on_finish=False,
            workload=ESP32PaperWorkload(
                device="esp32-c3",
                data_pipeline="onchip_online_preproc",
                online_preproc="standardize",
                smoke=False,
                study=True,
                models=["TM_BO"],
                datasets=["UKMNCT_IIoT_FDIA"],
                transports=["raw"],
                runs=1,
                train_samples=32,
                test_samples=16,
            ),
        )

        def phased_report(*_args, **kwargs):
            kwargs["on_phase"](
                "esp32-c3:onchip_online_preproc:UKMNCT_IIoT_FDIA:raw:tm_bo",
                "analysis",
            )
            return powered_workload_report()

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            with (
                patch("backend.app.experiment.DATA_DIR", data_dir),
                patch("backend.app.experiment.Recorder", FakeRecorder),
                patch("backend.app.project_workloads.run_esp32_paper", side_effect=phased_report),
            ):
                runner._run(definition, job_id="job_phase_status")

        phase_updates = [
            fields["current_phase"]
            for _job_id, fields in jobs.updates
            if isinstance(fields.get("current_phase"), dict)
        ]
        self.assertTrue(phase_updates)
        parsed = phase_updates[-1]["parsed"]
        self.assertEqual(parsed["subphase"], "analysis")
        self.assertEqual(parsed["phase"], "analysis")
        self.assertEqual(parsed["model"], "tm_bo")

    def test_stopped_experiment_persists_schema_valid_cancelled_job_state(self):
        jobs = FakeJobStore()
        runner = ExperimentRunner(FakeRelay(), FakePPK(), devices=object(), job_store=jobs)
        runner._stop.set()
        definition = ExperimentDefinition(
            name="cancelled-power-persistence",
            all_off_on_finish=False,
            workload=ESP32PaperWorkload(
                device="esp32-c3",
                data_pipeline="onchip_online_preproc",
                online_preproc="standardize",
                smoke=False,
                study=True,
                models=["TM_BO"],
                datasets=["UKMNCT_IIoT_FDIA"],
                transports=["raw"],
                runs=1,
                train_samples=32,
                test_samples=16,
            ),
        )

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            with (
                patch("backend.app.experiment.DATA_DIR", data_dir),
                patch("backend.app.experiment.Recorder", FakeRecorder),
                patch("backend.app.project_workloads.run_esp32_paper", return_value=powered_workload_report()),
            ):
                runner._run(definition, job_id="job_cancelled")

        final_updates = [fields for _job_id, fields in jobs.updates if fields.get("status") == "cancelled"]
        self.assertTrue(final_updates)
        self.assertEqual(final_updates[-1]["lifecycle"]["phase"], "stopped")
        self.assertEqual(final_updates[-1]["result"]["state"], "cancelled")

    def test_failed_experiment_persists_schema_valid_failed_job_state(self):
        jobs = FakeJobStore()
        runner = ExperimentRunner(FakeRelay(), FakePPK(), devices=object(), job_store=jobs)
        definition = ExperimentDefinition(
            name="failed-power-persistence",
            all_off_on_finish=False,
            workload=ESP32PaperWorkload(
                device="esp32-c3",
                data_pipeline="onchip_online_preproc",
                online_preproc="standardize",
                smoke=False,
                study=True,
                models=["TM_BO"],
                datasets=["UKMNCT_IIoT_FDIA"],
                transports=["raw"],
                runs=1,
                train_samples=32,
                test_samples=16,
            ),
        )

        def raise_failure(*_args, **_kwargs):
            raise RuntimeError("synthetic workload failure")

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            with (
                patch("backend.app.experiment.DATA_DIR", data_dir),
                patch("backend.app.experiment.Recorder", FakeRecorder),
                patch("backend.app.project_workloads.run_esp32_paper", side_effect=raise_failure),
            ):
                runner._run(definition, job_id="job_failed")

        final_updates = [fields for _job_id, fields in jobs.updates if fields.get("status") == "failed"]
        self.assertTrue(final_updates)
        self.assertEqual(final_updates[-1]["lifecycle"]["phase"], "error")
        self.assertEqual(final_updates[-1]["result"]["state"], "failed")
        self.assertIn("synthetic workload failure", final_updates[-1]["result"]["error"])

    def test_workload_terminal_callback_stops_ppk_capture_before_cleanup(self):
        jobs = FakeJobStore()
        ppk = FakePPK()
        runner = ExperimentRunner(FakeRelay(), ppk, devices=object(), job_store=jobs)
        definition = ExperimentDefinition(
            name="terminal-power-stop",
            all_off_on_finish=False,
            workload=ESP32PaperWorkload(
                device="esp32-c3",
                data_pipeline="onchip_online_preproc",
                online_preproc="standardize",
                smoke=False,
                study=True,
                models=["TM_BO"],
                datasets=["UKMNCT_IIoT_FDIA"],
                transports=["raw"],
                runs=1,
                train_samples=32,
                test_samples=16,
            ),
        )

        def terminal_then_report(*_args, **kwargs):
            kwargs["on_terminal"]({"status": "ok"})
            return powered_workload_report()

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            with (
                patch("backend.app.experiment.DATA_DIR", data_dir),
                patch("backend.app.experiment.Recorder", FakeRecorder),
                patch("backend.app.project_workloads.run_esp32_paper", side_effect=terminal_then_report),
            ):
                runner._run(definition, job_id="job_terminal_stop")

        self.assertEqual(ppk.stop_count, 1)
        final_updates = [fields for _job_id, fields in jobs.updates if fields.get("status") == "finished"]
        cleanup = final_updates[-1]["result"]["cleanup_evidence"]
        reasons = {action.get("reason") for action in cleanup["actions"]}
        self.assertIn("already_stopped_after_workload", reasons)
        self.assertIn("already_detached_after_workload", reasons)


if __name__ == "__main__":
    unittest.main()
