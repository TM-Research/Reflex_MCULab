import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from backend.app import ppk2


class FakeSerial:
    def reset_input_buffer(self):
        pass

    def close(self):
        pass


class FakePPKDevice:
    def __init__(self, port, *args, **kwargs):
        FakePPKAPI.attempts.append(port)
        self.port = port
        self.ser = FakeSerial()

    def stop_measuring(self):
        pass

    def get_modifiers(self):
        if self.port == "/dev/ttyACM0":
            return {"calibration": "ok"}
        raise RuntimeError("wrong port")

    def set_source_voltage(self, voltage):
        self.voltage = voltage

    def use_source_meter(self):
        self.mode = "source"

    def _write_serial(self, command):
        self.command = command


class FakePPKAPI:
    attempts = []

    def __new__(cls, *args, **kwargs):
        return FakePPKDevice(*args, **kwargs)

    @staticmethod
    def list_devices():
        return ["/dev/ttyACM1", "/dev/ttyACM0"]


class FakeCommand:
    RESET = 1


class PPK2PortHintTests(unittest.TestCase):
    def test_usb_loss_invalidates_readings(self):
        controller = ppk2.PPK2Controller()
        controller.simulated = False
        controller.connected = controller.dut_power = controller.measuring = True
        controller.port = "/dev/ttyACM0"
        controller.last_current_ua = 123
        def unplug():
            raise OSError("USB disconnected")
        controller._ppk = SimpleNamespace(get_data=unplug, ser=FakeSerial())
        with self.assertLogs("ppk2", level="ERROR"):
            controller._run_real()
        status = controller.status()
        for key in ("port", "voltage_mv", "current_ua", "power_mw"):
            self.assertIsNone(status[key])
        self.assertFalse(controller.connected or controller.measuring or controller.dut_power)
        with self.assertRaises(RuntimeError):
            controller.set_dut_power(True)

    def test_saved_hint_is_tried_before_full_acm_scan(self):
        api_pkg = types.ModuleType("ppk2_api")
        api_mod = types.ModuleType("ppk2_api.ppk2_api")
        api_mod.PPK2_API = FakePPKAPI
        api_mod.PPK2_Command = FakeCommand

        with tempfile.TemporaryDirectory() as tmp:
            hint = Path(tmp) / "ppk2-port-hint.json"
            hint.write_text(json.dumps({"port": "/dev/ttyACM0"}), encoding="utf-8")
            FakePPKAPI.attempts = []

            settings = SimpleNamespace(
                simulate=False,
                ppk2_sample_rate_hz=100_000,
                ppk2_default_voltage_mv=5000,
                ppk2_port=None,
                live_update_hz=25,
            )

            with (
                patch.dict(sys.modules, {"ppk2_api": api_pkg, "ppk2_api.ppk2_api": api_mod}),
                patch("backend.app.ppk2.settings", settings),
                patch("backend.app.ppk2.PPK2_PORT_HINT", hint),
            ):
                controller = ppk2.PPK2Controller()
                controller.connect()

        self.assertTrue(controller.connected)
        self.assertEqual(controller.port, "/dev/ttyACM0")
        self.assertEqual(FakePPKAPI.attempts, ["/dev/ttyACM0"])


if __name__ == "__main__":
    unittest.main()
