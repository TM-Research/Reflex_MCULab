import threading
import unittest
from unittest import mock

from backend.app.config import Device
from backend.app.device import DeviceManager


def sample_device() -> Device:
    return Device(
        id="esp32-c3",
        name="ESP32-C3",
        chip="esp32c3",
        boot_gpio=10,
        power_channel=5,
        ttl_channel=1,
        serial_port="/tmp/tty-test",
    )


class FakeRelay:
    def __init__(self):
        self._states = {}

    def set(self, channel, on):
        self._states[int(channel)] = bool(on)

    def is_on(self, channel):
        return bool(self._states.get(int(channel), False))

    def states(self):
        return dict(self._states)


class FakeBoot:
    def __init__(self):
        self.states = {}

    def set_high(self, gpio, high):
        self.states[int(gpio)] = bool(high)

    def is_high(self, gpio):
        return bool(self.states.get(int(gpio), False))


class FakeSerial:
    def __init__(self):
        self._owners = {}
        self.closed_all = False
        self.cleaned = False

    def owner(self, device):
        return self._owners.get(device.id)

    def is_open(self, _device_id):
        return False

    def console(self, _device):
        return type("Console", (), {"baud": 115200})()

    def acquire(self, device, owner, detail="", *, preempt_console=False):
        self._owners[device.id] = {"owner": owner, "detail": detail, "lease_id": "lease"}
        return "lease"

    def release(self, device, owner, lease_id=None):
        self._owners.pop(device.id, None)

    def close_all(self):
        self.closed_all = True
        self._owners.clear()

    def cleanup_stale_port_locks(self):
        self.cleaned = True
        return {
            "schema_id": "serial-port-lock-cleanup.v1",
            "removed_count": 1,
            "live_count": 0,
            "malformed_count": 0,
            "removed": [],
            "live": [],
            "malformed": [],
        }

    def owners(self):
        return list(self._owners.values())


class FakePPK:
    connected = True
    mode = "source"
    source_voltage_mv = 5000

    def __init__(self):
        self.calls = []
        self.consumer = object()
        self.measuring = True
        self.dut_power = True

    def set_dut_power(self, on):
        self.calls.append(bool(on))
        self.dut_power = bool(on)

    def set_consumer(self, consumer):
        self.consumer = consumer

    def stop_measuring(self):
        self.measuring = False


class DeviceSupplyTests(unittest.TestCase):
    def manager(self):
        dev = sample_device()
        mgr = DeviceManager(FakeRelay(), FakeBoot(), FakeSerial(), FakePPK())
        mgr._dev = lambda _device_id: dev
        mgr._locks = {dev.id: threading.RLock()}
        return mgr, dev

    def test_power_on_ensures_ppk_source_supply(self):
        mgr, _dev = self.manager()

        mgr.power("esp32-c3", True)

        self.assertEqual(mgr._ppk.calls, [True])

    def test_reset_ensures_ppk_source_supply(self):
        mgr, _dev = self.manager()

        with mock.patch("backend.app.device.time.sleep"):
            mgr.reset("esp32-c3")

        self.assertEqual(mgr._ppk.calls, [True])

    def test_flash_sync_ensures_ppk_source_supply_before_esptool(self):
        mgr, _dev = self.manager()
        notes = []

        with (
            mock.patch("backend.app.device.time.sleep"),
            mock.patch("backend.app.device.flasher.run_flash", return_value=(True, "Flash complete")) as run_flash,
            mock.patch(
                "backend.app.device.flasher.esptool_version",
                return_value={"version": "esptool.py v5.0", "returncode": 0},
            ),
        ):
            result = mgr.flash_sync(
                "esp32-c3",
                [("0x10000", "/tmp/firmware.bin")],
                on_output=notes.append,
            )

        self.assertEqual(result["status"], "ok")
        self.assertEqual(mgr._ppk.calls, [True])
        self.assertTrue(any("PPK2 DUT power ON" in note for note in notes))
        self.assertEqual(result["serial_lease_id"], "lease")
        self.assertIn("bootloader_entry_s", result["reset_timing"])
        self.assertIn("run_mode_return_s", result["reset_timing"])
        self.assertIn("write-flash", result["flash_command"])
        self.assertEqual(result["esptool_version"]["version"], "esptool.py v5.0")
        run_flash.assert_called_once()

    def test_startup_reconciliation_forces_safe_state_and_records_evidence(self):
        mgr, dev = self.manager()
        mgr._relay.set(dev.power_channel, True)
        mgr._boot.set_high(dev.boot_gpio, True)

        with mock.patch("backend.app.device.settings.devices", [dev]):
            evidence = mgr.reconcile_startup_hardware()

        self.assertEqual(evidence["schema_id"], "startup-hardware-reconciliation.v1")
        self.assertEqual(evidence["status"], "ok")
        self.assertFalse(mgr._relay.is_on(dev.power_channel))
        self.assertFalse(mgr._boot.is_high(dev.boot_gpio))
        self.assertIsNone(mgr._ppk.consumer)
        self.assertFalse(mgr._ppk.measuring)
        self.assertFalse(mgr._ppk.dut_power)
        self.assertTrue(evidence["safe_state"]["relays_off"])
        self.assertTrue(evidence["safe_state"]["boot_lines_low"])
        self.assertTrue(evidence["safe_state"]["measurement_stopped_if_started"])
        self.assertTrue(evidence["safe_state"]["dut_power_policy_applied"])
        self.assertEqual(evidence["safe_state"]["serial_dead_locks_removed"], 1)

    def test_flash_attestation_sync_ensures_ppk_source_supply_before_readback(self):
        mgr, _dev = self.manager()
        notes = []

        with mock.patch("backend.app.device.time.sleep"), mock.patch(
            "backend.app.device.flasher.run_flash_readback_digest",
            return_value={"status": "ok", "method": "esptool_readback_sha256", "regions": []},
        ) as readback:
            result = mgr.flash_attestation_sync(
                "esp32-c3",
                [("0x10000", "/tmp/firmware.bin")],
                on_output=notes.append,
            )

        self.assertEqual(result["status"], "ok")
        self.assertEqual(mgr._ppk.calls, [True])
        self.assertTrue(any("PPK2 DUT power ON" in note for note in notes))
        self.assertTrue(any("flash readback" in note for note in notes))
        self.assertEqual(result["serial_lease_id"], "lease")
        self.assertIn("bootloader_entry_s", result["reset_timing"])
        self.assertIn("run_mode_return_s", result["reset_timing"])
        readback.assert_called_once()


if __name__ == "__main__":
    unittest.main()
