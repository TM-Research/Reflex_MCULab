import tempfile
import unittest
from pathlib import Path
from unittest import mock

from backend.app import flasher
from backend.app.config import Device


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


class FakeProc:
    def __init__(self, cmd, payload: bytes, returncode: int = 0):
        self.cmd = cmd
        self.stdout = ["read ok\n"]
        self.returncode = returncode
        Path(cmd[-1]).write_bytes(payload)

    def wait(self):
        return self.returncode

    def terminate(self):
        self.returncode = -15


class FlashAttestationTests(unittest.TestCase):
    def test_flash_command_uses_manual_reset_contract(self):
        cmd = flasher.flash_command(sample_device(), [("0x10000", "/tmp/firmware.bin")], baud=921600)

        self.assertIn("write-flash", cmd)
        self.assertIn("--before", cmd)
        self.assertIn("no-reset", cmd)
        self.assertIn("--after", cmd)
        self.assertIn("/tmp/tty-test", cmd)
        self.assertEqual(cmd[-2:], ["0x10000", "/tmp/firmware.bin"])

    def test_readback_digest_matches_image(self):
        payload = b"firmware-image"
        outputs = []
        with tempfile.TemporaryDirectory() as tmp:
            image = Path(tmp) / "firmware.bin"
            image.write_bytes(payload)

            def fake_popen(cmd, **_kwargs):
                return FakeProc(cmd, payload)

            with (
                mock.patch("backend.app.flasher.subprocess.Popen", side_effect=fake_popen),
                mock.patch(
                    "backend.app.flasher.esptool_version",
                    return_value={"version": "esptool.py v5.0", "returncode": 0},
                ),
            ):
                result = flasher.run_flash_readback_digest(
                    sample_device(),
                    [("0x10000", str(image))],
                    outputs.append,
                )

        self.assertEqual(result["schema_id"], "esp32-paper-board-flash-attestation.v1")
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["regions"][0]["status"], "ok")
        self.assertEqual(result["regions"][0]["expected_sha256"], result["regions"][0]["readback_sha256"])
        self.assertEqual(result["esptool_version"]["version"], "esptool.py v5.0")
        self.assertTrue(any("read-flash" in line for line in outputs))

    def test_readback_digest_mismatch_fails(self):
        outputs = []
        with tempfile.TemporaryDirectory() as tmp:
            image = Path(tmp) / "firmware.bin"
            image.write_bytes(b"expected")

            def fake_popen(cmd, **_kwargs):
                return FakeProc(cmd, b"actual")

            with (
                mock.patch("backend.app.flasher.subprocess.Popen", side_effect=fake_popen),
                mock.patch(
                    "backend.app.flasher.esptool_version",
                    return_value={"version": "esptool.py v5.0", "returncode": 0},
                ),
            ):
                result = flasher.run_flash_readback_digest(
                    sample_device(),
                    [("0x10000", str(image))],
                    outputs.append,
                )

        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["regions"][0]["status"], "failed")
        self.assertNotEqual(result["regions"][0]["expected_sha256"], result["regions"][0]["readback_sha256"])


if __name__ == "__main__":
    unittest.main()
