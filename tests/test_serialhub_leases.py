import unittest
import json
import tempfile
from pathlib import Path

from backend.app.config import Device
from backend.app.serialhub import SerialManager


def device(device_id: str, port: str) -> Device:
    return Device(
        id=device_id,
        name=device_id.upper(),
        chip="esp32c3",
        boot_gpio=1,
        power_channel=1,
        ttl_channel=1,
        serial_port=port,
    )


class SerialManagerLeaseTests(unittest.TestCase):
    def test_lease_blocks_other_device_on_same_physical_port(self):
        with tempfile.TemporaryDirectory() as tmp:
            serial = SerialManager(lambda *_: None, lock_root=Path(tmp))
            first = device("first", "/tmp/shared-tty")
            second = device("second", "/tmp/shared-tty")

            lease = serial.acquire(first, "workload", "phase")

            with self.assertRaisesRegex(RuntimeError, "busy"):
                serial.acquire(second, "flash", "flash")

            serial.release(first, "workload", lease)
            self.assertIsNone(serial.owner(first))

    def test_release_requires_matching_lease_token(self):
        with tempfile.TemporaryDirectory() as tmp:
            serial = SerialManager(lambda *_: None, lock_root=Path(tmp))
            board = device("board", "/tmp/board-tty")

            lease = serial.acquire(board, "workload", "phase")

            serial.release(board, "workload", "wrong-token")
            self.assertEqual(serial.owner(board)["lease_id"], lease)

            serial.release(board, "workload", lease)
            self.assertIsNone(serial.owner(board))

    def test_preempt_console_replaces_only_the_console_lease(self):
        with tempfile.TemporaryDirectory() as tmp:
            serial = SerialManager(lambda *_: None, lock_root=Path(tmp))
            board = device("board", "/tmp/board-tty")

            console_lease = serial.acquire(board, "console", "dashboard UART")
            workload_lease = serial.acquire(board, "workload", "phase", preempt_console=True)

            self.assertEqual(serial.owner(board)["lease_id"], workload_lease)
            serial.release(board, "console", console_lease)
            self.assertEqual(serial.owner(board)["lease_id"], workload_lease)

            serial.release(board, "workload", workload_lease)
            self.assertIsNone(serial.owner(board))

    def test_cross_process_lock_blocks_second_manager(self):
        with tempfile.TemporaryDirectory() as tmp:
            lock_root = Path(tmp)
            first = SerialManager(lambda *_: None, lock_root=lock_root)
            second = SerialManager(lambda *_: None, lock_root=lock_root)
            board = device("board", "/tmp/shared-cross-process-tty")

            lease = first.acquire(board, "workload", "phase")

            owner = second.owner(board)
            self.assertTrue(owner["cross_process"])
            self.assertEqual(owner["owner"], "workload")
            with self.assertRaisesRegex(RuntimeError, "workload: phase"):
                second.acquire(board, "flash", "flash")

            first.release(board, "workload", lease)
            self.assertIsNone(second.owner(board))

    def test_stale_cross_process_lock_is_reclaimed(self):
        with tempfile.TemporaryDirectory() as tmp:
            lock_root = Path(tmp)
            serial = SerialManager(lambda *_: None, lock_root=lock_root)
            board = device("board", "/tmp/stale-cross-process-tty")
            lease = serial.acquire(board, "workload", "phase")
            owner = serial.owner(board)
            lock_file = Path(owner["lock_file"])
            serial.release(board, "workload", lease)
            lock_file.write_text(
                json.dumps(
                    {
                        "schema_id": "serial-port-lock.v1",
                        "schema_version": 1,
                        "pid": 999999999,
                        "port": str(Path(board.serial_port).resolve(strict=False)),
                        "owner": "dead",
                        "detail": "old process",
                        "lease_id": "stale",
                    }
                ),
                encoding="utf-8",
            )

            new_lease = serial.acquire(board, "workload", "phase")

            self.assertEqual(serial.owner(board)["lease_id"], new_lease)
            serial.release(board, "workload", new_lease)

    def test_startup_cleanup_removes_dead_locks_but_reports_live_locks(self):
        with tempfile.TemporaryDirectory() as tmp:
            lock_root = Path(tmp)
            serial = SerialManager(lambda *_: None, lock_root=lock_root)
            dead = lock_root / "dead.json"
            live = lock_root / "live.json"
            dead.write_text(
                json.dumps(
                    {
                        "schema_id": "serial-port-lock.v1",
                        "schema_version": 1,
                        "pid": 999999999,
                        "port": "/tmp/dead-tty",
                        "owner": "workload",
                        "detail": "old process",
                        "lease_id": "dead",
                    }
                ),
                encoding="utf-8",
            )
            live.write_text(
                json.dumps(
                    {
                        "schema_id": "serial-port-lock.v1",
                        "schema_version": 1,
                        "pid": __import__("os").getpid(),
                        "port": "/tmp/live-tty",
                        "owner": "external",
                        "detail": "still running",
                        "lease_id": "live",
                    }
                ),
                encoding="utf-8",
            )

            result = serial.cleanup_stale_port_locks()

            self.assertEqual(result["removed_count"], 1)
            self.assertEqual(result["live_count"], 1)
            self.assertFalse(dead.exists())
            self.assertTrue(live.exists())

    def test_serial_lock_report_and_admin_release_policy(self):
        with tempfile.TemporaryDirectory() as tmp:
            lock_root = Path(tmp)
            serial = SerialManager(lambda *_: None, lock_root=lock_root)
            board = device("board", "/tmp/admin-lock-tty")

            lease = serial.acquire(board, "workload", "phase")
            owner = serial.owner(board)
            lock_id = owner["lock_id"]

            report = serial.serial_lock_report()
            self.assertEqual(report["lock_count"], 1)
            self.assertEqual(report["live_external_count"], 1)
            self.assertEqual(report["locks"][0]["lock_id"], lock_id)

            denied = serial.force_release_port_lock(lock_id, reason="test")
            self.assertEqual(denied["status"], "live_lock_not_released")
            self.assertFalse(denied["released"])
            self.assertIsNotNone(serial.owner(board))

            released = serial.force_release_port_lock(lock_id, force_live=True, reason="operator confirmed stale")
            self.assertEqual(released["status"], "released_live")
            self.assertTrue(released["released"])
            self.assertFalse(Path(owner["lock_file"]).exists())

            # In-process ownership still requires the original owner to release; the
            # admin path only removes the cross-process file for external recovery.
            self.assertIsNotNone(serial.owner(board))
            serial.release(board, "workload", lease)
            self.assertIsNone(serial.owner(board))


if __name__ == "__main__":
    unittest.main()
