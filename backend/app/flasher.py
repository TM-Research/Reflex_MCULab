"""Firmware flashing via esptool (run as a subprocess, output streamed).

The pink 8-port USB-TTL board has no DTR/RTS auto-reset, so we put the board
into download mode ourselves (BOOT low + relay power-cycle, handled by the
DeviceManager) and invoke esptool with ``--before no-reset --after no-reset``.
This module only builds and runs the esptool command and streams its output.
"""
from __future__ import annotations

import logging
import hashlib
import subprocess
import sys
import threading
import tempfile
from pathlib import Path
from typing import Callable, Optional

from .config import Device

log = logging.getLogger("flasher")

OutputCallback = Callable[[str], None]


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def flash_command(device: Device, images: list[tuple[str, str]], baud: Optional[int] = None) -> list[str]:
    cmd = [
        sys.executable,
        "-m",
        "esptool",
        "--chip",
        device.chip,
        "--port",
        device.serial_port or "",
        "--baud",
        str(baud or device.flash_baud),
        "--before",
        "no-reset",
        "--after",
        "no-reset",
        "write-flash",
    ]
    for addr, fp in images:
        cmd += [addr, fp]
    return cmd


def esptool_version(timeout_s: float = 5.0) -> dict:
    cmd = [sys.executable, "-m", "esptool", "--version"]
    try:
        cp = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_s, check=False)
    except Exception as exc:
        return {"command": cmd, "returncode": None, "version": None, "error": str(exc)}
    text = ((cp.stdout or "") + "\n" + (cp.stderr or "")).strip()
    return {
        "command": cmd,
        "returncode": cp.returncode,
        "version": text.splitlines()[0] if text else None,
        "stdout": cp.stdout or "",
        "stderr": cp.stderr or "",
    }


def run_flash(
    device: Device,
    images: list[tuple[str, str]],          # [(address, filepath), ...]
    on_output: OutputCallback,
    stop_event: Optional[threading.Event] = None,
    baud: Optional[int] = None,
) -> tuple[bool, str]:
    if not device.serial_port:
        return False, "No serial port assigned"
    if not images:
        return False, "No firmware images provided"

    for addr, fp in images:
        if not Path(fp).exists():
            return False, f"Image not found: {fp}"

    cmd = flash_command(device, images, baud)

    on_output(f"$ {' '.join(cmd)}\n")
    log.info("Flashing %s: %s", device.name, cmd)
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
    except Exception as exc:
        return False, f"Failed to launch esptool: {exc}"

    assert proc.stdout is not None
    for line in proc.stdout:
        on_output(line)
        if stop_event is not None and stop_event.is_set():
            proc.terminate()
            on_output("\n[flash cancelled]\n")
            break
    proc.wait()
    ok = proc.returncode == 0
    msg = "Flash complete" if ok else f"esptool exited {proc.returncode}"
    on_output(f"\n[{msg}]\n")
    return ok, msg


def run_flash_readback_digest(
    device: Device,
    images: list[tuple[str, str]],
    on_output: OutputCallback,
    stop_event: Optional[threading.Event] = None,
    baud: Optional[int] = None,
) -> dict:
    if not device.serial_port:
        return {"status": "failed", "reason": "no_serial_port", "regions": []}
    if not images:
        return {"status": "failed", "reason": "no_firmware_images", "regions": []}

    regions = []
    with tempfile.TemporaryDirectory(prefix="prm-readback-") as tmp:
        tmp_dir = Path(tmp)
        for index, (addr, fp) in enumerate(images):
            image = Path(fp)
            if not image.exists():
                regions.append(
                    {
                        "address": addr,
                        "image": str(image),
                        "status": "failed",
                        "reason": "image_not_found",
                    }
                )
                continue
            expected_sha = _sha256_file(image)
            size = image.stat().st_size
            readback = tmp_dir / f"region-{index}.bin"
            cmd = [
                sys.executable,
                "-m",
                "esptool",
                "--chip",
                device.chip,
                "--port",
                device.serial_port,
                "--baud",
                str(baud or device.flash_baud),
                "--before",
                "no-reset",
                "--after",
                "no-reset",
                "read-flash",
                addr,
                str(size),
                str(readback),
            ]
            on_output(f"$ {' '.join(cmd)}\n")
            try:
                proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                )
            except Exception as exc:
                regions.append(
                    {
                        "address": addr,
                        "image": str(image),
                        "size_bytes": size,
                        "expected_sha256": expected_sha,
                        "status": "failed",
                        "reason": f"launch_failed: {exc}",
                        "command": cmd,
                    }
                )
                continue
            assert proc.stdout is not None
            for line in proc.stdout:
                on_output(line)
                if stop_event is not None and stop_event.is_set():
                    proc.terminate()
                    on_output("\n[readback cancelled]\n")
                    break
            proc.wait()
            actual_sha = _sha256_file(readback) if readback.exists() else None
            matched = proc.returncode == 0 and actual_sha == expected_sha
            regions.append(
                {
                    "address": addr,
                    "image": str(image),
                    "size_bytes": size,
                    "expected_sha256": expected_sha,
                    "readback_sha256": actual_sha,
                    "status": "ok" if matched else "failed",
                    "returncode": proc.returncode,
                    "command": cmd,
                    "reason": "readback_digest_matches_image"
                    if matched
                    else "readback_digest_mismatch_or_failed",
                }
            )
    status = "ok" if regions and all(region.get("status") == "ok" for region in regions) else "failed"
    return {
        "schema_id": "esp32-paper-board-flash-attestation.v1",
        "schema_version": 1,
        "status": status,
        "method": "esptool_readback_sha256",
        "reason": "all_readback_digests_match_staged_images" if status == "ok" else "readback_digest_failed",
        "esptool_version": esptool_version(),
        "regions": regions,
    }
