"""Serial identity for split PPK2 supply rails."""
from pathlib import Path
import json
import re
from .config import DATA_DIR

FILE = DATA_DIR / "ppk-banks.json"
PREFIX = "usb-Nordic_Semiconductor_PPK2_"
ROOT = Path("/dev/serial/by-id")


def port(serial):
    if not serial:
        return ""
    if not re.fullmatch(r"[A-F0-9]{12}", serial):
        raise ValueError("Invalid PPK2 serial")
    return str(ROOT / f"{PREFIX}{serial}-if01")


def detected():
    return sorted(p.name[len(PREFIX):-5] for p in ROOT.glob(PREFIX+"*-if01") if p.exists())


def read():
    return json.loads(FILE.read_text()) if FILE.exists() else {}


def assign(key, serial, meters):
    if serial and serial not in detected():
        raise ValueError("PPK2 not present")
    target = meters[key]
    peer = meters["B" if key == "A" else "A"]
    path = port(serial)
    if path and path == peer.binding:
        raise ValueError("Meter already assigned")
    if target.connected or target.dut_power:
        raise ValueError("Disconnect meter first")
    config = read()
    config[key] = serial
    tmp = FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(config))
    tmp.replace(FILE)
    target.binding = path
