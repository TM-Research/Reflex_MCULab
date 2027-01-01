"""Read-only checks for this Pi. Never opens a serial port or changes power."""
import argparse
import hashlib
import json
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TARGETS = json.loads((ROOT / "dashboard/targets.json").read_text())
METERS = {"A": "METER_A_ID", "B": "METER_B_ID"}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def validate(s, n, ports, before_power=False):
    t = TARGETS[str(n)]
    require(not t["serial"].endswith("_SERIAL"), "Configure target serial first")
    bank = "A" if n <= 4 else "B"
    expected = {int(i): (r["pin"], r["model"]) for i, r in TARGETS.items()}
    expected.update({4: (23, "IN4"), 5: (24, "IN5")})
    require(s["relay_simulated"] is False and s["boot_simulated"] is False, "Simulation")
    require(len(s["relays"]) == 8 and
            {r["channel"]: (r["pin"], r["name"]) for r in s["relays"]} == expected,
            "Unexpected relay mapping")
    require(s["experiment"]["state"] == "idle" and not s["jobs"], "Check experiments and jobs")
    active = [r["channel"] for r in s["relays"] if r["on"]]
    require(active == ([] if before_power else [n]), f"Active relays {active}")
    p = s["ppk2" if bank == "A" else "ppk2_b"]
    meter = METERS[bank]
    require(p["binding"] == p["port"] == f"/dev/serial/by-id/usb-Nordic_Semiconductor_PPK2_{meter}-if01"
            and s["meter_usb"].count(meter) == 1, "PPK2 identity mismatch")
    require(p["simulated"] is False and p["mode"] == "source" and p["source_voltage_mv"] == 3300
            and all(p[k] is True for k in ("connected", "present", "measuring", "dut_power")),
            "Expected live 3.3 V source with sampling enabled")
    if not before_power:
        for suffix in (["-if00", "-if02"] if n == 1 else ["-if"]):
            require(sum(t["serial"] + suffix in path for path in ports) == 1,
                    "Missing or ambiguous USB ID " + t["serial"] + suffix)
    digest = hashlib.sha256(Path(t["image"]).expanduser().read_bytes()).hexdigest()
    require(digest == t["sha256"], "Lab image changed")
    return dict(check="before-power" if before_power else "preflight", relay=n,
                board=t["board"], bank=bank, meter=meter, sha256=digest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("relay", type=int, choices=list(map(int, TARGETS)))
    parser.add_argument("--before-power", action="store_true", help="Expect all relays off and skip target USB")
    args = parser.parse_args()
    try:
        with urllib.request.urlopen("http://127.0.0.1:8000/api/status", timeout=5) as f:
            state = json.load(f)
        ports = [p.name for p in Path("/dev/serial/by-id").glob("*") if p.exists()]
        print(json.dumps(validate(state, args.relay, ports, args.before_power)))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        sys.exit(f"BLOCKED IN{args.relay} {exc}")
