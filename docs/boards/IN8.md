# IN8 · ESP32-C3

[All boards](../../START-HERE.md) · PPK2 B · BCM 26 · USB Serial/JTAG · esptool

**Image** `C3-micropython.bin`

**Expected USB or adapter ID** `C3_SERIAL`

**Success check** Verify the image, computed reply and three BEAT lines.

Use the ESP32-C3 native data-only USB connection. The job checks the 4 MB flash and security settings, backs up and verifies flash, then refreshes the matching image range. Preserve the filesystem.

## 1. Check without writing

This public template needs private configuration. Complete [hardware setup](../../README.md#connect-a-physical-bench) first. Replace placeholders in the local scripts and in this page before use. This template expects the simulator stopped and the **hardware service already running** at 127.0.0.1 on port 8000. Never upload a configured copy. Check the wiring, separate COM rails and matching 3.3 V source. Close serial monitors and stop concurrent jobs. Leave unrelated boards alone.

With all relays off and the meter already sourcing and sampling, run the following. If only IN8 is already on, omit `--before-power` to also check USB identity.

```bash
python3 ~/Reflex_MCULab/scripts/bench-preflight.py 8 --before-power
```

A JSON result confirms the checks that ran. A nonzero exit means **stop**. A successful before-power check does not prove a USB connection.

## 2. Refresh only when a write was requested

Confirm a private recovery backup and the prerequisites in [the operator guide](../../README-AI.md). Never use this block for a status request. It can power IN8, replace firmware, check the application and capture ten sampled seconds **after** programming. Run the entire block in Bash once. Do not run the manual steps again.

```bash
bash <<'END_IN8'
set -euo pipefail
(
umask 077
R=$HOME/Reflex_MCULab
B=$R/tools/bench-check
PY=$R/venv/bin/python
export PATH="$R/venv/bin:$PATH"
OUT=$(mktemp -d "$B/run-XXXXXXXX")
echo "Run directory $OUT"
export TARGET_RELAY=8
result=PASS
cd "$B"
exec 9>"$B/bench.lock"
flock -n 9
N=${TARGET_RELAY:?Choose 1, 2, 3, 6, 7 or 8}
case "$N" in 1|2|3|6|7|8) ;; *) exit 2 ;; esac
unset PYTHONOPTIMIZE
preflight() { "$PY" "$R/scripts/bench-preflight.py" "$N" "$@"; }
test -x "$R/venv/bin/esptool"
test -r C3-test.py
initial=$("$PY" -c 'from measure import api; print(",".join(str(r["channel"]) for r in api("status")["relays"] if r["on"]))')
if [[ -z "$initial" ]]; then
  preflight --before-power
  "$PY" -c 'from measure import switch; import sys; switch(0,int(sys.argv[1]))' "$N"
  sleep 3
elif [[ "$initial" != "$N" ]]; then
  echo "BLOCKED active relays $initial" >&2
  exit 1
fi
preflight | tee "$OUT/preflight.json"
test "$N" = 8
PORT=/dev/serial/by-id/usb-Espressif_USB_JTAG_serial_debug_unit_C3_SERIAL-if00
esp() { "$R/venv/bin/esptool" --chip esp32c3 --port "$PORT" --baud 921600 "$@"; }
esp flash-id | tee "$OUT/c3-id"
grep -F 'Detected flash size: 4MB' "$OUT/c3-id"
esp get-security-info | tee "$OUT/c3-security"
grep -F 'Secure Boot: Disabled' "$OUT/c3-security"
grep -F 'Flash Encryption: Disabled' "$OUT/c3-security"
esp read-flash 0 0x400000 "$OUT/c3-before.bin"
test "$(stat -c %s "$OUT/c3-before.bin")" = 4194304
esp verify-flash 0 "$OUT/c3-before.bin"
test "$N" = 8
cmp -n "$(stat -c %s "$B/C3-micropython.bin")" "$OUT/c3-before.bin" "$B/C3-micropython.bin"
preflight
esp --after no-reset write-flash 0 "$B/C3-micropython.bin" |& tee "$OUT/c3-flash.log"
esp verify-flash 0 "$B/C3-micropython.bin"
sleep 4
"$PY" "$B/C3-test.py" |& tee "$OUT/c3-serial.log"
preflight
cd "$B"
./measure.py "$N" "$OUT/IN$N-steady"
cat "$OUT/IN$N-steady.json"
cd "$B"
if [[ -z "$initial" ]]; then
  "$PY" -c 'from measure import switch; import sys; switch(int(sys.argv[1]),0)' "$N"
fi
exec 9>&-
echo "$result IN$N · evidence in $OUT"
)
END_IN8
```

## 3. Read the result

Check the final result and the printed run directory. `IN8-steady.json` holds averages and total energy. `IN8-steady.csv` holds the individual windows. The normal cleanup restores the initial relay selection and leaves the PPK2 source on.

If the block exits early, check the last command and actual relay state. A missing final result means the job is incomplete. If programming may still be active, keep power stable. Never blindly retry a write after a measurement or cleanup failure. Keep backups private.
