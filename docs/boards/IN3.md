# IN3 · Pico 2 WH

[All boards](../../START-HERE.md) · PPK2 A · BCM 22 · MicroPython · BOOTSEL

**Image** `pico2w.uf2`

**Expected USB or adapter ID** `PICO_SERIAL`

**Success check** Back up 4 MB, verify the UF2 and require PASS 42.

Use the data-only USB connection and a working MicroPython REPL. The job enters BOOTSEL and saves the full 4 MB flash before the UF2 write. Stop for recovery if the board already starts in BOOTSEL.

## 1. Check without writing

This public template needs private configuration. Complete [hardware setup](../../README.md#connect-a-physical-bench) first. Replace placeholders in the local scripts and in this page before use. This template expects the simulator stopped and the **hardware service already running** at 127.0.0.1 on port 8000. Never upload a configured copy. Check the wiring, separate COM rails and matching 3.3 V source. Close serial monitors and stop concurrent jobs. Leave unrelated boards alone.

With all relays off and the meter already sourcing and sampling, run the following. If only IN3 is already on, omit `--before-power` to also check USB identity.

```bash
python3 ~/Reflex_MCULab/scripts/bench-preflight.py 3 --before-power
```

A JSON result confirms the checks that ran. A nonzero exit means **stop**. A successful before-power check does not prove a USB connection.

## 2. Refresh only when a write was requested

Confirm a private recovery backup and the prerequisites in [the operator guide](../../README-AI.md). Never use this block for a status request. It can power IN3, replace firmware, check the application and capture ten sampled seconds **after** programming. Run the entire block in Bash once. Do not run the manual steps again.

```bash
bash <<'END_IN3'
set -euo pipefail
(
umask 077
R=$HOME/Reflex_MCULab
B=$R/tools/bench-check
PY=$R/venv/bin/python
export PATH="$R/venv/bin:$PATH"
OUT=$(mktemp -d "$B/run-XXXXXXXX")
echo "Run directory $OUT"
export TARGET_RELAY=3
result=PASS
cd "$B"
exec 9>"$B/bench.lock"
flock -n 9
N=${TARGET_RELAY:?Choose 1, 2, 3, 6, 7 or 8}
case "$N" in 1|2|3|6|7|8) ;; *) exit 2 ;; esac
unset PYTHONOPTIMIZE
preflight() { "$PY" "$R/scripts/bench-preflight.py" "$N" "$@"; }
test -x "$B/usr/bin/picotool"
command -v lsusb
test -r pico-check.py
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
test "$N" = 3
"$PY" - <<'PY'
import serial
p='/dev/serial/by-id/usb-MicroPython_Board_in_FS_mode_PICO_SERIAL-if00'
with serial.Serial(p,115200,timeout=2,exclusive=True) as s:
    s.write(b'\x03\x03\r')
    assert b'>>>' in s.read_until(b'>>> ')
    s.write(b'import machine; machine.bootloader()\r')
PY
sleep 3
test "$N" = 3
P=$B/usr/bin/picotool
test "$(lsusb -d 2e8a:000f | wc -l)" -eq 1
"$P" info -a | tee "$OUT/pico-id"
grep -qi '0xPICO_SERIAL' "$OUT/pico-id"
"$P" info -a pico2w.uf2 | grep 'pico2_w'
"$P" save -r 0x10000000 0x10400000 -v "$OUT/pico-before.bin"
test "$(stat -c %s "$OUT/pico-before.bin")" = 4194304
"$PY" -c 'from measure import check; check(3)'
"$P" info -a | grep -i '0xPICO_SERIAL'
"$P" load -v -x pico2w.uf2 |& tee "$OUT/pico-flash.log"
sleep 4
preflight
"$PY" pico-check.py |& tee "$OUT/pico-run.log"
grep -F "PASS 42" "$OUT/pico-run.log"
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
END_IN3
```

## 3. Read the result

Check the final result and the printed run directory. `IN3-steady.json` holds averages and total energy. `IN3-steady.csv` holds the individual windows. The normal cleanup restores the initial relay selection and leaves the PPK2 source on.

If the block exits early, check the last command and actual relay state. A missing final result means the job is incomplete. If programming may still be active, keep power stable. Never blindly retry a write after a measurement or cleanup failure. Keep backups private.
