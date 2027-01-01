# IN1 · MSP430FR2476

[All boards](../../START-HERE.md) · PPK2 A · BCM 17 · TI eZ-FET · SBW

**Image** `app-ti.bin`

**Expected USB or adapter ID** `TI_SERIAL`

**Success check** Verify 18,810 bytes at 0x8000 and read a fresh UART temperature.

Use the original TI application and matching reference reads. J101 3V3 is removed. SBW RST, TST and UART jumpers are fitted. The debugger uses powered USB. The test triggers S2 in volatile RAM only after verifying the known program.

## 1. Check without writing

This public template needs private configuration. Complete [hardware setup](../../README.md#connect-a-physical-bench) first. Replace placeholders in the local scripts and in this page before use. This template expects the simulator stopped and the **hardware service already running** at 127.0.0.1 on port 8000. Never upload a configured copy. Check the wiring, separate COM rails and matching 3.3 V source. Close serial monitors and stop concurrent jobs. Leave unrelated boards alone.

With all relays off and the meter already sourcing and sampling, run the following. If only IN1 is already on, omit `--before-power` to also check USB identity.

```bash
python3 ~/Reflex_MCULab/scripts/bench-preflight.py 1 --before-power
```

A JSON result confirms the checks that ran. A nonzero exit means **stop**. A successful before-power check does not prove a USB connection.

## 2. Refresh only when a write was requested

Confirm a private recovery backup and the prerequisites in [the operator guide](../../README-AI.md). Never use this block for a status request. It can power IN1, replace firmware, check the application and capture ten sampled seconds **after** programming. Run the entire block in Bash once. Do not run the manual steps again.

```bash
bash <<'END_IN1'
set -euo pipefail
(
umask 077
R=$HOME/Reflex_MCULab
B=$R/tools/bench-check
PY=$R/venv/bin/python
export PATH="$R/venv/bin:$PATH"
OUT=$(mktemp -d "$B/run-XXXXXXXX")
echo "Run directory $OUT"
export TARGET_RELAY=1
result=PASS
cd "$B"
exec 9>"$B/bench.lock"
flock -n 9
N=${TARGET_RELAY:?Choose 1, 2, 3, 6, 7 or 8}
case "$N" in 1|2|3|6|7|8) ;; *) exit 2 ;; esac
unset PYTHONOPTIMIZE
preflight() { "$PY" "$R/scripts/bench-preflight.py" "$N" "$@"; }
test -x ./debug/mspdebug && test -x ./msp || exit 1
cmp readA.bin readB.bin
test -r dual/ti.py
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
test "$N" = 1
cmp readA.bin readB.bin
test "$(stat -c %s app-ti.bin)" = 18810
cmp -n 18810 app-ti.bin readA.bin
./msp reset 'md 0xc922 32' 'verify_raw app-ti.bin 0x8000' 'md 0xfffe 2' >"$OUT/ti-check" 2>&1
grep -F "Device: MSP430FR2476" "$OUT/ti-check"
grep 'Done, 18810 bytes total' "$OUT/ti-check"
grep -i '0fffe: 22 c9' "$OUT/ti-check"
test "$N" = 1
preflight
./msp reset 'md 0xc922 32' 'load_raw app-ti.bin 0x8000' \
  'verify_raw app-ti.bin 0x8000' reset >"$OUT/ti-flash" 2>&1
test "$(grep -c 'Done, 18810 bytes total' "$OUT/ti-flash")" = 2
test "$N" = 1
preflight
"$PY" dual/ti.py |& tee "$OUT/ti-serial.log"
grep -F 'Temperature:' "$OUT/ti-serial.log"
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
END_IN1
```

## 3. Read the result

Check the final result and the printed run directory. `IN1-steady.json` holds averages and total energy. `IN1-steady.csv` holds the individual windows. The normal cleanup restores the initial relay selection and leaves the PPK2 source on.

If the block exits early, check the last command and actual relay state. A missing final result means the job is incomplete. If programming may still be active, keep power stable. Never blindly retry a write after a measurement or cleanup failure. Keep backups private.
