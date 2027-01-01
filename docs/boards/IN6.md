# IN6 · EFM8BB51

[All boards](../../START-HERE.md) · PPK2 B · BCM 25 · FTDI · BREAK

**Image** `break_boot.hex`

**Expected USB or adapter ID** `BB51_SERIAL`

**Success check** Require CRC OK and BB51 OK after restart.

Use Qwiic power and the dedicated 3.3 V UART with VCC disconnected. Require the BB51 OK heartbeat and a working factory loader. The update covers only the first 512-byte application page.

## 1. Check without writing

This public template needs private configuration. Complete [hardware setup](../../README.md#connect-a-physical-bench) first. Replace placeholders in the local scripts and in this page before use. This template expects the simulator stopped and the **hardware service already running** at 127.0.0.1 on port 8000. Never upload a configured copy. Check the wiring, separate COM rails and matching 3.3 V source. Close serial monitors and stop concurrent jobs. Leave unrelated boards alone.

With all relays off and the meter already sourcing and sampling, run the following. If only IN6 is already on, omit `--before-power` to also check USB identity.

```bash
python3 ~/Reflex_MCULab/scripts/bench-preflight.py 6 --before-power
```

A JSON result confirms the checks that ran. A nonzero exit means **stop**. A successful before-power check does not prove a USB connection.

## 2. Refresh only when a write was requested

Confirm a private recovery backup and the prerequisites in [the operator guide](../../README-AI.md). Never use this block for a status request. It can power IN6, replace firmware, check the application and capture ten sampled seconds **after** programming. Run the entire block in Bash once. Do not run the manual steps again.

```bash
bash <<'END_IN6'
set -euo pipefail
(
umask 077
R=$HOME/Reflex_MCULab
B=$R/tools/bench-check
PY=$R/venv/bin/python
export PATH="$R/venv/bin:$PATH"
OUT=$(mktemp -d "$B/run-XXXXXXXX")
echo "Run directory $OUT"
export TARGET_RELAY=6
result=PASS
cd "$B"
exec 9>"$B/bench.lock"
flock -n 9
N=${TARGET_RELAY:?Choose 1, 2, 3, 6, 7 or 8}
case "$N" in 1|2|3|6|7|8) ;; *) exit 2 ;; esac
unset PYTHONOPTIMIZE
preflight() { "$PY" "$R/scripts/bench-preflight.py" "$N" "$@"; }
test -r "$R/tools/bb51-test/auto_flash.py"
"$PY" -c 'import serial,intelhex'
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
test "$N" = 6
preflight
"$PY" "$R"/tools/bb51-test/auto_flash.py --flash |& tee "$OUT/bb51.log"
grep -F 'CRC OK' "$OUT/bb51.log"
grep -F 'BB51 OK received after restart' "$OUT/bb51.log"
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
END_IN6
```

## 3. Read the result

Check the final result and the printed run directory. `IN6-steady.json` holds averages and total energy. `IN6-steady.csv` holds the individual windows. The normal cleanup restores the initial relay selection and leaves the PPK2 source on.

If the block exits early, check the last command and actual relay state. A missing final result means the job is incomplete. If programming may still be active, keep power stable. Never blindly retry a write after a measurement or cleanup failure. Keep backups private.
