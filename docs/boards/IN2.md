# IN2 · AVR64DU32

[All boards](../../START-HERE.md) · PPK2 A · BCM 27 · TARGET USB · BOOT

**Image** `lab-B.hex`

**Expected USB or adapter ID** `AVR_SERIAL`

**Success check** Verify 3,338 bytes and confirm build B after USB restart.

Use TARGET USB-C with data only. DEBUG is unplugged, VOFF is grounded and J114 is open. The installed application must answer INFO and BOOT. This updates the application above the existing loader.

## 1. Check without writing

This public template needs private configuration. Complete [hardware setup](../../README.md#connect-a-physical-bench) first. Replace placeholders in the local scripts and in this page before use. This template expects the simulator stopped and the **hardware service already running** at 127.0.0.1 on port 8000. Never upload a configured copy. Check the wiring, separate COM rails and matching 3.3 V source. Close serial monitors and stop concurrent jobs. Leave unrelated boards alone.

With all relays off and the meter already sourcing and sampling, run the following. If only IN2 is already on, omit `--before-power` to also check USB identity.

```bash
python3 ~/Reflex_MCULab/scripts/bench-preflight.py 2 --before-power
```

A JSON result confirms the checks that ran. A nonzero exit means **stop**. A successful before-power check does not prove a USB connection.

## 2. Refresh only when a write was requested

Confirm a private recovery backup and the prerequisites in [the operator guide](../../README-AI.md). Never use this block for a status request. It can power IN2, replace firmware, check the application and capture ten sampled seconds **after** programming. Run the entire block in Bash once. Do not run the manual steps again.

```bash
bash <<'END_IN2'
set -euo pipefail
(
umask 077
R=$HOME/Reflex_MCULab
B=$R/tools/bench-check
PY=$R/venv/bin/python
export PATH="$R/venv/bin:$PATH"
OUT=$(mktemp -d "$B/run-XXXXXXXX")
echo "Run directory $OUT"
export TARGET_RELAY=2
result=PASS
cd "$B"
exec 9>"$B/bench.lock"
flock -n 9
N=${TARGET_RELAY:?Choose 1, 2, 3, 6, 7 or 8}
case "$N" in 1|2|3|6|7|8) ;; *) exit 2 ;; esac
unset PYTHONOPTIMIZE
preflight() { "$PY" "$R/scripts/bench-preflight.py" "$N" "$@"; }
test -x "$R/tools/avr-test/host/out/bin/avrdude"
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
test "$N" = 2
"$R"/tools/avr-test/native.py info
# Only for a requested B image refresh
preflight
"$R"/tools/avr-test/native.py flash "$R"/tools/avr-test/lab-B.hex |& tee "$OUT/avr.log"
grep -F '3338 bytes of flash verified' "$OUT/avr.log"
grep -F 'Verified firmware and native USB restart' "$OUT/avr.log"
preflight
"$R"/tools/avr-test/native.py info | tee "$OUT/avr-info"
grep -F 'MCULAB AVR64DU32 B LED=' "$OUT/avr-info"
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
END_IN2
```

## 3. Read the result

Check the final result and the printed run directory. `IN2-steady.json` holds averages and total energy. `IN2-steady.csv` holds the individual windows. The normal cleanup restores the initial relay selection and leaves the PPK2 source on.

If the block exits early, check the last command and actual relay state. A missing final result means the job is incomplete. If programming may still be active, keep power stable. Never blindly retry a write after a measurement or cleanup failure. Keep backups private.
