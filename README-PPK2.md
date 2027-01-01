# PPK2 power capture and sharing

**Each meter measures its own rail.** While sampling is active the dashboard updates current and estimated power automatically. Press **Record** to save a browser capture. Every saved capture now shows mean current, mean power and total energy automatically when source voltage is available. This does not start an always-on archive or upload files to anyone.

## Dashboard

| Bank | PPK2 serial | COM | REST | WebSocket |
|---|---|---|---|---|
| A | METER_A_ID | 1–4 | /api/ppk2 | sample |
| B | METER_B_ID | 5–8 | /api/ppk2_b | sample_b |

**Power Profiler** displays both banks at once. Each chart has its own metric, time window, pause and CSV export. Pause freezes the view while sampling continues. Select the PPK2 name or use the meter menu to choose which bank Record saves. The graphs use independent vertical scales and sampled time.
Click the PPK2 name to select the recording bank. Both live charts operate independently. Record and CSV apply to the selected bank. A saved test is historical. The legacy experiment API uses A only. Use the correct bank's live stream for B. Never add simultaneous readings unless the two sample windows are aligned.

On the Pi run `cd ~/Reflex_MCULab/tools/bench-check`. With all relays off and wiring verified, `~/Reflex_MCULab/venv/bin/python dual/start.py A METER_A_ID` starts A at 3.3 V, or use `~/Reflex_MCULab/venv/bin/python dual/start.py B METER_B_ID` for B. These commands enable output. Do not run them during a flash. The helper measure.py checks one active relay across both banks. Record each result using the correct meter ID.


1. Open [MCU Lab](http://127.0.0.1:8000/lab/) on the dashboard host. Check for **Hardware** operation and a connected Nordic PPK2. If disconnected, verify USB and use **Connect PPK2**. The saved tests chart is historical.
2. For the existing bench use both PPK2s in source mode at 3.3 V. Never bridge COM4 and COM5. Preserve the tested USB isolation. For a single-board measurement ensure only that board is selected. Check the source output and start sampling. Look for fresh values in the Live tab.
3. Press **Record** before the workload and **Stop** afterward. Keep the page open. Recording ends automatically after 60 sampled seconds or when the stream resets. Check the actual saved duration. For a steady-state measurement exclude startup and flashing.
4. Open **Experiments**. The saved row gives the relay commands, sampled duration, average mA, average mW and total mJ. **CSV** exports that recording. The overview's **Export CSV** exports just the rolling window of up to 10 seconds. Browser recordings stay in this browser profile. Server experiment CSVs have their own format.
5. Share the downloaded CSV with the board, firmware, workload and capture boundaries. Never include device backups or credentials. No need to manually calculate or retype totals.

### Which board?

| Relay | Target |
|---|---|
| IN1 | TI MSP430FR2476 |
| IN2 | Microchip AVR64DU32 |
| IN3 | Pico 2 WH |
| IN6 | EFM8BB51 |
| IN7 | SiWx917 |
| IN8 | ESP32-C3 |

One PPK2 cannot separate parallel loads. If multiple relays in one bank are commanded on, report a combined reading. If the selection changes, report a mixed capture. Relay commands and serial adapters alone do not prove target current. The PPK2 cannot see energy supplied separately over USB, a debugger, or another rail.

## AI operator default for every hardware run

Capture and report PPK2 data without asking the user to paste readings. Use the [board setup and flashing guide](README-AI.md) for target selection. Leave the dashboard in control of the PPK2. Do not open its serial port from another process. Report BLOCKED or unavailable for missing hardware, stale data or unverified timing. Never substitute a previous capture, simulation or a Raspberry Pi host benchmark for a new board measurement.

For an already running steady workload, the following read-only command identifies the sole commanded board and saves ten sampled seconds. It does not switch relays or start the PPK2.

```bash
set -euo pipefail
umask 077
cd $HOME/Reflex_MCULab/tools/bench-check
unset PYTHONOPTIMIZE
PY=$HOME/Reflex_MCULab/venv/bin/python
N=$("$PY" - <<'PY'
from measure import api, check
on = [r["channel"] for r in api("status")["relays"] if r["on"]]
if len(on) != 1 or on[0] not in (1,2,3,6,7,8):
    raise SystemExit("BLOCKED - expected one selected target on IN1–3 or IN6–8")
check(on[0])
print(on[0])
PY
)
OUT=$(mktemp -d "$PWD/power-IN$N-XXXXXXXX")
echo "$OUT"
timeout 45s "$PY" measure.py "$N" "$OUT/IN$N-steady"
cat "$OUT/IN$N-steady.json"
```

Return both the CSV trace and JSON summary with the results. In this helper's JSON, mA and mW are time averages, mJ is total energy, seconds is sampled duration and wall_s is elapsed host time. The helper CSV has per-window mJ. Sum those values once. For training or inference energy, capture throughout the workload and align samples with its start and end markers. The fixed ten-second helper alone cannot measure an arbitrary job. Divide energy by completed inferences only if the measurement covers exactly those inferences. Label startup, flash, idle, training and inference separately.

## How to read dashboard exports

- Average power in mW equals total energy in mJ divided by sampled seconds. Power estimates use the configured voltage, not a voltage probe at the MCU.
- Each window contributes mean current in mA × source setpoint in V × interval in seconds. Add these contributions to get mJ. Divide mJ by 3,600 to get mWh.
- Dashboard CSV columns mean_current_mA, mean_power_mW and total_energy_mJ repeat the capture summary on each row. Read them once. Do not sum the totals. cumulative_energy_mJ starts at the first exported window and includes the current row. charge_mC is the session counter. relay_commands shows the last reported command state. Older captures lack relay history and use the stored sample rate.
- Missing source voltage or a disabled output makes energy unavailable. A blank field is not zero. Simulation and mixed mode need explicit labels. Totals cover received sampled intervals only. Sampled time can differ from wall time.

Example from the saved IN8 ESP32-C3 MicroPython idle test on 1 January 2027, rounded from the trace.

| Sampled | Setpoint | Mean current | Mean power | Total energy |
|---|---|---|---|---|
| 10.00 s | 3.3 V | 17.451 mA | 57.589 mW | 575.887 mJ |
