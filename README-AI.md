# MCU Lab operator guide for the six-board bench

Use this template only on a configured Raspberry Pi. The paths assume a checkout in the operator’s home directory.

## Public template

This is a reference for a provisioned bench. All serial numbers are placeholders. Stop until the local mapping, image hashes, toolchains, paths and physical wiring have been verified. See README.md for setup. No binary images are bundled.

## Quick route

**Fresh clone** — Start with the [dashboard simulator](README.md#run-the-dashboard). It works without boards. Real flashing needs the [board tools](tools/README.md), correct local IDs, firmware images and bootloaders. The public templates deliberately block until provisioned. Never point them at the existing Pi service.

Open [Start here](START-HERE.md) and choose the exact board for a single self-contained procedure. The sections below are the manual alternative. Use only one route per job. If reading a standalone dashboard download, open `~/Reflex_MCULab/START-HERE.md` on the Pi.

## Start here on the Pi

1. Identify the board and task. A status request permits a read-only check. Flash only for a requested write. The recipes below refresh the exact local lab images in `dashboard/targets.json`. They do not install arbitrary models.
2. For a status check use `curl -fsS http://127.0.0.1:8000/api/status` and `ls -l /dev/serial/by-id/`. For a powered target run `python3 ~/Reflex_MCULab/scripts/bench-preflight.py 2` with its actual relay number. This command reads status, USB links and the image digest. It never powers, resets or flashes a board. Success does not establish target communication.
3. For a manual flash job use a new noninteractive Bash process, run **Shared initialization**, **Bench setup**, only the requested board section, then **Measurement and completion**. Set TARGET_RELAY explicitly. Never execute this entire document. Run a new process per board. Verify the current hardware state before each operation.
4. Return BLOCKED on a mismatch or missing requirement. Return FAIL on a failed write or test. Keep power stable if a write may still be running. Never try a different port, force erase, switch other relays or bypass an image mismatch. Stop the queue on uncertain state.
5. Record fresh evidence. The 2027-01-01 test passed flash and communication on IN1, IN2, IN3, IN6, IN7 and IN8. Dashboard saved values are historical. Only a fresh successful write, verification and application response earn a new flash PASS. Record an already-installed image as SKIPPED.

## Shared initialization

Use Bash. Start a fresh run directory for every job. Only execute the sections appropriate to the job. Never run all code blocks sequentially.

```bash
set -euo pipefail
umask 077
R=$HOME/Reflex_MCULab
B=$R/tools/bench-check
PY=$R/venv/bin/python
export PATH="$R/venv/bin:$PATH"
OUT=$(mktemp -d "$B/run-XXXXXXXX")
echo "$OUT"
```

## Bench setup

| Bank | PPK2 serial | COM | REST | WebSocket |
|---|---|---|---|---|
| A | METER_A_ID | 1–4 | /api/ppk2 | sample |
| B | METER_B_ID | 5–8 | /api/ppk2_b | sample_b |

Click the PPK2 name to select the recording bank. Both live charts operate independently. Record and CSV apply to the selected bank. A saved test is historical. The legacy experiment API uses A only. Use the correct bank's live stream for B. Never add simultaneous readings unless the two sample windows are aligned.

On the Pi run `cd ~/Reflex_MCULab/tools/bench-check`. With all relays off and wiring verified, `~/Reflex_MCULab/venv/bin/python dual/start.py A METER_A_ID` starts A at 3.3 V, or use `~/Reflex_MCULab/venv/bin/python dual/start.py B METER_B_ID` for B. These commands enable output. Do not run them during a flash. The helper measure.py checks one active relay across both banks. Record each result using the correct meter ID.


The default local dashboard is at http://127.0.0.1:8000/lab/. Use its API through measure.py. The backend owns the PPK2 and GPIO. Do not open the PPK2 directly or start another server. **Avoid the legacy devices.json mapping.** IN5 is empty. Legacy boot GPIOs overlap live relays.

| Relay | BCM | Board | Identify before writing |
|---|---:|---|---|
| IN1 | 17 | MSP430FR2476 | TI TI_SERIAL, if00 debugger, if02 UART |
| IN2 | 27 | AVR64DU32 | Native USB AVR_SERIAL |
| IN3 | 22 | Pico 2 WH | RP2350 PICO_SERIAL |
| IN6 | 25 | EFM8BB51 | FTDI BB51_SERIAL and BB51 OK |
| IN7 | 19 | SiWx917 DK2605A | FTDI SI917_SERIAL and DK2605A application ID |
| IN8 | 26 | ESP32-C3 | USB JTAG C3_SERIAL, 4 MB |

IN4 and IN5 are empty. Never bridge COM4 and COM5. Keep each bank at 3.3 V. Use one board at a time with measure.py. This assumes the tested isolation remains intact. TI J101 3V3 removed, SBW and UART jumpers fitted, powered debugger USB. AVR VOFF grounded, TARGET data-only USB. Pico and C3 data-only USB. BB51 and SiWx917 use Qwiic power and separate 3.3 V UARTs with VCC disconnected. Software cannot verify physical jumpers. Stop if the wiring has changed or a second supply is suspected.

Run exclusively with no dashboard jobs or serial monitors. The lock only coordinates agents using this guide. Do not power a board unless the job requires it. The setup below accepts only all-off or the requested relay already on. If another target is active, stop and preserve its state. Set TARGET_RELAY in the environment before starting Bash. For example, `export TARGET_RELAY=2` selects the AVR. Use a fresh shell with shared initialization above.

```bash
cd "$B"
exec 9>"$B/bench.lock"
flock -n 9
N=${TARGET_RELAY:?Choose 1, 2, 3, 6, 7 or 8}
case "$N" in 1|2|3|6|7|8) ;; *) exit 2 ;; esac
unset PYTHONOPTIMIZE
preflight() { "$PY" "$R/scripts/bench-preflight.py" "$N" "$@"; }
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
```

The preflight rejects simulated hardware, active jobs, unexpected mapping, wrong meter ID, wrong setpoint, missing sampling, changed image or missing USB ID. The before-power variant checks all relays off and skips the target USB ID. Do not regenerate hashes to make a check pass. Confirm firmware provenance and compatibility separately for new images.

Use the board ID, never a cached ttyACM number. A permanently connected debugger or FTDI adapter alone proves nothing about target power. If the PPK2 is offline, the source is disabled, a port is busy or identity is wrong, log BLOCKED. Keep power stable during writes. Preserve current firmware and user data before replacement. Historical backups may be stale. Never erase recovery loaders, calibration data or credentials as a troubleshooting step.

## IN1 · TI MSP430FR2476

The local msp wrapper uses the patched debugger and stable TI port. app-ti.bin contains only the original 18,810-byte application region. This is a same-image refresh for the existing board with its original vectors. Never use ti1.bin. Verify before writing in a separate process.

```bash
test "$N" = 1
cmp readA.bin readB.bin
test "$(stat -c %s app-ti.bin)" = 18810
cmp -n 18810 app-ti.bin readA.bin
./msp reset 'md 0xc922 32' 'verify_raw app-ti.bin 0x8000' 'md 0xfffe 2' >"$OUT/ti-check" 2>&1
grep 'Done, 18810 bytes total' "$OUT/ti-check"
grep -i '0fffe: 22 c9' "$OUT/ti-check"
```

For an explicitly requested refresh only, run the following. Reject any mismatch, failed write or HAL protocol error even if the last read matches.

```bash
test "$N" = 1
preflight
./msp reset 'md 0xc922 32' 'load_raw app-ti.bin 0x8000' \
  'verify_raw app-ti.bin 0x8000' reset >"$OUT/ti-flash" 2>&1
test "$(grep -c 'Done, 18810 bytes total' "$OUT/ti-flash")" = 2
```

After a verified refresh, run the existing temperature test from the bench directory. This temporarily writes the S2 event in RAM using the original firmware addresses.

```bash
test "$N" = 1
preflight
"$PY" dual/ti.py |& tee "$OUT/ti-serial.log"
grep -F 'Temperature:' "$OUT/ti-serial.log"
```

The temperature demo is event-driven. Idle silence is normal. For an unattended sample with that verified image only, start `./msp-temperature.py --seconds 30` on the application UART at 9600. Drive `./msp` using a PTY. Wait for the debugger prompt after each command. Issue `reset`, then `md 0xc968 10` and require bytes `f2 c2 1d 02 d2 43 46 20 00 13`. Issue `run`, wait two seconds, send Ctrl+C, wait for the prompt. Require `md 0x2046 2` to return 00 00. Set the S2 event in volatile RAM with `mw 0x2046 01 00`, then `run`. Require a fresh Ambient Temperature line, interrupt, reset and exit. This exercises the firmware and UART without pressing a button. Never reuse these addresses with different firmware.

## IN2 · AVR64DU32

```bash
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
```

If USB is missing, check TARGET data-only USB, DEBUG unplugged, VOFF grounded and external J114 open. Confirm native 04d8:0b15 with serial AVR_SERIAL. Never select ttyACM3 by number. Require avrdude verification, native restart and the expected MCULAB version. The application begins at 0xA00. Retain the BOOT command and native USB code in new applications. If the loader cannot be reached, stop. Do not overwrite the combined loader or assume DEBUG USB is attached.

## IN3 · Pico 2 WH

For an application check run `"$PY" pico-check.py` in the bench directory with only the expected MicroPython device present. Require PASS 42. To refresh MicroPython, use the running interpreter to enter BOOTSEL. If already in BOOTSEL at job start, stop for recovery because the normal serial preflight cannot pass. This software transition depends on a responsive REPL.

```bash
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
```

```bash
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
```

## IN6 · EFM8BB51

```bash
test "$N" = 6
preflight
"$PY" "$R"/tools/bb51-test/auto_flash.py --flash |& tee "$OUT/bb51.log"
grep -F 'CRC OK' "$OUT/bb51.log"
grep -F 'BB51 OK received after restart' "$OUT/bb51.log"
```

This script requires the running heartbeat, enters the loader with BREAK, and writes only the first 512-byte application page from break_boot.hex. It cannot flash arbitrary model images. An absent heartbeat blocks this method. No automatic rewiring or relay-based boot strap is available.

## IN7 · SiWx917

```bash
test "$N" = 7
Z=$R/tools/si917-test/z
si917() { "$PY" "$Z/uart.py" "$@"; }
si917 info | tee "$OUT/si917-before"
grep -F 'NWP=1 RAM=1' "$OUT/si917-before"
si917 stage "$Z/lab-G.rps"
preflight
si917 flash "$Z/lab-G.rps" |& tee "$OUT/si917.log"
si917 info | tee "$OUT/si917-info"
grep -F 'MCULAB-DK2605A-UART1/G eafe6f9f NWP=1 RAM=1' "$OUT/si917-info"
```

Stage checks the transfer in RAM and discards it. Require RAM=1 and NWP=1 before installing. Already installed means skipped. If a stale INFO arrives instead of READY before any transfer, wait three seconds and retry once. After INSTALLING, preserve power until reboot and checksum verification. Use only compatible lab RPS images retaining the UART updater.

## IN8 · ESP32-C3

For the installed MicroPython image, run `"$PY" C3-test.py` from the bench directory. Require a fresh computed result and three BEAT lines. Use this preparation before a MicroPython refresh.

```bash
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
```

For the tested same-image refresh, require matching bytes in the verified backup. Write only the image range. Never use --erase-all for this job. Keep backups private.

```bash
test "$N" = 8
cmp -n "$(stat -c %s "$B/C3-micropython.bin")" "$OUT/c3-before.bin" "$B/C3-micropython.bin"
preflight
esp --after no-reset write-flash 0 "$B/C3-micropython.bin" |& tee "$OUT/c3-flash.log"
esp verify-flash 0 "$B/C3-micropython.bin"
sleep 4
"$PY" "$B/C3-test.py" |& tee "$OUT/c3-serial.log"
```

## Measurement and completion

**Default for every hardware workload.** Follow the [PPK2 capture and sharing guide](README-PPK2.md). Capture fresh samples during the requested work and include the CSV, summary, relay selection, sampled duration, mean mA, mean mW and total mJ in the result without waiting for the user to supply numbers. If exact workload coverage is unavailable, label the measurement window and leave workload energy unavailable. Never send data externally without authorization.

For idle or steady workload measurements, run the helper while that state is active. The following records ten sampled seconds. It takes roughly twelve wall-clock seconds on this Pi. Label timing honestly. A measurement taken after training cannot represent training energy.

```bash
cd "$B"
./measure.py "$N" "$OUT/IN$N-steady"
cat "$OUT/IN$N-steady.json"
```

For model energy, collect the dashboard WebSocket stream continuously and align it with actual device phase markers. Sum mean current in mA × 3.3 V × interval in seconds to get mJ. Divide by the confirmed count for mJ per inference. If alignment, count or samples are missing, report energy unavailable. The voltage is a source setting. The result includes board and shared-rail loads.

When all writes are complete, close serial handles. If this job turned on the relay and the user did not request it left on, run the following after verified completion. Preserve an initially powered board.

```bash
cd "$B"
if [[ -z "$initial" ]]; then
  "$PY" -c 'from measure import switch; import sys; switch(int(sys.argv[1]),0)' "$N"
fi
exec 9>&-
```

 This leaves the PPK2 source on. On errors, inspect state before cleanup and never drop power during an unresolved write. Save board ID, firmware hash, model, dataset, seeds, logs, timing and PASS, FAIL or BLOCKED per step in OUT. Never upload flash backups with public results.
