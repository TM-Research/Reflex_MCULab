# Run, check and flash

**Fresh clone** — Start with the [dashboard simulator](README.md#run-the-dashboard). It works without boards. Real flashing needs the [board tools](tools/README.md), correct local IDs, firmware images and bootloaders. The public templates deliberately block until provisioned. Never point them at the existing Pi service.

## Choose the task

| Goal | What to do |
|---|---|
| See what is connected | Run the status commands below. These send no hardware commands. |
| Check readiness | Choose one board below and run its read-only check. |
| Reinstall a known image | Read the prerequisites and run the write block on that board’s page only. |
| Measure without writing | Use the [capture guide](README-PPK2.md). |
| Install a new application | Stop until that image, layout, backup and recovery method have been reviewed. The refresh procedures cover specific lab images. |

## Status only

```bash
cd ~/Reflex_MCULab
curl -fsS http://127.0.0.1:8000/api/status | python3 -m json.tool
ls -l /dev/serial/by-id/
```

Check `relay_simulated`, `boot_simulated` and the `simulated` flag on the chosen meter. Hardware requires all three false. A USB adapter may remain visible while the board is off. Use fresh firmware output to prove communication.

## Prepare the dashboard for a requested refresh

1. Open **Overview** and match the board name to its relay. Confirm the hardware wiring and recovery copy first. Stop if another board is active.
2. Check the meter for that bank. If it is unassigned, follow the [bank setup](README-AI.md#bench-setup). Confirm its serial and the 3.30 V setpoint. Enable the correct output and start sampling only for an authorized hardware job.
3. In **Hardware Control**, select the board and expand **Flash guide**. Download **INx instructions**, or use the matching link below. Read the prerequisites and run the read-only check first.
4. For a requested refresh only, copy the whole second code block, including both delimiter lines, into Bash on the Pi. The procedure can turn on its own relay. Do not operate the dashboard controls during the run.
5. Read the last line and open the printed directory. Check the serial log and the steady measurement JSON. A later energy capture describes operation after startup. It excludes flashing.

## Choose one board

| Procedure | Meter | Application | Evidence after programming |
|---|---|---|---|
| [IN1 · MSP430FR2476](docs/boards/IN1.md) | A | `app-ti.bin` | Verify 18,810 bytes at 0x8000 and read a fresh UART temperature. |
| [IN2 · AVR64DU32](docs/boards/IN2.md) | A | `lab-B.hex` | Verify 3,338 bytes and confirm build B after USB restart. |
| [IN3 · Pico 2 WH](docs/boards/IN3.md) | A | `pico2w.uf2` | Back up 4 MB, verify the UF2 and require PASS 42. |
| [IN6 · EFM8BB51](docs/boards/IN6.md) | B | `break_boot.hex` | Require CRC OK and BB51 OK after restart. |
| [IN7 · SiWx917](docs/boards/IN7.md) | B | `lab-G.rps` | Require build G eafe6f9f with RAM=1 and NWP=1. |
| [IN8 · ESP32-C3](docs/boards/IN8.md) | B | `C3-micropython.bin` | Verify the image, computed reply and three BEAT lines. |

IN4 and IN5 are empty. Use one active board across both banks for these procedures. Do not connect COM4 to COM5. Firmware checks and measurements are separate results.

## If something fails

| Symptom | Next check |
|---|---|
| Dashboard unavailable | Verify the host, port and service. Avoid running two hardware servers. |
| BLOCKED before power | Check the configured USB serial, meter assignment, output, sampling, local image and SHA-256. Preserve other active relays. |
| Current present, USB missing | Check the board-specific USB port, cable and stable USB ID. The before-power check skips USB. |
| Loader or verification error | Keep power stable. Save the last log and inspect the target before retrying. |
| Energy unavailable | Check the selected bank and capture window. Measure again without reflashing if firmware verification succeeded. |

## Example request for an AI agent

> Check IN2 on the configured Pi without changing power or writing firmware. Read the operator guide and report the active relays, meter, USB evidence and any blockers.

For a requested refresh, report the board, image digest, bank, flash result, post-restart evidence, sampled duration, mA, mW, mJ, log directory and final power state. Mark missing results unavailable. Never infer model execution from a successful flash.
