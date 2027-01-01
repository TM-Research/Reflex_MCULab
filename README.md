# Reflex_MCULab

**[Start here](START-HERE.md)** · [Operator guide](README-AI.md) · [Energy capture](README-PPK2.md)

Open the [simulator setup](#run-the-dashboard) for a fresh install. For a verified firmware refresh, choose one board below.

[MSP430FR2476](docs/boards/IN1.md) · [AVR64DU32](docs/boards/IN2.md) · [Pico 2 WH](docs/boards/IN3.md) · [EFM8BB51](docs/boards/IN6.md) · [SiWx917](docs/boards/IN7.md) · [ESP32-C3](docs/boards/IN8.md)

A Raspberry Pi 5 bench for flashing firmware, checking serial communication and measuring energy across six development boards. Two Nordic Power Profiler Kit II (PPK2) meters let you monitor **two boards at once**, one per bank.

## Dashboard

![MCU Lab overview showing two PPK2 meters, six boards and two spare relay channels](docs/images/overview.png)

Both meters were sampling with all relays off when these screenshots were taken. The traces show the unloaded rails. A USB adapter or debugger can remain visible while its target is off. Hardware serial numbers are hidden in the images.

## Power Profiler

![Power Profiler displaying separate current traces and statistics for PPK2 A and PPK2 B](docs/images/power-profiler.png)

Each panel shows current, voltage setpoint, estimated power and accumulated charge. Select a measurement to plot it. Each graph has its own scale, time window, pause control and CSV export.

- **Pause** freezes that graph while sampling continues.
- **Record A** or **Record B** saves a capture from the selected meter.
- **CSV A** and **CSV B** export the displayed windows independently.

## Bench map and verified measurements

All six boards passed firmware verification and a post-restart communication check in the recorded bench run. Each row below represents a separate operating measurement with one board selected, a 3.3 V source setpoint and 10 seconds of sampled data.

| Bank | Relay | BCM GPIO | Board | Programming interface | Mean current | Energy |
|---|---|---:|---|---|---:|---:|
| A | IN1 | 17 | MSP430FR2476 | eZ-FET / Spy-Bi-Wire | 6.159 mA | 203.24 mJ |
| A | IN2 | 27 | AVR64DU32 | TARGET USB bootloader | 5.586 mA | 184.33 mJ |
| A | IN3 | 22 | Pico 2 WH | USB BOOTSEL | 22.702 mA | 749.17 mJ |
| A | IN4 | 23 | Spare | — | — | — |
| B | IN5 | 24 | Spare | — | — | — |
| B | IN6 | 25 | EFM8BB51 | UART bootloader | 1.537 mA | 50.72 mJ |
| B | IN7 | 19 | SiWx917 | Lab UART updater | 18.370 mA | 606.22 mJ |
| B | IN8 | 26 | ESP32-C3 | USB Serial/JTAG | 17.405 mA | 574.38 mJ |

Energy is estimated by summing mean current in mA × source setpoint in V × sample interval in seconds. These readings exclude flashing and power supplied through other connections. Firmware and workloads differ between boards.

## Operating the configured Pi

1. Open **Hardware Control**, select the board and expand **Flash guide**. Download the **AI guide** for the local programming commands.
2. Check the relay, bank, USB identity and firmware image. Keep the two PPK2 output rails separate. Use one active relay across the bench for the automated flashing procedure.
3. Run the read-only preflight for the powered target. For example, use `python3 ~/Reflex_MCULab/scripts/bench-preflight.py 2` for the AVR on IN2. Stop if the check fails.
4. For an authorized firmware update, follow the matching board section in the local guide. Keep power stable until the write, verification and restart finish. Confirm a fresh application response.
5. In **Power Profiler**, select the correct bank, record the workload and export the capture. Multiple active boards on one bank produce a combined reading.

## Run the dashboard

The repository includes the React dashboard, FastAPI server, classic web console, GPIO monitor, measurement helpers, board-specific flashing scripts and tests. The default launch uses simulated relays and two simulated meters on localhost. Saved measurements are examples from the physical bench.

On Raspberry Pi OS or Debian use Python 3.11 or newer, Node.js 22.12 or newer, npm, a C compiler, Python development headers, SWIG and the Python venv package. Install Chromium for browser tests.

```bash
git clone https://github.com/TM-Research/Reflex_MCULab.git
cd Reflex_MCULab
npm --prefix dashboard ci
npm --prefix dashboard run build
./run.sh
```

Open [MCU Lab](http://127.0.0.1:8000/lab/). The first launch installs Python dependencies in `venv/`. The build writes the web bundle to `frontend/lab/`. Rebuild after changing the React source or embedded guide. Set `PRM_PORT` to use a different port.

## Connect a physical bench

The public configuration uses placeholder serial numbers. Keep private identifiers and binary backups out of Git. Read [the operator guide](README-AI.md) and [PPK2 capture guide](README-PPK2.md) before hardware operation.

1. Stop the simulator. Use a dedicated Pi with no other process controlling GPIO or the meters. Copy `relay.example.json` to `relay.local.json` and `labels.example.json` to `labels.local.json`. Verify the BCM pins, active-low relay polarity, board labels and isolated target supplies against the actual wiring.
2. With hardware verified, run `PRM_SIMULATE=0 ./run.sh`. Keep the control API on a trusted host. It has no built-in authentication. The optional user service templates in `systemd/` assume a checkout at `~/Reflex_MCULab`.
3. With all relays off, assign the two physical meters by USB serial in **System Settings**. Assign A to COM1–4 and B to COM5–8. The server saves assignments in `data/ppk-banks.json`. Confirm the source setpoints and wiring before enabling outputs.
4. For board recognition and programming, substitute the identifiers in a **private working copy** of `dashboard/boards.js`, `dashboard/targets.json`, `dashboard/baseline.json`, the guides, `scripts/bench-preflight.py` and the corresponding `tools/` scripts. Rebuild the dashboard. Confirm tool paths and known firmware hashes before running any programming command.

Flashing needs separately provisioned board firmware, bootloaders, development libraries and programmer tools. The helper scripts target the specific lab applications. The ESP32 research manifest supplies metadata for validation. Separate research runners, datasets, vendor SDKs, generated builds, private device dumps and local service credentials are excluded.

## Tests

Run these commands from the project directory with the simulation running. Browser tests expect `/usr/bin/chromium`. For an alternate server port set `MCU_URL` to the simulator URL without a trailing slash.

```bash
PRM_SIMULATE=1 venv/bin/python -m unittest discover -s tests
cd dashboard
node --test energy.test.mjs
node check-energy.mjs
node check-profiler.mjs
node check-rack.mjs
npm test
```
