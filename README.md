# Reflex_MCULab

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
3. Run the read-only preflight for the powered target. For example, use `python3 ~/mculab/scripts/bench-preflight.py 2` for the AVR on IN2. Stop if the check fails.
4. For an authorized firmware update, follow the matching board section in the local guide. Keep power stable until the write, verification and restart finish. Confirm a fresh application response.
5. In **Power Profiler**, select the correct bank, record the workload and export the capture. Multiple active boards on one bank produce a combined reading.

This repository contains the dashboard documentation and screenshots. The running application, local firmware, board-specific tools and private network settings remain on the lab Pi.
