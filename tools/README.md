# Board tools

These scripts are templates for a provisioned Pi. See [the six board procedures](../README-AI.md) and [capture guide](../README-PPK2.md). The dashboard simulation requires none of these target toolchains.

| Board | Source and prerequisites |
|---|---|
| MSP430FR2476 | `bench-check/msp` expects a compatible local mspdebug build and libraries. The verification commands need the original image, vectors and two matching reference reads. The S2 event test writes an address specific to that image. |
| AVR64DU32 | `avr-test/lab.cpp` and `build-native.sh` use AVR GCC, modernAVR and MacroMicroAPI. The target needs euboot with the correct application offset. The host uses AVRDUDE with the supplied programmer configuration. Local patches and the native loader udev rule are included for review. |
| Pico 2 WH | Install picotool under `bench-check/usr/bin` and provide a verified Pico 2 W MicroPython UF2. A responsive MicroPython REPL is needed to request BOOTSEL. |
| EFM8BB51 | `bb51-test/break_boot.asm` is the single-page application. Provide its matching Intel HEX, the factory loader and a 3.3 V FTDI link. |
| SiWx917 | `si917-test/z/app` is a Zephyr application. Set up the Silicon Labs modules and Zephyr tree in the same workspace. The RPS checker imports the Zephyr image preparation helper. UART installation requires compatible lab firmware already on the board. |
| ESP32-C3 | The same-image procedure uses esptool, native USB and a verified MicroPython image for the 4 MB board. Preserve a private full backup before replacing firmware. |

Use the Python environment created by the launcher. Preserve original firmware backups in restricted storage. Never publish a configured tree with serial numbers or dumps.
