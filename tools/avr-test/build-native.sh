#!/bin/bash
set -eu
cd "$(dirname "$0")"
export PATH="$PWD/tools/usr/bin:$PATH"
flags=(-Os -mrodata-in-ram -mmcu=avr64du32 -DF_CPU=20000000UL -include compat.h -Icore/modernAVR/cores/modernAVR -Icore/modernAVR/variants/avr_du32 -Imacro/src -fdata-sections -ffunction-sections -flto)
avr-gcc "${flags[@]}" -c macro/src/USB/Utils.c -o utils.o
avr-g++ "${flags[@]}" -std=gnu++17 -fno-exceptions -fno-rtti -Wl,--gc-sections,--section-start=.text=0xa00 lab.cpp core/modernAVR/cores/modernAVR/api/cpp/btools.cpp macro/src/USB/CDC/Descriptor_CDC.cpp macro/src/USB/CDC/cpp/*.cpp utils.o -o lab.elf
avr-objcopy -O ihex -j .text -j .data -j .rodata lab.elf lab.hex
avr-size lab.elf
