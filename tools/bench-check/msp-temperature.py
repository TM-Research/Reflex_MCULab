#!/usr/bin/env python3
"""Listen for LaunchPad temperature reports without resetting the target."""
import argparse, time, serial, re
from datetime import datetime
from pathlib import Path
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('--seconds',type=float,default=60)
args=parser.parse_args()
port=Path('/dev/serial/by-id/usb-Texas_Instruments_MSP_Tools_Driver_TI_SERIAL-if02')
if not port.exists():raise SystemExit('TI application UART missing. Check the debugger USB cable.')
with serial.Serial(str(port),9600,timeout=.5,exclusive=True) as p:
 print('Listening at 9600 baud. Press S2 for ambient temperature. Ctrl+C stops.',flush=True)
 end=time.monotonic()+args.seconds
 count=0
 try:
  while time.monotonic()<end:
   b=p.readline()
   if not b: continue
   line=b.decode(errors='replace').strip()
   if not line:continue
   print(datetime.now().isoformat(timespec='seconds'),line,flush=True)
   if re.search(r'(Ambient|Calibrated) Temperature:\s*[+-]?\d+(?:\.\d+)?\s*C',line):count+=1
 except KeyboardInterrupt:pass
 print(f'Valid temperature reports received: {count}')
