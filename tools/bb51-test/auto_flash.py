"""Reflash break_boot.hex over the dedicated FTDI port. Default is a read-only CRC test."""
import argparse,subprocess,sys
from pathlib import Path
from time import sleep
import serial
root=Path(__file__).resolve().parent
port='/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BB51_SERIAL-if00-port0'
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('--flash',action='store_true',help='rewrite the BB51 first application page')
parser.add_argument('--boot-text',action='store_true',help='use BOOT instead of BREAK')
args=parser.parse_args()
def heartbeat(p):
    if b'BB51 OK\r\n' not in p.read(32):
        raise SystemExit('Missing BB51 application heartbeat')
with serial.Serial(port,9600,timeout=2.8,exclusive=True) as p:
    heartbeat(p)
    if args.boot_text:
        p.write(b'\rBOOT\r')
        p.flush()
    else:
        try:
            p.break_condition=True
            sleep(.45)
        finally:
            p.break_condition=False
    sleep(.3)
subprocess.run([sys.executable,'break_prog.py']+(['--flash'] if args.flash else []),cwd=root,check=True)
with serial.Serial(port,9600,timeout=2.8,exclusive=True) as p:
    heartbeat(p)
    print('BB51 OK received after restart')
