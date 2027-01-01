#!/usr/bin/env python3
import argparse, serial, time, subprocess, re, tempfile
from pathlib import Path
from intelhex import IntelHex
from serial.tools.list_ports import comports
ROOT=Path(__file__).resolve().parent
def target():
    devices=[p for p in comports() if (p.vid,p.pid,p.serial_number)==(0x04d8,0x0b15,'AVR_SERIAL')]
    return devices[0] if len(devices)==1 else None
def query(cmd='INFO',boot=False):
    dev=target()
    if not dev: raise RuntimeError('Expected native AVR USB serial port missing')
    with serial.Serial(dev.device,115200,timeout=1,write_timeout=2,exclusive=True) as s:
        s.reset_input_buffer()
        s.write(cmd.encode()+b'\n')
        reply=s.readline().decode().strip()
        print(dev.device,reply,flush=True)
        if not reply.startswith('MCULAB AVR64DU32 '):raise RuntimeError('Unknown firmware response')
        if boot: s.write(b'BOOT\n')
        return reply
def loaders():
    return [p for p in Path('/sys/bus/usb/devices').glob('*') if (p/'idProduct').exists() and
            (p/'idProduct').read_text().strip()=='0b12' and (p/'idVendor').read_text().strip()=='04d8']
def flash(path):
    data=IntelHex(str(path))
    if data.minaddr()!=0xa00 or data.maxaddr()>=65536:raise RuntimeError('Expected application at 0xA00')
    marker=re.search(rb'MCULAB AVR64DU32 ([A-Za-z0-9_.-]+) LED=',data.tobinarray().tobytes())
    if not marker:raise RuntimeError('Missing lab application version')
    if loaders(): raise RuntimeError('Bootloader already present. Check USB devices before retrying.')
    port=target()
    if not port: raise RuntimeError('No target')
    location=port.location.split(':')[0]
    query(boot=True)
    for _ in range(60):
        devs=loaders()
        if len(devs)==1 and devs[0].name==location and any(devs[0].glob('*/0003:04D8:0B12.*/hidraw/hidraw*')):break
        time.sleep(.1)
    else:raise RuntimeError('Expected USB bootloader not found at '+location)
    time.sleep(.35)
    with tempfile.TemporaryDirectory() as d:
        image=Path(d)/'app.hex'
        data.start_addr=None
        data.write_hex_file(str(image))
        subprocess.run([ROOT/'host/out/bin/avrdude','-C','+'+str(ROOT/'euboot.conf'),'-c','lab_euboot','-Pusb','-p','avr64du32','-D','-U',f'flash:w:{image}:i'],check=True)
    for _ in range(80):
        if target():break
        time.sleep(.1)
    time.sleep(.4)
    if not query().startswith('MCULAB AVR64DU32 '+marker[1].decode()+' LED='):
        raise RuntimeError('Unexpected version after reboot')
    print('Verified firmware and native USB restart')
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('cmd',nargs='?',default='info',choices=['info','blink','quiet','monitor','flash'])
    p.add_argument('image',type=Path,nargs='?')
    args=p.parse_args()
    if (args.cmd=='flash')!=bool(args.image):p.error('Only flash requires an application HEX file')
    if args.image:flash(args.image)
    elif args.cmd=='monitor':
        try:
            while True:query();time.sleep(1)
        except KeyboardInterrupt:pass
    else:query({'info':'INFO','quiet':'LED OFF','blink':'LED ON'}[args.cmd])
