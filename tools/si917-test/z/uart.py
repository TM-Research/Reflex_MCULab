"""Lab UART uploader for SiWG917 BRD2605A. FTDI by default."""
import argparse, serial, time, struct, zlib, sys
from pathlib import Path
from rps import validate_lab
FTDI='/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_SI917_SERIAL-if00-port0'
USB='/dev/serial/by-id/usb-Silicon_Labs_J-Link_OB_JLINK_SERIAL-if00'
def query(port,cmd='INFO'):
    port.reset_input_buffer()
    port.write(b'\n'+cmd.encode()+b'\n')
    line=port.read_until(b'\n',128).decode(errors='replace').strip()
    if not line.startswith('MCULAB-DK2605A-UART1/'):
        raise RuntimeError(f'No lab firmware reply ({line!r})')
    return line
def expect(port,s):
    line=port.read_until(b'\n',128).decode(errors='replace').strip()
    if line!=s: raise RuntimeError(f'Expected {s}, received {line!r}')
def transfer(port,data,write):
    tag=validate_lab(data)
    current=query(port)
    print(current,flush=True)
    if 'RAM=1' not in current or (write and 'NWP=1' not in current):
        raise RuntimeError('Hardware not ready')
    if write and tag==current.split()[1]:
        print('Already installed');return
    port.write(b'STAGE 1\n')
    expect(port,'READY')
    crc=zlib.crc32(data)
    port.write(struct.pack('<II',len(data),crc))
    expect(port,'GO')
    for seq,pos in enumerate(range(0,len(data),512)):
        block=data[pos:pos+512]
        port.write(struct.pack('<II',seq,zlib.crc32(block))+block)
        expect(port,f'ACK {seq}')
    expect(port,'STAGED')
    if not write:
        port.write(b'DROP'+bytes(4))
        expect(port,'DISCARDED')
        print(len(data),'bytes validated in RAM then discarded')
        return
    port.write(b'LOAD'+struct.pack('<I',crc))
    expect(port,'INSTALLING')
    print('Installing',tag,'Keep power connected.',flush=True)
    port.timeout=75
    expect(port,'REBOOT')
    port.timeout=1
    time.sleep(3)
    for _ in range(15):
        try: active=query(port)
        except RuntimeError: continue
        if active.split()[1]==tag:
            print('Verified running',active);return
        time.sleep(1)
    raise RuntimeError('New image not confirmed after reboot')
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--usb',action='store_true',help='use onboard VCOM instead of FTDI')
    p.add_argument('action',nargs='?',default='info',choices=['info','stage','flash','blink','quiet','monitor'])
    p.add_argument('image',nargs='?',type=Path)
    a=p.parse_args()
    if (a.action in ['stage','flash']) != bool(a.image): p.error('Only stage and flash take a .rps path')
    try:
        with serial.Serial(USB if a.usb else FTDI,115200,timeout=2,write_timeout=3,exclusive=True) as s:
            if a.image:transfer(s,a.image.read_bytes(),a.action=='flash')
            elif a.action=='monitor':
                while True:
                    print(query(s),flush=True);time.sleep(1)
            else: print(query(s,{'info':'INFO','blink':'LED ON','quiet':'LED OFF'}[a.action]))
    except KeyboardInterrupt:pass
    except (OSError,ValueError,RuntimeError) as error:sys.exit(str(error))
