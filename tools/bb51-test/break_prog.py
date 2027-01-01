import serial,time,struct,binascii,sys
from intelhex import IntelHex
port='/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_BB51_SERIAL-if00-port0'
def cmd(code,data,expect=b'@'):
    p.write(bytes([0x24,len(data)+1,code])+data)
    res=p.read(1)
    print(hex(code),data[:3].hex(),res,flush=True)
    if res!=expect: raise SystemExit('Unexpected response')
def word(x):return struct.pack('>H',x)
def verify(b):
    cmd(0x34,word(0)+word(len(b)-1)+word(binascii.crc_hqx(b,0)))
with serial.Serial(port,115200,timeout=.35,exclusive=True) as p:
    print('Initial',repr(p.read(128)))
    for i in range(12):
        p.write(b'\xff')
        p.flush()
        time.sleep(.05)
        p.write(bytes([0x24,3,0x30,0x39,0x13]))
        response=p.read(64)
        print('id',response)
        if response==b'@':break
    else: raise SystemExit('no id')
    cmd(0x30,b'\x39\x14',b'B')
    cmd(0x30,b'\x39\x13')
    cmd(0x31,b'\xa5\xf1\x00')
    h=IntelHex('break_boot.hex')
    if h.minaddr()!=0 or h.maxaddr()>=512 or h.tobinstr(start=0,end=5)!=bytes.fromhex("7597de7597ad"): raise SystemExit('Unexpected flash layout')
    b=h.tobinstr(start=0,end=511)
    if sys.argv[1:]==['--flash']:
        cmd(0x32,word(0))
        for offset in [128,256,384,0]:
            data=b[offset:offset+128]
            if data!=b'\xff'*128:
                cmd(0x33,word(offset)+data)
    verify(b)
    print('CRC OK')
    cmd(0x36,word(0))
