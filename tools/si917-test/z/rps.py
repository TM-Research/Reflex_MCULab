import sys, struct
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent/'zephyr/soc/silabs/silabs_siwx91x'))
from siwx91x_isp_prepare import calc_crc32,calc_checksum

def validate_lab(data):
    if not 4352<=len(data)<=1048576: raise ValueError('Invalid length')
    h=struct.unpack_from('<18I',data)
    if h[:5]!=(1,0x900d900d,len(data)-64,0,0x201000) or h[15:18]!=(0x900d900d,0xfc05aa5,0x8202000):
        raise ValueError('Wrong board image layout')
    if calc_crc32(data[:20]+bytes(4)+data[24:])!=h[5]: raise ValueError('Bad RPS checksum')
    if calc_checksum(data[4096:],236,1)!=struct.unpack_from('<I',data,4096+236)[0]:
        raise ValueError('Bad vector checksum')
    if b'MCULAB-DK2605A-UART1/' not in data[4096:]: raise ValueError('Missing listener marker')
    return f'{h[5]:08x}'
if __name__=='__main__':
    for arg in sys.argv[1:]:
        print(arg,validate_lab(Path(arg).read_bytes()))
