import sys,time
sys.path.insert(0,'.')
from measure import *
if not __debug__ or len(sys.argv)!=3 or sys.argv[1] not in ("A","B"):raise SystemExit("Expected bank A or B and serial")
key='ppk2' if sys.argv[1]=='A' else 'ppk2_b'
serial=sys.argv[2]
check(0)
s=api('status')
assert serial in s['meter_usb']
if not s[key]['binding']:api('ppk2/assign?bank='+sys.argv[1]+'&serial='+serial,{})
assert serial in api(key)['binding']
if not api(key)['connected']:api(key+'/connect',{})
p=api(key+'/start',{})
assert p['present'] and p['source_voltage_mv']==3300 and p['mode']=='source' and not p['simulated']
api(key+'/dut',{'on':True})
time.sleep(1)
print(api(key))
