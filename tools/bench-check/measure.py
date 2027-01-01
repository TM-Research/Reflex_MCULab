#!/usr/bin/env python3
import json,sys,time,csv,urllib.request
from websockets.sync.client import connect
base='127.0.0.1:8000'
def api(path,body=None):
 with urllib.request.urlopen(urllib.request.Request('http://'+base+'/api/'+path,None if body is None else json.dumps(body).encode(),{'Content-Type':'application/json'}),timeout=30) as f:return json.load(f)
def bank(c):
 if c in (1,2,3):return 'ppk2'
 if c in (6,7,8):return 'ppk2_b'
 raise ValueError('Empty or unknown channel')
def check(c):
 s=api('status')
 if s['relay_simulated'] or [r['channel'] for r in s['relays'] if r['on']]!=([c] if c else []):raise RuntimeError("Relay mismatch")
 if not c:return
 p=s[bank(c)]
 if not (p['binding'] and p['binding']==p['port'] and p['present'] and p['connected'] and p['measuring'] and p['dut_power'] and not p['simulated'] and p['mode']=='source' and p['source_voltage_mv']==3300):raise RuntimeError("Meter unavailable or not sourcing 3.3 V")
 return p
def switch(old,new):
 if new:bank(new)
 check(old)
 if old:api('relays/'+str(old),{'on':False})
 time.sleep(1);check(0)
 if new:
  key=bank(new)
  p=api(key)
  if not p['connected'] or not p['dut_power'] or not p['measuring'] or p['source_voltage_mv']!=3300 or p['simulated'] or not p['present'] or p['mode']!='source':raise RuntimeError('Meter not ready')
  print('baseline uA',p['current_ua'],flush=True)
  api('relays/'+str(new),{'on':True})
 time.sleep(2);print('IN',new,check(new),flush=True)
def measure(c,label):
 p=check(c);rows=[];elapsed=total=0
 with connect('ws://'+base+'/ws',proxy=None) as ws:
  start=time.monotonic()
  while elapsed<9.99999:
   d=json.loads(ws.recv(timeout=3))
   if d['type']!=('sample' if c<=3 else 'sample_b'):continue
   if d['source_mv']!=3300 or time.monotonic()-start>45:raise RuntimeError('Invalid sample')
   if len(rows)%25==0:check(c)
   dt=d['interval_s'];energy=d['current_ua']*3.3*dt/1000
   rows.append([round(elapsed,5),dt,d['t'],d['current_ua'],d['min_ua'],d['max_ua'],energy])
   total+=energy;elapsed+=dt
 check(c)
 with open(label+'.csv','w') as f:
  w=csv.writer(f);w.writerow(['start_s','interval_s','device_t_s','mean_uA','min_uA','max_uA','mJ']);w.writerows(rows)
 result=dict(channel=c,meter=p['binding'].split('_')[-1].split('-')[0],run=label,seconds=round(elapsed,4),windows=len(rows),wall_s=round(time.monotonic()-start,3),mA=total/elapsed/3.3,mW=total/elapsed,mJ=total)
 print(result)
 with open(label+'.json','w') as f:json.dump(result,f,indent=2)
if __name__=='__main__':measure(int(sys.argv[1]),sys.argv[2])
