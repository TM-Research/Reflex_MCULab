import pexpect,serial,time,sys,glob
sys.path.insert(0,'.')
from measure import check
check(1)
with serial.Serial(glob.glob('/dev/serial/by-id/*TI_SERIAL-if02')[0],9600,timeout=4,exclusive=True) as p:
 t=pexpect.spawn('./msp',encoding='utf8',timeout=9)
 t.logfile=open('dual/ti-pty.log','w')
 def prompt():
  t.expect_exact('(mspdebug) ')
  return t.before
 def cmd(x):t.sendline(x);return prompt()
 def run():
  t.sendline('run');t.expect_exact('Running.')
 prompt()
 try:
  cmd('reset')
  assert 'f2 c2 1d 02 d2 43 46 20 00 13' in cmd('md 0xc968 10')
  run();time.sleep(2);t.sendcontrol('c');prompt()
  assert '02046: 00 00' in cmd('md 0x2046 2')
  cmd('mw 0x2046 01 00');run()
  d=p.readline()
  print(d)
  t.sendcontrol('c');prompt()
  assert b'Temperature:' in d
 finally:
  cmd('reset');t.sendline('exit');t.expect(pexpect.EOF)
