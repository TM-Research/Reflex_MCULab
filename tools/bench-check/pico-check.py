from measure import check
import serial, time, glob
check(3)
ports=glob.glob('/dev/serial/by-id/usb-*Pico*')+glob.glob('/dev/serial/by-id/usb-*MicroPython*')
ports=set(ports)
assert len(ports)==1,ports
port=ports.pop()
print(port)
with serial.Serial(port,115200,timeout=2,exclusive=True) as p:
 p.write(b'\r\x03\x03\r');time.sleep(.25);p.reset_input_buffer()
 p.write(b"import os,machine,time; print(os.uname()); led=machine.Pin('LED',machine.Pin.OUT); led.on(); time.sleep_ms(450); led.off(); print('PASS', 6*7)\r")
 result=p.read_until(b'>>> ');print(result.decode(errors='replace'))
 assert b'PASS 42' in result
