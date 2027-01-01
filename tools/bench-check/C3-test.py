from measure import check
import serial,time,random
check(8)
port='/dev/serial/by-id/usb-Espressif_USB_JTAG_serial_debug_unit_C3_SERIAL-if00'
with serial.Serial(port,115200,timeout=3,exclusive=True) as p:
 p.write(b'\r\x03\x03\r');time.sleep(.4);p.reset_input_buffer()
 n=random.randint(100,999)
 p.write(f"import os,time; print(os.uname()); print('MCULAB', {n}*37); [print('BEAT',time.ticks_ms()) or time.sleep_ms(250) for i in range(3)]\r".encode())
 s=p.read_until(b'>>> ').decode(errors='replace');print(s)
 assert f'MCULAB {n*37}' in s and s.count('\nBEAT ')==3 and '1.30.0' in s
