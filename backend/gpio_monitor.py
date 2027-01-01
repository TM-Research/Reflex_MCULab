"""Read-only pin levels, independent of the GPIO output controller."""
import asyncio
import json
import re
import sys
from pathlib import Path
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

pins = json.loads((Path(__file__).resolve().parents[1] / "relay.local.json").read_text())["bcm_pins"]
if len(pins) != 8 or any(type(p) is not int or not 2 <= p <= 27 for p in pins):
    raise ValueError("Invalid relay pin map")
pattern = re.compile(r"^\s*(\d+):\s+op\b[^|]*\|\s*(hi|lo)\b", re.M)


async def read_levels():
    proc = await asyncio.create_subprocess_exec(
        "/usr/bin/pinctrl", "get", ",".join(map(str, pins)),
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        data, _ = await asyncio.wait_for(proc.communicate(), timeout=1)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return {}
    if proc.returncode:
        return {}
    return {int(pin): value == "hi" for pin, value in pattern.findall(data.decode())}


async def stream(ws):
    if ws.request.path != "/levels":
        await ws.close(1008)
        return
    try:
        while True:
            await ws.send(json.dumps(await read_levels()))
            await asyncio.sleep(0.5)
    except ConnectionClosed:
        pass


async def main(host):
    async with serve(stream, host, 8001, origins=[f"http://{host}:8000"], max_size=256) as server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
