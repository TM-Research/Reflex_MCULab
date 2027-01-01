import { chromium } from "playwright";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
const base = process.env.MCU_URL || "http://127.0.0.1:8000";
const browser = await chromium.launch({ executablePath: "/usr/bin/chromium" });
try {
  for (const bank of ["A", "B"]) {
    const p = await browser.newPage();
    p.setDefaultTimeout(4000);
    await p.route("**/api/**", (r) =>
      r.request().method() === "GET" ? r.continue() : r.abort(),
    );
    const status = await (await p.request.get(base + "/api/status")).json();
    status.relay_simulated = status.boot_simulated = true;
    status.relays.forEach((r) => (r.on = [1, 6].includes(r.channel)));
    for (const meter of [status.ppk2, status.ppk2_b])
      Object.assign(meter, {
        connected: true,
        measuring: true,
        dut_power: true,
        simulated: true,
        mode: "source",
        source_voltage_mv: 3300,
      });
    let ws;
    await p.routeWebSocket("**/ws", (socket) => {
      ws = socket;
      socket.send(JSON.stringify({ type: "snapshot", status }));
    });
    await p.goto(base + "/lab/");
    await p.locator(".channel").first().waitFor();
    await p
      .locator(".meterName")
      .filter({ hasText: "PPK2 " + bank })
      .click();
    const sample = () =>
      ["sample", "sample_b"].forEach((type) =>
        ws.send(
          JSON.stringify({
            type,
            current_ua: type === "sample" ? 10000 : 20000,
            interval_s: 0.04,
            source_mv: 3300,
          }),
        ),
      );
    sample();
    await p
      .getByRole("button", { name: "Record " + bank, exact: true })
      .click();
    for (let i = 0; i < 25; i++) sample();
    await p.getByRole("button", { name: "Stop 1.0s" }).click();
    await p.locator(".captureTotals").waitFor();
    const result = await p.locator(".captureTotals").innerText();
    console.log(result);
    assert.match(
      result,
      bank === "B" ? /IN6.*1.00 s sampled/ : /IN1.*1.00 s sampled/,
    );
    assert.match(
      result,
      bank === "B"
        ? /66.000 mW avg · 66.000 mJ total/
        : /33.000 mW avg · 33.000 mJ total/,
    );
    const dl = p.waitForEvent("download");
    await p.getByRole("button", { name: "CSV", exact: true }).click();
    const text = await fs.readFile(await (await dl).path(), "utf8");
    assert.equal(text.split("\n").length, 26);
    assert.match(text, /Simulation/);
    await p.reload();
    await p.locator(".channel").first().waitFor();
    await p.locator(".tabs").getByText("Experiments").click();
    await p.locator(".captureTotals").waitFor();
    assert.equal(await p.locator(".captureTotals").innerText(), result);
    await p.close();
  }
} finally {
  await browser.close();
}
