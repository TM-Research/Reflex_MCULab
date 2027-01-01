import { chromium } from "playwright";
import assert from "node:assert/strict";
const browser = await chromium.launch({
  executablePath: "/usr/bin/chromium",
  args: ["--disable-dev-shm-usage"],
});
try {
  const p = await browser.newPage();
  p.on("pageerror", (e) => {
    console.error(e);
    process.exitCode = 1;
  });
  p.setDefaultTimeout(5000);
  const base = process.env.MCU_URL || "http://127.0.0.1:8000";
  const bench = await (await fetch(base + "/api/status")).json();
  assert(
    bench.ppk2.simulated &&
      bench.ppk2_b.simulated &&
      bench.relay_simulated &&
      bench.boot_simulated &&
      bench.ppk2.port === "SIMULATED",
    "Requires PRM_SIMULATE=1",
  );
  await p.goto(base + "/lab/");
  await p.getByText("Simulation", { exact: true }).waitFor();
  if (!bench.ppk2.measuring)
    await p.getByRole("button", { name: "Start sampling A" }).click();
  await p.click(".mast [aria-label='System Settings']");
  if (!bench.ppk2.dut_power) await p.getByText("Turn DUT on").click();
  await p.click("nav button:nth-child(2)");
  if (!bench.relays[0].on) await p.getByRole("switch").first().click();
  await p.waitForTimeout(1100);
  await p.click("nav button:first-child");
  await p.waitForSelector(".meterPanel .relayKey");
  const output = p.locator(".meterPanel.A .output");
  for (const state of ["false", "true"]) {
    await output.click();
    await p.waitForSelector(
      '.meterPanel.A .output[aria-pressed="' + state + '"]',
    );
  }
  await p.getByRole("button", { name: "Scan", exact: true }).click();
  const relay = p.locator(".meterPanel.B .relayKey").first();
  const original = await relay.getAttribute("aria-checked");
  for (const state of [original === "true" ? "false" : "true", original]) {
    await relay.click();
    await p.waitForFunction(
      ([el, value]) => el.getAttribute("aria-checked") === value,
      [await relay.elementHandle(), state],
    );
  }
  await p.evaluate(() => document.fonts.ready);
  await p.addScriptTag({ path: "node_modules/axe-core/axe.min.js" });
  for (const [width, height] of [
    [390, 844],
    [820, 1180],
    [1440, 960],
  ]) {
    await p.setViewportSize({ width, height });
    for (let i = 0; i < 6; i++) {
      if (!(await p.locator("aside").isVisible()))
        await p.click("header [aria-label=Navigation]");
      await p.locator("nav button").nth(i).click();
      await p.waitForTimeout(150);
      assert(
        await p.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      );
      if (!i)
        await p.screenshot({
          path: (process.env.SHOTS || "/tmp/") + width + ".png",
          fullPage: true,
        });
      console.log(
        width,
        i,
        await p.evaluate(async () =>
          (await axe.run()).violations.map((v) => [v.id, v.nodes[0].target]),
        ),
      );
    }
  }
  const click = (name) => p.getByRole("button", { name, exact: true }).click();
  await p.locator("nav button").first().click();
  await p.locator(".tabs").getByText("Hardware").click();
  await p.getByRole("switch").first().click();
  await click("Power Profiler");
  await click("Pause A");
  await click("Resume A");
  await click("Test Automation");
  await click("Run");
  await p.waitForSelector("text=/Pass · .* mA/");
  for (let i = 0; i < 2; i++) {
    await p.click("header .primary");
    await p.waitForTimeout(400);
    await p.click("header .primary");
  }
  await p.locator("input").last().check();
  const dl = p.waitForEvent("download");
  await p.locator(".row button").first().click();
  console.log((await dl).suggestedFilename());
  await p.reload();
  await p
    .getByRole("button", { name: "Experiments", exact: true })
    .last()
    .click();
  assert.equal(await p.locator("input").count(), 2);
} finally {
  await browser.close();
}
