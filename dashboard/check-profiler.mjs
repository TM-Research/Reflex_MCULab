import { chromium } from "playwright";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
const b = await chromium.launch({ executablePath: "/usr/bin/chromium" });
try {
  const p = await b.newPage();
  p.setDefaultTimeout(5000);
  p.on("pageerror", (e) => {
    console.log(e);
    process.exitCode = 1;
  });
  await p.route("**/api/**", (r) =>
    r.request().method() === "GET" ? r.continue() : r.abort(),
  );
  await p.goto((process.env.MCU_URL || "http://127.0.0.1:8000") + "/lab/");
  await p.locator(".tabs").getByText("Profiler").click();
  await p.waitForTimeout(1900);
  console.log(await p.locator(".profPair").innerText());
  await p.addScriptTag({ path: "node_modules/axe-core/axe.min.js" });
  for (const [width, height] of [
    [1440, 900],
    [820, 1180],
    [390, 844],
    [320, 700],
    [1024, 768],
  ]) {
    await p.setViewportSize({ width, height });
    await p.waitForTimeout(230);
    console.log(
      width,
      await p.evaluate(async () => [
        document.documentElement.scrollWidth,
        (await axe.run()).violations.map((v) => v.id),
      ]),
    );
    await p.screenshot({
      path: "/tmp/Profiler-" + width + ".png",
      fullPage: true,
    });
    assert(
      await p.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    );
  }
  await p.getByLabel("Pause A").click();
  await p.waitForTimeout(250);
  const cards = p.locator(".profMetrics");
  const chargeB = await cards.last().innerText();
  const paused = await cards.first().innerText();
  await p.waitForTimeout(900);
  assert.equal(await cards.first().innerText(), paused);
  assert.notEqual(await cards.last().innerText(), chargeB);
  await p.getByLabel("Resume A").click();
  for (const name of ["A", "B"]) {
    await p.getByLabel("Time window " + name).selectOption("2");
    await p.getByLabel("Expand " + name).click();
    await p.getByLabel("Restore " + name).click();
    const dl = p.waitForEvent("download");
    await p.getByText("CSV " + name, { exact: true }).click();
    const data = await fs.readFile(await (await dl).path(), "utf8");
    assert(data.includes(name + ":"));
    assert(!data.includes((name === "A" ? "B" : "A") + ":"));
    console.log(name, data.split("\n").length);
  }
  for (const name of ["A", "B"]) {
    await p.getByRole("button", { name: "PPK2 " + name, exact: true }).click();
    await p.locator("header .primary").click();
    await p.waitForTimeout(600);
    await p.locator("header .primary").click();
    await p.locator(".captureTotals").first().waitFor();
    assert(
      (await p.locator(".captureTotals").first().innerText()).includes(
        name + ":",
      ),
    );
    await p.locator("nav button").nth(2).click();
  }
} finally {
  await b.close();
}
