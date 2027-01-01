import { chromium } from "playwright";
import fs from "node:fs/promises";
import assert from "node:assert/strict";
const browser = await chromium.launch({ executablePath: "/usr/bin/chromium" });
try {
  const p = await browser.newPage();
  p.setDefaultTimeout(4000);
  p.on("pageerror", (e) => {
    console.log(e);
    process.exitCode = 1;
  });
  await p.route("**/api/**", (r) =>
    r.request().method() === "GET" ? r.continue() : r.abort(),
  );
  await p.goto((process.env.MCU_URL || "http://127.0.0.1:8000") + "/lab/");
  await p.waitForSelector(".boardLink");
  await p.waitForTimeout(750);
  await p.addScriptTag({ path: "node_modules/axe-core/axe.min.js" });
  for (const [width, height] of [
    [1440, 900],
    [820, 1180],
    [390, 844],
    [1280, 720],
    [320, 700],
    [1024, 768],
  ]) {
    await p.setViewportSize({ width, height });
    await p.waitForTimeout(180);
    console.log(
      width,
      await p.evaluate(() => [
        document.documentElement.scrollWidth,
        document.documentElement.scrollHeight,
        ...Array.from(
          document.querySelectorAll(
            ".channel,.boardLink,.relayKey,.meterPanel,.summaryLine,.bankTrace",
          ),
        )
          .filter((el) => el.scrollWidth > el.clientWidth + 2)
          .map((e) => e.className),
      ]),
    );
    assert(
      await p.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    );
    await p.screenshot({
      path: "/tmp/MCU-" + width + ".png",
      fullPage: true,
    });
    if ([390, 820, 1440].includes(width))
      console.log(
        await p.evaluate(async () =>
          (await axe.run()).violations.map((v) => [v.id, v.nodes[0].target]),
        ),
      );
  }
  await p.setViewportSize({ width: 1440, height: 900 });
  assert.equal(await p.locator(".relayKey").count(), 8);
  const dl = p.waitForEvent("download");
  await p.locator(".bottomLine .guideDownload").click();
  assert.equal(
    await fs.readFile(await (await dl).path(), "utf8"),
    await fs.readFile("../README-AI.md", "utf8"),
  );

  await p.keyboard.press("Escape");
  for (let i = 0; i < 6; i++) {
    await p.locator(".boardLink").nth(i).click();
    assert.equal(
      await p.locator(".row select").first().inputValue(),
      "relay-" + [1, 2, 3, 6, 7, 8][i],
    );
    await p.locator(".boardDetail").waitFor();
    assert.match(await p.locator(".boardDetail").innerText(), /\d+\.\d{2} mJ/);
    await p.locator(".flashGuide summary").click();
    assert.equal(
      await p.locator(".flashGuide pre").innerText(),
      "python3 ~/Reflex_MCULab/scripts/bench-preflight.py " +
        [1, 2, 3, 6, 7, 8][i],
    );
    const boardFile = "IN" + [1, 2, 3, 6, 7, 8][i] + ".md";
    const boardDownload = p.waitForEvent("download");
    await p.locator('.flashGuide a[download="' + boardFile + '"]').click();
    assert.equal(
      await fs.readFile(await (await boardDownload).path(), "utf8"),
      await fs.readFile("../docs/boards/" + boardFile, "utf8"),
    );
    if (i === 1) {
      for (const [width, height] of [
        [1440, 900],
        [820, 1180],
        [390, 844],
      ]) {
        await p.setViewportSize({ width, height });
        await p.waitForTimeout(240);
        assert(
          await p.evaluate(
            () => document.documentElement.scrollWidth <= innerWidth,
          ),
        );
        await p.screenshot({
          path: "/tmp/guide-" + width + ".png",
          fullPage: true,
        });
      }
      await p.setViewportSize({ width: 1440, height: 900 });
    }
    await p.locator("nav button").first().click();
  }
  // Intercept all writes in Chromium. No physical relay is switched.
  const sent = [];
  await p.route("**/api/relays/*", (r) => {
    sent.push([
      r.request().url().split("/").pop(),
      r.request().postDataJSON().on,
    ]);
    return r.fulfill({ json: {} });
  });
  for (const sw of await p.locator(".relayKey").all()) {
    const ch = (await sw.getAttribute("aria-label")).match(/IN(\d)/)[1];
    const expected = (await sw.getAttribute("aria-checked")) !== "true";
    await sw.click();
    await p.waitForTimeout(100);
    assert.deepEqual(sent.at(-1), [ch, expected]);
  }
  assert.equal(sent.length, 8);
} finally {
  await browser.close();
}
