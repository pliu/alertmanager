// Run with Node and Playwright Chromium after building the release server.
const assert = require("node:assert/strict");
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const readline = require("node:readline");
const { chromium } = require("playwright");

async function check(page, base) {
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  page.setDefaultTimeout(5000);
  const response = await page.request.post(base + "/api/v2/alerts", {
    data: [{ labels: { alertname: "ApiDown", severity: "critical", service: "payments" } }],
  });
  assert.equal(response.status(), 200);
  await page.goto(base);
  const group = page.locator(".group-toggle");
  await group.waitFor();
  assert.match(await group.innerText(), /ApiDown/);
  assert.equal(await group.locator(".severity").textContent(), "critical");
  for (const [width, height] of [[1366, 768], [390, 844], [320, 610]]) {
    await page.setViewportSize({ width, height });
    const box = await group.boundingBox();
    assert.ok(box.y + box.height < height);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width);
    console.log(width, "px viewport, first group at", Math.round(box.y), "px");
    if (process.env.SCREENSHOTS) {
      await page.screenshot({ path: path.join(process.env.SCREENSHOTS, width + ".png") });
    }
  }
  await group.click();
  await page.locator(".filters-toggle").click();
  await page.fill("#filter", "labels.team ==");
  await page.click("button.apply");
  await page.locator("#filter-error p").waitFor();
  await page.locator('.freshness[data-stale="true"]').waitFor();
  await page.fill("#filter", 'labels.service == "payments"');
  await page.click("button.apply");
  await page.locator('.freshness[data-stale="false"]').waitFor();
  assert.equal(await group.getAttribute("aria-expanded"), "true");
  await page.locator(".alert-action").click();
  await page.fill("#silence-creator", "browser test");
  await page.fill("#silence-comment", "Maintenance");
  await page.click('button[type="submit"]');
  await page.locator(".silence-card").waitFor();
  await page.click('.site-nav a[href="#/alerts"]');
  await page.locator(".empty").waitFor();
  await page.locator(".filters-toggle").click();
  await page.getByLabel("Show silenced").check();
  await page.getByText(/1 suppressed/).waitFor();
  const list = async () => (await page.request.get(base + "/api/v2/silences")).json();
  const [{ id }] = await list();
  await page.goto(base + "/#/silences/" + id + "/edit");
  await page.fill("#silence-comment", "Unsaved draft");
  assert.equal((await page.request.delete(base + "/api/v2/silence/" + id)).status(), 200);
  await page.click('button[type="submit"]');
  await page.getByText(/This silence has changed or ended/).first().waitFor();
  assert.equal(await page.inputValue("#silence-comment"), "Unsaved draft");
  assert.deepEqual((await list()).map(item => item.status.state), ["expired"]);
  assert.deepEqual(errors, []);
}

async function main() {
  const binary = process.argv[2] || "target/release/alertmanager";
  await fs.access(binary, fs.constants.X_OK);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "alertmanager-browser-"));
  const config = path.join(root, "config.yml");
  await fs.writeFile(config, "route: {receiver: local, group_by: [alertname]}\nreceivers: [{name: local}]\n");
  const server = spawn(binary, [
    "--config-file", config, "--data-dir", root, "--listen-address=127.0.0.1:0", "--log-format=json",
  ]);
  const done = once(server, "exit");
  let browser;
  try {
    browser = await chromium.launch();
    const lines = readline.createInterface({ input: server.stderr });
    for await (const line of lines) {
      const { fields } = JSON.parse(line);
      if (fields.message === "HTTP server listening") {
        const page = await browser.newPage();
        try {
          await check(page, "http://" + fields.address);
        } catch (error) {
          console.error(await page.locator("main").innerText());
          throw error;
        }
        return;
      }
    }
    throw new Error("Server stopped before readiness");
  } finally {
    server.kill("SIGTERM");
    await browser?.close();
    await done;
    await fs.rm(root, { recursive: true, force: true });
  }
}

main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
