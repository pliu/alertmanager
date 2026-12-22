// Run with Node and Playwright Chromium after building the release server.
const assert = require("node:assert/strict");
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const fs = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const readline = require("node:readline");
const { chromium } = require("playwright");

async function check(page, base, root) {
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  page.setDefaultTimeout(5000);
  const response = await page.request.post(base + "/api/v2/alerts", {
    data: [{
      labels: { alertname: "ApiDown", severity: "critical", service: "payments" },
      annotations: { summary: "The payments API is unavailable" },
      generatorURL: "https://example.test/alerts",
    }],
  });
  assert.equal(response.status(), 200);
  await page.goto(base);
  const groups = page.locator(".group-toggle");
  const group = groups.first();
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
  await groups.nth(1).waitFor();
  assert.equal(await groups.count(), 2);
  const owners = page.locator(".group-toggle .owner");
  assert.match(await owners.first().innerText(), /payments/);
  assert.match(await owners.nth(1).innerText(), /platform/);
  await page.setViewportSize({ width: 1366, height: 768 });
  await page.getByRole("navigation", { name: "Teams" }).getByText("payments").click();
  await groups.nth(1).waitFor({ state: "detached" });
  await page.getByRole("navigation", { name: "Teams" }).getByText("All teams").click();
  await groups.nth(1).waitFor();
  await page.getByRole("button", { name: "Individual alerts" }).click();
  await page.waitForURL(/view=individual/);
  await page.getByRole("list", { name: "Individual alerts" }).locator(".group-toggle").first().waitFor();
  await groups.nth(1).waitFor({ state: "detached" });
  assert.equal(await groups.count(), 1);
  await group.click();
  const drawer = page.getByRole("dialog");
  const routes = drawer.locator(".route-card");
  const routing = drawer.getByRole("button", { name: "Routing" });
  const close = drawer.getByRole("button", { name: "Close alert details" });
  const screenshot = async name => {
    if (process.env.SCREENSHOTS) {
      await page.screenshot({ path: path.join(process.env.SCREENSHOTS, name + ".png") });
    }
  };
  await drawer.getByText("The payments API is unavailable").waitFor();
  assert.equal(await drawer.getByText("View source").getAttribute("href"), "https://example.test/alerts");
  const link = page.url();
  const fingerprint = new URLSearchParams(link.split("?")[1]).get("alert");
  assert.ok(fingerprint);
  await screenshot("overview");
  // Keep the test independent of desktop clipboard permissions.
  await page.evaluate(() => {
    Object.defineProperty(navigator, "clipboard", {
      value: { writeText: async text => { window.copied = text; } },
    });
  });
  for (const [name, expected] of [["Copy link", link], ["Copy fingerprint", fingerprint]]) {
    await drawer.getByRole("button", { name }).click();
    assert.equal(await page.evaluate(() => window.copied), expected);
  }
  await drawer.getByRole("button", { name: "Copy selector" }).click();
  assert.match(await page.evaluate(() => window.copied), /labels.alertname == "ApiDown"/);
  await routing.click();
  await routes.nth(1).waitFor();
  assert.equal(await routes.count(), 2);
  assert.match(await routes.first().innerText(), /payments \/ main.*shared\/local/s);
  assert.match(await routes.nth(1).innerText(), /platform \/ main.*shared\/local/s);
  await page.keyboard.press("Escape");
  await drawer.waitFor({ state: "hidden" });
  assert.ok(await group.evaluate(el => el === document.activeElement));
  await page.goForward();
  await drawer.getByText(fingerprint).waitFor();
  await page.reload();
  await drawer.getByText(fingerprint).waitFor();
  const groupsUrl = "**/api/v2/alerts/groups?**";
  await page.route(groupsUrl, route => route.fulfill({ json: [] }));
  await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
  await drawer.getByText(/no longer visible/).waitFor();
  await page.unroute(groupsUrl);
  await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
  await drawer.getByText(fingerprint).waitFor();
  await checkRouting(page, drawer, screenshot, fingerprint);
  await page.goBack();
  await drawer.waitFor({ state: "hidden" });
  const search = page.getByRole("searchbox");
  await search.fill("platform/main");
  await group.click();
  await routing.click();
  assert.equal(await routes.count(), 1);
  assert.match(await routes.first().innerText(), /platform/);
  await close.click();
  assert.equal(await search.inputValue(), "platform/main");
  await search.fill("nothing-matches");
  await page.getByText("No matching alerts").waitFor();
  await page.getByRole("button", { name: "Clear filters" }).click();
  await page.getByRole("button", { name: "Alert groups" }).click();
  await groups.nth(1).waitFor();
  const picker = page.getByRole("combobox", { name: "Team" });
  const node = page.getByRole("combobox", { name: "Routing node" });
  assert.equal(await page.locator("#receiver").count(), 0);
  await node.selectOption("platform/main");
  await page.locator(".alert-totals dd").first().getByText("1", { exact: true }).waitFor();
  assert.match(await owners.first().innerText(), /platform/);
  assert.equal(await group.locator(".node").innerText(), "main");
  assert.equal(new URLSearchParams(new URL(page.url()).hash.split("?")[1]).get("node"), "platform/main");
  await picker.selectOption("payments");
  await page.locator(".alert-totals dd").first().getByText("1", { exact: true }).waitFor();
  assert.equal(await groups.count(), 1);
  await owners.filter({ hasText: "payments" }).waitFor();
  assert.equal(await node.inputValue(), "");
  assert.equal(await node.locator("option:checked").textContent(), "All nodes");
  await node.selectOption("payments/main");
  await page.waitForURL(/node=payments%2Fmain/);
  await page.reload();
  await group.waitFor();
  assert.equal(await picker.inputValue(), "payments");
  assert.equal(await node.inputValue(), "payments/main");
  await page.getByRole("link", { name: "Status", exact: true }).click();
  const config = page.locator(".configuration code");
  await config.filter({ hasText: "payments:" }).waitFor();
  assert.doesNotMatch(await config.textContent(), /platform:/);
  await picker.selectOption("platform");
  await config.filter({ hasText: "platform:" }).waitFor();
  assert.doesNotMatch(await config.textContent(), /payments:/);
  await picker.selectOption("shared");
  await config.filter({ hasText: "global:" }).waitFor();
  assert.doesNotMatch(await config.textContent(), /platform:|payments:/);
  await page.getByRole("link", { name: "Alerts", exact: true }).click();
  await page.locator(".empty").waitFor();
  assert.equal(await picker.inputValue(), "shared");
  await picker.selectOption("");
  await groups.nth(1).waitFor();
  await group.click();
  assert.equal(await groups.nth(1).getAttribute("aria-expanded"), "false");
  await page.locator(".filters-toggle").click();
  await page.fill("#filter", "labels.team ==");
  await page.click("button.apply");
  await page.locator("#filter-error p").waitFor();
  await page.locator('.freshness[data-stale="true"]').waitFor();
  await page.fill("#filter", 'labels.service == "payments"');
  await page.click("button.apply");
  await page.locator('.freshness[data-stale="false"]').waitFor();
  assert.equal(await group.getAttribute("aria-expanded"), "true");
  let previewRequests = 0;
  const countPreviews = request => {
    const url = new URL(request.url());
    if (url.pathname === "/api/v2/alerts" && url.searchParams.has("filter")) {
      assert.equal(url.searchParams.get("team"), "payments");
      previewRequests++;
    }
  };
  page.on("request", countPreviews);
  await page.locator(".alert-action").click();
  const selector = page.locator("#silence-selector");
  assert.equal(await page.inputValue("#silence-team"), "payments");
  const prefill = await selector.inputValue();
  await selector.fill('labels.service == "payments"');
  // Wait beyond the former automatic preview delay.
  await page.waitForTimeout(750);
  assert.equal(previewRequests, 0);
  await page.getByRole("button", { name: "Preview matches" }).click();
  const matches = page.getByRole("list", { name: "Matching alerts" });
  await matches.waitFor();
  assert.match(await matches.innerText(), /ApiDown/);
  assert.equal(previewRequests, 1);
  page.off("request", countPreviews);
  await selector.fill(prefill);
  await matches.waitFor({ state: "detached" });
  await page.fill("#silence-creator", "browser test");
  await page.fill("#silence-comment", "Maintenance");
  async function refreshAccess() {
    const response = page.waitForResponse("**/api/v2/access");
    await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
    await response;
  }
  const access = "**/api/v2/access";
  await page.route(access, route => route.fulfill({ status: 503 }));
  await refreshAccess();
  await page.waitForSelector('button[type="submit"]:disabled');
  assert.equal(await page.inputValue("#silence-comment"), "Maintenance");
  await page.unroute(access);
  await page.route(access, route => route.fulfill({ json: { user: null, admin: true, writable: ["payments"] } }));
  await refreshAccess();
  await page.waitForSelector('button[type="submit"]:enabled');
  assert.equal(await page.inputValue("#silence-comment"), "Maintenance");
  await page.unroute(access);
  await refreshAccess();
  assert.equal(await page.inputValue("#silence-start"), "");
  await page.fill("#silence-duration", "10m");
  await page.evaluate(() => {
    const now = Date.now;
    Date.now = () => now() + 8 * 60_000;
    window.restoreTime = () => { Date.now = now; };
  });
  const saving = page.waitForRequest(r => r.method() === "POST" && r.url().endsWith("/api/v2/silences"));
  await page.click('button[type="submit"]');
  const submitted = (await saving).postDataJSON();
  assert.equal(submitted.durationMs, 600_000);
  assert.equal(submitted.startsAt, undefined);
  assert.equal(submitted.endsAt, undefined);
  await page.evaluate(() => window.restoreTime());
  await page.locator(".silence-card").getByText("payments", { exact: true }).waitFor();
  await page.getByRole("link", { name: "Copy to new silence" }).click();
  assert.equal(await page.inputValue("#silence-team"), "payments");
  await page.selectOption("#silence-team", "platform");
  await page.goto(base + "/#/silences?team=platform");
  await page.getByText("No active silences.").waitFor();
  await picker.selectOption("payments");
  await page.locator(".silence-card").waitFor();
  await search.fill("no match");
  await page.getByText("No matching silences").waitFor();
  await search.fill("maintenance");
  await page.getByRole("link", { name: "View matching alerts" }).click();
  await page.getByRole("button", { name: "Hide synthetic" }).waitFor();
  await groups.filter({ hasText: "1 suppressed" }).waitFor();
  assert.equal(await picker.inputValue(), "payments");
  assert.equal(await page.locator("#filter").inputValue(), prefill);
  await page.goto(base + "/#/alerts");
  await owners.filter({ hasText: "platform" }).waitFor();
  assert.equal(await owners.count(), 1);
  await picker.selectOption("platform");
  await group.click();
  const member = page.locator(".inspect-member").first();
  await member.click();
  await routing.click();
  assert.equal(await routes.count(), 1);
  await drawer.getByRole("button", { name: "Show all routes" }).click();
  await routes.first().getByRole("link", { name: "Maintenance" }).waitFor();
  assert.match(await routes.first().innerText(), /Silenced/);
  assert.match(await routes.nth(1).innerText(), /Active/i);
  await screenshot("routing");
  await page.setViewportSize({ width: 320, height: 610 });
  assert.equal(await drawer.evaluate(el => el.scrollWidth), 320);
  await screenshot("routing-mobile");
  await page.setViewportSize({ width: 1366, height: 768 });
  await page.route(access, route => route.fulfill({ json: { user: null, admin: false, writable: ["payments"] } }));
  await refreshAccess();
  await routes.nth(1).getByText("Create silence").waitFor({ state: "hidden" });
  const create = routes.first().getByText("Create silence");
  await create.waitFor();
  const createQuery = new URLSearchParams((await create.getAttribute("href")).split("?")[1]);
  assert.equal(createQuery.get("team"), "payments");
  assert.equal(createQuery.get("selector"), prefill);
  await page.unroute(access);
  await close.click();
  await drawer.waitFor({ state: "hidden" });
  assert.equal(await picker.inputValue(), "platform");
  assert.equal(await group.getAttribute("aria-expanded"), "true");
  assert.ok(await member.evaluate(el => el === document.activeElement));
  await member.click();
  await routing.click();
  await routes.first().getByText("View group").click();
  await page.waitForURL(/group=/);
  await member.waitFor();
  assert.equal(await groups.count(), 1);
  assert.equal(await group.getAttribute("aria-expanded"), "true");
  await page.goto(base + "/#/alerts");
  await group.waitFor();
  await page.locator(".filters-toggle").click();
  await page.getByLabel("Show silenced").check();
  const suppressed = groups.filter({ hasText: "1 suppressed" });
  await suppressed.waitFor();
  assert.match(await suppressed.innerText(), /payments/);
  assert.equal(await owners.count(), 2);
  const teamsLink = page.getByRole("link", { name: "Teams", exact: true });
  const paymentsRow = page.locator(".team-entry").filter({ hasText: "payments" });
  const platformRow = page.locator(".team-entry").filter({ hasText: "platform" });
  await teamsLink.click();
  await paymentsRow.getByRole("link", { name: "payments · 1 Silences" }).waitFor();
  await paymentsRow.getByRole("link", { name: "payments · 1 Firing" }).waitFor();
  await platformRow.getByRole("link", { name: "platform · 1 Critical" }).waitFor();
  assert.deepEqual(await page.locator(".alert-totals dd").allTextContents(), ["2", "1", "1", "1"]);
  await paymentsRow.locator(".team-toggle").click();
  await paymentsRow.getByRole("link", { name: "archive 0" }).waitFor();
  await screenshot("teams");
  await page.setViewportSize({ width: 320, height: 700 });
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
  await screenshot("teams-mobile");
  await page.setViewportSize({ width: 1366, height: 768 });
  const requested = [];
  const countRequests = request => requested.push(new URL(request.url()).pathname);
  page.on("request", countRequests);
  const collections = ["access", "alerts/groups", "silences", "status", "teams"].map(path => "/api/v2/" + path);
  await Promise.all([
    ...collections.map(path => page.waitForResponse(response => new URL(response.url()).pathname === path)),
    page.getByRole("button", { name: "Refresh" }).click(),
  ]);
  page.off("request", countRequests);
  assert.deepEqual(requested.sort(), collections);
  await paymentsRow.locator(".team-receivers a").first().click();
  await group.waitFor();
  assert.equal(await picker.inputValue(), "payments");
  assert.equal(await page.locator(".applied code").textContent(), "slack");
  await page.goBack();
  await paymentsRow.getByRole("link", { name: "payments · 1 Critical" }).click();
  await group.waitFor();
  assert.equal(await groups.count(), 1);
  assert.match(await group.innerText(), /ApiDown/);
  await page.goBack();
  await paymentsRow.getByRole("link", { name: "payments · 1 Silences" }).click();
  await page.locator(".silence-card").waitFor();
  assert.equal(await picker.inputValue(), "payments");
  const list = async () => (await page.request.get(base + "/api/v2/silences")).json();
  const [{ id }] = await list();
  await page.goto(base + "/#/silences/" + id + "/edit");
  for (const field of ["team", "selector", "start", "creator"]) {
    assert.equal(await page.locator("#silence-" + field).isEditable(), false);
  }
  await page.fill("#silence-comment", "Unsaved draft");
  assert.equal((await page.request.delete(base + "/api/v2/silence/" + id)).status(), 200);
  await page.click('button[type="submit"]');
  await page.getByText(/This silence has changed or ended/).first().waitFor();
  assert.equal(await page.inputValue("#silence-comment"), "Unsaved draft");
  assert.deepEqual((await list()).map(item => item.status.state), ["expired"]);
  await page.goto(base + "/#/status");
  await page.getByText(/Loaded teams .*payments, platform/).waitFor();
  await page.request.post(base + "/api/v2/alerts", {
    data: [{ labels: { alertname: "Unmatched", severity: "warning" } }],
  });
  await page.goto(base + "/#/alerts");
  await owners.filter({ hasText: "General fallback" }).waitFor();
  await page.getByRole("button", { name: "Individual alerts" }).click();
  await groups.nth(1).waitFor();
  await group.click();
  await drawer.getByText("1 of 2").waitFor();
  const firstUrl = page.url();
  await drawer.getByRole("button", { name: "Next alert" }).click();
  await drawer.getByText("2 of 2").waitFor();
  assert.notEqual(page.url(), firstUrl);
  await drawer.getByRole("button", { name: "Previous alert" }).click();
  await page.waitForURL(firstUrl);
  await drawer.locator(".label").filter({ hasText: "severity=" }).click();
  await drawer.waitFor({ state: "hidden" });
  assert.match(await page.inputValue("#filter"), /labels.severity/);
  await page.goto(base + "/#/alerts");
  await owners.filter({ hasText: "General fallback" }).waitFor();
  await picker.selectOption("shared");
  await owners.filter({ hasText: "General fallback" }).waitFor();
  assert.equal(await owners.count(), 1);
  await fs.writeFile(path.join(root, "teams/payments/alertmanager.yml"), "route: [");
  await fs.mkdir(path.join(root, "teams/broken"));
  await fs.mkdir(path.join(root, "teams/stray.bak"));
  await fs.appendFile(path.join(root, "teams/platform/alertmanager.yml"), "\n# updated platform routes\n");
  async function waitForConfig(matches) {
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const { config } = await (await page.request.get(base + "/api/v2/status")).json();
      if (matches(config)) return config;
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    throw new Error("Timed out waiting for automatic reload");
  }
  const { teams: report } = await waitForConfig(c => c.teams.skipped.includes("broken"));
  assert.deepEqual(report.applied, ["platform"]);
  assert.deepEqual(report.retained, ["payments"]);
  assert.deepEqual(report.skipped, ["broken"]);
  assert.ok(report.errors.length > 0);
  await teamsLink.click();
  await paymentsRow.getByText("Retained", { exact: true }).waitFor();
  await page.getByText("Team configuration errors").waitFor();
  await page.getByText("Skipped · broken").waitFor();
  await page.goto(base + "/#/status");
  await page.getByText(/Using previous version .*payments/).waitFor();
  await page.getByText(/Skipped teams .*broken/).waitFor();
  await page.getByText(/stray\.bak/).waitFor();
  await picker.selectOption("payments");
  await page.getByText(/Using previous version .*payments/).waitFor();
  await config.filter({ hasText: "payments:" }).waitFor();
  assert.doesNotMatch(await config.textContent(), /platform:/);
  await page.request.post(base + "/api/v2/alerts", {
    data: [{ labels: { alertname: "Queue", severity: "warning", service: "archive" } }],
  });
  await page.getByRole("link", { name: "Alerts", exact: true }).click();
  await groups.nth(1).waitFor();
  assert.equal(await groups.count(), 2);
  await node.selectOption("payments/archive");
  await page.locator(".alert-totals dd").first().getByText("1", { exact: true }).waitFor();
  assert.match(await group.innerText(), /Queue/);
  await node.selectOption("");
  await groups.nth(1).waitFor();
  assert.equal(await picker.inputValue(), "payments");
  assert.equal(await owners.filter({ hasText: "payments" }).count(), 2);
  // A failed retry has different diagnostics from the last applied partial reload.
  await fs.rmdir(path.join(root, "teams/stray.bak"));
  await waitForConfig(c => c.rejectedReloadErrors?.length);
  await teamsLink.click();
  await page.getByText("Reload rejected. Previous configuration in use.").waitFor();
  assert.equal(await page.getByText("Skipped · broken").count(), 0);
  await page.getByRole("link", { name: "View reload report" }).click();
  const rejected = page.getByRole("heading", { name: "Reload rejected" });
  await rejected.waitFor();
  await page.locator('[role="alert"] .error').filter({ hasText: "payments" }).waitFor();
  assert.doesNotMatch(await page.locator("main").innerText(), /stray\.bak/);
  await picker.selectOption("payments");
  await page.getByRole("link", { name: "View all reload errors" }).waitFor();
  await rejected.waitFor();
  await fs.rmdir(path.join(root, "teams/broken"));
  await fs.rename(path.join(root, "teams/payments"), path.join(root, "removed-payments"));
  await waitForConfig(c => c.teams.removed.includes("payments"));
  await page.goto(base + "/#/status");
  await page.getByText("Teams removed on the last successful reload · payments").waitFor();
  assert.equal(await rejected.count(), 0);
  await teamsLink.click();
  await platformRow.getByText("Loaded", { exact: true }).waitFor();
  assert.equal(await page.locator(".reload-notice").count(), 0);
  await refreshAccess();
  await page.goto(base + "/#/silences/" + id);
  await page.getByRole("link", { name: "Create again" }).click();
  await page.locator("#silence-team").waitFor();
  assert.equal(await page.inputValue("#silence-team"), "");
  assert.equal(await page.inputValue("#silence-comment"), "Maintenance");
  assert.equal(await selector.inputValue(), prefill);
  const synthetic = await page.request.post(base + "/api/v2/alerts", {
    data: [{ labels: { alertname: "AlertmanagerCanary", synthetic: "true", severity: "info" } }],
  });
  assert.equal(synthetic.status(), 200);
  await teamsLink.click();
  const fallback = page.locator(".team-entry").filter({ hasText: "General fallback" });
  await fallback.getByRole("link", { name: "General fallback · 2 Firing" }).waitFor();
  await page.getByRole("button", { name: "Show synthetic" }).click();
  await fallback.getByRole("link", { name: "General fallback · 3 Firing" }).waitFor();
  await page.getByRole("link", { name: "Canary", exact: true }).click();
  await page.getByText(/canary service is not configured/).waitFor();
  await page.goto(base + "/#/alerts");
  await page.locator(".alert-totals").waitFor();
  const canary = groups.filter({ hasText: "AlertmanagerCanary" });
  assert.equal(await canary.count(), 0);
  await page.getByRole("button", { name: "Show synthetic" }).click();
  await canary.first().waitFor();
  await page.reload();
  await canary.first().waitFor();
  await page.getByRole("button", { name: "Hide synthetic" }).click();
  await canary.first().waitFor({ state: "hidden" });
  const expected = [["A", "resolved"], ["B", "firing"]];
  const check = { phase: "change", expected, actual: expected, latencyMs: 5011, afterFlushMs: 11,
    receivedAt: "2026-01-01T00:01:05Z" };
  const previous = { id: "old", startedAt: "2026-01-01T00:00:00Z", checks: [check] };
  const current = { id: "new", startedAt: "2026-01-01T00:05:00Z", error: "Unexpected members",
    checks: [{ ...check, actual: [["A", "resolved"]] }] };
  await page.route("**/api/v2/canary", route => route.fulfill({ json: {
    health: "failed", deadlineSeconds: 45, scenarios: [{
      name: "partial-resolution", health: "failed", intervalSeconds: 300,
      lastSuccess: check.receivedAt, cycles: [current, previous],
    }],
  } }));
  await page.getByRole("link", { name: "Canary", exact: true }).click();
  const summary = page.locator(".canary-row");
  await summary.click();
  assert.deepEqual(await summary.locator(".history-strip span").evaluateAll(
    cells => cells.map(cell => cell.dataset.health)), ["healthy", "failed"]);
  assert.match(await summary.innerText(), /50% \(1\/2\)/);
  await page.getByText("Unexpected members").waitFor();
  const cells = page.locator(".canary-history tbody tr").first().locator("td");
  assert.deepEqual(await cells.allTextContents(), ["Change", "A resolved, B firing", "A resolved", "5.0 s", "11 ms"]);
  await page.getByText("Previous cycles (1)").click();
  await page.getByText("Verified", { exact: true }).waitFor();
  await page.setViewportSize({ width: 320, height: 610 });
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
  await page.getByRole("link", { name: "View synthetic alerts" }).click();
  await canary.first().waitFor();
  assert.equal(await groups.count(), await canary.count());
  await page.goto(base + "/#/alerts?view=individual&alert=0000000000000000");
  await drawer.getByText(/no longer visible/).waitFor();
  await close.click();
  await page.waitForURL(base + "/#/alerts?view=individual");
  await fs.appendFile(path.join(root, "teams/platform/alertmanager.yml"), "\nowner_groups: [operators]\n");
  await waitForConfig(c => c.original.includes("operators"));
  await refreshAccess();
  await teamsLink.click();
  await platformRow.getByText("operators", { exact: true }).waitFor();
  await platformRow.getByText("Read only", { exact: true }).waitFor();
  await search.fill("OPERATORS");
  await fallback.waitFor({ state: "hidden" });
  await platformRow.locator(".team-toggle").click();
  assert.equal(await platformRow.getByText("New silence").count(), 0);
  await platformRow.locator(".team-node").click();
  await group.waitFor();
  assert.equal(await node.inputValue(), "platform/main");
  assert.deepEqual(errors, []);
}

async function checkRouting(page, drawer, screenshot, fingerprint) {
  const writes = [];
  const track = request => {
    if (request.method() === "POST") writes.push([new URL(request.url()).pathname, request.postDataJSON()]);
  };
  page.on("request", track);
  await drawer.getByRole("link", { name: "Test routing" }).click();
  const tree = page.getByRole("navigation", { name: "Routing tree" });
  const details = page.locator(".route-details");
  const labels = page.getByLabel("Labels (JSON)");
  const preview = page.locator(".route-predictions");
  const run = page.getByRole("button", { name: "Run test" });
  const original = { alertname: "ApiDown", severity: "critical", service: "payments" };
  await page.waitForFunction(() => document.querySelector("#routing-labels")?.value.includes("ApiDown"));
  assert.deepEqual(JSON.parse(await labels.inputValue()), original);
  assert.equal(await page.getByLabel("Use existing alert").locator("option").count(), 2);
  assert.equal(writes.length, 0);
  await run.click();
  await preview.getByText("platform/main", { exact: true }).waitFor();
  await preview.getByText("payments/main", { exact: true }).waitFor();
  assert.deepEqual(writes, [["/api/v2/alerts/dry-run", [{ labels: original }]]]);
  assert.equal(await preview.locator("article").count(), 2);
  await screenshot("routing-test");
  await labels.fill('{"bad":1}');
  await run.click();
  await page.getByText(/object with string values/).waitFor();
  assert.equal(await preview.locator("article").count(), 0);
  assert.equal(writes.length, 1);
  await labels.fill('{"alertname":"InvalidPort","port":"bad"}');
  await run.click();
  await preview.getByText("shared/fallback", { exact: true }).waitFor();
  await preview.getByText("Selector errors").waitFor();
  await page.getByLabel("Use existing alert").selectOption(fingerprint);
  assert.deepEqual(JSON.parse(await labels.inputValue()), original);
  await page.getByRole("button", { name: "Close tester" }).click();
  await tree.getByRole("link", { name: "east 0" }).waitFor();
  assert.equal(await tree.locator("a").count(), 5);
  assert.equal(await tree.getByRole("link", { name: "main 1" }).count(), 2);
  assert.match(await details.innerText(), /payments \/ main.*labels.severity.*shared\/local/s);
  await page.locator(".group-link").getByText("alertname=ApiDown").waitFor();
  await screenshot("explorer");
  await tree.getByRole("link", { name: "east 0" }).click();
  await details.getByText("All labels").waitFor();
  assert.match(await details.innerText(), /labels.region.*#east.*7s/s);
  await page.getByText("No visible groups", { exact: false }).waitFor();
  await page.setViewportSize({ width: 320, height: 700 });
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
  const teamPicker = page.getByRole("combobox", { name: "Team" });
  assert.ok((await teamPicker.boundingBox()).width >= 140);
  await screenshot("explorer-mobile");
  await page.setViewportSize({ width: 1366, height: 768 });
  await page.getByRole("combobox", { name: "Team" }).selectOption("payments");
  await tree.getByRole("link", { name: "archive 0" }).waitFor();
  assert.equal(await tree.locator("a").count(), 3);
  const nodePicker = page.getByLabel("Routing node");
  await nodePicker.locator('option[value="payments/east"]').waitFor({ state: "attached" });
  assert.equal(await nodePicker.locator("option").count(), 3);
  assert.equal(await nodePicker.inputValue(), "payments/main");
  await nodePicker.selectOption("payments/east");
  await details.getByText("#east", { exact: false }).waitFor();
  await page.reload();
  await details.getByText("All labels").waitFor();
  await page.getByRole("button", { name: "Test routing" }).click();
  await labels.fill(JSON.stringify({ ...original, region: "east" }));
  await run.click();
  await preview.getByText("payments/east", { exact: true }).waitFor();
  await preview.getByText("platform/main", { exact: true }).waitFor();
  assert.equal(await preview.locator("article").count(), 2);
  await preview.getByRole("link", { name: "platform/main" }).click();
  await details.getByText("platform / main", { exact: false }).waitFor();
  assert.equal(await tree.locator("a").count(), 1);
  assert.deepEqual(JSON.parse(await labels.inputValue()), { ...original, region: "east" });
  await preview.getByRole("link", { name: "payments/east" }).click();
  await details.getByText("All labels").waitFor();
  await page.setViewportSize({ width: 320, height: 700 });
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), 320);
  await screenshot("tester-mobile");
  await page.setViewportSize({ width: 1366, height: 768 });
  assert.equal(writes.length, 3);
  assert.ok(writes.every(([path]) => path.endsWith("/alerts/dry-run")));
  page.off("request", track);
  await page.getByRole("button", { name: "Close tester" }).click();
  await tree.getByRole("link", { name: "main 1" }).click();
  await page.getByRole("button", { name: "Show synthetic" }).click();
  await page.getByRole("button", { name: "Hide synthetic" }).waitFor();
  assert.match(await page.locator(".group-link").getAttribute("href"), /synthetic=true/);
  await page.locator(".group-link").click();
  await page.locator(".group-alerts").waitFor();
  assert.equal(await page.getByLabel("Routing node").inputValue(), "payments/main");
  // Reopen the original list and drawer for the Back navigation check.
  await page.goto(page.url().split("#")[0] + "#/alerts?view=individual");
  await page.locator(".group-toggle").first().click();
  await drawer.getByText(fingerprint).waitFor();
}

async function main() {
  const binary = process.argv[2] || "target/release/alertmanager";
  await fs.access(binary, fs.constants.X_OK);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "alertmanager-browser-"));
  const config = path.join(root, "config.yml");
  await fs.writeFile(config, "teams_dir: teams\nroute: {name: fallback, group_by: [alertname]}\n");
  for (const team of ["payments", "platform"]) {
    const dir = path.join(root, "teams", team);
    await fs.mkdir(dir, { recursive: true });
    const branches = [{ name: "main", selector: 'labels.severity == "critical"', receivers: {slack:"shared/local"} }];
    if (team === "payments") {
      branches[0].routes = [{
        name: "east", selector: 'has(labels.region) && labels.region == "east"',
        group_by: ["..."], group_wait: "7s", receivers: { slack: "#east" },
      }];
      branches.push({ name: "archive", selector: 'labels.service == "archive" || (has(labels.port) && int(labels.port) > 80)', receivers: {slack:"shared/local"} });
    }
    await fs.writeFile(path.join(dir, "alertmanager.yml"),
      `route:\n  name: root\n  routes: ${JSON.stringify(branches)}\n`);
  }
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
          await check(page, "http://" + fields.address, root);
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
