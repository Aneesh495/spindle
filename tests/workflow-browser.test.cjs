const assert = require("node:assert/strict");
const { test } = require("node:test");
const { resolve } = require("node:path");
const { pathToFileURL } = require("node:url");
const { chromium } = require("playwright");

test("both generated and implicit IDs skip names already used manually", async () => {
    const browser = await chromium.launch();
    try {
        const page = await browser.newPage();
        await page.goto(pathToFileURL(resolve(__dirname, "../web/index.html")).href);
        const id = page.getByLabel("Workflow Identifier");
        const start = page.locator("#btn-start-workflow");
        const generate = page.locator("#btn-generate-id");
        const list = page.locator("#instances-list");
        const notice = page.getByRole("status");
        await id.fill("workflow-3");
        await start.click();
        assert.equal(await list.getByText("workflow-3", { exact: true }).count(), 1);

        await generate.click();
        assert.equal(await id.inputValue(), "workflow-4");

        await id.fill("");
        await start.click();
        assert.equal(await list.getByText("workflow-4", { exact: true }).count(), 1);
        assert.equal(await notice.textContent(), "");

        await start.click();
        assert.equal(await list.getByText("workflow-5", { exact: true }).count(), 1);

        await id.fill("workflow-3");
        await start.click();
        assert.equal(await notice.textContent(), "That instance ID is already in use.");
        assert.equal(await list.getByText("workflow-3", { exact: true }).count(), 1);
    } finally {
        await browser.close();
    }
});

test("failure replay identifies in-flight compensation before the terminal event", async () => {
    const browser = await chromium.launch();
    try {
        const page = await browser.newPage();
        await page.goto(pathToFileURL(resolve(__dirname, "../web/index.html")).href);
        const title = page.locator("#active-wf-title");
        const slider = page.getByRole("slider", { name: "Replay through event" });
        const fault = page.getByRole("button", { name: "Trigger Activity Fault" });
        await fault.click();
        assert.match(await title.textContent(), /· Compensated$/);
        await slider.press("Home");
        await slider.press("ArrowRight");
        await slider.press("ArrowRight");
        assert.match(await title.textContent(), /· Running$/);
        await slider.press("ArrowRight");
        assert.match(await title.textContent(), /· Compensating$/);
        assert.ok(await fault.isDisabled());
        await slider.press("ArrowRight");
        assert.match(await title.textContent(), /· Compensating$/);
        await slider.press("End");
        assert.match(await title.textContent(), /· Compensated$/);
    } finally {
        await browser.close();
    }
});
