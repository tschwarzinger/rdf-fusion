// Checks the extension in a browser: `node tests/browser.js http://127.0.0.1:7879 [screenshot]`.
// The server must have loaded `examples/data/spiderman.ttl` or other data with classes.
const assert = require("node:assert");
const { chromium } = require("playwright");

(async () => {
  const [base, screenshot] = process.argv.slice(2);
  const browser = await chromium.launch();
  const page = await browser.newPage({ deviceScaleFactor: 2 });
  const errors = [];
  const foreign = [];
  page.on("pageerror", (error) => errors.push(String(error)));
  page.on("console", (message) => message.type() === "error" && errors.push(message.text()));
  page.on("request", (request) => {
    const url = request.url();
    if (!url.startsWith(base) && !url.startsWith("data:")) foreign.push(url);
  });
  // Without the trailing slash, to test the redirect.
  await page.goto(`${base}/extensions/yasgui`);
  await page.waitForSelector(".yasqe .CodeMirror");

  const query = "SELECT ?class (COUNT(*) AS ?count) {\n  ?s a ?class\n} GROUP BY ?class";
  await page.evaluate((query) => {
    const tab = window.yasgui.getTab();
    tab.setQuery(query);
    return tab.query();
  }, query);
  await page.waitForSelector(".yasr table tbody tr");
  const rows = await page.locator(".yasr table tbody tr").count();
  assert(rows > 0);
  if (screenshot) await page.screenshot({ path: screenshot });

  // The completion must use the data and no external service.
  const completion = page.waitForResponse((response) =>
    response.url().includes("/complete/class"),
  );
  await page.evaluate(() => {
    const yasqe = window.yasgui.getTab().getYasqe();
    yasqe.setValue("SELECT * { ?s a <http");
    yasqe.focus();
    yasqe.setCursor(0, 21);
    yasqe.autocomplete();
  });
  const terms = await (await completion).json();
  assert(terms.length > 0);

  assert.deepStrictEqual(foreign, []);
  assert.deepStrictEqual(errors, []);
  await browser.close();
  console.log(`ok: ${rows} rows, ${terms.length} completions`);
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
