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

  // Keywords are completed while typing, but only where the grammar allows them.
  const type = async (query) => {
    await page.evaluate(() => {
      const yasqe = window.yasgui.getTab().getYasqe();
      yasqe.setValue("");
      yasqe.focus();
    });
    await page.keyboard.type(query, { delay: 20 });
    await page.waitForTimeout(300);
    return page.locator(".CodeMirror-hint").allTextContents();
  };
  const accept = async () => {
    await page.keyboard.press("Enter");
    return page.evaluate(() => window.yasgui.getTab().getYasqe().getValue());
  };
  assert.deepStrictEqual(await type("sel"), ["SELECT"]);
  assert.strictEqual(await accept(), "SELECT");
  assert.deepStrictEqual(await type("SELECT * { ?s ?p ?o . OP"), ["OPTIONAL"]);
  // `STR` is a keyword as well.
  assert.deepStrictEqual(await type("SELECT * { FILTER(strs"), ["STRSTARTS"]);
  assert.strictEqual(await accept(), "SELECT * { FILTER(STRSTARTS");
  assert.deepStrictEqual(await type("INS"), ["INSERT"]);
  // Closed strings and IRIs with `#` do not prevent completions.
  assert.deepStrictEqual(await type('SELECT * { ?s <http://a#b> "c" . OP'), ["OPTIONAL"]);
  assert.deepStrictEqual(await type("SELECT * { ?s a ?SEL"), []);
  for (const text of ["<STRS", "ex:STRS", '"STRS', '"a STRS', "# STRS", "?STRS"]) {
    assert.deepStrictEqual(await type(`SELECT * { FILTER(${text}`), [], text);
  }

  // Typing an IRI must not contact another server.
  await page.evaluate(() => {
    const yasqe = window.yasgui.getTab().getYasqe();
    yasqe.setValue("SELECT * { ?s a <http");
    yasqe.focus();
    yasqe.setCursor(0, 21);
    yasqe.autocomplete();
  });
  await page.waitForTimeout(500);

  assert.deepStrictEqual(foreign, []);
  assert.deepStrictEqual(errors, []);
  await browser.close();
  console.log(`ok: ${rows} rows`);
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
