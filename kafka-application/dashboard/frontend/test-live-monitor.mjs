import assert from 'node:assert/strict';
import { chromium } from 'playwright-core';

const dashboard = process.env.DASHBOARD_TEST_URL;
const executablePath = process.env.BROWSER_EXECUTABLE;
assert(dashboard && executablePath, 'Set DASHBOARD_TEST_URL and BROWSER_EXECUTABLE');
const browser = await chromium.launch({ executablePath, headless: true });
try {
  for (const [width, height] of [[1366, 768], [1920, 1080]]) {
    const page = await browser.newPage({ viewport: { width, height } });
    const errors = [];
    page.on('pageerror', (error) => errors.push(String(error)));
    const route = '**/ws/monitor';
    let allowSocket = false;
    await page.routeWebSocket(route, (socket) => {
      if (allowSocket) socket.connectToServer();
      else socket.close();
    });
    await page.goto(new URL('/ui/#2', dashboard).href);
    const monitor = page.locator('.monitor-controls');
    await monitor.getByText('REST', { exact: false }).waitFor();
    await monitor.getByText('LIVE', { exact: true }).waitFor();
    await page.getByRole('button', { name: 'Demo Mode' }).click();
    await page.getByRole('heading', { name: 'Kafka Partition Live Monitor' }).waitFor();
    await page.getByRole('columnheader', { name: 'End Offset', exact: true }).waitFor();
    await page.getByRole('button', { name: 'Freeze' }).click();
    await monitor.getByText('FROZEN', { exact: true }).waitFor();
    const history = page.getByLabel('Lịch sử snapshot');
    const frozen = await history.inputValue();
    await page.waitForFunction((id) =>
      [...document.querySelector('[aria-label="Lịch sử snapshot"]').options].some((option) =>
        Number(option.value) > Number(id)), frozen);
    assert.equal(await history.inputValue(), frozen, 'New samples must leave the cursor on the frozen frame');
    allowSocket = true;
    await monitor.getByText('WebSocket', { exact: false }).waitFor();
    await monitor.getByRole('button', { name: 'Refresh' }).click();
    assert.equal(await history.inputValue(), frozen);
    await monitor.getByRole('button', { name: 'Resume' }).click();
    assert.equal(await history.inputValue(), '');
    await monitor.getByText('LIVE', { exact: true }).waitFor();
    await monitor.getByLabel('Đối chiếu Kafbat').check();
    assert.deepEqual(await page.locator('.monitor-panel table th').allTextContents(),
      ['Partition', 'Consumer ID', 'Host', 'Consumer Lag', 'Current Offset', 'End Offset']);
    if (width === 1366) {
      const endpoint = '**/api/v1/monitor';
      const captured = await page.request.get(new URL('/api/v1/monitor', dashboard).href);
      const payload = await captured.json();
      allowSocket = false;
      await page.route(endpoint, (route) => route.fulfill({ json: payload }));
      await monitor.getByRole('button', { name: 'Refresh' }).click();
      await monitor.getByText('STALE', { exact: true }).waitFor({ timeout: 15000 });
      await page.unroute(endpoint);
      await page.route(endpoint, (route) => route.abort());
      await monitor.getByText('DISCONNECTED', { exact: true }).waitFor();
      await page.unroute(endpoint);
      allowSocket = true;
      await monitor.getByText('LIVE', { exact: true }).waitFor();
    }
    for (const [hash, title] of [[2, 'Kafka Partition Live Monitor'], [3, 'Kafka Cluster'],
      [4, 'Kafka Log'], [5, 'Payment Service']]) {
      await page.evaluate((n) => { location.hash = String(n); }, hash);
      const heading = page.getByRole('heading', { name: new RegExp(title) }).first();
      await heading.waitFor();
      assert((await heading.boundingBox()).y < height / 2, `UC0${hash} monitor should appear near the top`);
      const measured = await page.evaluate(() => ({
        documentWidth: document.documentElement.scrollWidth,
        tables: [...document.querySelectorAll('main table')].length,
        panels: [...document.querySelectorAll('.monitor-panel .scroll')].map((el) =>
          [el.getBoundingClientRect().right, getComputedStyle(el).overflowX]),
      }));
      assert(measured.documentWidth <= width + 1, `UC0${hash} exceeds ${width}px`);
      assert(hash === 4 || measured.tables > 0, `UC0${hash} is missing its table`);
      for (const [right, overflow] of measured.panels) {
        assert(right <= width && overflow === 'auto');
      }
    }
    assert.deepEqual(errors, []);
    console.log(`${width}×${height}: REST, WebSocket, Freeze, Resume, Kafbat columns and table layout verified`);
    await page.close();
  }
} finally {
  await browser.close();
}
