// Run against Vite without a backend; all API reads use isolated fixtures.
// Start it with: npm --prefix apps/web run dev -- --port 5174 --strictPort
// NODE_PATH=<bundled node_modules> PLAYWRIGHT_CHANNEL=msedge node scripts/test-theme.mjs
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { mkdir } from 'node:fs/promises';
const { chromium } = createRequire(import.meta.url)('playwright');
const base = process.env.AUTORESEARCH_TEST_URL || 'http://127.0.0.1:5174';
const storageKey = 'autoresearch:theme';
const screenshots = '.test-data/theme';
const fixtures = {
  '/api/session': {},
  '/api/health': { status: 'ok' },
  '/api/research': { items: [
    { research_id: 'theme-example-running', title: '比较不同优化器的收敛行为', status: 'running', mode: 'demo', created_at: '2026-12-01T08:00:00Z', config_snapshot: { team: { n: 3 } } },
    { research_id: 'theme-example-completed', title: '分析小样本实验的稳定性', status: 'completed', mode: 'demo', created_at: '2026-11-30T08:00:00Z', config_snapshot: { team: { n: 2 } } },
  ] },
  '/api/settings/providers': { items: [] },
  '/api/research/theme-example-running/snapshot': {
    snapshot_seq: 2,
    project: { research_id: 'theme-example-running', title: '比较不同优化器的收敛行为', status: 'running', mode: 'demo', created_at: '2026-12-01T08:00:00Z', started_at: '2026-12-01T08:00:00Z', max_runtime_seconds: 3600 },
    topology: {
      nodes: [
        { id: 'boss', data: { role: 'boss', label: 'Boss Group', member_count: 3 } },
        { id: 'organizer', data: { role: 'organizer', label: 'Organizer' } },
        { id: 'line-01/exploration', data: { role: 'exploration', label: 'Exploration', line_id: 'line-01' } },
        { id: 'line-01/critic', data: { role: 'critic', label: 'Critic', line_id: 'line-01' } },
      ],
      edges: [
        { id: 'boss->exploration', source: 'boss', target: 'line-01/exploration', label: '研究任务' },
        { id: 'exploration->critic', source: 'line-01/exploration', target: 'line-01/critic', label: '交叉审查' },
      ],
    },
    lines: [{ line_id: 'line-01', title: '收敛行为', k: 3 }],
    agents: [], executions: [], runs: [], submissions: [], reports: [], arbitrations: [],
  },
  '/api/research/theme-example-running/control-status': { state: 'running', stopped: false },
  '/api/research/theme-example-running/timeline': { items: [
    { event_id: 'theme-event-1', seq: 1, type: 'research.started', occurred_at: '2026-12-01T08:00:00Z', payload: {} },
    { event_id: 'theme-event-2', seq: 2, type: 'line.phase_changed', line_id: 'line-01', occurred_at: '2026-12-01T08:00:05Z', payload: { phase: 'exploration' } },
  ] },
  '/api/research/theme-example-running/conversations': { items: [] },
};
const results = [];
const browser = await chromium.launch({ headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}) });
await mkdir(screenshots, { recursive: true });

async function withPage(options, run) {
  const { stored, blockedStorage, colorScheme = 'light', width = 1440 } = options;
  const context = await browser.newContext({
    viewport: { width, height: 1000 }, colorScheme,
    ...(stored !== undefined ? { storageState: { cookies: [], origins: [{ origin: new URL(base).origin, localStorage: [{ name: storageKey, value: stored }] }] } } : {}),
  });
  const errors = [];
  try {
    if (blockedStorage) await context.addInitScript(() => {
      Object.defineProperty(window, 'localStorage', { get() { throw new DOMException('Storage blocked for test', 'SecurityError'); } });
    });
    await context.route('**/api/**', async route => {
      const request = route.request();
      const path = new URL(request.url()).pathname;
      if (request.method() !== 'GET' || !(path in fixtures)) {
        errors.push(`Unexpected API request: ${request.method()} ${path}`);
        await route.fulfill({ status: 404, json: { detail: 'No fixture for this request' } });
        return;
      }
      await route.fulfill({ json: fixtures[path] });
    });
    const page = await context.newPage();
    page.on('pageerror', error => errors.push(error.message));
    page.setDefaultTimeout(10000);
    page.setDefaultNavigationTimeout(30000);
    await run(page);
    assert.deepEqual(errors, [], 'No browser exceptions or unexpected API requests');
  } finally { await context.close(); }
}

async function open(page, path = '/') {
  await page.goto(`${base}${path}`);
  await page.waitForLoadState('networkidle');
  await page.locator('.sheet h1').waitFor({ state: 'visible' });
}

async function assertTheme(page, theme) {
  await page.waitForFunction(value => document.documentElement.dataset.theme === value, theme);
  const toggles = page.locator('.theme-toggle:visible');
  assert.equal(await toggles.count(), 1, 'Exactly one visible theme toggle');
  const button = toggles.first();
  const action = theme === 'dark' ? '切换到浅色模式' : '切换到深色模式';
  assert.equal(await button.getAttribute('aria-label'), '深色模式');
  assert.equal(await button.getAttribute('title'), action);
  assert.equal(await button.getAttribute('aria-pressed'), String(theme === 'dark'));
  assert.equal(await button.evaluate(element => {
    const right = element.getBoundingClientRect().right;
    const header = element.closest('.topbar, .mobile-header');
    return !!header && [...header.querySelectorAll('button, a, .local-badge')].every(other => {
      const rect = other.getBoundingClientRect();
      return !rect.width || rect.right <= right + 1;
    });
  }), true, 'Theme toggle is the rightmost header control');
  return button;
}

async function assertFits(page) {
  const dimensions = await page.evaluate(() => ({ viewport: innerWidth, document: document.documentElement.scrollWidth, body: document.body.scrollWidth }));
  assert.ok(dimensions.document <= dimensions.viewport && dimensions.body <= dimensions.viewport, `No horizontal page overflow: ${JSON.stringify(dimensions)}`);
}

try {
  await withPage({}, async page => {
    await open(page);
    // Missing toggle, a reversed action, or failure to persist must break this flow.
    const lightToggle = await assertTheme(page, 'light');
    await assertFits(page);
    const lightBackground = await page.locator('html').evaluate(element => getComputedStyle(element).backgroundColor);
    await page.screenshot({ path: `${screenshots}/desktop-light.png`, fullPage: true });
    await lightToggle.click();
    await assertTheme(page, 'dark');
    assert.equal(await page.evaluate(key => localStorage.getItem(key), storageKey), 'dark');
    const darkBackground = await page.locator('html').evaluate(element => getComputedStyle(element).backgroundColor);
    assert.notEqual(darkBackground, lightBackground, 'Theme changes the visible page background');
    await page.screenshot({ path: `${screenshots}/desktop-dark.png`, fullPage: true });
    await page.reload();
    await page.waitForLoadState('networkidle');
    await assertTheme(page, 'dark');
    await page.locator('.sidebar').getByRole('link', { name: '模型与凭据', exact: true }).click();
    await page.getByRole('heading', { name: '模型与凭据', exact: true }).waitFor();
    await assertTheme(page, 'dark');
    await page.locator('.sidebar').getByRole('link', { name: '全部研究' }).click();
    await page.getByRole('heading', { name: '全部研究', exact: true }).waitFor();
    await (await assertTheme(page, 'dark')).click();
    await assertTheme(page, 'light');
    assert.equal(await page.evaluate(key => localStorage.getItem(key), storageKey), 'light');
    await page.reload();
    await page.waitForLoadState('networkidle');
    await assertTheme(page, 'light');
    results.push('desktop toggles both ways; persistence survives reload and navigation');
  });

  for (const scenario of [
    { name: 'system dark default', colorScheme: 'dark', expected: 'dark' },
    { name: 'stored light overrides system dark', colorScheme: 'dark', stored: 'light', expected: 'light' },
    { name: 'stored dark overrides system light', colorScheme: 'light', stored: 'dark', expected: 'dark' },
    { name: 'malformed stored theme falls back to system', colorScheme: 'dark', stored: 'invalid-theme', expected: 'dark' },
  ]) {
    await withPage(scenario, async page => {
      await open(page);
      await assertTheme(page, scenario.expected);
      results.push(scenario.name);
    });
  }

  await withPage({ colorScheme: 'dark', blockedStorage: true }, async page => {
    await open(page);
    await (await assertTheme(page, 'dark')).click();
    await (await assertTheme(page, 'light')).click();
    await assertTheme(page, 'dark');
    results.push('blocked localStorage falls back to system and still allows toggling');
  });

  for (const width of [390, 820, 1100, 1101]) {
    await withPage({ width }, async page => {
      await open(page);
      await assertTheme(page, 'light');
      assert.equal(await page.locator('.mobile-header .theme-toggle').isVisible(), width <= 1100);
      assert.equal(await page.locator('.topbar .theme-toggle').isVisible(), width > 1100);
      await assertFits(page);
      if (width === 390) await page.screenshot({ path: `${screenshots}/mobile-light.png`, fullPage: true });
      await (await assertTheme(page, 'light')).click();
      await assertTheme(page, 'dark');
      await assertFits(page);
      if (width === 390) await page.screenshot({ path: `${screenshots}/mobile-dark.png`, fullPage: true });
      results.push(`${width}px: one rightmost visible toggle and no overflow in both themes`);
    });
  }

  await withPage({}, async page => {
    await open(page, '/research/theme-example-running/history');
    await page.locator('.role-node').first().waitFor();
    await page.locator('.react-flow__edge-path').first().waitFor();
    assert.equal(await page.locator('.role-node').count(), 4, 'Graph has visible research nodes');
    assert.equal(await page.locator('.react-flow__edge-path').count(), 2, 'Graph has visible research edges');
    const colors = () => page.evaluate(() => {
      const css = (selector, property) => getComputedStyle(document.querySelector(selector))[property];
      return {
        node: css('.role-node', 'backgroundColor'),
        edge: css('.react-flow__edge-path', 'stroke'),
        control: css('.react-flow__controls-button', 'backgroundColor'),
        minimap: css('.react-flow__minimap', 'backgroundColor'),
        minimapNode: css('.react-flow__minimap-node', 'fill'),
        minimapMask: css('.react-flow__minimap-mask', 'fill'),
      };
    });
    const light = await colors();
    await page.screenshot({ path: `${screenshots}/graph-light.png`, fullPage: true });
    await (await assertTheme(page, 'light')).click();
    await assertTheme(page, 'dark');
    const dark = await colors();
    for (const key of Object.keys(light)) assert.notEqual(dark[key], light[key], `Graph ${key} follows theme change`);
    await page.screenshot({ path: `${screenshots}/graph-dark.png`, fullPage: true });
    results.push('research graph nodes, edges, controls, minimap and mask follow theme');
  });

  for (const scenario of [
    { colorScheme: 'dark', expected: 'dark' },
    { colorScheme: 'dark', stored: 'light', expected: 'light' },
  ]) {
    await withPage(scenario, async page => {
      // Block React startup so only the initial document theme can satisfy this.
      await page.route('**/src/main.tsx*', route => route.abort());
      await page.goto(base);
      await page.waitForLoadState('networkidle');
      assert.equal(await page.locator('#root').innerHTML(), '', 'React has not mounted');
      assert.equal(await page.locator('html').getAttribute('data-theme'), scenario.expected, 'Correct theme is set before React starts');
    });
  }
  results.push('initial document honors system and saved theme before React starts');
  console.log(JSON.stringify({ passed: true, checks: results, screenshots }, null, 2));
} finally { await browser.close(); }
