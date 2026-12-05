import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';
import ts from '../apps/web/node_modules/typescript/lib/typescript.js';
import React from '../apps/web/node_modules/react/index.js';
import { renderToStaticMarkup } from '../apps/web/node_modules/react-dom/server.node.js';

const absolute = path => pathToFileURL(fileURLToPath(new URL(path, import.meta.url))).href;

function transpileTsx(relativePath, rewrites = {}) {
  const source = readFileSync(new URL(relativePath, import.meta.url), 'utf8');
  let compiled = ts.transpileModule(source, {
    compilerOptions: {
      jsx: ts.JsxEmit.ReactJSX,
      module: ts.ModuleKind.ESNext,
      target: ts.ScriptTarget.ES2022,
    },
  }).outputText;
  compiled = compiled.replace(
    /from ['"]react\/jsx-runtime['"]/g,
    `from '${absolute('../apps/web/node_modules/react/jsx-runtime.js')}'`,
  );
  compiled = compiled.replace(
    /from ['"]react['"]/g,
    `from '${absolute('../apps/web/node_modules/react/index.js')}'`,
  );
  for (const [pattern, replacement] of Object.entries(rewrites)) {
    compiled = compiled.replaceAll(pattern, replacement);
  }
  return import(`data:text/javascript;base64,${Buffer.from(compiled).toString('base64')}`);
}

const stubIconModule = names =>
  `data:text/javascript;base64,${Buffer.from(
    names
      .map(name =>
        name === 'default'
          ? 'export default function StubDefault() { return null; }'
          : `export function ${name}() { return null; }`,
      )
      .join('\n'),
  ).toString('base64')}`;

const stubReactRouterModule = `data:text/javascript;base64,${Buffer.from(`
  import React from '${absolute('../apps/web/node_modules/react/index.js')}';
  export function Link({ children, to }) { return React.createElement('a', { href: to }, children); }
  export function NavLink({ children }) { return children || null; }
  export function Route() { return null; }
  export function Routes() { return null; }
  export function useLocation() { return { pathname: '/' }; }
  export function useNavigate() { return () => {}; }
  export function useParams() { return { id: 'r1' }; }
`).toString('base64')}`;

test('1. Workspace removes top-level 1s setTick, memoizes projectHistory, and isolates LiveDuration + memo components', async () => {
  const workspaceSource = readFileSync(new URL('../apps/web/src/Workspace.tsx', import.meta.url), 'utf8');
  assert.ok(!workspaceSource.includes('setTick'), 'Workspace.tsx must not maintain top-level setTick state');
  assert.match(workspaceSource, /useMemo\(\s*\(\)\s*=>\s*\(history\s*\?\s*projectHistory\(/);
  assert.ok(workspaceSource.includes('<LiveDuration'), 'Workspace.tsx must delegate ticking to <LiveDuration>');

  const headerMod = await transpileTsx('../apps/web/src/components/WorkspaceHeader.tsx', {
    "from 'lucide-react'": `from '${stubIconModule(['ArrowDownToLine', 'ArrowLeft', 'Pause', 'Play', 'Square'])}'`,
    "from 'react-router-dom'": `from '${stubReactRouterModule}'`,
    "from '../api'": `from '${absolute('../apps/web/src/api.ts')}'`,
    "from '../App'": `from '${stubIconModule(['Status'])}'`,
  });
  const liveHtml = renderToStaticMarkup(
    React.createElement(headerMod.LiveDuration, {
      startedAt: '2026-12-01T00:00:00Z',
      deadlineAt: '2026-12-01T01:00:00Z',
      endAt: '2026-12-01T00:05:10Z',
    }),
  );
  assert.ok(liveHtml.includes('00:05:10'), `Expected elapsed 00:05:10, got ${liveHtml}`);
  assert.ok(liveHtml.includes('00:54:50'), `Expected remaining 00:54:50, got ${liveHtml}`);

  const markdownMod = await transpileTsx('../apps/web/src/components/Markdown.tsx', {
    "from 'react-markdown'": `from '${absolute('../apps/web/node_modules/react-markdown/index.js')}'`,
    "from 'remark-gfm'": `from '${absolute('../apps/web/node_modules/remark-gfm/index.js')}'`,
    "from 'remark-math'": `from '${absolute('../apps/web/node_modules/remark-math/index.js')}'`,
    "from 'rehype-katex'": `from '${absolute('../apps/web/node_modules/rehype-katex/index.js')}'`,
  });
  assert.equal(markdownMod.Markdown.$$typeof, Symbol.for('react.memo'), 'Markdown must be wrapped in React.memo');
  const mdHtml = renderToStaticMarkup(React.createElement(markdownMod.Markdown, { content: 'Hello **world**' }));
  assert.ok(mdHtml.includes('<strong>world</strong>'));

  const chatItemStub = stubIconModule(['default']);
  const chatItemMod = await transpileTsx('../apps/web/src/components/ChatMessageItem.tsx', {
    "from 'lucide-react'": `from '${stubIconModule(['ArrowUpRight'])}'`,
    "from '../arbitrations'": `from '${absolute('../apps/web/src/arbitrations.ts')}'`,
    "from '../votes'": `from '${absolute('../apps/web/src/votes.ts')}'`,
    "from './DiscussionVote'": `from '${chatItemStub}'`,
    "from './Markdown'": `from '${stubIconModule(['Markdown'])}'`,
    "from './ToolCall'": `from '${chatItemStub}'`,
  });
  assert.equal(
    chatItemMod.default.$$typeof,
    Symbol.for('react.memo'),
    'ChatMessageItem must be wrapped in React.memo',
  );
});

test('2. api.ts ensureSession refreshes CSRF/session on 401 and Workspace separates delta vs structural SSE invalidation + bounded backoff', async () => {
  const { api, ensureSession } = await import(`../apps/web/src/api.ts?v=${Date.now()}`);
  const originalFetch = globalThis.fetch;
  const calls = [];
  let sessionCount = 0;
  try {
    globalThis.fetch = async (url, init = {}) => {
      calls.push({ url: String(url), headers: new Headers(init.headers) });
      if (url === '/api/session') {
        sessionCount += 1;
        return new Response(JSON.stringify({ csrf_token: `tok-${sessionCount}` }), { status: 200 });
      }
      if (url === '/api/protected') {
        const token = new Headers(init.headers).get('X-CSRF-Token');
        if (token === 'tok-1') {
          return new Response(JSON.stringify({ code: 'local_session_required' }), { status: 401 });
        }
        return new Response(JSON.stringify({ ok: true, token }), { status: 200 });
      }
      return new Response('{}', { status: 404 });
    };

    assert.equal(await ensureSession(true), true);
    const result = await api('/api/protected');
    assert.equal(result.ok, true);
    assert.equal(result.token, 'tok-2');
    assert.equal(sessionCount, 2, '401 must re-bootstrap session token via ensureSession(true)');
    assert.equal(await ensureSession(true), true);
    assert.equal(sessionCount, 3, 'explicit ensureSession(true) refreshes even when cached');
  } finally {
    globalThis.fetch = originalFetch;
  }

  const workspaceSource = readFileSync(new URL('../apps/web/src/Workspace.tsx', import.meta.url), 'utf8');
  assert.ok(workspaceSource.includes('STREAM_INVALIDATE_DELAY_MS = 350'));
  assert.ok(workspaceSource.includes('ensureSession(true)'));
  assert.ok(workspaceSource.includes('isDeltaStreamEvent(kind)'));
  for (const key of ['snapshot', 'timeline', 'arbitrations', 'tool-calls', 'memory', 'reports']) {
    assert.ok(workspaceSource.includes(`'${key}'`), `Structural query keys must include ${key}`);
  }
  const mod = await transpileTsx('../apps/web/src/Workspace.tsx', {
    "from 'react-router-dom'": `from '${stubReactRouterModule}'`,
    "from '@tanstack/react-query'": `from '${stubIconModule(['useQuery', 'useQueryClient'])}'`,
    "from 'lucide-react'": `from '${stubIconModule(['ArrowDownToLine', 'ArrowUpRight', 'Clock3', 'FileText', 'History', 'LayoutGrid', 'MessageSquare', 'Pause', 'Play', 'Workflow'])}'`,
    "from './api'": `from '${absolute('../apps/web/src/api.ts')}'`,
    "from './App'": `from '${stubIconModule(['Empty', 'ErrorNotice'])}'`,
    "from './arbitrations'": `from '${absolute('../apps/web/src/arbitrations.ts')}'`,
    "from './components/Chat'": `from '${stubIconModule(['default'])}'`,
    "from './components/ResearchGraph'": `from '${stubIconModule(['default'])}'`,
    "from './components/WorkspaceEvidence'": `from '${stubIconModule(['Evidence', 'Memory', 'Reports', 'eventLabel'])}'`,
    "from './components/WorkspaceHeader'": `from '${stubIconModule(['default', 'LiveDuration'])}'`,
    "from './components/WorkspacePanels'": `from '${stubIconModule(['default'])}'`,
    "from './history'": `from '${absolute('../apps/web/src/history.ts')}'`,
    "from './timeline'": `from '${stubIconModule(['timelineQueryOptions'])}'`,
  });
  assert.equal(mod.isDeltaStreamEvent('message.delta'), true);
  assert.equal(mod.isDeltaStreamEvent('message.completed'), false);
  assert.equal(mod.isDeltaStreamEvent('arbitration.decided'), false);
  assert.deepEqual(
    [0, 1, 2, 3, 4, 5, 8].map(n => mod.sseReconnectDelayMs(n)),
    [1000, 2000, 4000, 8000, 16000, 30000, 30000],
  );
});

test('3. Home.tsx prunes terminating entries once control or project status is terminal', async () => {
  const homeMod = await transpileTsx('../apps/web/src/Home.tsx', {
    "from 'react-router-dom'": `from '${stubReactRouterModule}'`,
    "from '@tanstack/react-query'": `from '${stubIconModule(['useQuery', 'useQueryClient'])}'`,
    "from 'lucide-react'": `from '${stubIconModule(['ArrowRight', 'ArrowUpRight', 'Check', 'Clock3', 'Network', 'Plus', 'Search', 'Square', 'KeyRound', 'Trash2', 'Undo2'])}'`,
    "from './api'": `from '${absolute('../apps/web/src/api.ts')}'`,
    "from './App'": `from '${stubIconModule(['Empty', 'ErrorNotice', 'Status'])}'`,
  });

  const activeStops = {
    a: { state: 'terminating' },
    b: { state: 'stopped_pending_sync' },
    c: { unconfirmed: true },
  };
  const same = homeMod.pruneTerminalStops(activeStops, [
    { research_id: 'a', status: 'running' },
    { research_id: 'b', status: 'terminating' },
    { research_id: 'c', status: 'running' },
  ]);
  assert.equal(same, activeStops, 'Should keep same object reference when no entries are terminal');

  const prunedByControl = homeMod.pruneTerminalStops(
    {
      a: { state: 'terminated' },
      b: { state: 'completed' },
      c: { state: 'quarantined' },
      d: { state: 'terminating' },
    },
    [{ research_id: 'd', status: 'running' }],
  );
  assert.deepEqual(Object.keys(prunedByControl), ['d']);

  const prunedByProject = homeMod.pruneTerminalStops(
    {
      a: { state: 'terminating' },
      b: { unconfirmed: true },
      c: { state: 'stopped_pending_sync' },
      d: { state: 'terminating' },
    },
    [
      { research_id: 'a', status: 'terminated' },
      { research_id: 'b', status: 'completed' },
      { research_id: 'c', status: 'quarantined' },
      { research_id: 'd', status: 'running' },
    ],
  );
  assert.deepEqual(Object.keys(prunedByProject), ['d']);
});

test('4. App.tsx renders degraded warning state instead of green connected when health.status !== ok', async () => {
  let healthState = { isError: false, data: { status: 'ok' } };
  const reactQueryStub = `data:text/javascript;base64,${Buffer.from(`
    export function useQuery({ queryKey }) {
      if (queryKey[0] === 'health') return globalThis.__TEST_HEALTH__;
      return { data: { items: [] }, isError: false };
    }
  `).toString('base64')}`;

  const appMod = await transpileTsx('../apps/web/src/App.tsx', {
    "from 'react-router-dom'": `from '${stubReactRouterModule}'`,
    "from '@tanstack/react-query'": `from '${reactQueryStub}'`,
    "from 'lucide-react'": `from '${stubIconModule(['Activity', 'ArrowUpRight', 'ChevronRight', 'Cpu', 'FlaskConical', 'FolderOpen', 'Menu', 'Moon', 'Network', 'Plus', 'Settings2', 'Sun', 'X'])}'`,
    "from './api'": `from '${absolute('../apps/web/src/api.ts')}'`,
    "from './Home'": `from '${stubIconModule(['default'])}'`,
    "from './Settings'": `from '${stubIconModule(['default'])}'`,
    "from './Workspace'": `from '${stubIconModule(['default'])}'`,
    "from './NewResearch'": `from '${stubIconModule(['default'])}'`,
  });

  const prevDoc = globalThis.document;
  globalThis.document = { documentElement: { dataset: { theme: 'light' }, style: {} }, querySelector: () => null };
  try {
    globalThis.__TEST_HEALTH__ = { isError: false, data: { status: 'ok' } };
    const okHtml = renderToStaticMarkup(React.createElement(appMod.default));
    assert.ok(okHtml.includes('已连接 · 仅本机访问'));
    assert.ok(!okHtml.includes('is-degraded'));

    globalThis.__TEST_HEALTH__ = {
      isError: false,
      data: { status: 'degraded', worker: { available: false }, control: { available: true } },
    };
    const degradedHtml = renderToStaticMarkup(React.createElement(appMod.default));
    assert.ok(degradedHtml.includes('服务降级'));
    assert.ok(degradedHtml.includes('Worker'));
    assert.ok(degradedHtml.includes('is-degraded'));
    assert.ok(degradedHtml.includes('connection-dot degraded'));
    assert.ok(!degradedHtml.includes('已连接'));

    globalThis.__TEST_HEALTH__ = { isError: true, data: undefined };
    const errorHtml = renderToStaticMarkup(React.createElement(appMod.default));
    assert.ok(errorHtml.includes('连接不可用'));
    assert.ok(errorHtml.includes('is-error'));
    assert.ok(errorHtml.includes('connection-dot error'));
  } finally {
    globalThis.document = prevDoc;
    delete globalThis.__TEST_HEALTH__;
  }
});

test('5. NewResearch.tsx TeamFields rounds minutes * 60 to clean integers', async () => {
  const newResearchMod = await transpileTsx('../apps/web/src/NewResearch.tsx', {
    "from 'react-router-dom'": `from '${stubReactRouterModule}'`,
    "from '@tanstack/react-query'": `from '${stubIconModule(['useQuery', 'useQueryClient'])}'`,
    "from 'lucide-react'": `from '${stubIconModule(['ArrowRight', 'ArrowUpRight', 'ChevronDown', 'Clock3', 'Loader2', 'Network'])}'`,
    "from './api'": `from '${absolute('../apps/web/src/api.ts')}'`,
    "from './App'": `from '${stubIconModule(['ErrorNotice'])}'`,
  });

  let updated = null;
  const element = newResearchMod.TeamFields({
    value: { ...newResearchMod.defaults },
    onChange: next => {
      updated = next;
    },
  });
  function findRuntimeInput(node) {
    if (!node || typeof node !== 'object') return null;
    if (Array.isArray(node)) {
      for (const child of node) {
        const hit = findRuntimeInput(child);
        if (hit) return hit;
      }
      return null;
    }
    if (node.type === 'input' && node.props?.id === 'runtime') return node;
    return findRuntimeInput(node.props?.children);
  }
  const runtimeInput = findRuntimeInput(element);
  assert.ok(runtimeInput, 'Must render #runtime input');
  for (const [minutes, expectedSeconds] of [
    ['1.1', 66],
    ['2.3', 138],
    ['0.1', 6],
    ['60', 3600],
  ]) {
    runtimeInput.props.onChange({ target: { value: minutes } });
    assert.equal(updated.max_runtime_seconds, expectedSeconds);
    assert.equal(Number.isInteger(updated.max_runtime_seconds), true);
  }
});

test('6. ResearchGraph.tsx storage helpers safely handle corrupt JSON, non-objects, and blocked storage', async () => {
  const xyflowStub = stubIconModule([
    'Background',
    'Controls',
    'Handle',
    'MarkerType',
    'MiniMap',
    'Position',
    'ReactFlow',
    'applyNodeChanges',
  ]);
  const graphMod = await transpileTsx('../apps/web/src/components/ResearchGraph.tsx', {
    "from '@xyflow/react'": `from '${xyflowStub}'`,
    "from 'elkjs/lib/elk.bundled.js'": `from '${stubIconModule(['default'])}'`,
    "from 'zustand'": `from 'data:text/javascript;base64,${Buffer.from('export function create(fn){ return () => fn(() => {}); }').toString('base64')}'`,
    "from 'lucide-react'": `from '${stubIconModule(['ChevronDown', 'ChevronRight', 'Expand', 'Eye', 'FileText', 'FlaskConical', 'GitBranch', 'ListChecks', 'MessageSquare', 'Network', 'Play', 'Scale', 'Users'])}'`,
    "from '../api'": `from '${absolute('../apps/web/src/api.ts')}'`,
    "from '../arbitrations'": `from '${absolute('../apps/web/src/arbitrations.ts')}'`,
  });

  const prevStorage = globalThis.localStorage;
  try {
    const store = new Map([
      ['corrupt', '{bad-json'],
      ['null-val', 'null'],
      ['array-val', '[1,2]'],
      ['valid', '{"boss":{"x":10,"y":20}}'],
    ]);
    let removed = [];
    globalThis.localStorage = {
      getItem: k => store.get(k) ?? null,
      setItem: (k, v) => store.set(k, v),
      removeItem: k => {
        removed.push(k);
        store.delete(k);
      },
    };
    assert.deepEqual(graphMod.readStorageRecord('corrupt'), {});
    assert.deepEqual(removed, ['corrupt']);
    assert.deepEqual(graphMod.readStorageRecord('null-val'), {});
    assert.deepEqual(graphMod.readStorageRecord('array-val'), {});
    assert.deepEqual(graphMod.readStorageRecord('valid'), { boss: { x: 10, y: 20 } });
    graphMod.writeStorageRecord('written', { a: 1 });
    assert.deepEqual(graphMod.readStorageRecord('written'), { a: 1 });

    // Restricted / throwing storage
    globalThis.localStorage = {
      getItem: () => { throw new Error('SecurityError'); },
      setItem: () => { throw new Error('QuotaExceededError'); },
      removeItem: () => { throw new Error('SecurityError'); },
    };
    assert.deepEqual(graphMod.readStorageRecord('anything'), {});
    assert.doesNotThrow(() => graphMod.writeStorageRecord('anything', { x: 1 }));
  } finally {
    globalThis.localStorage = prevStorage;
  }
});
