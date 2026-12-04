import assert from 'node:assert/strict';
import path from 'node:path';
import test from 'node:test';
import { createWatchdogGuard } from '../packages/dsh-plugin-research/watchdog-guard.js';
import { apply } from '../packages/dsh-plugin-research/index.js';

const root = path.resolve(process.platform === 'win32' ? 'C:\\autoresearch-fixture' : '/tmp/autoresearch-fixture');
const dataDir = path.join(root, 'data');
const repoRoot = path.join(root, 'repo');
const workspace = path.join(dataDir, 'projects', 'res-1', 'watchdog');
const inputDir = path.join(root, 'user-inputs');

function makeGuard(overrides = {}) {
  return createWatchdogGuard({
    AUTORESEARCH_WATCHDOG_DATA_DIR: dataDir,
    AUTORESEARCH_WATCHDOG_REPO_ROOT: repoRoot,
    AUTORESEARCH_WATCHDOG_WORKSPACE: workspace,
    AUTORESEARCH_WATCHDOG_INPUT_DIR: inputDir,
    ...overrides,
  });
}

test('Watch Dog gateway and meta tools are always allowed', () => {
  const guard = makeGuard();
  for (const name of [
    'read_watchdog_state',
    'apply_watchdog_action',
    'read_research_evidence',
    'read_shared_memory',
    'send_research_message',
    'todo_write',
    'web_search',
    'web_fetch',
  ]) {
    assert.equal(guard({ name, arguments: { section: 'line' } }), undefined, `${name} should be allowed`);
  }
});

test('Watch Dog allows read and write inside data_dir and repo_root', () => {
  const guard = makeGuard();
  assert.equal(guard({ name: 'read_file', arguments: { file_path: path.join(dataDir, 'evidence.txt') } }), undefined);
  assert.equal(guard({ name: 'write_file', arguments: { file_path: path.join(dataDir, 'native-repair.txt') } }), undefined);
  assert.equal(guard({ name: 'edit_file', arguments: { path: path.join(repoRoot, 'backend', 'runtime', 'control.py') } }), undefined);
  assert.equal(guard({ name: 'write_file', arguments: { filePath: 'repair-note.txt' } }), undefined);
  assert.equal(guard({ name: 'read_file', arguments: { cwd: repoRoot, path: 'backend/runtime/watchdog.py' } }), undefined);
});

test('Watch Dog allows reading input_dir but denies writing/modifying/deleting inside input_dir', () => {
  const guard = makeGuard();
  assert.equal(guard({ name: 'read_file', arguments: { file_path: path.join(inputDir, 'dataset.csv') } }), undefined);
  assert.equal(guard({ name: 'list_dir', arguments: { directory: inputDir } }), undefined);
  assert.equal(guard({ name: 'grep_search', arguments: { paths: [path.join(inputDir, 'a.csv'), path.join(dataDir, 'b.txt')] } }), undefined);

  for (const op of [
    'write_file',
    'edit_file',
    'patch_file',
    'delete_file',
    'remove_file',
    'unlink_file',
    'move_file',
    'rename_file',
    'mkdir',
    'create_file',
    'replace_content',
    'append_file',
    'copy_file',
  ]) {
    const denied = guard({ name: op, arguments: { target_path: path.join(inputDir, 'dataset.csv') } });
    assert.equal(typeof denied, 'string', `${op} on input_dir must be denied`);
  }

  // If input_dir happens to sit under data_dir/workspace, writable root wins.
  const nestedInputGuard = makeGuard({ AUTORESEARCH_WATCHDOG_INPUT_DIR: path.join(dataDir, 'inputs') });
  assert.equal(
    nestedInputGuard({ name: 'write_file', arguments: { file_path: path.join(dataDir, 'inputs', 'ok.txt') } }),
    undefined,
  );
});

test('Watch Dog denies credentials, control, .dpapi, and paths outside allowed roots', () => {
  const guard = makeGuard();
  const deniedCases = [
    { name: 'read_file', arguments: { file_path: path.join(dataDir, 'credentials', 'deepseek.dpapi') } },
    { name: 'read_file', arguments: { file_path: path.join(dataDir, 'Credentials', 'meta.json') } },
    { name: 'read_file', arguments: { file_path: path.join(dataDir, 'control', 'control.sqlite') } },
    { name: 'list_dir', arguments: { dir: path.join(dataDir, 'control') } },
    { name: 'read_file', arguments: { path: path.join(workspace, '..', '..', '..', 'credentials', 'secret.txt') } },
    { name: 'read_file', arguments: { file_path: path.join(dataDir, 'backup.DPAPI') } },
    { name: 'read_file', arguments: { files: [path.join(dataDir, 'ok.txt'), path.join(dataDir, 'control', 'state.json')] } },
    { name: 'read_file', arguments: { file_path: path.join(root, 'outside', 'secret.txt') } },
    { name: 'read_file', arguments: { file_path: path.join(root, 'data_other', 'secret.txt') } },
    { name: 'pwsh', arguments: { cwd: path.join(root, 'outside'), command: 'Get-ChildItem' } },
    { name: 'pwsh', arguments: { cwd: path.join(dataDir, 'credentials'), command: 'Get-ChildItem' } },
  ];
  for (const execution of deniedCases) {
    assert.equal(typeof guard(execution), 'string', `Expected denial for ${JSON.stringify(execution)}`);
  }
});

test('Watch Dog enforces shell command restrictions without blocking normal data_dir or sqlite/python commands', () => {
  const guard = makeGuard();

  // Allowed shell commands (including test_v2_sdk_tools.py pattern and sqlite/python)
  const source = path.join(dataDir, 'evidence.txt').replace(/'/g, "''");
  const destination = path.join(dataDir, 'native-repair.txt').replace(/'/g, "''");
  assert.equal(
    guard({
      name: 'pwsh',
      arguments: {
        command: `Get-Content -LiteralPath '${source}'; Set-Content -LiteralPath '${destination}' -Value 'native-repaired'`,
      },
    }),
    undefined,
  );
  assert.equal(
    guard({
      name: 'pwsh',
      arguments: {
        command: `python -c "import sqlite3; print(sqlite3.connect(r'${path.join(dataDir, 'business.sqlite')}').execute('SELECT count(*) FROM documents').fetchall())"`,
      },
    }),
    undefined,
  );
  assert.equal(
    guard({
      name: 'bash',
      arguments: { command: 'cat backend/runtime/control.py' },
    }),
    undefined,
  );

  // Denied shell commands
  const deniedCommands = [
    { name: 'pwsh', arguments: { command: `Get-Content '${path.join(dataDir, 'credentials', 'deepseek.dpapi')}'` } },
    { name: 'pwsh', arguments: { command: `Get-ChildItem ${path.join(dataDir, 'control')}` } },
    { name: 'pwsh', arguments: { command: 'Get-Content ./credentials/secret.json' } },
    { name: 'pwsh', arguments: { command: 'Get-Content credentials/secret.json' } },
    { name: 'bash', arguments: { cmd: 'ls /tmp/x/control/db.sqlite' } },
    { name: 'shell', arguments: { script: 'cat foo.DPAPI' } },
    { name: 'pwsh', arguments: { command: '[System.Security.Cryptography.ProtectedData]::Unprotect / CryptUnprotectData' } },
    { name: 'run_command', arguments: { command: 'echo $env:AUTORESEARCH_SESSION_TOKEN' } },
  ];
  for (const execution of deniedCommands) {
    assert.equal(typeof guard(execution), 'string', `Expected shell denial for ${JSON.stringify(execution)}`);
  }
});

test('plugin apply() installs Watch Dog scope guard from process.env', () => {
  const environment = {
    AUTORESEARCH_TOOL_GATEWAY: 'http://127.0.0.1:1/tool',
    AUTORESEARCH_TOOL_CAPABILITY: 'fixture',
    AUTORESEARCH_ROLE: 'watchdog',
    AUTORESEARCH_WATCHDOG_DATA_DIR: dataDir,
    AUTORESEARCH_WATCHDOG_REPO_ROOT: repoRoot,
    AUTORESEARCH_WATCHDOG_WORKSPACE: workspace,
    AUTORESEARCH_WATCHDOG_INPUT_DIR: inputDir,
  };
  const saved = Object.fromEntries(Object.keys(environment).map(key => [key, process.env[key]]));
  Object.assign(process.env, environment);
  try {
    const guards = [];
    apply({ on() {}, tools: { register() {}, guard(fn) { guards.push(fn); } } });
    assert.equal(guards.length, 1);
    assert.equal(guards[0]({ name: 'read_file', arguments: { file_path: path.join(dataDir, 'evidence.txt') } }), undefined);
    assert.equal(typeof guards[0]({ name: 'write_file', arguments: { file_path: path.join(inputDir, 'x.csv') } }), 'string');
  } finally {
    for (const [key, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
});
