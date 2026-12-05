import assert from 'node:assert/strict';
import test from 'node:test';
import http from 'node:http';
import { once } from 'node:events';
import { apply, inject } from '../packages/dsh-plugin-research/index.js';

const args = { code: 'result = 42', evidence_ids: ['evidence-1'] };
const finalResult = { id: 'light-1', status: 'completed', result: 42, artifact_ids: ['artifact-1'] };
const job = (state, extra = {}) => ({
  state, execution_id: 'light-1', ready_to_spawn: state === 'prepared',
  owns_launch: !['preparing', 'prepared'].includes(state), stop_requested: false, result_ready: false,
  deadline_at: Date.now() / 1000 + 120, ...extra,
});
const spawn = { argv: ['python', 'bootstrap.py', 'context.json'], cwd: process.cwd(), env: { SYSTEMROOT: 'C:\Windows', ALLOWED: 'yes' } };
const finished = () => job('completed', { result_ready: true, result: finalResult });

function deferred() {
  let resolve, reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

async function gateway(t, respond) {
  const requests = [];
  const server = http.createServer(async (req, res) => {
    let data = '';
    for await (const chunk of req) data += chunk;
    const body = JSON.parse(data);
    requests.push(body);
    try {
      const reply = await respond(body, requests, req);
      if (reply?.drop) { req.socket.destroy(); return; }
      res.writeHead(reply?.httpStatus || 200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(reply?.value || reply));
    } catch (error) {
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ message: error.message }));
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => { server.closeAllConnections(); server.close(resolve); }));
  return { endpoint: `http://127.0.0.1:${server.address().port}/tool`, requests };
}

function tool(t, endpoint, subprocess) {
  const environment = {
    AUTORESEARCH_TOOL_GATEWAY: endpoint, AUTORESEARCH_TOOL_CAPABILITY: 'fixture-secret',
    AUTORESEARCH_ROLE: 'implementation', INHERITED_UNRELATED: 'must-not-leak',
  };
  const saved = Object.fromEntries(Object.keys(environment).map(key => [key, process.env[key]]));
  saved.NODE_USE_ENV_PROXY = process.env.NODE_USE_ENV_PROXY;
  delete process.env.NODE_USE_ENV_PROXY;
  Object.assign(process.env, environment);
  t.after(() => {
    for (const [key, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  });
  const definitions = [], guards = [];
  apply({ subprocess, on() {}, tools: { register(value) { definitions.push(value); }, guard(value) { guards.push(value); } } });
  return { definition: definitions.find(value => value.name === 'run_light_cpu'), guards };
}

function provider(t, { empty = true, completeOnTerminate = true } = {}) {
  const done = deferred(), spawned = [], events = [];
  const handle = {
    stdin: undefined, stdout: undefined, stderr: undefined, control: undefined, collected: {}, done: done.promise,
    terminate() { events.push('terminate'); if (completeOnTerminate) done.resolve({ exitCode: null, signal: 'SIGTERM' }); },
    async waitForExit(signal) {
      assert.ok(signal, 'range observation needs its own bound');
      assert.equal(signal.aborted, false, 'cleanup must not reuse an aborted execution signal');
      events.push('waitForExit');
      return empty;
    },
  };
  return { spawned, events, done, subprocess: { spawn(spec) { spawned.push(spec); return handle; } } };
}

test('native light execution preserves the result and replays lost acknowledgements without a second spawn', async t => {
  const native = provider(t);
  let prepareCount = 0, claimCount = 0, completeCount = 0, committed = false;
  const service = await gateway(t, body => {
    if (!body.operation) return job('prepared'); // The old long-fetch path returns the wrong contract.
    if (body.operation === 'prepare') return ++prepareCount === 1 ? { drop: true } : job('prepared');
    if (body.operation === 'claim') return ++claimCount === 1 ? { drop: true } : job('claimed', { spawn });
    if (body.operation === 'status') {
      if (committed) return finished();
      native.done.resolve({ exitCode: 0, signal: null });
      return job('running');
    }
    if (body.operation === 'complete') {
      native.events.push('complete'); committed = true;
      return ++completeCount === 1 ? { drop: true } : job('finalizing');
    }
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition, guards } = tool(t, service.endpoint, native.subprocess);
  const result = await definition.execute(args, { callId: 'call-1', signal: new AbortController().signal });
  assert.deepEqual(result, finalResult);
  assert.equal(native.spawned.length, 1);
  assert.deepEqual(native.events.slice(0, 3), ['terminate', 'waitForExit', 'complete']);
  const [spec] = native.spawned;
  assert.deepEqual(spec.argv, spawn.argv);
  assert.equal(spec.cwd, spawn.cwd);
  assert.equal(spec.env.ALLOWED, 'yes');
  for (const key of ['AUTORESEARCH_TOOL_CAPABILITY', 'AUTORESEARCH_TOOL_GATEWAY', 'INHERITED_UNRELATED', 'NODE_USE_ENV_PROXY']) {
    assert.equal(Object.hasOwn(spec.env, key), true);
    assert.equal(spec.env[key], undefined);
  }
  assert.equal(spec.stdio.stdin, 'ignore');
  assert.ok(spec.stdio.stdout.maxBytes > 0 && spec.stdio.stdout.maxBytes <= 65536);
  assert.ok(spec.stdio.stderr.maxBytes > 0 && spec.stdio.stderr.maxBytes <= 65536);
  assert.ok(spec.graceMs > 0);
  assert.ok(inject.includes('subprocess'));
  assert.ok(guards[0]({ name: 'bash' }));
  assert.ok(guards[0]({ name: 'job_output' }));
  assert.equal(definition.parameters.properties.operation, undefined, 'internal protocol must not enter model arguments');
  assert.equal(new Set(service.requests.map(row => row.launch_token)).size, 1);
  assert.match(service.requests[0].launch_token, /^[0-9a-f-]{36}$/);
  for (const request of service.requests) {
    assert.equal(request.call_id, 'call-1');
    assert.deepEqual(request.arguments, args);
  }
  for (const operation of ['prepare', 'claim', 'complete']) {
    const requests = service.requests.filter(row => row.operation === operation);
    assert.deepEqual(requests[0], requests[1], `${operation} replay identity and body`);
  }
  const completion = service.requests.find(row => row.operation === 'complete');
  assert.equal(completion.exit_code, 0);
  assert.equal(completion.process_tree_exited, true);
  assert.equal(completion.outcome, undefined);
});

test('abort after spawn terminates and confirms the range before independently publishing cancellation', async t => {
  const native = provider(t), controller = new AbortController();
  const service = await gateway(t, body => {
    if (body.operation === 'prepare') return job('prepared');
    if (body.operation === 'claim') return job('claimed', { spawn });
    if (body.operation === 'status') { controller.abort(new Error('owner cancelled')); return job('running'); }
    if (body.operation === 'cancel') return job('stopping', { stop_requested: true });
    if (body.operation === 'complete') { native.events.push('complete'); return job('cancelled', { result_ready: true, result: { ...finalResult, status: 'cancelled' } }); }
    return { httpStatus: 400, value: { message: 'protocol required' } };
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  await assert.rejects(definition.execute(args, { callId: 'call-cancel', signal: controller.signal }), /owner cancelled/);
  assert.equal(native.spawned.length, 1);
  assert.deepEqual(native.events.slice(0, 3), ['terminate', 'waitForExit', 'complete']);
  const complete = service.requests.find(row => row.operation === 'complete');
  assert.equal(complete.process_tree_exited, true);
  assert.equal(complete.cancelled, true);
  assert.equal(complete.exit_code, null);
});

test('uncertain range cleanup never reports successful completion or releases the claim', async t => {
  const native = provider(t, { empty: false });
  const service = await gateway(t, body => {
    if (body.operation === 'prepare') return job('prepared');
    if (body.operation === 'claim') return job('claimed', { spawn });
    if (body.operation === 'status') { native.done.resolve({ exitCode: 0, signal: null }); return job('running'); }
    if (body.operation === 'cancel') return job('stopping', { stop_requested: true });
    if (body.operation === 'complete') return job('stopping', { stop_requested: true });
    return { httpStatus: 400, value: { message: 'protocol required' } };
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  await assert.rejects(definition.execute(args, { callId: 'call-unconfirmed', signal: new AbortController().signal }), /exit.*unconfirmed|unconfirmed.*exit/i);
  assert.equal(native.spawned.length, 1);
  assert.ok(service.requests.some(row => row.operation === 'cancel'));
  assert.ok(service.requests.filter(row => row.operation === 'complete').every(row => row.process_tree_exited === false));
});

test('a revoked status capability stops the native process without retrying or respawning', async t => {
  const native = provider(t);
  const service = await gateway(t, body => {
    if (body.operation === 'prepare') return job('prepared');
    if (body.operation === 'claim') return job('claimed', { spawn });
    if (body.operation === 'status') return { httpStatus: 403, value: { message: 'Expired execution capability' } };
    if (body.operation === 'cancel') return job('stopping', { stop_requested: true });
    if (body.operation === 'complete') return job('interrupted', { result_ready: true, result: { ...finalResult, status: 'interrupted' } });
    return { httpStatus: 400, value: { message: 'protocol required' } };
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  await assert.rejects(definition.execute(args, { callId: 'call-revoked', signal: new AbortController().signal }), /Expired execution capability/);
  assert.equal(native.spawned.length, 1);
  assert.equal(service.requests.filter(row => row.operation === 'status').length, 1);
  assert.equal(service.requests.find(row => row.operation === 'complete').process_tree_exited, true);
});

test('an already committed call returns its durable result without claiming or spawning', async t => {
  const native = provider(t);
  const service = await gateway(t, () => finished());
  const { definition } = tool(t, service.endpoint, native.subprocess);
  assert.deepEqual(await definition.execute(args, { callId: 'call-existing', signal: new AbortController().signal }), finalResult);
  assert.equal(native.spawned.length, 0);
  assert.deepEqual(service.requests.map(row => row.operation), ['prepare']);
});

test('simultaneous executions of one call let only the persisted launch owner spawn', async t => {
  const native = provider(t);
  let owner, claims = 0, prepares = 0, committed = false;
  const service = await gateway(t, body => {
    const owns = owner === body.launch_token;
    if (body.operation === 'prepare') { prepares++; return job(owner ? 'running' : 'prepared', { owns_launch: owns }); }
    if (body.operation === 'claim') {
      claims++;
      owner ||= body.launch_token;
      return job('claimed', { owns_launch: owner === body.launch_token, ...(owner === body.launch_token ? { spawn } : {}) });
    }
    if (body.operation === 'status') {
      if (committed) return finished();
      if (prepares === 2) native.done.resolve({ exitCode: 0, signal: null });
      return job('running', { owns_launch: owns });
    }
    if (body.operation === 'complete') { committed = true; return finished(); }
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  const exec = { callId: 'call-duplicate', signal: new AbortController().signal };
  const results = await Promise.all([definition.execute(args, exec), definition.execute(args, exec)]);
  assert.deepEqual(results, [finalResult, finalResult]);
  assert.equal(native.spawned.length, 1);
  assert.equal(new Set(service.requests.map(row => row.launch_token)).size, 2);
  assert.ok(claims >= 1);
});

test('cancellation while prepare is pending cancels the same durable identity without spawning', async t => {
  const native = provider(t), controller = new AbortController();
  const service = await gateway(t, async body => {
    if (body.operation === 'prepare') {
      controller.abort(new Error('cancel preparation'));
      await new Promise(resolve => setTimeout(resolve, 30));
      return job('preparing');
    }
    if (body.operation === 'cancel') return job('cancelled', { owns_launch: false, result_ready: true, result: { ...finalResult, status: 'cancelled' } });
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  await assert.rejects(definition.execute(args, { callId: 'call-prepare-abort', signal: controller.signal }), /cancel preparation/);
  assert.equal(native.spawned.length, 0);
  assert.deepEqual(service.requests.map(row => row.operation), ['prepare', 'cancel']);
  assert.equal(service.requests[0].launch_token, service.requests[1].launch_token);
});

test('a stalled status request cannot run the child past the project deadline', async t => {
  const native = provider(t), deadline = Date.now() / 1000 + 0.15;
  const service = await gateway(t, async body => {
    if (body.operation === 'prepare') return job('prepared', { deadline_at: deadline });
    if (body.operation === 'claim') return job('claimed', { spawn, deadline_at: deadline });
    if (body.operation === 'status') { await new Promise(resolve => setTimeout(resolve, 800)); return job('running', { deadline_at: deadline }); }
    if (body.operation === 'cancel') return job('stopping', { stop_requested: true });
    if (body.operation === 'complete') return job('cancelled', { result_ready: true, result: { ...finalResult, status: 'cancelled' } });
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  const started = Date.now();
  await assert.rejects(definition.execute(args, { callId: 'call-deadline', signal: new AbortController().signal }), /deadline|timeout/i);
  assert.ok(Date.now() - started < 600, 'deadline must interrupt the in-flight status request');
  assert.equal(native.spawned.length, 1);
  assert.equal(service.requests.find(row => row.operation === 'complete').process_tree_exited, true);
});

test('missing tool call identity is rejected before it can allocate a durable job', async t => {
  const native = provider(t);
  const service = await gateway(t, () => finished());
  const { definition } = tool(t, service.endpoint, native.subprocess);
  await assert.rejects(definition.execute(args, { signal: new AbortController().signal }), /call.*identity/i);
  assert.deepEqual(service.requests, []);
});


test('native provider failure is recorded as an execution failure after its range is confirmed empty', async t => {
  const native = provider(t);
  const failed = { ...finalResult, status: 'execution_failed' };
  const service = await gateway(t, body => {
    if (body.operation === 'prepare') return job('prepared');
    if (body.operation === 'claim') return job('claimed', { spawn });
    if (body.operation === 'status') { native.done.reject(new Error('native launch failed')); return job('running'); }
    if (body.operation === 'cancel') return job('stopping', { stop_requested: true });
    if (body.operation === 'complete') return job('execution_failed', { result_ready: true, result: failed });
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  await assert.rejects(definition.execute(args, { callId: 'call-native-failed', signal: new AbortController().signal }), /native launch failed/);
  assert.equal(native.spawned.length, 1);
  assert.equal(service.requests.some(row => row.operation === 'cancel'), false, 'provider failure must not be reclassified as user cancellation');
  const completion = service.requests.find(row => row.operation === 'complete');
  assert.equal(completion.exit_code, null);
  assert.equal(completion.process_tree_exited, true);
  assert.match(completion.error, /native launch failed/);
});

test('lost cancel acknowledgements do not prevent the owner from committing confirmed exit facts', async t => {
  const native = provider(t), controller = new AbortController();
  const service = await gateway(t, body => {
    if (body.operation === 'prepare') return job('prepared');
    if (body.operation === 'claim') return job('claimed', { spawn });
    if (body.operation === 'status') { controller.abort(new Error('owner stopped')); return job('running'); }
    if (body.operation === 'cancel') return { httpStatus: 503, value: { message: 'cancel acknowledgement unavailable' } };
    if (body.operation === 'complete') return job('cancelled', { result_ready: true, result: { ...finalResult, status: 'cancelled' } });
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  await assert.rejects(definition.execute(args, { callId: 'call-lost-cancel', signal: controller.signal }), /owner stopped/);
  assert.equal(service.requests.filter(row => row.operation === 'cancel').length, 3);
  const completion = service.requests.find(row => row.operation === 'complete');
  assert.equal(completion?.process_tree_exited, true);
  assert.equal(completion?.cancelled, true);
});

test('a synchronous ambiguous spawn failure is not retried and cannot certify process exit', async t => {
  let attempts = 0;
  const service = await gateway(t, body => {
    if (body.operation === 'prepare') return job('prepared');
    if (body.operation === 'claim') return job('claimed', { spawn });
    if (body.operation === 'cancel' || body.operation === 'complete') return job('stopping', { stop_requested: true });
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, service.endpoint, { spawn() { attempts++; throw new Error('ambiguous provider failure'); } });
  await assert.rejects(definition.execute(args, { callId: 'call-spawn-throw', signal: new AbortController().signal }), /ambiguous provider failure/);
  assert.equal(attempts, 1);
  assert.equal(service.requests.find(row => row.operation === 'complete')?.process_tree_exited, false);
});

test('a stalled prepare exchange is bounded and replayed with exactly the same operation identity', async t => {
  let attempts = 0;
  const native = provider(t);
  const service = await gateway(t, async body => {
    if (++attempts === 1) await new Promise(resolve => setTimeout(resolve, 10_800));
    return finished();
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  const started = Date.now();
  assert.deepEqual(await definition.execute(args, { callId: 'call-request-deadline', signal: new AbortController().signal }), finalResult);
  assert.ok(Date.now() - started < 10_700, 'request timeout must include waiting for headers');
  assert.equal(attempts, 2);
  assert.deepEqual(service.requests[0], service.requests[1]);
  assert.equal(native.spawned.length, 0);
});

function publicationClock(t, respond) {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: Date.now() });
  // Node's AbortSignal.timeout uses an internal timer that MockTimers does not
  // replace. Route that clock boundary through the same virtual scheduler.
  t.mock.method(AbortSignal, 'timeout', ms => {
    const controller = new AbortController();
    setTimeout(() => controller.abort(new Error('virtual timeout')), ms);
    return controller.signal;
  });
  const requests = [];
  t.mock.method(globalThis, 'fetch', async (_url, options) => {
    options.signal?.throwIfAborted();
    const body = JSON.parse(options.body);
    requests.push(body);
    const value = respond(body);
    return { ok: true, status: 200, async json() { return value; } };
  });
  const advance = async (ms = 0) => {
    t.mock.timers.tick(ms);
    for (let i = 0; i < 30; i++) await Promise.resolve();
  };
  return { requests, advance };
}

for (const observesExisting of [false, true]) test(`successful ${observesExisting ? 'observed' : 'owned'} publication can take more than 120 seconds`, async t => {
  const native = provider(t);
  let ready = false, finalizing = observesExisting;
  const clock = publicationClock(t, body => {
    if (body.operation === 'prepare') return job(observesExisting ? 'finalizing' : 'prepared', { owns_launch: !observesExisting });
    if (body.operation === 'claim') return job('claimed', { spawn });
    if (body.operation === 'complete') { finalizing = true; return job('finalizing'); }
    if (body.operation === 'cancel') return job('finalizing', { owns_launch: !observesExisting });
    if (body.operation === 'status') {
      if (!finalizing) { native.done.resolve({ exitCode: 0, signal: null }); return job('running'); }
      return ready ? finished() : job('finalizing', { owns_launch: !observesExisting });
    }
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, 'http://127.0.0.1:1/tool', native.subprocess);
  let settled;
  const execution = definition.execute(args, { callId: 'call-slow-publication', signal: new AbortController().signal })
    .then(value => { settled = { value }; }, error => { settled = { error }; });
  await clock.advance();
  for (let i = 0; i < 130; i++) await clock.advance(1_000);
  assert.equal(settled, undefined, 'successful artifact publication must remain observable after 120 seconds');
  ready = true;
  await clock.advance(1_000);
  await execution;
  assert.deepEqual(settled, { value: finalResult });
  assert.equal(clock.requests.some(body => body.operation === 'cancel'), false);
  assert.equal(native.spawned.length, observesExisting ? 0 : 1);
});

test('cancelled publication has a bounded independent cleanup budget and identifies the persisted execution', async t => {
  const native = provider(t), controller = new AbortController();
  const clock = publicationClock(t, () => job('finalizing', { owns_launch: false }));
  const { definition } = tool(t, 'http://127.0.0.1:1/tool', native.subprocess);
  let settled;
  const execution = definition.execute(args, { callId: 'call-publication-cancel', signal: controller.signal })
    .then(value => { settled = { value }; }, error => { settled = { error }; });
  await clock.advance();
  controller.abort(new Error('cancel publication'));
  await clock.advance();
  assert.ok(clock.requests.some(body => body.operation === 'cancel'), 'cleanup must run with a signal independent from cancellation');
  for (let i = 0; i < 121; i++) await clock.advance(1_000);
  assert.ok(settled?.error, 'cleanup must settle even when publication never becomes ready');
  await execution;
  assert.match(settled.error.message, /cancel publication/);
  assert.match(settled.error.message, /execution_id.*light-1/);
  const count = clock.requests.length;
  await clock.advance(120_000);
  assert.equal(clock.requests.length, count, 'cleanup must not retain background polling after settlement');
});

for (const loseCancel of [false, true]) test(`a committed claim with all replies lost is released when cancel acknowledgement is ${loseCancel ? 'also lost' : 'received'}`, async t => {
  const native = provider(t);
  let owner, released = false;
  const service = await gateway(t, body => {
    if (body.operation === 'prepare') return job('prepared');
    if (body.operation === 'claim') { owner ||= body.launch_token; return { drop: true }; }
    if (body.operation === 'cancel') {
      return loseCancel ? { drop: true } : job('stopping', { owns_launch: body.launch_token === owner, stop_requested: true });
    }
    if (body.operation === 'complete') {
      if (body.launch_token !== owner) return { httpStatus: 403, value: { message: 'Only the launch owner may complete' } };
      released = body.process_tree_exited === true;
      return job('cancelled', { result_ready: true, result: { ...finalResult, status: 'cancelled' } });
    }
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  await assert.rejects(definition.execute(args, { callId: 'call-all-claim-replies-lost', signal: new AbortController().signal }), /claim unavailable.*execution_id=light-1/);
  assert.equal(native.spawned.length, 0);
  assert.equal(service.requests.filter(body => body.operation === 'claim').length, 3);
  assert.equal(service.requests.filter(body => body.operation === 'cancel').length, loseCancel ? 3 : 1);
  assert.equal(released, true, 'the durable claim must not remain reserved after its owner proves it never spawned');
  const completion = service.requests.find(body => body.operation === 'complete');
  assert.equal(completion?.launch_token, owner);
  assert.equal(completion?.exit_code, null);
  assert.equal(completion?.process_tree_exited, true);
  assert.equal(service.requests.some(body => body.operation === 'status'), false, 'known no-spawn facts should not wait for the full publication cleanup budget');
});

test('Windows Path/PATH keys are normalized case-insensitively without undefined collision', { skip: process.platform !== 'win32' }, async t => {
  const native = provider(t);
  const savedPath = process.env.Path;
  const savedUpperPath = process.env.PATH;
  delete process.env.PATH;
  process.env.Path = 'C:\\Windows\\System32';
  t.after(() => {
    delete process.env.Path;
    delete process.env.PATH;
    if (savedPath !== undefined) process.env.Path = savedPath;
    if (savedUpperPath !== undefined) process.env.PATH = savedUpperPath;
  });
  const winSpawn = { argv: ['python', 'bootstrap.py', 'context.json'], cwd: process.cwd(), env: { PATH: 'C:\\CustomPython', ALLOWED: 'yes' } };
  let committed = false;
  const service = await gateway(t, body => {
    if (body.operation === 'prepare') return job('prepared');
    if (body.operation === 'claim') return job('claimed', { spawn: winSpawn });
    if (body.operation === 'status') {
      if (committed) return finished();
      native.done.resolve({ exitCode: 0, signal: null });
      return job('running');
    }
    if (body.operation === 'complete') { committed = true; return finished(); }
    throw new Error(`Unexpected ${body.operation}`);
  });
  const { definition } = tool(t, service.endpoint, native.subprocess);
  const result = await definition.execute(args, { callId: 'call-win-path', signal: new AbortController().signal });
  assert.deepEqual(result, finalResult);
  const [spec] = native.spawned;
  assert.equal(spec.env.PATH, 'C:\\CustomPython');
  assert.equal(Object.hasOwn(spec.env, 'Path'), false);
});
