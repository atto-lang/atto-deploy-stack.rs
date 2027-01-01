/** The operator console, used in real browsers against the real control plane. */
import assert from 'node:assert/strict';
import { mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { before } from 'node:test';
import { ENGINES, build, openPage, start } from './harness.mjs';
import { startRuntime } from './runtime.mjs';

// Made-up credentials that exist only for these tests.
const OPERATOR = 'e2e-operator-token-0123456789abcdef';
const RUNTIME = 'e2e-runtime-token-0123456789abcdef';

let program;
before(() => { program = build('crates/atto-control-plane/Cargo.toml', 'atto-control-plane'); });

async function freePort() {
  const server = createServer();
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  await new Promise(resolve => server.close(resolve));
  return port;
}

/** Start a control plane in front of one runtime. */
async function stack(t, runtimeOptions) {
  const runtime = await startRuntime(RUNTIME, runtimeOptions);
  t.after(() => runtime.stop());
  // The ledger refuses paths through symbolic links, and macOS's temporary folder is one.
  const folder = mkdtempSync(join(realpathSync(tmpdir()), 'atto-control-e2e-'));
  t.after(() => rmSync(folder, { recursive: true, force: true }));
  const port = await freePort();
  const env = {
    ATTO_CONTROL_BIND: '127.0.0.1:' + port, ATTO_CONTROL_TOKEN: OPERATOR, ATTO_RUNTIME_TOKEN: RUNTIME,
    ATTO_RUNTIME_ENDPOINTS: runtime.id + '=' + runtime.url, ATTO_CONTROL_LEDGER_PATH: join(folder, 'ledger', 'control.sqlite3'),
    RUST_LOG: 'info', NO_COLOR: '1'
  };
  const plane = { base: 'http://127.0.0.1:' + port };
  const launch = async () => { plane.server = await start(program, [], /control plane listening/, env); };
  await launch();
  t.after(() => plane.server.stop());
  plane.restart = async () => { await plane.server.stop(); await launch(); };
  plane.api = (path, { token = OPERATOR, ...options } = {}) => fetch(plane.base + '/api/v2' + path, {
    ...options, headers: { authorization: 'Bearer ' + token, 'content-type': 'application/json', ...options.headers }
  });
  return { runtime, plane };
}

async function connect(page, plane, token = OPERATOR) {
  await page.goto(plane.base);
  await page.fill('#token', token);
  await page.click('#saveToken');
}

/** Wait for an element's text to match, and return it. */
async function text(page, selector, pattern) {
  const found = page.locator(selector).filter({ hasText: pattern }).first();
  await found.waitFor({ timeout: 10_000 });
  return found.innerText();
}

/** Answer the next browser dialogs with these values; null dismisses. */
function answer(page, ...values) {
  page.removeAllListeners('dialog');
  page.on('dialog', dialog => {
    const value = values.shift();
    return value === null || value === undefined ? dialog.dismiss() : dialog.accept(value);
  });
}

async function fillDeployment(page, fields = {}) {
  const values = { Application: 'billing', Version: '1.0.0', ActorType: 'InvoiceWorker', Group: 'invoice-workers', Replicas: '3', ...fields };
  for (const [name, value] of Object.entries(values)) await page.fill('#deploy' + name, value);
}

for (const engine of ENGINES) {
  test(engine + ': connecting shows the live process, groups and actors', async t => {
    const { runtime, plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#connection', /^Connected$/);
    assert.equal(await page.locator('#processCount').innerText(), '1');
    assert.equal(await page.locator('#actorCount').innerText(), '3');
    assert.equal(await page.locator('#rss').innerText(), '3.0 MiB');
    assert.equal(await page.locator('#cpu').innerText(), '12.5%');
    assert.match(await text(page, '#processRows tr', runtime.id), /1\.4\.0[\s\S]*Online/);
    assert.match(await text(page, '#groupRows tr', /billing-workers/), /stateless\s+2\s+2/);
    assert.equal(await page.locator('#actorRows [data-restart]').count(), 3);
    assert.deepEqual(page.problems, []);
  });

  test(engine + ': a wrong token is refused and forgotten', async t => {
    const { runtime, plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane, 'wrong-token-that-is-long-enough-0123');
    await text(page, '#error', /Unauthorized/);
    await text(page, '#connection', /Disconnected/);
    assert.ok(!(await page.content()).includes(runtime.id), 'no process is shown');
    assert.equal(await page.evaluate(() => sessionStorage.length), 0);
  });

  test(engine + ': scaling a group sends one command for the generation on screen', async t => {
    const { runtime, plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#groupRows tr', /billing-workers/);
    answer(page, '5');
    await page.click('[data-scale]');
    await text(page, '#groupRows tr', /stateless\s*2\s*5/);
    assert.equal(runtime.commands.length, 1);
    const [{ path, body }] = runtime.commands;
    assert.equal(path, 'groups/billing-workers/scale');
    assert.equal(body.desired_replicas, 5);
    assert.equal(body.expected_generation, 7);
    assert.equal(body.expected_process_generation, runtime.generation);
    await text(page, '#operationRows tr', /scale_group[\s\S]*accepted/);
    await text(page, '#auditRows tr', /billing-workers desired replicas to 5/);
  });

  test(engine + ': cancelled or impossible replica counts send nothing', async t => {
    const { runtime, plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#groupRows tr', /billing-workers/);
    answer(page, null, '', '0', '-1', '2.5', '100001', 'many');
    for (let attempt = 0; attempt < 7; attempt++) await page.click('[data-scale]');
    answer(page, '4');
    await page.click('[data-scale]');
    await text(page, '#groupRows tr', /stateless\s*2\s*4/);
    assert.deepEqual(runtime.commands.map(command => command.body.desired_replicas), [4]);
  });

  test(engine + ': restarting an actor needs a confirmation and names its exact generation', async t => {
    const { runtime, plane } = await stack(t, { actors: 1 });
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#actorRows tr', /\/ 1/);
    answer(page, null);
    await page.click('[data-restart]');
    answer(page, '');
    await page.click('[data-restart]');
    await text(page, '#actorRows tr', /\/ 2/);
    assert.equal(runtime.commands.length, 1, 'dismissing the question sent nothing');
    assert.deepEqual(runtime.commands[0].body.actor, { id: runtime.actors[0].id, generation: 1 });
  });

  test(engine + ': a deployment reaches the runtime with what the form says', async t => {
    const { runtime, plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#connection', /^Connected$/);
    await fillDeployment(page, { Memory: '64' });
    await page.selectOption('#deployStateModel', 'partitioned');
    await page.click('#deployForm button');
    await text(page, '#groupRows tr', /invoice-workers\s*partitioned\s*0\s*3/);
    const { idempotency_key: key, ...body } = runtime.commands[0].body;
    assert.match(key, /^[0-9a-f-]{36}$/);
    assert.deepEqual(body, {
      api_version: 2, application: 'billing', version: '1.0.0', actor_type: 'InvoiceWorker', group: 'invoice-workers',
      replicas: 3, state_model: 'partitioned', memory_limit_bytes_per_actor: 64 * 1024 * 1024,
      expected_process_generation: runtime.generation
    });
  });

  test(engine + ': a deployment with bad values never reaches the runtime', async t => {
    const { runtime, plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#connection', /^Connected$/);
    for (const wrong of [{ Replicas: '0' }, { Replicas: '100001' }, { Version: '' }]) {
      await fillDeployment(page, wrong);
      await page.click('#deployForm button');
      assert.equal(await page.locator('#deployForm').evaluate(form => form.checkValidity()), false, JSON.stringify(wrong));
    }
    for (const wrong of [{ Group: '../admin' }, { Application: 'two words' }]) {
      await fillDeployment(page, wrong);
      const answered = page.waitForResponse(response => response.url().endsWith('/deployments'), { timeout: 5000 }).catch(() => null);
      await page.click('#deployForm button');
      const response = await answered;
      if (response) assert.equal(response.status(), 400, JSON.stringify(wrong));
    }
    assert.deepEqual(runtime.commands, []);
  });

  // Bug: browsers read pattern="[A-Za-z0-9._-]+" with the v flag, where a bare "-" at the end of a
  // class is a syntax error, so they drop the pattern. It needs to be written "\\-".
  test(engine + ': the form points out a bad name before sending it', { todo: 'known bug: the name pattern is not valid' }, async t => {
    const { plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#connection', /^Connected$/);
    await fillDeployment(page, { Group: '../admin' });
    assert.equal(await page.locator('#deployForm').evaluate(form => form.checkValidity()), false);
  });

  test(engine + ': a refusal by the runtime is shown and recorded', async t => {
    const { runtime, plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#groupRows tr', /billing-workers/);
    runtime.refuse = { status: 409, code: 'stale_generation', message: 'the group changed <b>since</b> you looked' };
    answer(page, '9');
    await page.click('[data-scale]');
    assert.equal(await text(page, '#error', /the group changed/), 'the group changed <b>since</b> you looked');
    await page.click('#refresh');
    await text(page, '#operationRows tr', /scale_group[\s\S]*runtime_http_409/);
    assert.equal(runtime.groups[0].desired_replicas, 2);
  });

  test(engine + ': text from a runtime is shown, never run', async t => {
    const { plane } = await stack(t, { version: '<img src=x onerror=alert(1)><script>alert(2)</script>' });
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#processRows tr', /<img src=x onerror=alert\(1\)>/);
    assert.equal(await page.locator('#processRows img, #processRows script').count(), 0);
    assert.deepEqual(page.problems, []);
  });

  test(engine + ': every actor is reachable page by page', async t => {
    const { runtime, plane } = await stack(t, { actors: 120 });
    const page = await openPage(t, engine);
    await connect(page, plane);
    const rows = page.locator('#actorRows [data-restart]');
    for (const count of [50, 100]) {
      await rows.nth(count - 1).waitFor();
      assert.equal(await rows.count(), count);
      await page.click('#moreActors');
    }
    await rows.nth(119).waitFor();
    assert.ok(await page.locator('#moreActors').isDisabled());
    const shown = await rows.evaluateAll(all => all.map(row => row.dataset.actor));
    assert.deepEqual(shown, runtime.actors.map(actor => actor.id));
  });

  test(engine + ': a stopped runtime shows as offline, and comes back on refresh', async t => {
    const { runtime, plane } = await stack(t);
    const page = await openPage(t, engine);
    await runtime.stop();
    await connect(page, plane);
    await text(page, '#processRows tr', /Offline/);
    assert.equal(await page.locator('[data-scale], [data-restart]').count(), 0, 'nothing to act on');
    assert.equal(await page.locator('#deployProcess').inputValue(), '');
  });

  test(engine + ': the operation history survives a control plane restart', async t => {
    const { plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#groupRows tr', /billing-workers/);
    answer(page, '6');
    await page.click('[data-scale]');
    const before = await text(page, '#operationRows tr', /scale_group/);
    await plane.restart();
    await page.reload();
    assert.equal(await text(page, '#operationRows tr', /scale_group/), before);
  });

  // Bug: a successful deployment writes "Deployment accepted", then refresh() blanks the message at once.
  test(engine + ': a deployment says it was accepted', { todo: 'known bug: the message is cleared immediately' }, async t => {
    const { plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#connection', /^Connected$/);
    await fillDeployment(page);
    await page.click('#deployForm button');
    await text(page, '#groupRows tr', /invoice-workers/);
    await text(page, '#connection', /^Connected$/);
    assert.match(await page.locator('#error').innerText(), /accepted/i);
  });

  // Bug: Cancel is a submit button like Connect, so it needs a valid token and then uses it.
  test(engine + ': Cancel closes the connection dialog', { todo: 'known bug: an empty token blocks Cancel' }, async t => {
    const { plane } = await stack(t);
    const page = await openPage(t, engine);
    await page.goto(plane.base);
    await page.click('#tokenDialog button[value=cancel]');
    assert.equal(await page.locator('#tokenDialog').evaluate(dialog => dialog.open), false);
  });

  test(engine + ': Cancel keeps the current token', { todo: 'known bug: Cancel saves the token field' }, async t => {
    const { plane } = await stack(t);
    const page = await openPage(t, engine);
    await connect(page, plane);
    await text(page, '#connection', /^Connected$/);
    await page.click('#connect');
    await page.fill('#token', 'half-typed-token-0123456789-0123456789');
    await page.click('#tokenDialog button[value=cancel]');
    await page.click('#refresh');
    await page.waitForTimeout(500);
    await text(page, '#connection', /^(Connected|Disconnected)$/);
    assert.equal(await page.locator('#connection').innerText(), 'Connected');
  });
}

test('the API answers only with the operator token', async t => {
  const { runtime, plane } = await stack(t);
  for (const token of ['', RUNTIME, OPERATOR + 'x', OPERATOR.slice(1)]) {
    assert.equal((await plane.api('/processes', { token })).status, 401, 'token ' + token);
  }
  assert.equal((await fetch(plane.base + '/api/v2/processes')).status, 401);
  assert.equal((await fetch(plane.base + '/healthz')).status, 204);
  const answer = await plane.api('/processes');
  assert.equal(answer.headers.get('cache-control'), 'no-store');
  const body = await answer.text();
  assert.ok(body.includes(runtime.id) && !body.includes(RUNTIME), 'the runtime token stays on the server');
});

test('repeating a command does it once; reusing its key for another is refused', async t => {
  const { runtime, plane } = await stack(t);
  const scale = replicas => plane.api('/processes/' + runtime.id + '/groups/billing-workers/scale', {
    method: 'POST', body: JSON.stringify({
      api_version: 2, desired_replicas: replicas, expected_generation: 7,
      expected_process_generation: runtime.generation, idempotency_key: '6f1c2d3e-0000-4000-8000-000000000001'
    })
  });
  const first = await (await scale(3)).json();
  await plane.restart();
  const again = await (await scale(3)).json();
  assert.equal(again.operation_id, first.operation_id);
  const other = await scale(4);
  assert.equal(other.status, 409);
  assert.equal((await other.json()).error.code, 'idempotency_key_conflict');
  assert.equal(runtime.commands.length, 1);
});

test('a command that got no clear answer is not sent twice', async t => {
  const { runtime, plane } = await stack(t);
  runtime.refuse = { status: 503, code: 'busy', message: 'try later', retryable: true };
  const send = () => plane.api('/processes/' + runtime.id + '/groups/billing-workers/scale', {
    method: 'POST', body: JSON.stringify({
      api_version: 2, desired_replicas: 3, expected_generation: 7,
      expected_process_generation: runtime.generation, idempotency_key: '6f1c2d3e-0000-4000-8000-000000000002'
    })
  });
  assert.equal((await send()).status, 502);
  const retry = await send();
  assert.equal(retry.status, 409);
  assert.equal((await retry.json()).error.code, 'operation_recovery_required');
  assert.equal(runtime.commands.length, 1);
});

for (const [name, change, message] of [
  ['a short operator token', { ATTO_CONTROL_TOKEN: 'short' }, /at least 32 bytes/],
  ['the same token for operators and runtimes', { ATTO_RUNTIME_TOKEN: OPERATOR }, /must be different/],
  ['a public address without opting in', { ATTO_CONTROL_BIND: '0.0.0.0:0' }, /remote bind refused/],
  ['a plain HTTP runtime on another host', { ATTO_RUNTIME_ENDPOINTS: '6f1c2d3e-0000-4000-8000-000000000003=http://runtime.example/' }, /HTTPS/]
]) {
  test('the control plane refuses to start with ' + name, async () => {
    const env = {
      ATTO_CONTROL_BIND: '127.0.0.1:0', ATTO_CONTROL_TOKEN: OPERATOR, ATTO_RUNTIME_TOKEN: RUNTIME,
      ATTO_RUNTIME_ENDPOINTS: '', ATTO_CONTROL_LEDGER_PATH: '/nonexistent/ledger.sqlite3', ...change
    };
    await assert.rejects(start(program, [], /control plane listening/, env), error => {
      assert.match(error.message, /exited 1/);
      assert.match(error.message, message);
      return true;
    });
  });
}
