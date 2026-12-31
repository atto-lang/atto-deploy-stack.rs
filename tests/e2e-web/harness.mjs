/**
 * Builds the real binary with cargo, starts it on a free loopback port, and
 * opens it in real browsers. ATTO_E2E_BROWSERS=chromium limits the engines.
 */
import { spawn, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import * as playwright from 'playwright';

export const REPO = fileURLToPath(new URL('../../', import.meta.url));
export const ENGINES = (process.env.ATTO_E2E_BROWSERS ?? 'chromium,firefox,webkit')
  .split(',').map(name => name.trim()).filter(Boolean);

/** Build one binary and return its path, wherever CARGO_TARGET_DIR points. */
export function build(manifest, name) {
  const cargo = spawnSync('cargo', ['build', '--quiet', '--message-format=json',
    '--manifest-path', REPO + manifest, '--bin', name],
    { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, stdio: ['ignore', 'pipe', 'inherit'] });
  if (cargo.status !== 0) throw new Error('cargo build failed for ' + name);
  const built = cargo.stdout.split('\n').filter(line => line.startsWith('{')).map(line => JSON.parse(line))
    .find(message => message.reason === 'compiler-artifact' && message.target.name === name && message.executable);
  if (!built) throw new Error('cargo did not report an executable for ' + name);
  return built.executable;
}

/** Start a server and wait until its output matches `ready`. */
export async function start(program, args, ready, env = {}) {
  const child = spawn(program, args, { stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, ...env } });
  const stop = () => new Promise(resolve => {
    if (child.exitCode !== null || child.signalCode !== null) return resolve();
    child.once('exit', resolve);
    child.kill('SIGKILL');
  });
  let output = '';
  const match = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('not ready after 30s: ' + output)), 30_000);
    const read = chunk => {
      output += chunk;
      const found = ready.exec(output);
      if (found) { clearTimeout(timer); resolve(found); }
    };
    child.stdout.on('data', read);
    child.stderr.on('data', read);
    child.once('exit', code => { clearTimeout(timer); reject(new Error('exited ' + code + ': ' + output)); });
  }).catch(async error => { await stop(); throw error; });
  return { child, match, stop };
}

export async function openPage(t, engine) {
  const browser = await playwright[engine].launch();
  t.after(() => browser.close());
  const page = await browser.newPage();
  page.problems = [];
  page.on('pageerror', error => page.problems.push(error.message));
  page.on('dialog', async dialog => { page.problems.push('dialog: ' + dialog.message()); await dialog.dismiss(); });
  return page;
}
