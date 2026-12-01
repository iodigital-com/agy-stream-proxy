import http from 'node:http';
import { spawn, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve, dirname } from 'node:path';
import { once } from 'node:events';
import { createProxyServer } from './proxy.mjs';

const filtered = process.argv.includes('--filtered');
const done = process.argv.includes('--done');
const binary = process.platform === 'win32' ? join(process.env.LOCALAPPDATA, 'agy', 'bin', 'agy.exe') : 'agy';
const version = spawnSync(binary, ['--version'], { encoding: 'utf8', windowsHide: true });
if (version.status !== 0) throw new Error('Could not inspect installed agy.');
const root = resolve(mkdtempSync(join(tmpdir(), 'agy-keepalive-check-')));
const fixture = http.createServer((request, response) => {
  request.resume();
  response.writeHead(200, { 'content-type': 'text/event-stream' });
  const event = {
    candidates: [{ content: { role: 'model', parts: [{ text: 'OK' }] }, finishReason: 'STOP' }],
    usageMetadata: { promptTokenCount: 1, candidatesTokenCount: 1, totalTokenCount: 2 },
  };
  response.end(`${done ? '' : ': ping\n\n'}data: ${JSON.stringify(event)}\n\n${done ? 'data: [DONE]\n\n' : ''}`);
});
let proxy;
let child;
try {
  fixture.listen(0, '127.0.0.1');
  await once(fixture, 'listening');
  let upstream = `http://127.0.0.1:${fixture.address().port}`;
  if (filtered) {
    proxy = createProxyServer({ upstream });
    proxy.listen(0, '127.0.0.1');
    await once(proxy, 'listening');
    upstream = `http://127.0.0.1:${proxy.address().port}`;
  }
  for (const directory of ['.gemini', '.gemini/antigravity-cli', '.gemini/antigravity-acp']) {
    mkdirSync(join(root, directory), { recursive: true });
    writeFileSync(join(root, directory, 'settings.json'), JSON.stringify({ modelProvider: 'gemini', auth: { type: 'gemini-api-key' } }));
  }
  const env = { ...process.env, USERPROFILE: root, HOME: root, GEMINI_HOME: join(root, '.gemini'), GEMINI_API_KEY: 'fixture-only', GOOGLE_GEMINI_BASE_URL: upstream, TEMP: root, TMP: root, BROWSER: 'false' };
  for (const key of Object.keys(env)) {
    if (['GOOGLE_API_KEY', 'GOOGLE_APPLICATION_CREDENTIALS'].includes(key)) delete env[key];
  }
  child = spawn(binary, ['--print', 'Reply with OK only.', '--model', 'gemini-4-carbon', '--effort', 'low', '--output-format', 'json', '--settings', '{"modelProvider":"gemini"}', '--disable-slash-commands', '--print-timeout', '20s'], { windowsHide: true, cwd: root, env });
  const exited = once(child, 'close');
  let output = '';
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', chunk => {
    output += chunk;
  });
  child.stderr.resume();
  const timer = setTimeout(() => {
    if (process.platform === 'win32') spawnSync('taskkill', ['/pid', String(child.pid), '/t', '/f'], { windowsHide: true, stdio: 'ignore' });
    else child.kill();
  }, 30_000);
  child.stdin.end();
  const [exit] = await exited;
  clearTimeout(timer);
  const result = JSON.parse(output);
  const succeeded = exit === 0 && result.status === 'SUCCESS' && result.response.trim() === 'OK';
  console.log(`agy ${version.stdout.trim()}: ${filtered ? 'filtered' : 'direct'} ${done ? 'DONE' : 'keepalive'} reproduction ${succeeded ? 'passed' : 'failed'}`);
  if (!succeeded) { console.log(result.error ?? 'No complete answer'); process.exitCode = 1; }
} finally {
  proxy?.closeAllConnections(); proxy?.close();
  fixture.closeAllConnections(); fixture.close();
  if (dirname(root) !== resolve(tmpdir()) || !root.split(/[\\/]/).at(-1).startsWith('agy-keepalive-check-')) throw new Error('Unexpected fixture directory');
  try { rmSync(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); }
  catch { console.error(`Fixture cleanup deferred because agy still holds files: ${root}`); }
}
