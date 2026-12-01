import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { once } from 'node:events';
import { Readable } from 'node:stream';
import { gzipSync } from 'node:zlib';
import { SseCommentFilter, SseDoneFilter, createProxyServer } from './proxy.mjs';

async function filtered(chunks) {
  const output = [];
  for await (const chunk of Readable.from(chunks).pipe(new SseCommentFilter())) output.push(chunk);
  return Buffer.concat(output);
}

async function listen(t, server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => {
    server.closeAllConnections();
    await new Promise(resolve => server.close(resolve));
  });
  return `http://127.0.0.1:${server.address().port}`;
}

async function fixture(t, handler) {
  const origin = await listen(t, http.createServer(handler));
  const proxy = await listen(t, createProxyServer({ upstream: origin }));
  return { origin, proxy };
}

async function body(stream) {
  const chunks = [];
  for await (const chunk of stream) chunks.push(chunk);
  return Buffer.concat(chunks);
}

function request(url, options = {}, content) {
  return new Promise((resolve, reject) => {
    const outgoing = http.request(url, options, resolve);
    outgoing.on('error', reject);
    outgoing.end(content);
  });
}

for (const newline of ['\n', '\r\n', '\r']) {
  test(`removes comments with ${JSON.stringify(newline)} delimiters at every chunk split`, async () => {
    const source = Buffer.from(`: ping${newline}${newline}data: {"text":"héllo 🐈: ping"}${newline}: another${newline}${newline}event: done${newline}`);
    const expected = Buffer.from(`data: {"text":"héllo 🐈: ping"}${newline}${newline}event: done${newline}`);
    for (let split = 0; split <= source.length; split++) {
      assert.deepEqual(await filtered([source.subarray(0, split), source.subarray(split)]), expected);
    }
    assert.deepEqual(await filtered([...source].map(byte => Buffer.from([byte]))), expected);
  });
}

test('preserves data and protocol events, including colons inside lines', async () => {
  const source = Buffer.from('event: ping\ndata: {"type":"ping"}\n\n data: :not-a-comment\nretry: 1000\nid: 9\n\n');
  assert.deepEqual(await filtered([source]), source);
});

test('handles the optional UTF-8 BOM before a first comment at every byte split', async () => {
  const source = Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from(': ping\n\ndata: OK\n\n')]);
  for (let split = 0; split <= source.length; split++) {
    assert.deepEqual(await filtered([source.subarray(0, split), source.subarray(split)]), Buffer.from('data: OK\n\n'));
  }
  assert.deepEqual(await filtered([...source].map(byte => Buffer.from([byte]))), Buffer.from('data: OK\n\n'));
  assert.deepEqual(await filtered([Buffer.from([0xef, 0xbb])]), Buffer.from([0xef, 0xbb]));
  const unicodeData = Buffer.from('data: 😀\n\n');
  assert.deepEqual(await filtered([unicodeData]), unicodeData);
});

test('discards a long or unterminated comment without retaining its contents', async () => {
  assert.equal((await filtered([Buffer.from(':'), ...Array.from({ length: 128 }, () => Buffer.alloc(8192, 97))])).length, 0);
});

test('emits partial data lines immediately rather than buffering until newline', () => {
  const filter = new SseCommentFilter();
  const chunks = [];
  filter.on('data', chunk => chunks.push(chunk));
  filter.write(Buffer.from('data: partial'));
  assert.equal(Buffer.concat(chunks).toString(), 'data: partial');
  filter.end();
});

test('forwards method, path, body and credentials, replacing hop headers and Host', async t => {
  let received;
  const { proxy, origin } = await fixture(t, async (incoming, outgoing) => {
    received = { method: incoming.method, path: incoming.url, headers: incoming.headers, body: (await body(incoming)).toString() };
    outgoing.writeHead(201, { 'content-type': 'application/json', 'x-upstream': 'preserved', connection: 'x-private', 'x-private': 'remove-me' });
    outgoing.end('{"ok":true}');
  });
  const response = await request(`${proxy}/v1beta/models/demo:streamGenerateContent?alt=sse`, {
    method: 'POST',
    headers: { authorization: 'Bearer fixture-only', 'x-goog-api-key': 'fixture-only', host: 'wrong.invalid', connection: 'x-private', 'x-private': 'remove-me' },
  }, '{"contents":[]}');
  assert.equal(response.statusCode, 201);
  assert.equal(response.headers['x-upstream'], 'preserved');
  assert.equal(response.headers['x-private'], undefined);
  assert.equal((await body(response)).toString(), '{"ok":true}');
  assert.equal(received.method, 'POST');
  assert.equal(received.path, '/v1beta/models/demo:streamGenerateContent?alt=sse');
  assert.equal(received.body, '{"contents":[]}');
  assert.equal(received.headers.host, new URL(origin).host);
  assert.equal(received.headers.authorization, 'Bearer fixture-only');
  assert.equal(received.headers['x-goog-api-key'], 'fixture-only');
  assert.equal(received.headers['x-private'], undefined);
  assert.equal(received.headers['accept-encoding'], 'identity');
});

test('filters SSE while preserving status, response headers and first-answer streaming', async t => {
  const release = Promise.withResolvers();
  t.after(() => release.resolve());
  const { proxy } = await fixture(t, async (_request, response) => {
    response.writeHead(200, { 'content-type': 'Text/Event-Stream; charset=utf-8', 'x-model': 'demo' });
    response.write(': ping\n\ndata: first\n\n');
    await release.promise;
    response.end(': ping\r\n\r\ndata: last\n\n');
  });
  const response = await request(`${proxy}/stream`);
  const iterator = response[Symbol.asyncIterator]();
  const first = await iterator.next();
  assert.equal(first.done, false);
  assert.equal(first.value.toString(), 'data: first\n\n');
  assert.equal(response.headers['x-model'], 'demo');
  release.resolve();
  const remaining = [];
  for await (const chunk of { [Symbol.asyncIterator]: () => iterator }) remaining.push(chunk);
  assert.equal(Buffer.concat(remaining).toString(), 'data: last\n\n');
});

test('decodes compressed SSE before filtering and removes stale length/encoding', async t => {
  const compressed = gzipSync(': ping\n\ndata: OK\n\n');
  const { proxy } = await fixture(t, (_request, response) => {
    response.writeHead(200, { 'content-type': 'text/event-stream', 'content-encoding': 'gzip', 'content-length': compressed.length });
    response.end(compressed);
  });
  const response = await request(`${proxy}/stream`);
  assert.equal(response.headers['content-length'], undefined);
  assert.equal(response.headers['content-encoding'], undefined);
  assert.equal((await body(response)).toString(), 'data: OK\n\n');
});

test('preserves non-SSE binary bodies, lengths and upstream error statuses', async t => {
  const binary = Buffer.from([0, 255, 58, 13, 10, 82]);
  const { proxy } = await fixture(t, (_request, response) => {
    response.writeHead(401, { 'content-type': 'application/octet-stream', 'content-length': binary.length });
    response.end(binary);
  });
  const response = await request(`${proxy}/stream`);
  assert.equal(response.statusCode, 401);
  assert.equal(response.headers['content-length'], String(binary.length));
  assert.deepEqual(await body(response), binary);
});

test('rejects absolute request targets and keeps double-slash paths on the configured origin', async t => {
  let paths = [];
  const { proxy } = await fixture(t, (incoming, response) => {
    paths.push(incoming.url);
    response.end('fixture');
  });
  const rejected = await request(proxy, { path: 'http://other.invalid/secret' });
  assert.equal(rejected.statusCode, 400);
  await body(rejected);
  const accepted = await request(proxy, { path: '//other.invalid/secret' });
  assert.equal((await body(accepted)).toString(), 'fixture');
  assert.deepEqual(paths, ['//other.invalid/secret']);
});

test('returns a generic connection error without exposing upstream details', async t => {
  const { proxy } = await fixture(t, (incoming, _response) => incoming.socket.destroy());
  const response = await request(`${proxy}/stream`, { headers: { authorization: 'Bearer fixture-secret' } });
  assert.equal(response.statusCode, 502);
  assert.equal((await body(response)).toString(), '{"error":{"message":"Upstream connection failed"}}');
});

test('client cancellation closes the upstream stream', async t => {
  const closed = Promise.withResolvers();
  const { proxy } = await fixture(t, (_request, response) => {
    response.on('close', closed.resolve);
    response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.write('data: first\n\n');
  });
  const response = await request(`${proxy}/v1beta/models/demo:streamGenerateContent?alt=sse`);
  await once(response, 'data');
  response.destroy();
  await closed.promise;
});

test('upstream interruption terminates the response instead of completing an answer', async t => {
  const cut = Promise.withResolvers();
  const { proxy } = await fixture(t, async (_request, response) => {
    response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.write('data: incomplete\n\n');
    await cut.promise;
    response.destroy();
  });
  const response = await request(`${proxy}/v1beta/models/demo:streamGenerateContent?alt=sse`);
  const iterator = response[Symbol.asyncIterator]();
  assert.equal((await iterator.next()).value.toString(), 'data: incomplete\n\n');
  cut.resolve();
  await assert.rejects(iterator.next(), { code: 'ECONNRESET' });
});

test('health endpoint is local and does not contact the upstream', async t => {
  const { proxy } = await fixture(t, (_request, _response) => assert.fail('health must not call upstream'));
  const response = await request(`${proxy}/health`);
  assert.equal(response.statusCode, 200);
  assert.equal((await body(response)).toString(), '{"status":"ok"}');
});

test('removes exact DONE events across every byte split and mixed SSE delimiters', async () => {
  for (const first of ['\n', '\r\n', '\r']) {
    for (const second of ['\n', '\r\n', '\r']) {
      if (first === '\r' && second === '\n') continue;
      for (const space of ['', ' ']) {
        const retained = `data: {"text":"[DONE]","finishReason":"STOP"}${first}${second}`;
        const source = Buffer.from(`${retained}data:${space}[DONE]${first}${second}${retained}`);
        const run = async chunks => {
          const output = [];
          for await (const chunk of Readable.from(chunks).pipe(new SseDoneFilter())) output.push(chunk);
          return Buffer.concat(output).toString();
        };
        for (let split = 0; split <= source.length; split++) {
          assert.equal(await run([source.subarray(0, split), source.subarray(split)]), retained.repeat(2));
        }
        assert.equal(await run([...source].map(byte => Buffer.from([byte]))), retained.repeat(2));
      }
    }
  }
});

test('preserves errors, partial markers, other payloads and events with extra fields', async () => {
  for (const source of ['data: [DONE]', 'data: [Done]\n\n', 'data: [DONE]extra\n\n',
    'data: [DONE]\ndata: more\n\n', 'event: message\ndata: [DONE]\n\n',
    'data: {"error":{"message":"failed"}}\n\n']) {
    const output = [];
    for await (const chunk of Readable.from([Buffer.from(source)]).pipe(new SseDoneFilter())) output.push(chunk);
    assert.equal(Buffer.concat(output).toString(), source);
  }
});

test('streams larger event prefixes before the event finishes', () => {
  const filter = new SseDoneFilter();
  const output = [];
  filter.on('data', chunk => output.push(chunk));
  const prefix = 'data: ' + 'x'.repeat(100);
  filter.write(prefix);
  assert.equal(Buffer.concat(output).toString(), prefix);
  filter.end();
});

test('removes DONE only from Gemini SSE routes and preserves answer, usage and errors', async t => {
  const retained = 'data: {"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":2}}\n\n' +
    'data: {"error":{"message":"failed"}}\n\n';
  const source = ': ping\n\n' + retained + 'data: [DONE]\n\n';
  const { proxy } = await fixture(t, (_request, response) => {
    response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.end(source);
  });
  for (const route of ['/v1beta/models/demo:streamGenerateContent?alt=sse', '/v1/models/demo:streamGenerateContent']) {
    assert.equal((await body(await request(proxy + route))).toString(), retained);
  }
  assert.equal((await body(await request(proxy + '/v1/chat/completions'))).toString(), retained + 'data: [DONE]\n\n');
});

test('filters compressed Gemini DONE events but preserves non-SSE DONE text', async t => {
  const retained = 'data: {"text":"[DONE]"}\n\n';
  const { proxy } = await fixture(t, (incoming, response) => {
    if (incoming.url.includes('plain')) {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end('{"text":"data: [DONE]"}');
    } else {
      response.writeHead(200, { 'content-type': 'text/event-stream', 'content-encoding': 'gzip' });
      response.end(gzipSync(': ping\n\n' + retained + 'data: [DONE]\n\n'));
    }
  });
  assert.equal((await body(await request(proxy + '/v1beta/models/demo:streamGenerateContent?alt=sse'))).toString(), retained);
  assert.equal((await body(await request(proxy + '/v1beta/models/plain:streamGenerateContent'))).toString(), '{"text":"data: [DONE]"}');
});
