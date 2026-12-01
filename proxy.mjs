import http from 'node:http';
import https from 'node:https';
import { Transform, pipeline } from 'node:stream';
import { createGunzip, createInflate, createBrotliDecompress } from 'node:zlib';
import { pathToFileURL } from 'node:url';

export const UPSTREAM = 'https://connect.iobonzai.com';

const hopHeaders = new Set([
  'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
  'te', 'trailer', 'transfer-encoding', 'upgrade',
]);

function endToEndHeaders(headers) {
  const excluded = new Set(hopHeaders);
  for (const token of String(headers.connection ?? '').split(',')) {
    excluded.add(token.trim().toLowerCase());
  }
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !excluded.has(name)));
}

export class SseCommentFilter extends Transform {
  #checkingBom = true;
  #prefix = Buffer.alloc(0);
  #lineStart = true;
  #frameHasContent = false;
  #comment = false;
  #afterCR = false;
  #crWasComment = false;

  _transform(chunk, encoding, callback) {
    let input = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    if (this.#checkingBom) {
      input = this.#prefix.length ? Buffer.concat([this.#prefix, input]) : input;
      const bom = [0xef, 0xbb, 0xbf];
      const matches = input.subarray(0, 3).every((byte, index) => byte === bom[index]);
      if (matches && input.length < 3) {
        this.#prefix = input;
        callback();
        return;
      }
      this.#checkingBom = false;
      this.#prefix = Buffer.alloc(0);
      if (matches) input = input.subarray(3);
    }
    const output = Buffer.allocUnsafe(input.length);
    let written = 0;
    for (const byte of input) {
      if (this.#afterCR) {
        this.#afterCR = false;
        if (byte === 10) {
          if (!this.#crWasComment) output[written++] = byte;
          continue;
        }
      }
      if (this.#lineStart) {
        this.#comment = byte === 58;
        if (byte === 10 || byte === 13) {
          this.#comment = !this.#frameHasContent;
          this.#frameHasContent = false;
        } else if (!this.#comment) {
          this.#frameHasContent = true;
        }
        this.#lineStart = false;
      }
      if (!this.#comment) output[written++] = byte;
      if (byte === 13) {
        this.#afterCR = true;
        this.#crWasComment = this.#comment;
        this.#lineStart = true;
        this.#comment = false;
      } else if (byte === 10) {
        this.#lineStart = true;
        this.#comment = false;
      }
    }
    callback(null, written ? output.subarray(0, written) : undefined);
  }

  _flush(callback) {
    if (!this.#prefix.length) return callback();
    this.push(this.#prefix);
    callback();
  }
}

export class SseDoneFilter extends Transform {
  #prefix = [];
  #passthrough = false;
  #lineHasContent = false;
  #afterCR = false;
  #boundary = false;

  _transform(chunk, encoding, callback) {
    const input = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    const output = Buffer.allocUnsafe(input.length + 32);
    let written = 0;
    const append = byte => {
      if (this.#passthrough) output[written++] = byte;
      else {
        this.#prefix.push(byte);
        if (this.#prefix.length === 32) {
          output.set(this.#prefix, written);
          written += this.#prefix.length;
          this.#prefix = [];
          this.#passthrough = true;
        }
      }
    };
    const finish = () => {
      const prefix = Buffer.from(this.#prefix);
      if (!/^data: ?\[DONE\](?:\r\n|\r|\n){2}$/.test(prefix.toString())) {
        output.set(prefix, written);
        written += prefix.length;
      }
      this.#prefix = [];
      this.#passthrough = this.#boundary = this.#afterCR = false;
    };
    for (const byte of input) {
      if (this.#boundary) {
        if (this.#afterCR && byte === 10) { append(byte); finish(); continue; }
        finish();
      }
      append(byte);
      if (this.#afterCR && byte === 10) { this.#afterCR = false; continue; }
      this.#afterCR = byte === 13;
      if (byte === 10 || byte === 13) {
        this.#boundary = !this.#lineHasContent;
        this.#lineHasContent = false;
        if (this.#boundary && byte === 10) finish();
      } else this.#lineHasContent = true;
    }
    callback(null, written ? output.subarray(0, written) : undefined);
  }

  _flush(callback) {
    const prefix = Buffer.from(this.#prefix);
    if (!this.#boundary || !/^data: ?\[DONE\](?:\r\n|\r|\n){2}$/.test(prefix.toString())) {
      this.push(prefix);
    }
    callback();
  }
}

function sseDecoder(encoding) {
  switch (encoding?.trim().toLowerCase()) {
    case undefined:
    case '':
    case 'identity': return null;
    case 'gzip': return createGunzip();
    case 'deflate': return createInflate();
    case 'br': return createBrotliDecompress();
    default: throw new Error('Unsupported upstream SSE encoding');
  }
}

function sendError(response, status, message) {
  if (response.destroyed) return;
  if (response.headersSent) {
    response.destroy();
  } else {
    response.writeHead(status, { 'content-type': 'application/json' });
    response.end(JSON.stringify({ error: { message } }));
  }
}

export function createProxyServer({ upstream = UPSTREAM } = {}) {
  const origin = new URL(upstream);
  if (!['http:', 'https:'].includes(origin.protocol) || origin.username || origin.password) {
    throw new Error('Expected an HTTP origin without credentials');
  }
  const transport = origin.protocol === 'https:' ? https : http;
  return http.createServer((request, response) => {
    if (request.method === 'GET' && request.url === '/health') {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end('{"status":"ok"}');
      return;
    }
    if (!request.url?.startsWith('/')) {
      sendError(response, 400, 'Expected an origin-relative request path');
      return;
    }

    const headers = endToEndHeaders(request.headers);
    headers.host = origin.host;
    headers['accept-encoding'] = 'identity';
    const outgoing = transport.request({
      protocol: origin.protocol,
      hostname: origin.hostname,
      port: origin.port,
      path: request.url,
      method: request.method,
      headers,
    });

    request.on('aborted', () => outgoing.destroy());
    request.on('error', () => outgoing.destroy());
    response.on('close', () => {
      if (!response.writableFinished) outgoing.destroy();
    });
    outgoing.on('error', () => sendError(response, 502, 'Upstream connection failed'));
    outgoing.on('response', upstreamResponse => {
      if (response.destroyed) {
        upstreamResponse.destroy();
        return;
      }
      const responseHeaders = endToEndHeaders(upstreamResponse.headers);
      const isSse = String(responseHeaders['content-type'] ?? '')
        .split(';')[0].trim().toLowerCase() === 'text/event-stream';
      const streams = [upstreamResponse];
      if (isSse) {
        try {
          const decoder = sseDecoder(responseHeaders['content-encoding']);
          if (decoder) streams.push(decoder);
        } catch {
          upstreamResponse.destroy();
          sendError(response, 502, 'Unsupported upstream stream encoding');
          return;
        }
        delete responseHeaders['content-length'];
        delete responseHeaders['content-encoding'];
        streams.push(new SseCommentFilter());
        if (/^\/v1(?:beta)?\/models\/[^?]+:streamGenerateContent(?:\?|$)/.test(request.url)) {
          streams.push(new SseDoneFilter());
        }
      }
      response.writeHead(upstreamResponse.statusCode, responseHeaders);
      response.flushHeaders();
      pipeline(...streams, response, error => {
        if (error) outgoing.destroy();
      });
    });
    request.pipe(outgoing);
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const port = Number(process.env.PORT ?? 8080);
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error('Invalid PORT');
  const host = process.env.LISTEN_HOST ?? '127.0.0.1';
  const server = createProxyServer();
  server.listen(port, host, () => console.log(`agy stream proxy listening on ${host}:${port}`));
  let stopping = false;
  const stop = () => {
    if (stopping) return;
    stopping = true;
    server.close(() => process.exit(0));
    setTimeout(() => {
      server.closeAllConnections();
      process.exit(0);
    }, 5_000).unref();
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
}
