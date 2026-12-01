# agy-stream-proxy

Bonzai + Antigravity CLI (`agy`) has some quirks; connect `agy` to Bonzai through `agy-stream-proxy` to solve this.

## Why this exists

Antigravity CLI currently rejects two valid Server-Sent Events (SSE) items that Bonzai's LiteLLM gateway sends on Gemini streams:

- SSE keepalive comments (`: ping`), sent after ~15 seconds of idle streaming
- OpenAI-style `data: [DONE]` terminators on Gemini `streamGenerateContent` routes

This local proxy forwards requests to `https://connect.iobonzai.com` and strips SSE comments (plus their empty frames) and marker-only `data: [DONE]` events on Gemini `streamGenerateContent` routes before they reach `agy`. Everything else — model responses, usage metadata, errors, and status codes — streams through untouched.

Credentials are forwarded in memory per request. The proxy stores no API keys and logs no headers or request bodies.

## 1. Build and run the proxy

### Option A: Docker Compose (recommended)

```bash
git clone https://github.com/iodigital-com/agy-stream-proxy.git
cd agy-stream-proxy
docker compose up --build -d
```

The proxy listens on `http://127.0.0.1:43191`.

Check health:

```bash
curl http://127.0.0.1:43191/health
```

Stop it later:

```bash
docker compose stop
```

### Option B: Node.js directly (Node 26 LTS)

```bash
PORT=43191 node proxy.mjs
```

On Windows PowerShell:

```powershell
$env:PORT = "43191"
node proxy.mjs
```

## 2. Configure Antigravity CLI (`agy`)

### Config file

Edit `~/.gemini/antigravity-cli/settings.json` (on Windows: `%USERPROFILE%\.gemini\antigravity-cli\settings.json`) and set `modelProvider` to `"gemini"`:

```json
{
  "modelProvider": "gemini"
}
```

Setting `GEMINI_API_KEY` alone has no effect without `"modelProvider": "gemini"`.

### Environment variables

Point `agy` at the local proxy and provide your Bonzai API key:

**macOS / Linux (`~/.zshrc` or `~/.bashrc`):**

```bash
export GOOGLE_GEMINI_BASE_URL="http://127.0.0.1:43191"
export GEMINI_API_KEY="your-bonzai-api-key"
```

**Windows (PowerShell):**

```powershell
$env:GOOGLE_GEMINI_BASE_URL = "http://127.0.0.1:43191"
$env:GEMINI_API_KEY = "your-bonzai-api-key"
```

Then start the CLI:

```bash
agy
```

The header should show **Gemini API key** instead of a Google account email.

To switch back to normal Google account sign-in later, remove `"modelProvider"` from `~/.gemini/antigravity-cli/settings.json` and unset `GOOGLE_GEMINI_BASE_URL`.

## 3. Verify and test

Run the proxy unit tests (Node 26 LTS, no API key required):

```bash
npm test
```

Check whether your installed `agy` still reproduces the SSE keepalive issue directly vs. through the proxy (uses a local mock server, no API key required):

```bash
npm run check:agy
npm run check:filtered
```

To check the `[DONE]` marker specifically:

```bash
node check-agy.mjs --done
node check-agy.mjs --done --filtered
```
