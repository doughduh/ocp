# ocp

Tiny authenticated relay and per-IP quota pool for OpenCode's free models.

Keep T3 Code, OpenCode, your files, tools, and git on your strong machine. Run
`ocp.py` on a weak second machine (or several) and point OpenCode's model API at
it, so model HTTP requests leave through the weak machine's IP and use that
IP's free quota. Only model traffic crosses the tunnel; the heavy work stays
local.

`ocp.py` uses only the Python standard library (Python 3.10+).

## How it works

- **Relay mode:** run `ocp.py` on the weak machine. It listens on loopback and
  forwards `/v1/*` to `https://opencode.ai/inference/openai/v1` through that
  machine's internet connection. Client credentials are stripped before the
  request goes upstream, so the anonymous free tier is used.
- **Pool mode:** run one coordinator with `--relay https://weak1... --relay
  https://weak2...`. Requests are spread across the local upstream IP (unless
  `--no-local`) and the remote relays, one lane per egress IP. `429` responses
  cool that lane using `Retry-After` (clamped to at most 15 minutes); `5xx`,
  timeouts, and connection errors cool it for 15 seconds; requests fail over to
  the next ready lane. When all lanes are cooling down, `/v1/*` returns `429` or
  `503` with `Retry-After`.

## Security (read this before exposing it)

Cloudflare Tunnel is transport, **not authentication**. A `trycloudflare.com`
quick-tunnel URL is public to anyone who gets it, and Cloudflare Tunnel alone
does not stop requests from reaching `ocp`. `ocp` therefore requires a bearer
token on every `/v1/*` request, binds to `127.0.0.1` by default, and never runs
as an open proxy.

- **`ocp` itself speaks plain HTTP only.** Always put it behind a TLS
  terminator (Cloudflare Tunnel, `tailscale serve`, or a local reverse proxy)
  and never bind it directly to a public or untrusted network. Non-loopback
  `http://` upstream/relay URLs are rejected so bearer tokens and prompts are
  not sent in cleartext.
- If `OCP_TOKEN` / `--token` is unset, `ocp` generates a random token at startup
  and prints it; copy that token into your OpenCode config. Tokens must be at
  least 16 printable ASCII characters without spaces.
- Use a long random token (`openssl rand -hex 32`) and pass it via `OCP_TOKEN`
  rather than `--token` so it does not show up in the process list.
- For a fixed hostname, add a **Cloudflare Zero Trust Access** application
  allowing only your account, and optionally a Cloudflare WAF/rate-limit rule.
- Without Cloudflare Access, the token is the only gate. Anyone who learns it
  can spend the weak machine's quota and relay requests through it. Rotate it if
  leaked.
- `/health` is public and returns `{"ok":true}`; lane cooldowns are only
  included when the request has a valid token.
- `ocp` only forwards `/v1` and `/v1/*`, rejects path traversal and encoded
  paths, caps request bodies (32 MiB by default), limits concurrent
  connections, times out idle clients, strips hop-by-hop headers, and strips
  client `Authorization`, `X-OCP-Token`, `X-Api-Key`, `Cookie`, `CF-*`,
  `X-Forwarded-*`, `Forwarded`, `Via`, path-rewrite, and method-override headers
  before the upstream request.
- On a relay, the same configured token is accepted via either `Authorization`
  or `X-OCP-Token`. A coordinator's `--relay-token` is therefore also a valid
  direct client token for that relay; keep it separate from the main OpenCode
  token and treat it as a bearer secret.
- Hop-by-hop response headers, `Server`, and conflicting `Content-Length`
  headers are dropped; other upstream response headers pass through.
- Free-tier upstream requests are anonymous. `ocp` intentionally does not
  forward your OpenCode account token to the upstream.

## Single weak relay (simplest)

On the weak machine:

```bash
export OCP_TOKEN="$(openssl rand -hex 32)"
python3 ocp.py --host 127.0.0.1 --port 8787
```

Or omit `OCP_TOKEN` and copy the token `ocp` prints at startup. Check it:

```bash
curl -s http://127.0.0.1:8787/health
curl -s -H "Authorization: Bearer $OCP_TOKEN" http://127.0.0.1:8787/v1/models
```

Expose it to the main machine with one of:

**Cloudflare quick tunnel** (changes on restart, public URL, token still required):

```bash
cloudflared tunnel --url http://127.0.0.1:8787
```

Use the printed `https://<random>.trycloudflare.com` as the base origin; the
API base URL is `https://<random>.trycloudflare.com/v1`.

**Cloudflare named tunnel + Access** (stable hostname, recommended):

Point your named tunnel's ingress at `http://127.0.0.1:8787`, run it with
`cloudflared tunnel run`, and add a Zero Trust Access application for that
hostname allowing only your email/account.

**Tailscale** (no public URL):

```bash
tailscale serve --bg http://127.0.0.1:8787
```

Then use `https://<machine>.<tailnet>.ts.net/v1` from your main machine.

## OpenCode configuration

OpenCode v2.x uses `providers` / `package` / `settings` (the old v1
`provider` / `npm` / `options` fields are different). Put this in
`~/.config/opencode/opencode.json` or a project `opencode.json` on the main
machine.

### Option A: custom `ocp` provider

This keeps the split clean: only chat completions for the configured models go
through `ocp`.

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "model": "ocp/deepseek-v4.1-flash-free",
  "providers": {
    "ocp": {
      "name": "ocp",
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": {
        "baseURL": "https://<tunnel-host>/v1",
        "apiKey": "{env:OCP_TOKEN}"
      },
      "models": {
        "big-pickle": { "name": "Big Pickle" },
        "deepseek-v4.1-flash-free": { "name": "DeepSeek V4.1 Flash Free" }
      }
    }
  }
}
```

OpenCode v2 resolves `{env:OCP_TOKEN}` in its shared background service, not in
the shell that launches the TUI or T3 Code. Set it there and restart the
service if it is already running:

```bash
opencode service set env OCP_TOKEN "<your-ocp-token>"
opencode service restart
```

Alternatively put the literal token in `apiKey` and `chmod 600` the config.
You can add any model ID from `GET https://opencode.ai/inference/openai/v1/models`
under `models`.

### Option B: override the built-in `opencode` provider

This keeps the existing `opencode/*` model IDs, which is useful if T3 Code
already has those cached.

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "providers": {
    "opencode": {
      "settings": {
        "baseURL": "https://<tunnel-host>/v1",
        "apiKey": "{env:OCP_TOKEN}"
      }
    }
  }
}
```

Note: some OpenCode internal requests (such as session-title generation) call
`/v1/responses`, and the anonymous free upstream rejects that endpoint with
`401`; the main free chat models use `/v1/chat/completions`.

### Verify on the main machine

```bash
opencode models | grep -E '^(ocp|opencode)/'
curl -s -H "Authorization: Bearer <your-ocp-token>" https://<tunnel-host>/v1/models | head
```

## T3 Code

T3 Code keeps using its local OpenCode provider; don't point T3 Code's
`serverUrl` at the weak machine. Change only OpenCode's provider config above,
then refresh/reconnect the OpenCode provider in T3 Code so it picks up the
model list. If T3 Code only shows built-in `opencode/*` IDs, use Option B.

## Pool mode (multiple weak machines)

On each weak machine, run a relay with the same shared relay token:

```bash
export OCP_TOKEN="<shared-relay-token>"
python3 ocp.py --host 127.0.0.1 --port 8787
```

Tunnel each one. On the main machine run a coordinator that talks to those
relays (and, unless you pass `--no-local`, also uses the main machine's own IP
as one lane):

```bash
export OCP_TOKEN="<token-for-main-opencode>"
python3 ocp.py \
  --host 127.0.0.1 --port 8787 \
  --no-local \
  --relay https://weak1.trycloudflare.com \
  --relay https://weak2.trycloudflare.com \
  --relay-token "<shared-relay-token>"
```

Point OpenCode on the main machine at `http://127.0.0.1:8787/v1`. The
coordinator sends `X-OCP-Token` to each relay lane; relays accept it, strip it,
and forward anonymously upstream. All `/v1/*` requests, including `/v1/models`,
use ready lanes and return `429`/`503` with `Retry-After` when every lane is
cooling down. Check lane cooldowns with:

```bash
curl -s -H "Authorization: Bearer $OCP_TOKEN" http://127.0.0.1:8787/health
```

`--relay` requires `--relay-token`; each relay URL must be an origin optionally
ending in `/v1` (and must use `https`, except for loopback addresses).
`--no-local` requires at least one `--relay`.

## Options

| Flag | Env | Default | Purpose |
| --- | --- | --- | --- |
| `--host` | `OCP_HOST` | `127.0.0.1` | Listen address |
| `--port` | `OCP_PORT` | `8787` | Listen port |
| `--upstream` | `OCP_UPSTREAM` | `https://opencode.ai/inference/openai/v1` | Local upstream API base |
| `--token` | `OCP_TOKEN` | generated | Bearer token clients must send |
| `--relay URL` | — | none | Remote `ocp` relay lane (repeatable; origin or `/v1`) |
| `--relay-token` | `OCP_RELAY_TOKEN` | none | Token sent to `--relay` lanes (required with `--relay`) |
| `--no-local` | — | off | Use only `--relay` lanes (requires `--relay`) |
| `--timeout` | `OCP_TIMEOUT` | `600` | Upstream socket timeout (seconds) |
| `--client-timeout` | `OCP_CLIENT_TIMEOUT` | `30` | Client connection timeout (seconds) |
| `--max-body` | `OCP_MAX_BODY` | `33554432` | Maximum request body bytes |
| `--max-connections` | `OCP_MAX_CONNECTIONS` | `128` | Maximum concurrent connections |
| `--quiet` | — | off | Disable request logging |
| `--version` | — | — | Print version and exit |

## Tests

```bash
python3 -m unittest -v test_ocp.py
```

The tests cover auth, header stripping, body framing, chunked requests,
streaming responses, timeouts/errors, 429 passthrough, pool rotation/failover/
cooldown, coordinator-to-relay auth, and path validation.
