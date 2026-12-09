# AgencyProxy

AgencyProxy is the small, headless owner of live coding-agent processes and
sessions. AgencyZero connects to it instead of launching providers directly,
so the desktop UI can restart without interrupting active work.

This repository intentionally does not depend on AgencyZero. Headless installs
ship only the proxy executable. AgencyZero desktop releases will bundle a
pinned AgencyProxy binary and consume the versioned protocol crate.

## Boundary

- AgencyProxy owns provider processes, live sessions, cancellation, injection,
  approvals, and replay state. It does not own AgencyZero projects, settings,
  messages, or the product database.
- Unix IPC uses owner-only runtime-directory and socket permissions.
- The optional WebSocket listener binds only to a loopback address, requires a
  URL-safe authentication key, and exposes the same narrow run-control surface
  as nine MCP tools. Proxy lifecycle control is intentionally not exposed.
- Versioned JSON frames with request IDs, stable run IDs, event sequence
  numbers, and explicit acknowledgement cursors.

## Local development

```sh
cargo test --workspace
cargo run -p agency-proxy -- --socket /tmp/agencyproxy-dev/agent.sock
```

`--socket` remains the compatibility/default Unix transport. A JSON config can
select the transport instead:

```json
{
  "connection": {
    "type": "web_socket",
    "address": "127.0.0.1:17820",
    "authenticationKey": "replace-with-at-least-32-url-safe-characters",
    "allowedOrigins": ["https://agencyzero.example"]
  }
}
```

Run it with `agency-proxy --config /path/to/agency-proxy.json`. The WebSocket
listener serves plain `ws://`; terminate TLS at a trusted edge proxy when an
HTTPS-hosted frontend needs `wss://`. Browser clients authenticate with the
WebSocket subprotocol `agency-proxy.<authenticationKey>`.

For a credential-bearing config, send its JSON over stdin instead of saving it
in a file:

```sh
your-secret-provider render-config | agency-proxy --config -
```

The config can carry provider-specific credentials that the daemon applies to
probes, runs, and session interruption without returning them over IPC:

```json
{"connection":{"type":"unix","socket":"/path/to/agent.sock"},"providerEnvironment":{"claude-api":{"ANTHROPIC_API_KEY":"..."}}}
```

### Providers

| Provider id | Binary | Billing | Required env |
|---|---|---|---|
| `claude` | `claude` | Claude subscription (OAuth login) | none; `ANTHROPIC_API_KEY` and `ANTHROPIC_AUTH_TOKEN` are stripped from the child |
| `claude-api` | `claude` | Anthropic API credits | `ANTHROPIC_API_KEY` in `providerEnvironment["claude-api"]` (`ANTHROPIC_BASE_URL` optional) |
| `codex` | `codex` | Codex login or API key | optional `CODEX_API_KEY` / `OPENAI_API_KEY` |
| `copilot` | `copilot` | GitHub Copilot | optional `COPILOT_GITHUB_TOKEN` / `GH_TOKEN` / `GITHUB_TOKEN` |
| `grok` | `grok` | Grok login or API key | optional `XAI_API_KEY` |
| `gemini` | `agy` | Google login | optional `GEMINI_API_KEY` / `GOOGLE_API_KEY` |

`ProbeProviders` reports `claude` and `claude-api` separately. Each entry has an
`authMethod` (`subscription` or `api_key`) and a `models` list of
`{ id, label, billing }` where `billing` is `subscription` or `api`, so a client
can show which models run on which billing. `claude-api` reports `logged_out`
with a login hint until a key is configured. `ReadAccountUsage` for `claude-api`
is unsupported because the Claude CLI does not expose the API credit balance.

`providerEnvironment.claude.ANTHROPIC_API_KEY` is deprecated. It is still
accepted as a fallback key for `claude-api` only (the daemon logs a one-time
note) and is never applied to the subscription `claude` provider.

`--config -` reads JSON to EOF from stdin and validates it before opening a
socket. The secret provider command above is a placeholder; use the approved
provider for the environment. Do not put config values in command arguments.

## Publishing

The three crates share the workspace version in the root `Cargo.toml`; bump it
before publishing changed crate behavior. Run formatting, Clippy, tests, and
`cargo package --workspace` locally on the reviewed source. After rebase merge,
explicitly dispatch **Publish** from `master` to publish missing workspace
crates in dependency order. Publication does not run a separate remote CI gate.
All workflows are manual; merging to `master` starts nothing.
The repository must provide an Actions secret named
`CARGO_REGISTRY_TOKEN` with permission to publish all three crates.

## Build status

Temporarily broken for outside builds: this depends on private crates (`ekojit`, `ps-codegen`, and the crates.vip registry) that will be open sourced later. Until then it only builds inside the PathScale workspace with those checkouts next to it.

## CLI client

`agency-proxy-cli` talks to a running `agency-proxy` daemon over its Unix socket,
so scripts and other apps do not need to implement the framed protocol. The socket
comes from `--socket` or `AZ_PROXY_SOCKET`, and defaults to the AgencyZero runtime
socket.

```sh
agency-proxy-cli providers            # installed, auth state, models with billing
agency-proxy-cli usage --json
agency-proxy-cli runs
echo "Summarize this repo" | agency-proxy-cli run --provider claude-api
agency-proxy-cli run --provider claude "Explain src/main.rs" --permission read_only
agency-proxy-cli run --provider gemini --model gemini-2.5-pro --json "Hello"
agency-proxy-cli cancel <run-id>
```

`run` streams text to stdout (or NDJSON events with `--json`), prints errors to
stderr, and exits non-zero if the run fails.
