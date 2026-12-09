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
in a file (see [Using with agent-secrets-cli](#using-with-agent-secrets-cli)
for a ready-made renderer):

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
is unsupported unless `providerEnvironment["claude-api"]` also carries an optional
`ANTHROPIC_ADMIN_API_KEY`. With it, the daemon queries Anthropic's Admin API
`cost_report` for the last 30 days (daily buckets) and returns `startingAt`,
`totalCostUsd30d`, `totalAmountRaw` and the raw `data` buckets. The key is passed to
`curl` over stdin (never argv) and is never given to a child `claude` run;
`ANTHROPIC_BASE_URL` is honoured if set.

`providerEnvironment.claude.ANTHROPIC_API_KEY` is deprecated. It is still
accepted as a fallback key for `claude-api` only (the daemon logs a one-time
note) and is never applied to the subscription `claude` provider.

`--config -` reads JSON to EOF from stdin and validates it before opening a
socket. The secret provider command above is a placeholder; use the approved
provider for the environment. Do not put config values in command arguments.

## Using with agent-secrets-cli

[`agent-secrets-cli`](https://github.com/pathscale/agent-secrets-cli)
(`cargo install agent-secrets-cli`) pairs with `agency-proxy` so provider API
keys reach the daemon over stdin and are never written to disk. Its
`render-agency-proxy-config` command looks up each secret and prints a complete
`agency-proxy` JSON config, including `providerEnvironment`, on stdout. Pipe it
into `agency-proxy --config -`:

```sh
agent-secrets-cli render-agency-proxy-config \
  --config prd \
  --socket /path/to/runtime.sock \
  --env claude-api:agent-accounts/ANTHROPIC_API_KEY \
  --env claude-api:agent-accounts/ANTHROPIC_ADMIN_API_KEY \
  | agency-proxy --config -
```

Each `--env <provider>:<secret-path>` maps a secret to the provider whose
environment receives it (here `ANTHROPIC_API_KEY` for `claude-api`, plus the
optional `ANTHROPIC_ADMIN_API_KEY` for cost reports). The key
exists only in the pipe and in the daemon's memory; it is not placed in command
arguments, shell history, or a config file.

## Publishing

The four crates share the workspace version in the root `Cargo.toml`; bump it
before publishing changed crate behavior. Run formatting, Clippy, tests, and
`cargo package --workspace` locally on the reviewed source. After rebase merge,
explicitly dispatch **Publish** from `master` to publish missing workspace
crates in dependency order. Publication does not run a separate remote CI gate.
All workflows are manual; merging to `master` starts nothing.
The repository must provide an Actions secret named
`CARGO_REGISTRY_TOKEN` with permission to publish all four crates.

## CLI client

`agency-proxy-cli` talks to a running `agency-proxy` daemon over its Unix socket,
so scripts and other apps do not need to implement the framed protocol. The socket
comes from `--socket` or `AZ_PROXY_SOCKET`, and defaults to the AgencyZero runtime
socket.

```sh
agency-proxy-cli providers            # installed, auth state, models with billing
agency-proxy-cli usage --json
agency-proxy-cli spend                # current UTC month spend (terminal summary)
agency-proxy-cli spend --json         # current UTC month spend as JSON
agency-proxy-cli spend --from 2026-12-01 --to 2026-12-09
agency-proxy-cli runs
echo "Summarize this repo" | agency-proxy-cli run --provider claude-api
agency-proxy-cli run --provider claude "Explain src/main.rs" --permission read_only
agency-proxy-cli run --provider gemini --model gemini-2.5-pro --json "Hello"
agency-proxy-cli cancel <run-id>
```

`run` streams text to stdout (or NDJSON events with `--json`), prints errors to
stderr, and exits non-zero if the run fails.

Live steering: start an interactive run detached, then attach to its events and
inject follow-up messages from other processes.

```sh
id=$(agency-proxy-cli run --provider claude-api --interactive --detach "Refactor the parser")
agency-proxy-cli run --interactive --detach --json "Refactor the parser"   # {"runId":"..."}
agency-proxy-cli attach "$id"                      # stream events from the start
agency-proxy-cli attach "$id" --after 42 --json    # replay only events after sequence 42
agency-proxy-cli inject "$id" "Also update the tests"
echo "Stop and summarize" | agency-proxy-cli inject "$id"
```

`--detach` prints the run id (or `{"runId":"..."}` with `--json`) and exits 0
without attaching. `attach` accepts `--after <sequence>` (default 0) and
`--json`, and streams with the same output rules as `run`. `inject` reads the
message from stdin when it is omitted or `-`, and sends it with a unique
idempotency key.

### Interactive `connect`

`connect <run-id>` attaches to a run like `attach`, but also reads stdin so you
can steer it live. Text chunks go to stdout; tool, state and approval notices go
to stderr. `--after <sequence>` (default 0) replays only later events.

- Any non-empty line is sent as `InjectMessage` to the live run.
- While an approval is pending, `y`/`allow` allows once, `a`/`similar` allows
  similar requests, and `n`/`deny` denies.
- `/cancel` cancels the run on the daemon.
- Ctrl+C or EOF on stdin detaches without cancelling the daemon run, prints a
  short note to stderr, and exits 0.
- Exits 0 when the run finishes and non-zero when it fails.

```sh
agency-proxy-cli connect "$id"
agency-proxy-cli connect "$id" --after 42
```

### `@path` file inlining

The `run` prompt, the `run --system` prompt and the `inject` message accept
`@path` to read a UTF-8 file as the text. A leading `@@` is an escape: it is
stripped to one `@` and the rest is used literally.

```sh
agency-proxy-cli run "@prompt.md" --system "@system.md"
agency-proxy-cli inject "$id" "@followup.txt"
agency-proxy-cli run "@@mention is literal"     # sends "@mention is literal"
```

### Shell completions

`completions <shell>` writes completions for `agency-proxy-cli` to stdout. Shells:
`bash`, `zsh`, `fish`, `powershell`, `elvish`.

```sh
agency-proxy-cli completions zsh > ~/.zfunc/_agency-proxy-cli
agency-proxy-cli completions bash > /etc/bash_completion.d/agency-proxy-cli
agency-proxy-cli completions fish > ~/.config/fish/completions/agency-proxy-cli.fish
```
