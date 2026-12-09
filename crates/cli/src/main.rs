//! Thin command-line client for a running `agency-proxy` daemon.

use agency_proxy_client::{
    Client,
    broadcast::{self, RecvError},
};
use agency_proxy_protocol::{
    ClientMessage, ProviderStatus, RunEvent, RunId, RunRequest, ServerFrame, ServerResponse,
};
use clap::{Parser, Subcommand};
use nagoya::reactor::Reactor;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    path::PathBuf,
    process::ExitCode,
    time::{SystemTime, UNIX_EPOCH},
};

const MAX_SOCKET_PATH_BYTES: usize = 100;
const APP_DIR: &str = "com.pathscale.agencyzero/agency-proxy";

#[derive(Parser)]
#[command(name = "agency-proxy-cli", version, about)]
struct Args {
    /// Unix socket of the running daemon.
    #[arg(long, global = true, env = "AZ_PROXY_SOCKET")]
    socket: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Probe installed providers, their auth state and models.
    Providers {
        #[arg(long)]
        json: bool,
    },
    /// Read account usage for every provider.
    Usage {
        #[arg(long)]
        json: bool,
    },
    /// Show API spend over a date range (defaults to the current UTC month).
    Spend {
        /// Provider id (defaults to claude-api).
        #[arg(long, default_value = "claude-api")]
        provider: String,
        /// Start date/time (YYYY-MM-DD or RFC3339 UTC; defaults to 1st of current UTC month).
        #[arg(long)]
        from: Option<String>,
        /// End date/time inclusive (YYYY-MM-DD or RFC3339 UTC; defaults to today UTC).
        #[arg(long)]
        to: Option<String>,
        /// Emit machine-readable JSON output.
        #[arg(long)]
        json: bool,
    },
    /// List runs known to the daemon.
    Runs {
        #[arg(long)]
        json: bool,
    },
    /// Start a run and stream its output.
    Run(Box<RunArgs>),
    /// Attach to an existing run and stream its events.
    Attach {
        run_id: String,
        /// Replay events after this sequence number.
        #[arg(long, default_value_t = 0)]
        after: u64,
        /// Emit every run event as NDJSON.
        #[arg(long)]
        json: bool,
    },
    /// Inject a message into an interactive run.
    Inject {
        run_id: String,
        /// Message text; read from stdin when omitted or "-".
        message: Option<String>,
    },
    /// Cancel a run.
    Cancel { run_id: String },
}

#[derive(clap::Args)]
struct RunArgs {
    #[arg(long, default_value = "claude-api")]
    provider: String,
    /// Model id; empty selects the provider default.
    #[arg(long, default_value = "")]
    model: String,
    /// read_only, plan, edit, auto or bypass.
    #[arg(long, default_value = "auto")]
    permission: String,
    #[arg(long)]
    effort: Option<String>,
    #[arg(long)]
    system: Option<String>,
    /// Working directory (defaults to the current one).
    #[arg(long)]
    cwd: Option<PathBuf>,
    /// Extra workspace directory (repeatable).
    #[arg(long = "add-dir")]
    add_dir: Vec<PathBuf>,
    #[arg(long)]
    resume: Option<String>,
    #[arg(long)]
    run_id: Option<String>,
    /// Keep the run open for live steering with `inject`.
    #[arg(long)]
    interactive: bool,
    /// Start the run, print its run id and exit without attaching.
    #[arg(long)]
    detach: bool,
    /// Emit every run event as NDJSON.
    #[arg(long)]
    json: bool,
    /// Prompt text; read from stdin when omitted or "-".
    prompt: Option<String>,
}

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn default_socket() -> Result<PathBuf, String> {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let base = if cfg!(target_os = "macos") {
        home.ok_or("HOME is not set")?
            .join("Library/Application Support")
    } else {
        match std::env::var_os("XDG_CONFIG_HOME").filter(|value| !value.is_empty()) {
            Some(dir) => PathBuf::from(dir),
            None => home.ok_or("HOME is not set")?.join(".config"),
        }
    };
    let path = base.join(APP_DIR).join("runtime.sock");
    if path.as_os_str().len() <= MAX_SOCKET_PATH_BYTES {
        return Ok(path);
    }
    let hash = fnv1a(path.to_string_lossy().as_bytes());
    Ok(std::env::temp_dir()
        .join(format!("azp-{hash:016x}"))
        .join("runtime.sock"))
}

macro_rules! print_json {
    ($value:expr) => {
        println!(
            "{}",
            serde_json::to_string_pretty($value).map_err(|error| error.to_string())?
        )
    };
}

fn provider_line(status: &ProviderStatus) -> String {
    let mut line = format!(
        "{} installed={} auth_state={} auth_method={}",
        status.provider,
        status.installed,
        status.auth_state,
        status.auth_method.as_deref().unwrap_or("-")
    );
    if !status.models.is_empty() {
        let models: Vec<String> = status
            .models
            .iter()
            .map(|model| format!("{} [{}]", model.id, model.billing))
            .collect();
        line.push_str(&format!(" models={}", models.join(", ")));
    }
    line
}

async fn request(client: &Client, message: ClientMessage) -> Result<ServerResponse, String> {
    match client.request(message).await.map_err(|e| e.to_string())? {
        ServerResponse::Error { code, message } => Err(format!("{code:?}: {message}")),
        response => Ok(response),
    }
}

fn unique_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("cli-{nanos:x}-{}", std::process::id())
}

fn read_text(arg: Option<String>, what: &str) -> Result<String, String> {
    match arg.as_deref() {
        Some(text) if text != "-" => Ok(text.to_owned()),
        _ => {
            let mut text = String::new();
            std::io::stdin()
                .read_to_string(&mut text)
                .map_err(|error| format!("could not read {what} from stdin: {error}"))?;
            Ok(text)
        }
    }
}

async fn run(client: &Client, args: RunArgs) -> Result<ExitCode, String> {
    let prompt = read_text(args.prompt, "prompt")?;
    let cwd = match args.cwd {
        Some(dir) => dir,
        None => std::env::current_dir().map_err(|error| error.to_string())?,
    };
    let mut roots = vec![cwd.to_string_lossy().into_owned()];
    roots.extend(
        args.add_dir
            .iter()
            .map(|d| d.to_string_lossy().into_owned()),
    );
    let run_id = RunId(args.run_id.unwrap_or_else(unique_id));
    let request_body = RunRequest {
        provider: args.provider,
        model: args.model,
        prompt,
        is_command: false,
        system: args.system,
        permission: args.permission,
        effort: args.effort,
        extra_thinking: None,
        approvals: false,
        interactive: args.interactive,
        workspace_roots: roots,
        resume_session_id: args.resume,
        binary: None,
        environment: BTreeMap::new(),
        unchecked_args: Vec::new(),
        metadata: BTreeMap::new(),
    };
    let events = client.subscribe();
    request(
        client,
        ClientMessage::StartRun {
            idempotency_key: format!("start-{}", run_id.0),
            run_id: run_id.clone(),
            request: Box::new(request_body),
        },
    )
    .await?;
    if args.detach {
        if args.json {
            println!("{}", serde_json::json!({ "runId": run_id.0 }));
        } else {
            println!("{}", run_id.0);
        }
        return Ok(ExitCode::SUCCESS);
    }
    stream_run(client, events, run_id, 0, args.json).await
}

/// Attach to a run and print its events until it finishes or fails.
///
/// `events` must have been subscribed before the run was started or attached so
/// no frame is lost between the attach acknowledgement and the first receive.
async fn stream_run(
    client: &Client,
    mut events: broadcast::Receiver<ServerFrame>,
    run_id: RunId,
    after_sequence: u64,
    json: bool,
) -> Result<ExitCode, String> {
    request(
        client,
        ClientMessage::AttachRun {
            run_id: run_id.clone(),
            after_sequence,
        },
    )
    .await?;
    let mut stdout = std::io::stdout();
    loop {
        let frame = match events.recv().await {
            Ok(frame) => frame,
            Err(RecvError::Lagged(missed)) => {
                eprintln!("warning: missed {missed} event(s)");
                continue;
            }
            Err(RecvError::Closed) => return Err("connection closed before the run ended".into()),
        };
        let ServerFrame::Event {
            run_id: event_run,
            event,
            ..
        } = frame
        else {
            continue;
        };
        if event_run != run_id {
            continue;
        }
        if json {
            let line = serde_json::to_string(&event).map_err(|error| error.to_string())?;
            let _ = writeln!(stdout, "{line}");
            let _ = stdout.flush();
        }
        match event {
            RunEvent::Text(chunk) if !json => {
                let _ = stdout.write_all(chunk.as_bytes());
                let _ = stdout.flush();
            }
            RunEvent::Error(message) if !json => eprintln!("error: {message}"),
            RunEvent::Finished(_) => {
                if !json {
                    let _ = writeln!(stdout);
                }
                return Ok(ExitCode::SUCCESS);
            }
            RunEvent::Failed(message) => {
                eprintln!("run failed: {message}");
                return Ok(ExitCode::FAILURE);
            }
            _ => {}
        }
    }
}

fn current_utc_ymd() -> (i64, i64, i64) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let z = (secs / 86_400) as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    (year, month, day)
}

fn normalize_date_bound(
    flag: &str,
    value: &str,
    end_of_day: bool,
) -> Result<(String, String), String> {
    let bytes = value.as_bytes();
    let is_ymd = bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit);
    if is_ymd {
        let month = value[5..7].parse::<u8>().unwrap_or(0);
        let day = value[8..10].parse::<u8>().unwrap_or(0);
        if (1..=12).contains(&month) && (1..=31).contains(&day) {
            let rfc = if end_of_day {
                format!("{value}T23:59:59Z")
            } else {
                format!("{value}T00:00:00Z")
            };
            return Ok((value.to_owned(), rfc));
        }
    }
    let is_rfc3339 = bytes.len() >= 20
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[10] == b'T'
        && bytes[13] == b':'
        && bytes[16] == b':'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit);
    if is_rfc3339 {
        return Ok((value.to_owned(), value.to_owned()));
    }
    Err(format!(
        "invalid {flag} '{value}': expected YYYY-MM-DD or RFC3339 UTC timestamp"
    ))
}

async fn spend(
    client: &Client,
    provider_id: &str,
    from_arg: Option<&str>,
    to_arg: Option<&str>,
    json: bool,
) -> Result<ExitCode, String> {
    let (year, month, day) = current_utc_ymd();
    let (from_label, from_rfc) = match from_arg {
        Some(value) => normalize_date_bound("--from", value, false)?,
        None => {
            let ymd = format!("{year:04}-{month:02}-01");
            (ymd.clone(), format!("{ymd}T00:00:00Z"))
        }
    };
    let (to_label, to_rfc) = match to_arg {
        Some(value) => normalize_date_bound("--to", value, true)?,
        None => {
            let ymd = format!("{year:04}-{month:02}-{day:02}");
            (ymd.clone(), format!("{ymd}T23:59:59Z"))
        }
    };
    if from_rfc > to_rfc {
        return Err(format!("--from ({from_label}) is after --to ({to_label})"));
    }

    let ServerResponse::AccountUsage { providers } =
        request(client, ClientMessage::ReadAccountUsage).await?
    else {
        return Err("unexpected response to ReadAccountUsage".into());
    };
    let entry = providers
        .into_iter()
        .find(|entry| entry.provider == provider_id)
        .ok_or_else(|| format!("unknown provider '{provider_id}'"))?;
    if let Some(error) = entry.error {
        return Err(format!("{provider_id}: {error}"));
    }
    let Some(usage) = entry.usage else {
        if entry.supported {
            return Err(format!("{provider_id}: no usage data returned"));
        }
        return Err(format!("{provider_id}: spend reporting is not supported"));
    };

    let mut total_cents = 0.0_f64;
    let mut non_usd_or_unparsed = false;
    let mut matched_buckets = Vec::new();
    for bucket in usage
        .get("data")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
    {
        let in_range = bucket
            .get("starting_at")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|ts| ts >= from_rfc.as_str() && ts <= to_rfc.as_str());
        if !in_range {
            continue;
        }
        matched_buckets.push(bucket.clone());
        for result in bucket
            .get("results")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(amount) = result.get("amount") else {
                continue;
            };
            let parsed = match amount {
                serde_json::Value::String(text) => text.trim().parse::<f64>().ok(),
                serde_json::Value::Number(number) => number.as_f64(),
                _ => None,
            };
            let currency = result
                .get("currency")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("USD");
            match parsed {
                Some(cents) if currency.eq_ignore_ascii_case("USD") => total_cents += cents,
                _ => non_usd_or_unparsed = true,
            }
        }
    }

    let total_usd = total_cents / 100.0;
    let days = matched_buckets.len();
    if json {
        let payload = serde_json::json!({
            "provider": provider_id,
            "from": from_label,
            "to": to_label,
            "currency": "USD",
            "totalUsd": (total_usd * 100.0).round() / 100.0,
            "days": days,
            "nonUsdOrUnparsedAmountsExcluded": non_usd_or_unparsed,
            "buckets": matched_buckets,
        });
        print_json!(&payload);
    } else {
        let day_word = if days == 1 { "day" } else { "days" };
        println!(
            "{provider_id}  {from_label}..{to_label}  ${total_usd:.2} USD  ({days} {day_word})"
        );
        if non_usd_or_unparsed {
            eprintln!("note: non-USD or unparsed amounts were excluded from the USD total");
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn execute(client: &Client, command: Command) -> Result<ExitCode, String> {
    match command {
        Command::Providers { json } => {
            let ServerResponse::Providers { providers } =
                request(client, ClientMessage::ProbeProviders).await?
            else {
                return Err("unexpected response to ProbeProviders".into());
            };
            if json {
                print_json!(&providers);
            } else {
                for status in &providers {
                    println!("{}", provider_line(status));
                }
            }
        }
        Command::Usage { json } => {
            let ServerResponse::AccountUsage { providers } =
                request(client, ClientMessage::ReadAccountUsage).await?
            else {
                return Err("unexpected response to ReadAccountUsage".into());
            };
            if json {
                print_json!(&providers);
            } else {
                for entry in &providers {
                    let state = match (&entry.error, &entry.usage) {
                        (Some(error), _) => format!("error: {error}"),
                        (None, Some(usage)) => usage.to_string(),
                        (None, None) if entry.supported => "no usage reported".into(),
                        (None, None) => "unsupported".into(),
                    };
                    println!("{}: {state}", entry.provider);
                }
            }
        }
        Command::Spend {
            provider,
            from,
            to,
            json,
        } => {
            return spend(client, &provider, from.as_deref(), to.as_deref(), json).await;
        }
        Command::Runs { json } => {
            let ServerResponse::Runs { runs } = request(client, ClientMessage::ListRuns).await?
            else {
                return Err("unexpected response to ListRuns".into());
            };
            if json {
                print_json!(&runs);
            } else {
                for run in &runs {
                    println!(
                        "{} {:?} provider={} model={}",
                        run.run_id.0, run.state, run.provider, run.model
                    );
                }
            }
        }
        Command::Run(args) => return run(client, *args).await,
        Command::Attach {
            run_id,
            after,
            json,
        } => {
            let events = client.subscribe();
            return stream_run(client, events, RunId(run_id), after, json).await;
        }
        Command::Inject { run_id, message } => {
            let body = read_text(message, "message")?;
            request(
                client,
                ClientMessage::InjectMessage {
                    idempotency_key: format!("inject-{}", unique_id()),
                    run_id: RunId(run_id),
                    body,
                },
            )
            .await?;
        }
        Command::Cancel { run_id } => {
            request(
                client,
                ClientMessage::CancelRun {
                    idempotency_key: format!("cancel-{run_id}"),
                    run_id: RunId(run_id),
                },
            )
            .await?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    let args = Args::parse();
    let socket = match args.socket.map_or_else(default_socket, Ok) {
        Ok(socket) => socket,
        Err(error) => {
            eprintln!("agency-proxy-cli: {error}");
            return ExitCode::FAILURE;
        }
    };
    let reactor = match Reactor::start() {
        Ok(reactor) => reactor,
        Err(error) => {
            eprintln!("agency-proxy-cli: could not start reactor: {error:?}");
            return ExitCode::FAILURE;
        }
    };
    let handle = reactor.handle();
    let result = nagoya::block_on(async {
        let client = Client::connect(&socket, &handle)
            .await
            .map_err(|error| format!("could not connect to {}: {error}", socket.display()))?;
        execute(&client, args.command).await
    });
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("agency-proxy-cli: {error}");
            ExitCode::FAILURE
        }
    }
}
