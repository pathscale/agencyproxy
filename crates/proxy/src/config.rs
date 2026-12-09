use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt, net::SocketAddr, path::PathBuf};
use thiserror::Error;

const MIN_AUTHENTICATION_KEY_BYTES: usize = 32;
const MAX_STDIN_CONFIG_BYTES: usize = 1024 * 1024;

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProxyConfig {
    pub connection: ConnectionConfig,
    #[serde(default)]
    pub provider_environment: BTreeMap<String, BTreeMap<String, String>>,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum ConnectionConfig {
    Unix {
        socket: PathBuf,
    },
    WebSocket {
        address: SocketAddr,
        authentication_key: String,
        #[serde(default)]
        allowed_origins: Vec<String>,
    },
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("could not read AgencyProxy config: {0}")]
    Read(#[source] std::io::Error),
    #[error("could not parse AgencyProxy config: {0}")]
    Parse(#[source] serde_json::Error),
    #[error("WebSocket address must be loopback, got {0}")]
    NonLoopback(SocketAddr),
    #[error(
        "WebSocket authentication key must contain at least {MIN_AUTHENTICATION_KEY_BYTES} URL-safe characters"
    )]
    WeakAuthenticationKey,
    #[error("allowed WebSocket origins must begin with http:// or https://, got {0}")]
    InvalidOrigin(String),
    #[error("unsupported provider in provider environment: {0}")]
    UnsupportedProvider(String),
    #[error("environment variable {variable} is not allowed for provider {provider}")]
    DisallowedEnvironmentVariable { provider: String, variable: String },
    #[error("environment variable {variable} has an invalid value for provider {provider}")]
    InvalidEnvironmentValue { provider: String, variable: String },
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProxyConfig")
            .field("connection", &self.connection)
            .field(
                "provider_environment",
                &RedactedProviderEnvironment(&self.provider_environment),
            )
            .finish()
    }
}

impl fmt::Debug for ConnectionConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unix { socket } => formatter
                .debug_struct("Unix")
                .field("socket", socket)
                .finish(),
            Self::WebSocket {
                address,
                allowed_origins,
                ..
            } => formatter
                .debug_struct("WebSocket")
                .field("address", address)
                .field("authentication_key", &"[REDACTED]")
                .field("allowed_origins", allowed_origins)
                .finish(),
        }
    }
}

struct RedactedProviderEnvironment<'a>(&'a BTreeMap<String, BTreeMap<String, String>>);

impl fmt::Debug for RedactedProviderEnvironment<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = self
            .0
            .iter()
            .map(|(provider, environment)| {
                (
                    provider,
                    environment
                        .keys()
                        .map(|variable| (variable, "[REDACTED]"))
                        .collect::<BTreeMap<_, _>>(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        redacted.fmt(formatter)
    }
}

impl ProxyConfig {
    /// Read and validate the config file, or stdin when `path` is `-`.
    ///
    /// This is one small blocking read once at startup, before any socket
    /// exists, so there is nothing for it to stall.
    /// It stays `async` so callers do not change.
    pub async fn read(path: &std::path::Path) -> Result<Self, ConfigError> {
        let bytes = if path == std::path::Path::new("-") {
            let stdin = std::io::stdin();
            read_stdin(stdin.lock())?
        } else {
            // Explicit file configs keep their existing full-file read behavior.
            std::fs::read(path).map_err(ConfigError::Read)?
        };
        let config: Self = serde_json::from_slice(&bytes).map_err(ConfigError::Parse)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        for (provider, environment) in &self.provider_environment {
            let allowed = allowed_environment_variables(provider)
                .ok_or_else(|| ConfigError::UnsupportedProvider(provider.clone()))?;
            for (variable, value) in environment {
                // Deprecated: `claude.ANTHROPIC_API_KEY` is still accepted, but
                // only as a fallback source for `claude-api`. It is never
                // applied to the subscription `claude` provider.
                let legacy_claude_key = provider == "claude" && variable == "ANTHROPIC_API_KEY";
                if !legacy_claude_key && !allowed.contains(&variable.as_str()) {
                    return Err(ConfigError::DisallowedEnvironmentVariable {
                        provider: provider.clone(),
                        variable: variable.clone(),
                    });
                }
                if value.is_empty() || value.contains('\0') {
                    return Err(ConfigError::InvalidEnvironmentValue {
                        provider: provider.clone(),
                        variable: variable.clone(),
                    });
                }
            }
        }
        let ConnectionConfig::WebSocket {
            address,
            authentication_key,
            allowed_origins,
        } = &self.connection
        else {
            return Ok(());
        };
        if !address.ip().is_loopback() {
            return Err(ConfigError::NonLoopback(*address));
        }
        if authentication_key.len() < MIN_AUTHENTICATION_KEY_BYTES
            || !authentication_key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(ConfigError::WeakAuthenticationKey);
        }
        if let Some(origin) = allowed_origins
            .iter()
            .find(|origin| !(origin.starts_with("https://") || origin.starts_with("http://")))
        {
            return Err(ConfigError::InvalidOrigin(origin.clone()));
        }
        Ok(())
    }
}

fn allowed_environment_variables(provider: &str) -> Option<&'static [&'static str]> {
    match provider {
        // Subscription Claude never receives a credential variable: the
        // proxy strips them so the OAuth login is always what bills.
        "claude" => Some(&["CLAUDE_CONFIG_DIR"]),
        // Same binary, billed to Anthropic API credits.
        "claude-api" => Some(&[
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_ADMIN_API_KEY",
            "ANTHROPIC_BASE_URL",
            "CLAUDE_CONFIG_DIR",
        ]),
        "codex" => Some(&[
            "CODEX_API_KEY",
            "OPENAI_API_KEY",
            "OPENAI_BASE_URL",
            "CODEX_HOME",
        ]),
        "copilot" => Some(&[
            "COPILOT_GITHUB_TOKEN",
            "GH_TOKEN",
            "GITHUB_TOKEN",
            "XDG_CONFIG_HOME",
        ]),
        "grok" => Some(&["XAI_API_KEY", "GROK_HOME"]),
        "gemini" => Some(&[
            "GEMINI_API_KEY",
            "GOOGLE_API_KEY",
            "HOME",
            "XDG_CONFIG_HOME",
            "AGY_ACCOUNT",
        ]),
        _ => None,
    }
}

fn read_stdin(mut input: impl std::io::Read) -> Result<Vec<u8>, ConfigError> {
    use std::io::Read as _;

    let mut bytes = Vec::new();
    input
        .by_ref()
        .take((MAX_STDIN_CONFIG_BYTES as u64) + 1)
        .read_to_end(&mut bytes)
        .map_err(ConfigError::Read)?;
    if bytes.len() > MAX_STDIN_CONFIG_BYTES {
        return Err(ConfigError::Read(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("AgencyProxy stdin config exceeds the {MAX_STDIN_CONFIG_BYTES}-byte limit"),
        )));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "0123456789abcdef0123456789abcdef";

    #[test]
    fn parses_each_connection_type() {
        let unix: ProxyConfig = serde_json::from_str(
            r#"{"connection":{"type":"unix","socket":"/tmp/agency-proxy.sock"}}"#,
        )
        .expect("Unix config should parse");
        assert!(matches!(unix.connection, ConnectionConfig::Unix { .. }));

        let web: ProxyConfig = serde_json::from_str(&format!(
            r#"{{"connection":{{"type":"web_socket","address":"127.0.0.1:17820","authenticationKey":"{KEY}","allowedOrigins":["https://agencyzero.example"]}}}}"#
        ))
        .expect("WebSocket config should parse");
        web.validate().expect("loopback WebSocket should validate");
    }

    #[test]
    fn rejects_unsupported_tls_fields_in_websocket_config() {
        let config = format!(
            r#"{{"connection":{{"type":"web_socket","address":"127.0.0.1:17820","authenticationKey":"{KEY}","tls":{{"certificates":["/path/cert.pem"],"privateKey":"/path/key.pem"}}}}}}"#
        );
        assert!(serde_json::from_str::<ProxyConfig>(&config).is_err());
    }

    #[test]
    fn bounds_stdin_config_without_truncating_at_the_limit() {
        let exact_limit = std::io::Cursor::new(vec![b' '; MAX_STDIN_CONFIG_BYTES]);
        assert_eq!(
            read_stdin(exact_limit)
                .expect("stdin at the limit should be accepted")
                .len(),
            MAX_STDIN_CONFIG_BYTES
        );

        let oversized = std::io::Cursor::new(vec![b' '; MAX_STDIN_CONFIG_BYTES + 1]);
        assert!(matches!(
            read_stdin(oversized),
            Err(ConfigError::Read(error)) if error.kind() == std::io::ErrorKind::InvalidData
        ));
    }

    #[test]
    fn rejects_public_or_unauthenticated_websocket_listeners() {
        let public = ProxyConfig {
            connection: ConnectionConfig::WebSocket {
                address: "0.0.0.0:17820".parse().expect("address should parse"),
                authentication_key: KEY.into(),
                allowed_origins: Vec::new(),
            },
            provider_environment: BTreeMap::new(),
        };
        assert!(matches!(
            public.validate(),
            Err(ConfigError::NonLoopback(_))
        ));

        let weak = ProxyConfig {
            connection: ConnectionConfig::WebSocket {
                address: "127.0.0.1:17820".parse().expect("address should parse"),
                authentication_key: "short".into(),
                allowed_origins: Vec::new(),
            },
            provider_environment: BTreeMap::new(),
        };
        assert!(matches!(
            weak.validate(),
            Err(ConfigError::WeakAuthenticationKey)
        ));
    }

    #[test]
    fn parses_and_validates_provider_environment() {
        let config: ProxyConfig = serde_json::from_str(
            r#"{"connection":{"type":"unix","socket":"/tmp/agency-proxy.sock"},"providerEnvironment":{"claude":{"ANTHROPIC_API_KEY":"claude-secret"},"codex":{"OPENAI_BASE_URL":"https://example.test"},"copilot":{"GH_TOKEN":"copilot-secret"},"grok":{"XAI_API_KEY":"grok-secret"}}}"#,
        )
        .expect("provider environment should parse");
        config
            .validate()
            .expect("allowed variables should validate");
        assert_eq!(config.provider_environment.len(), 4);
    }

    #[test]
    fn accepts_every_allowed_provider_environment_variable() {
        let provider_environment = ["claude", "claude-api", "codex", "copilot", "grok"]
            .into_iter()
            .map(|provider| {
                let environment = allowed_environment_variables(provider)
                    .expect("known provider should have allowed variables")
                    .iter()
                    .map(|variable| ((*variable).into(), "configured".into()))
                    .collect();
                (provider.into(), environment)
            })
            .collect();
        let config = ProxyConfig {
            connection: ConnectionConfig::Unix {
                socket: "/tmp/agency-proxy.sock".into(),
            },
            provider_environment,
        };

        config
            .validate()
            .expect("every allowlisted variable should validate");
    }

    #[test]
    fn rejects_unknown_provider_and_environment_variable() {
        let mut config: ProxyConfig = serde_json::from_str(
            r#"{"connection":{"type":"unix","socket":"/tmp/agency-proxy.sock"},"providerEnvironment":{"other":{"API_KEY":"secret"}}}"#,
        )
        .expect("config should parse before semantic validation");
        assert!(matches!(
            config.validate(),
            Err(ConfigError::UnsupportedProvider(provider)) if provider == "other"
        ));

        config.provider_environment = BTreeMap::from([(
            "claude".into(),
            BTreeMap::from([("UNSAFE_VARIABLE".into(), "secret".into())]),
        )]);
        assert!(matches!(
            config.validate(),
            Err(ConfigError::DisallowedEnvironmentVariable { provider, variable })
                if provider == "claude" && variable == "UNSAFE_VARIABLE"
        ));
    }

    #[test]
    fn rejects_empty_or_nul_provider_environment_values_without_exposing_them() {
        let mut config: ProxyConfig = serde_json::from_str(
            r#"{"connection":{"type":"unix","socket":"/tmp/agency-proxy.sock"}}"#,
        )
        .expect("config should parse");
        for value in [String::new(), "secret\0suffix".into()] {
            config.provider_environment = BTreeMap::from([(
                "claude".into(),
                BTreeMap::from([("ANTHROPIC_API_KEY".into(), value.clone())]),
            )]);
            let error = config.validate().expect_err("invalid value should fail");
            let message = error.to_string();
            assert!(matches!(
                error,
                ConfigError::InvalidEnvironmentValue { provider, variable }
                    if provider == "claude" && variable == "ANTHROPIC_API_KEY"
            ));
            if !value.is_empty() {
                assert!(!message.contains(&value));
            }
        }
    }

    #[test]
    fn debug_redacts_authentication_and_provider_credentials() {
        let config: ProxyConfig = serde_json::from_str(&format!(
            r#"{{"connection":{{"type":"web_socket","address":"127.0.0.1:17820","authenticationKey":"{KEY}"}},"providerEnvironment":{{"claude":{{"ANTHROPIC_API_KEY":"provider-secret"}}}}}}"#
        ))
        .expect("config should parse");
        let debug = format!("{config:?}");
        assert!(!debug.contains(KEY));
        assert!(!debug.contains("provider-secret"));
        assert_eq!(debug.matches("[REDACTED]").count(), 2);
    }

    #[test]
    fn rejects_unknown_top_level_fields() {
        assert!(serde_json::from_str::<ProxyConfig>(
            r#"{"connection":{"type":"unix","socket":"/tmp/agency-proxy.sock"},"providerEnvironmnt":{}}"#
        )
        .is_err());
    }
}
