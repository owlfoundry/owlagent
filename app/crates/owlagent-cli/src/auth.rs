use super::print_json;
use anyhow::{Context, Result, bail, ensure};
use clap::{Subcommand, ValueEnum};
use owlagent_client::Client;
use owlagent_protocol::{AccountPatch, Callback, KeyInput, Login, LoginChallenge};
use std::{
    io::{self, IsTerminal},
    time::Duration,
};
use tokio::time::{sleep, timeout};

#[derive(Subcommand)]
pub enum Auth {
    List,
    Pause {
        account: String,
    },
    Resume {
        account: String,
    },
    /// Copy credentials from the CLI file on the Daemon host once.
    Import {
        provider: ImportProvider,
    },
    Login {
        provider: Provider,
        #[arg(long, value_enum)]
        flow: Option<Flow>,
        #[arg(long, required_if_eq_any([("provider", "google-ai-plan"), ("provider", "google_ai_plan"), ("provider", "google")]))]
        client_id: Option<String>,
        /// Name of a stored OAuth client secret (Google AI Plan).
        #[arg(long)]
        client_secret_ref: Option<String>,
    },
    Logout {
        provider: Provider,
        account: String,
    },
    #[command(subcommand)]
    Key(Key),
}
#[derive(Subcommand)]
pub enum Key {
    List,
    /// Read the secret from the terminal or one line of stdin.
    Set {
        name: String,
    },
    Delete {
        name: String,
    },
}
#[derive(Clone, Copy, ValueEnum)]
pub enum Provider {
    #[value(alias = "codex_subscription")]
    Codex,
    #[value(alias = "chatgpt_subscription")]
    Chatgpt,
    #[value(alias = "copilot_subscription")]
    Copilot,
    #[value(alias = "grok_subscription")]
    Grok,
    #[value(alias = "google_ai_plan", alias = "google")]
    GoogleAiPlan,
}
#[derive(Clone, Copy, ValueEnum)]
pub enum ImportProvider {
    Codex,
    Grok,
}
#[derive(Clone, Copy, ValueEnum)]
pub enum Flow {
    #[value(alias = "device_code")]
    DeviceCode,
    Loopback,
    Paste,
}
impl Provider {
    fn name(self) -> &'static str {
        match self {
            Self::Codex => "codex_subscription",
            Self::Chatgpt => "chatgpt_subscription",
            Self::Copilot => "copilot_subscription",
            Self::Grok => "grok_subscription",
            Self::GoogleAiPlan => "google_ai_plan",
        }
    }
    fn flow(self, remote: bool) -> Flow {
        match self {
            Self::Codex | Self::Copilot | Self::Grok => Flow::DeviceCode,
            _ if remote => Flow::Paste,
            _ => Flow::Loopback,
        }
    }
}
fn secret(prompt: &str) -> Result<String> {
    let mut value = String::new();
    if io::stdin().is_terminal() {
        value = rpassword::prompt_password(prompt)?;
    } else {
        io::stdin().read_line(&mut value)?;
    }
    let value = value.trim().to_owned();
    ensure!(!value.is_empty(), "empty value");
    Ok(value)
}

pub async fn execute(client: &Client, auth: Auth, remote: bool) -> Result<()> {
    match auth {
        Auth::List => print_json(&client.accounts().await?),
        Auth::Import { provider } => print_json(
            &client
                .import_account(match provider {
                    ImportProvider::Codex => "codex",
                    ImportProvider::Grok => "grok",
                })
                .await?,
        ),
        Auth::Pause { ref account } | Auth::Resume { ref account } => {
            let enabled = matches!(auth, Auth::Resume { .. });
            print_json(
                &client
                    .patch_account(
                        account,
                        AccountPatch {
                            label: None,
                            enabled: Some(enabled),
                        },
                    )
                    .await?,
            )
        }
        Auth::Key(Key::List) => print_json(&client.keys().await?),
        Auth::Key(Key::Delete { name }) => client.delete_key(&name).await,
        Auth::Key(Key::Set { name }) => {
            client
                .set_key(
                    &name,
                    &KeyInput {
                        api_key: secret("API key: ")?,
                    },
                )
                .await
        }
        Auth::Logout { provider, account } => client.logout(provider.name(), &account).await,
        Auth::Login {
            provider,
            flow,
            client_id,
            client_secret_ref,
        } => {
            let flow = flow.unwrap_or_else(|| provider.flow(remote));
            ensure!(
                !matches!(provider, Provider::GoogleAiPlan) || client_secret_ref.is_some(),
                "specify --client-secret-ref"
            );
            ensure!(
                !matches!(
                    (provider, flow),
                    (Provider::Copilot, Flow::Loopback | Flow::Paste)
                        | (Provider::Chatgpt | Provider::GoogleAiPlan, Flow::DeviceCode)
                ),
                "provider does not support this login flow"
            );
            let flow = match flow {
                Flow::DeviceCode => "device_code",
                Flow::Loopback => "loopback",
                Flow::Paste => "paste",
            };
            let start = client
                .login_start(
                    provider.name(),
                    &Login {
                        flow: flow.into(),
                        client_id,
                        client_secret_ref,
                    },
                )
                .await?;
            complete_login(client, start, flow == "paste").await
        }
    }
}

pub async fn complete_login(client: &Client, start: LoginChallenge, paste: bool) -> Result<()> {
    let url = start
        .authorization_url
        .or(start.verification_uri_complete)
        .or(start.verification_uri)
        .context("missing sign-in URL")?;
    eprintln!("Open {url}");
    if let Some(code) = start.user_code {
        eprintln!("Code: {code}");
    }
    if paste {
        client
            .login_callback(
                &start.session_id,
                &Callback {
                    url: secret("Paste the redirect URL: ")?,
                },
            )
            .await?;
    }
    timeout(Duration::from_secs(start.expires_in), async {
        loop {
            let status = client.login_status(&start.session_id).await?;
            match status.status.as_str() {
                "complete" => return print_json(&status),
                "pending" => sleep(Duration::from_secs(1)).await,
                _ => bail!("sign-in failed"),
            }
        }
    })
    .await
    .context("sign-in expired")?
}

#[cfg(test)]
#[test]
fn grok_login_parses_without_an_oauth_client_override() {
    use clap::Parser as _;
    let cli = crate::Cli::try_parse_from(["owlagent", "auth", "login", "grok"]).unwrap();
    assert!(matches!(
        cli.command,
        Some(crate::Command::Auth(Auth::Login {
            provider: Provider::Grok,
            client_id: None,
            ..
        }))
    ));
    for name in ["google-ai-plan", "google_ai_plan", "google"] {
        assert!(
            crate::Cli::try_parse_from([
                "owlagent",
                "auth",
                "login",
                name,
                "--client-secret-ref",
                "fixture"
            ])
            .is_err()
        );
        assert!(
            crate::Cli::try_parse_from([
                "owlagent",
                "auth",
                "login",
                name,
                "--client-id",
                "fixture",
                "--client-secret-ref",
                "fixture"
            ])
            .is_ok()
        );
    }
}
