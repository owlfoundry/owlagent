use super::print_json;
use anyhow::{Context, Result, bail, ensure};
use clap::{Subcommand, ValueEnum};
use owlagent_client::Client;
use owlagent_protocol::{Callback, KeyInput, Login};
use std::{
    io::{self, IsTerminal},
    time::Duration,
};
use tokio::time::{sleep, timeout};

#[derive(Subcommand)]
pub enum Auth {
    List,
    Login {
        provider: Provider,
        #[arg(long, value_enum)]
        flow: Option<Flow>,
        #[arg(long)]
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
                !matches!(provider, Provider::GoogleAiPlan | Provider::Grok) || client_id.is_some(),
                "specify --client-id"
            );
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
            let url = start
                .authorization_url
                .or(start.verification_uri_complete)
                .or(start.verification_uri)
                .context("missing sign-in URL")?;
            eprintln!("Open {url}");
            if let Some(code) = start.user_code {
                eprintln!("Code: {code}");
            }
            if flow == "paste" {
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
    }
}
